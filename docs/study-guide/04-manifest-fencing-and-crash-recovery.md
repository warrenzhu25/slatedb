# 第四章：Manifest、CAS 栅栏（Fencing）、克隆与无状态崩溃恢复

## 4.1 为什么说 Manifest + CAS 是 SlateDB 的分布式心脏？

传统单机存储引擎（如 RocksDB）依赖本地文件系统的原子重命名（`rename`）与进程文件锁（`flock`）来维护元数据一致性。但在对象存储上，既没有目录原子重命名，也没有分布式锁服务。

SlateDB 给出的答案非常优雅：**一切共享元数据（Manifest、Compactions 状态）都以“不可变、严格递增版本号”的对象文件形式存放在 S3 上，并通过对象存储原生条件创建（`PutMode::Create`，即 S3 的 `If-None-Match: *`）实现乐观并发控制（CAS）**。

整个机制被抽离成了一个完全独立、通用的 crate：`slatedb-txn-obj`（`slatedb-txn-obj/src/lib.rs` 与 `object_store.rs`），不依赖任何 SlateDB 业务语义。

---

## 4.2 版本化 Manifest 与无锁乐观并发（CAS）

在 `manifest/` 目录下，每次元数据变更都不会覆盖旧文件，而是写入一个新版本号的文件：

```text
<root_path>/manifest/00000000000000000001.manifest
<root_path>/manifest/00000000000000000002.manifest
<root_path>/manifest/00000000000000000003.manifest
```

每个 `ManifestV2`（定义在 `schemas/manifest.fbs:82-151`）都是数据库在某个时刻的完整静态快照，记录了：
- `writer_epoch` 与 `compactor_epoch`：写者与压缩器的任期号。
- `replay_after_wal_id` 与 `last_l0_seq`：已持久化到 L0 的 WAL 水位与最大序列号，崩溃恢复的起点。
- `ssts`、`l0`、`compacted`：当前所有合法的 L0 SST 视图与 SortedRun 列表。
- `checkpoints`：所有活跃检查点（每个 Checkpoint 指向一个历史 `manifest_id` 与过期时间）。
- `external_dbs`：零拷贝克隆所引用的外部源数据库及其 SST 列表。

当写者或 Compactor 要提交新版本（例如 `current_id = 42`，准备写 `43`）时，`ObjectStoreSequencedStorageProtocol::write_unchecked`（`slatedb-txn-obj/src/object_store.rs:381-407`）会使用 `PutMode::Create`：

```rust
// slatedb-txn-obj/src/object_store.rs:381-407
async fn write_unchecked(
    &self,
    current_id: Option<MonotonicId>,
    new_value: &T,
) -> Result<MonotonicId, TransactionalObjectError> {
    let id = current_id
        .map(|id| id.next())
        .unwrap_or(MonotonicId::initial());
    let path = self.path_for(id);
    let bytes = self.codec.encode(new_value);
    self.object_store
        .put_opts(
            &path,
            PutPayload::from_bytes(bytes.clone()),
            // 关键：PutMode::Create 底层对应 S3 的 If-None-Match: *
            // 若 00000000000000000043.manifest 已被并发方抢先创建，S3 原子拒绝！
            PutOptions::from(PutMode::Create),
        )
        .await
        .map_err(|err| {
            if let AlreadyExists { path: _, source: _ } = err {
                TransactionalObjectError::ObjectVersionExists
            } else {
                TransactionalObjectError::from(err)
            }
        })?;
    self.maybe_cache_latest(id, bytes);
    Ok(id)
}
```

如果此时 Writer 刚刷完 L0、Compactor 也刚完成一次压缩，两者同时争抢 `43.manifest`：
- 胜出者成功写入 `43.manifest`。
- 失败者收到 `ObjectVersionExists`，随后调用 `refresh()` 读入最新的 `43.manifest`，把自己的变更重新合并到新状态上，再尝试写入 `44.manifest`！
- 另外注意 `try_read_latest_unchecked`（`slatedb-txn-obj/src/object_store.rs:409-430`）的一个巧妙优化：读取最新版本时，先基于本地缓存的 `id` 连续探测 `id+1` 最多 `MAX_PROBES (4)` 次；因为版本号严格连续，只要某个 `next_id` 返回 `NotFound`，就证明当前缓存已是最新，完全省去了昂贵的 S3 `LIST` 请求！

---

## 4.3 防止僵尸写者：Manifest + WAL 双重 Fencing 协议

仅仅有 CAS 冲突重试还不够。设想这样一个经典分布式脑裂场景：
1. 节点 A 是当前写者（`writer_epoch = 1`），它突然发生长达 30 秒的 GC 停顿或网络分区。
2. 运维/编排系统认为节点 A 死了，立刻拉起节点 B 接管数据库。
3. 节点 B 恢复并开始对外服务后，节点 A 突然苏醒，试图把停顿前缓存的旧 WAL 和旧 L0 刷到 S3 上！

如果没有严格栅栏，节点 A 的旧数据可能会污染甚至覆盖节点 B 的新写入。SlateDB 通过 `WriterFencer`（`slatedb/src/fence.rs`）建立了一道 **Manifest + WAL 双重栅栏**：

```text
  新写者 B 启动（WriterFencer::fence）
       │
       ├── 第 1 道栅栏：FenceableManifest::init_writer()
       │     读取最新 Manifest，将 writer_epoch 从 1 递增为 2，
       │     通过 PutMode::Create 原子提交新 Manifest。
       │     ──▶ 旧写者 A 之后任何 Manifest 提交都会检查 epoch：1 < 2，立即返回 Fenced！
       │
       └── 第 2 道栅栏：wal_writer_init.fence_and_init()
             扫描 wal/ 目录找到旧写者 A 写到的最大 WAL ID（假设为 100），
             用 PutMode::Create 向 wal/00000000000000000101.sst 写入 0 字节空文件！
             ──▶ 旧写者 A 若苏醒后尝试刷写 wal/101.sst，S3 返回 AlreadyExists，
                 立刻被翻译为 SlateDBError::Fenced，僵尸写者彻底出局！
```

先看第 1 道栅栏：`FenceableTransactionalObject::init`（`slatedb-txn-obj/src/lib.rs:292-332`）如何通过 CAS 循环抢占下一个 `epoch`：

```rust
// slatedb-txn-obj/src/lib.rs:306-328
loop {
    let local_epoch = get_epoch(delegate.object())
        .checked_add(1)
        .ok_or(TransactionalObjectError::InvalidObjectState)?;
    let mut new_val = delegate.object().clone();
    set_epoch(&mut new_val, local_epoch);
    let mut dirty = delegate.prepare_dirty()?;
    dirty.value = new_val;
    match delegate.update(dirty).await {
        Err(err) if err.is_sequenced_write_conflict() => {
            // 有其他写者或 Compactor 并发推进了版本，刷新后重试
            delegate.refresh().await?;
            continue;
        }
        Err(err) => return Err(err),
        Ok(()) => {
            return Ok(Self {
                delegate,
                local_epoch,
                get_epoch,
            })
        }
    }
}
```

再看第 2 道栅栏：`WalTableStore::write_wal_fence` 与 `write_create`（`slatedb/src/wal/slatedb/store.rs:214-240`）如何用 0 字节文件封死僵尸写者的 WAL 写入通道：

```rust
// slatedb/src/wal/slatedb/store.rs:214-240
/// 写入一个 0 字节 WAL 对象作为栅栏标记，阻断旧写者继续写入该 ID
pub(crate) async fn write_wal_fence(&self, wal_id: WalFileId) -> Result<(), SlateDBError> {
    self.write_create(wal_id, Bytes::new()).await
}

async fn write_create(&self, wal_id: WalFileId, data: Bytes) -> Result<(), SlateDBError> {
    let path = self.path(wal_id);
    let opts = PutOptions {
        mode: PutMode::Create, // 条件创建：对象已存在则直接报错
        extensions: ObjectStoreCallTag::new(self.kind, SstType::Wal).into(),
        ..PutOptions::default()
    };
    self.object_store
        .put_opts(&path, data.into(), opts)
        .await
        .map_err(|error| match error {
            object_store::Error::AlreadyExists { .. } => {
                debug!("path already exists [path={}]", path);
                // 只要目标 WAL ID 已存在（无论被新写者写了栅栏还是写了新数据），
                // 说明自己已被取代，立刻转为 Fenced 致命错误！
                SlateDBError::Fenced
            }
            error => SlateDBError::from(error),
        })?;
    Ok(())
}
```

同理，Compactor 也有自己独立的 `compactor_epoch`，采用完全相同的 `FenceableTransactionalObject` 协议，保证同时只有一个合法的 Compactor 能提交压缩结果，同时又不干扰 Writer 的 `writer_epoch`。

---

## 4.4 快照（Snapshot）、检查点（Checkpoint）与零拷贝克隆（Clone）

因为 SlateDB 的所有 SST 和 Manifest 都是不可变对象，衍生出了三项极低成本的高级能力：

| 机制 | 生命周期与作用范围 | 实现原理 |
| :--- | :--- | :--- |
| **Snapshot（`DbSnapshot`）** | 进程内短生命周期一致性读视图 | 在 `SnapshotManager` 中登记当前的 `seq`，并定期将最小活跃快照 `recent_snapshot_min_seq` 写入 Manifest，告诉 Compactor 不要清理高于此水位的旧版本。 |
| **Checkpoint（`Checkpoint`）** | 跨进程、持久化的时间点引用 | 在 Manifest 的 `checkpoints` 数组中登记一条记录 `(uuid, manifest_id, expire_time)`。只要未过期，GC 就不会删除该历史 Manifest 及其引用的所有 SST 与 WAL。 |
| **Clone（零拷贝克隆）** | 毫秒级克隆出独立可写的分叉数据库 | `slatedb/src/clone.rs` 在源库创建一个持久 Checkpoint 防止数据被 GC，然后在新库路径写入一份初始 Manifest，把源库的 SST 列表登记在 `external_dbs` 字段中（仅需拷贝少量未刷盘的 WAL）。新库后续通过 `PathResolver::external_compacted_dirs` 直接跨目录读取源库 SST，新写入则落在新库自己目录下，做到真正的 **Copy-on-Write 零拷贝克隆**！ |

---

## 4.5 无状态崩溃恢复：几秒内满血复活

当一台运行 SlateDB 的计算节点突然断电，新节点接管时本地盘是空的，恢复流程（`WriterFencer::fence` + `WalReplayIterator`）极其简洁：

1. **读取最新 Manifest 并完成双层 Fencing**：推进 `writer_epoch`，写入 WAL 0 字节栅栏，拿到一个确定不再增长的 WAL 回放区间 `(replay_after_wal_id, fence_wal_id)`。
2. **增量回放 WAL（`WalReplayIterator`，`slatedb/src/wal_replay.rs:77-160`）**：
   - 从 `replay_after_wal_id + 1` 开始顺序读取尚未刷入 L0 的 WAL SST。
   - 利用 Manifest 中记录的 `last_l0_seq` 过滤掉已经落盘到 L0 的重复条目（`if row_entry.seq <= self.min_seq { continue; }`），确保 **幂等重放、不丢不重**。
   - 按 `max_memtable_bytes`（默认 64 MiB）将回放出的批次重新装配成一个或多个 `ReplayedMemtable`（保证同一个 `commit_seq` 的所有行不会跨表拆分），同时恢复 `last_seq` 和单调时钟 `last_tick`。
3. **验证 Epoch 归属后立刻对外服务**：不需要把任何历史 L0 或 SortedRun SST 下载到本地盘！所有历史数据留在 S3 上按需懒加载并逐步预热进本地缓存。

```rust
// slatedb/src/wal_replay.rs:147-158
for row_entry in writes.rows {
    // 跳过已经包含在最新 L0 SST 中的历史条目，保证回放幂等
    if row_entry.seq <= self.min_seq {
        continue;
    }

    if let Some(ts) = row_entry.create_ts {
        self.last_tick = self.last_tick.max(ts);
    }
    self.last_seq = self.last_seq.max(row_entry.seq);
    table.put(row_entry);
}
```

由于 `max_wal_flushes_before_l0_flush`（默认 4096）和 `l0_sst_size_bytes`（默认 64 MiB）严格限制了未刷入 L0 的 WAL 总量，无论数据库总规模是 100 GB 还是 100 TB，崩溃恢复时间始终只取决于最近少量 WAL 的回放耗时，通常在 **秒级** 完成。

下一章，我们将剖析 SlateDB 的后台双引擎——独立无状态 `Compactor` 与安全防误删的 `GarbageCollector`，并提炼整个项目的核心 Rust 工程实践：[05-compaction-garbage-collection-and-lessons.md](./05-compaction-garbage-collection-and-lessons.md)。
