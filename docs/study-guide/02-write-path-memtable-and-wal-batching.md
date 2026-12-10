# 第二章：写路径——MemTable、单写者事件循环与 WAL 组提交

## 2.1 写路径全景：为什么写入不能直接加锁操作？

在异步 Rust（Tokio）运行时里，如果让成百上千个并发的 `put` / `delete` / `write` 请求直接去抢同一把写锁，再把大批量数据写进 WAL 和 MemTable，会产生两个严重问题：

1. **锁竞争与运行时饥饿**：在持有同步锁期间做大批量写入会阻塞 Tokio 工作线程，导致其他协程饥饿。
2. **序列号与事务冲突难以线性化**：MVCC 序列号（`seq`）的分配、事务冲突检测（SSI/SI）、WAL 追加和 MemTable 写入必须严格按同一顺序发生，否则崩溃恢复时 WAL 与内存状态可能出现顺序倒挂。

借鉴 Pebble 的 Commit Pipeline 思想，SlateDB 将所有写请求统一收敛到一个 **单写者后台事件循环（`WriteBatchEventHandler`）** 中串行执行：

```text
  并发调用方：db.put() / db.delete() / db.write(batch)
                         │
                         ▼
         DbInner::write_with_options()
           1. 背压检查（maybe_apply_backpressure，总未刷盘内存 <= max_unflushed_bytes）
           2. 创建 oneshot 通道，发送 BatchWriterMessage::WriteBatch
                         │
                         ▼ (无界通道 SafeSender)
         单写者事件循环（WriteBatchEventHandler, task="writer"）
           1. 分配单调递增 commit_seq（oracle.next_seq()）
           2. 若属于事务，做事务冲突检测（txn_manager）
           3. 展开 WriteBatch 为 RowEntry（计算 TTL、折叠同批 Merge）
           4. 原子追加到 WalBuffer（SlateDbWalWriter::append）
           5. 写入活跃 MemTable（WritableKVTable，底层 SkipMap）
           6. 更新已提交序列号与事务追踪
           7. 检查是否触发 MemTable 冻结（>= 64 MiB 或 WAL 积压 >= 4096）
           8. 通过 oneshot 返回 WriteHandle（含 DurabilityWaiter）
                         │
        ┌────────────────┴────────────────┐
        ▼                                 ▼
  后台 WAL 刷盘器（wal_writer）      后台 MemTable 刷盘器（memtable_flusher）
  每隔 flush_interval(100ms)         监听 imm_memtable 队列
  或达到 64 MiB 冻结 WalBuffer       将 ImmutableMemtable 流式编码为 L0 SST
  打包成 WAL SST 并 PUT 到 S3        上传至 compacted/<ULID>.sst 并 CAS 更新 Manifest
  成功后推进 last_remote_persisted_seq
```

---

## 2.2 入口与背压控制：`write_with_options` 与 `WriteHandle`

用户调用 `db.put(k, v)`、`db.delete(k)` 或 `db.write(batch)` 时，最终都会进入 `DbInner::write_with_options`（`slatedb/src/db.rs:271-296`）。

值得注意的是 SlateDB v0.18.1 的 **异步持久化模型**：`db.write(batch).await` 返回时，数据**已经写入内存 WAL 缓冲和活跃 MemTable（本节点立即可读）**，但**尚未等待 S3 PUT 完成**。它返回一个 `WriteHandle`，如果调用方需要强持久性保证，只需显式调用 `handle.await_durable().await` 等待该批次对应的 WAL（或关闭 WAL 时的 L0 SST）落盘到对象存储即可。这种设计把“低延迟内存提交”和“强持久性组提交”的控制权优雅地交给了调用方。

```rust
// slatedb/src/db.rs:271-296
pub(crate) async fn write_with_options(
    &self,
    batch: WriteBatch,
    options: &WriteOptions,
    txn: Option<DbTransaction>,
) -> Result<WriteHandle, SlateDBError> {
    self.db_stats.write_batch_count.increment(1);
    self.db_stats.write_ops.increment(batch.op_count() as u64);
    self.check_closed()?;
    if batch.ops.is_empty() {
        return Err(SlateDBError::EmptyBatch);
    }

    let (tx, rx) = tokio::sync::oneshot::channel();
    let batch_msg = BatchWriterMessage::WriteBatch(WriteBatchRequest {
        batch,
        options: options.clone(),
        done: tx,
        txn,
    });

    // 关键：在入队前先做内存背压检查，避免 S3 刷盘变慢时把进程内存打爆
    self.maybe_apply_backpressure().await?;
    self.write_notifier.send(batch_msg)?;

    rx.await?
}
```

背压检查 `maybe_apply_backpressure`（`slatedb/src/db.rs:299-335`）会汇总三部分未持久化字节数：
- `active_memtable_size_bytes`（活跃 MemTable 估算编码大小）
- `imm_memtable_size_bytes`（排队等待刷盘的所有 `ImmutableMemtable` 之和）
- `wal_status.estimated_bytes`（尚未刷出到 S3 的 `WalBuffer` 估算大小）

只要三者之和超过 `settings.max_unflushed_bytes`（默认 `1 GiB`），写入协程就会挂起等待，直到后台刷盘释放内存空间。

---

## 2.3 单写者事件循环：`WriteBatchEventHandler`

所有写请求进入 `WriteBatchEventHandler::handle`（`slatedb/src/batch_write.rs:125-189`），再调用 `DbInner::write_batch`。在这个单一事件循环内，没有多写者竞争，因此连 `oracle.next_seq()` 都不需要复杂 CAS 循环。

来看 `write_batch` 的核心骨架：

```rust
// slatedb/src/batch_write.rs:289-345 (节选核心流程)
if let Some(wal_writer) = wal_writer.as_mut() {
    assert!(self.wal_enabled);
    // 整个 WriteBatch 一次性原子追加到 WalBuffer，
    // 保证同一个批次的记录绝不会被拆散到两个不同的 WAL 文件中
    wal_writer.append(&entries).await?;
    self.write_entries_to_memtable(entries, touched_segments);
} else {
    assert!(!self.wal_enabled);
    self.write_entries_to_memtable(entries, touched_segments);
};
self.db_stats.memtable_write_bytes.increment(entries_size);

// 记录已提交事务/批次，供并发事务冲突检测使用
if let Some(txn) = txn {
    self.txn_manager
        .track_recent_committed_txn(&txn.id(), commit_seq);
} else {
    let write_keys = batch.keys();
    self.txn_manager
        .track_recent_committed_write_batch(&write_keys, commit_seq);
}

// 记录 seq 与时钟的映射，用于按时间点查询等特性
self.record_memtable_sequence(commit_seq);

// 检查活跃 MemTable 是否达到冻结阈值（大小 >= 64 MiB 或 WAL 积压过多）
self.maybe_freeze_current_memtable(wal_writer.as_deref())?;

// 返回 WriteHandle，内部附带 DurabilityWaiter 供调用方按需 await_durable()
let write_handle =
    WriteHandle::new_with_waiter(commit_seq, now, self.status_manager.durability_waiter());

Ok(Ok(write_handle))
```

这段逻辑有一个非常关键的原子性约束：**先 `wal_writer.append(&entries)`，再 `write_entries_to_memtable`**，而且同一个 `WriteBatch` 的所有 `RowEntry` 共享同一个 `commit_seq`，并在单次写锁内全部追加进 `WalBuffer`。这样无论后台 WAL 刷盘器何时冻结 `WalBuffer`，都不会把一个原子批次劈成两半。

---

## 2.4 内存表：`WritableKVTable`、`SkipMap` 与 `ImmutableMemtable`

SlateDB 的 MemTable 定义在 `slatedb/src/mem_table.rs`。为了支持 MVCC（同一 Key 的多个历史版本共存），跳表中的键不是裸字节切片，而是 `SequencedKey`：

```rust
// slatedb/src/mem_table.rs:26-44
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct SequencedKey {
    pub(crate) user_key: Bytes,
    pub(crate) seq: u64,
}

impl Ord for SequencedKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // 先按 user_key 升序，再按 seq 降序！
        // 这样扫描某个 user_key 时，遇到的第一条记录天然就是最新版本
        self.user_key
            .cmp(&other.user_key)
            .then(self.seq.cmp(&other.seq).reverse())
    }
}
```

底层数据结构 `KVTable`（`slatedb/src/mem_table.rs:93-112`）使用了无锁并发跳表 `crossbeam_skiplist::SkipMap<SequencedKey, RowEntry>`：
- **并发读写友好**：单写者插入节点的同时，多个读协程可以无锁遍历同一个 `Arc<KVTable>`。
- **元数据原子统计**：`entries_size_in_bytes`、`first_seq`、`last_seq`、`last_tick` 全部使用原子变量维护，估算 MemTable 大小无需加锁。

当活跃 `WritableKVTable` 达到冻结条件时（见 `maybe_freeze_current_memtable`，`slatedb/src/batch_write.rs:348-380`）：
1. 活跃 MemTable 估算编码大小 `>= settings.l0_sst_size_bytes`（默认 `64 MiB`），**或者**
2. 自上次冻结以来已经刷出的 WAL 文件数量 `>= settings.max_wal_flushes_before_l0_flush`（默认 `4096`）——这条规则非常实用：即使写入负载全是极小的单条写，每隔 100 ms 刷一个几 KB 的 WAL，也不会无限堆积几万个小 WAL 导致重启恢复耗时过长。

冻结发生时，`DbState::freeze_memtable(replay_after_wal_id)` 会把当前 `WritableKVTable` 包装成 `ImmutableMemtable` 推入 `imm_memtable` 队列，同时新建一个空的 `WritableKVTable` 承接后续写入，并唤醒 `MemtableFlusher`：

```rust
// slatedb/src/mem_table.rs:164-181
pub(crate) struct ImmutableMemtable {
    /// 保证该 WAL ID 及之前的所有写入都已包含在此 MemTable 中。
    /// 当此 IMM 刷为 L0 SST 后，崩溃恢复只需从 replay_after_wal_id + 1 开始回放。
    replay_after_wal_id: u64,
    table: Arc<KVTable>,
    /// SST 上传至对象存储完成后触发通知，用于解除写背压
    uploaded: WatchableOnceCell<Result<(), SlateDBError>>,
    /// 冻结时刻的序列号-时间映射快照
    sequence_tracker: SequenceTracker,
}
```

---

## 2.5 WAL 组提交：`WalBuffer` 与 `SlateDbWalWriter`

为什么 SlateDB 要专门设计一个 `WalBuffer`，而不是直接复用 `KVTable`（跳表）来写 WAL？源码注释（`slatedb/src/wal/slatedb/writer.rs:86-94`）一针见血地给出了答案：

- MemTable 需要支持在线点查与范围扫描，必须用 `SkipMap` 按 Key 排序。
- WAL 只在崩溃恢复时按时间顺序回放，**不需要按 Key 排序**！

因此 `WalBuffer` 直接使用 `VecDeque<RowEntry>` 顺序追加，彻底省去跳表的比较与分配开销：

```rust
// slatedb/src/wal/slatedb/writer.rs:65-102 (节选)
struct SlateDbWalWriterInner {
    current_wal: WalBuffer,
    /// 当前 WAL 冻结后移入此队列，由后台 WalFlushHandler 依次编码并上传 S3
    immutable_wals: VecDeque<(u64, Arc<WalBuffer>)>,
    next_wal_id: u64,
    flush_epoch: u64,
    last_flushed_wal_id: u64,
    last_flushed_seq: Option<u64>,
    flush_tx: SafeSender<WalFlushWork>,
}

struct WalBuffer {
    /// 按写入顺序（seq 单调递增）追加，不按 key 排序以节省 CPU
    entries: VecDeque<RowEntry>,
    last_seq: u64,
    entries_size: usize,
}
```

后台任务 `WalFlushHandler`（`slatedb/src/wal/slatedb/writer.rs:498-560`）通过三种途径触发刷盘：
1. **定时组提交**：按照 `Settings::flush_interval`（默认 `100 ms`）定时发送 `FreezeAndFlush`。在这 100 ms 内所有并发写入全部聚合进同一个 `WalBuffer`，最后只发 **一次** S3 PUT 请求！
2. **容量触发**：`append` 之后调用 `maybe_trigger_flush()`，若当前 `WalBuffer` 超过 `max_wal_bytes_size`（默认 64 MiB），利用 `last_flush_requested_epoch` 原子去重后立即触发一次刷盘。
3. **显式刷盘**：用户调用 `db.flush().await`，强制冻结并等待当前所有缓冲落盘。

每次刷盘执行 `do_flush_one_wal`（`slatedb/src/wal/slatedb/writer.rs:545-560`）：将 `WalBuffer` 中的条目流式写入 `WalTableStore` 的 SST 构建器，生成不可变的 `wal/<20位ID>.sst`，通过 `PutMode::Create` 上传到对象存储。成功后更新 `last_flushed_wal_id` 和 `last_flushed_seq`，并发送 `WalEvent::WalFlushed(status)`，唤醒所有正在 `WriteHandle::await_durable()` 上等待的协程！

---

## 2.6 MemTable 刷盘与 L0 提交：`stream_imm_ssts`

当 `ImmutableMemtable` 进入 `imm_memtable` 队列后，后台 `MemtableFlusher`（`slatedb/src/memtable_flusher/` + `slatedb/src/flush.rs`）会负责将其编码为有序的 L0 SST 并上传至 `compacted/<ULID>.sst`：

- 通过 `upload_slots: Arc<Semaphore>` 控制并发上传数（`l0_flush_parallelism`，默认 4），小 SST 缓冲后一次上传，大 SST 自动走对象存储的 Multipart Upload 流式分片上传（`slatedb/src/flush.rs:195-248`）。
- 刷盘过程中还会顺便执行 `MergeOperator` 折叠与过期 TTL 清理（`RetentionIterator`）。
- 上传完成后，由 `manifest_writer.rs` 将新的 L0 SST 句柄和最新的 `replay_after_wal_id`、`last_l0_seq` 原子写入新版本 Manifest；之后对应的 `ImmutableMemtable` 才从内存队列弹出，并释放背压。

---

## 2.7 持久性与延迟的工程权衡

基于对象存储的写路径，天然存在“延迟、持久性、API 成本”的不可能三角。SlateDB 通过几个清晰的配置组合让业务按需取舍：

| 使用场景 | 推荐配置 | 写入延迟（单次） | 持久性保证 | S3 PUT 成本 |
| :--- | :--- | :--- | :--- | :--- |
| 金融账本 / 强一致元数据 | `wal_enabled=true`，`flush_interval=100ms`，每次调用 `handle.await_durable().await` | 50-150 ms（等待组提交） | 强持久（不丢已确认写入） | 最多 10 次/秒（高并发下极大摊薄） |
| 高吞吐日志 / 指标缓存 | `wal_enabled=true`，`flush_interval=100ms`，不等待 `await_durable()` | < 0.5 ms（写完内存即返回） | 最多丢失最近 ~100 ms 数据 | 最多 10 次/秒 |
| 极低成本批量导入 / 可重算数据 | `wal_enabled=false`（需启用 `wal_disable` feature），定期或写满 64 MiB 刷 L0 | < 0.5 ms（或显式 `db.flush()`） | 仅在 L0 刷盘后持久化 | 极低（每 64 MiB 仅 1 次 PUT） |
| 极低延迟同步确认 | `wal_enabled=true`，调小 `flush_interval`（如 `10ms`） | 30-60 ms（接近单次 S3 RTT） | 强持久 | 显著升高（最高 100 次/秒） |

理解了数据如何从内存高效聚合到对象存储后，下一章我们来看读路径如何对抗 S3 几十毫秒的 GET 延迟：[03-read-path-sst-format-bloom-and-caching.md](./03-read-path-sst-format-bloom-and-caching.md)。
