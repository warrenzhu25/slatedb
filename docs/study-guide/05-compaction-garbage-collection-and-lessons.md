# 第五章：独立 Compactor、安全垃圾回收与 Rust 工程实践总结

## 5.1 为什么 Compactor 可以彻底独立部署？

在 RocksDB 中，Compaction 是最令运维头疼的“噪声邻居”：它和在线读写共用同一台机器的 CPU、内存和磁盘带宽，一旦触发大合并，在线请求的 P99 延迟就会剧烈抖动。

在 SlateDB 中，因为所有数据都在对象存储里，且元数据通过版本化 Manifest + CAS 协作，**`Compactor` 天然是一个完全无状态的独立组件**。用户既可以让它以内嵌后台任务的形式跑在 `Db` 进程中（开发/小规模场景零运维），也可以在生产环境里关闭 `Db` 内嵌压缩，把 `Compactor` 单独部署到一台或多台大内存、高网络带宽的专用机器上！

`Compactor` 的核心编排架构在 `slatedb/src/compactor.rs:1-55` 中划分得非常清晰，由四个角色协作完成：

```text
  定期轮询 Manifest（poll_interval，默认 5s）
                     │
                     ▼
        CompactorEventHandler（事件驱动控制器）
          1. 合并远端最新 Manifest 到本地 CompactorState
          2. 调用 CompactionScheduler::propose() 生成候选 CompactionSpec
          3. 为每个 Spec 分配 ULID 创建 Compaction 实体，持久化到 compactions/
          4. 提交给 CompactionExecutor 执行归并排序
                     │
                     ▼
        CompactionExecutor（执行器）
          - 多路归并输入 L0 SST / SortedRun
          - 折叠 MergeOperator、清理过期 TTL 与旧版本（保留 >= recent_snapshot_min_seq）
          - 流式写出新的 SortedRun SST 到 compacted/<ULID>.sst（默认最大 1 GiB/SST）
          - 支持大任务增量提交（INCREMENTAL_COMMIT_INTERVAL = 60s）
                     │
                     ▼
        通过 FenceableManifest（校验 compactor_epoch）CAS 提交新版本 Manifest
```

---

## 5.2 Size-Tiered Compaction 调度器：防冲突与防写放大背压

SlateDB 默认使用 **Size-Tiered Compaction（分层大小合并策略）**，实现在 `slatedb/src/size_tiered_compaction.rs`。之所以在对象存储上首选 Size-Tiered 而不是经典 Leveled Compaction，是因为对象存储更在意 **写放大（Write Amplification）和 PUT/GET 请求次数**：将大小相近的多个 L0 SST 或 SortedRun 一次性多路归并，能大幅降低反复重写大文件的带宽与 API 费用。

调度器围绕两个核心守卫结构来保证并发安全与稳定性：

1. **并发冲突检查（`ConflictChecker`，`slatedb/src/size_tiered_compaction.rs:25-63`）**
   - `Compactor` 支持并发执行多个压缩任务（`max_concurrent_compactions`，默认 `4`）。
   - `ConflictChecker` 用 `HashSet<SourceId>` 记录所有正在运行任务占用的输入源（L0 SST 或 SortedRun）以及目标 SortedRun ID，确保同一份源数据绝不会被两个并发压缩任务同时消费。
2. **压缩背压检查（`BackpressureChecker`，`slatedb/src/size_tiered_compaction.rs:73-138`）**
   - 如果下层已经堆积了大量大小相近、尚未完成合并的 SortedRun（数量达到 `max_compaction_sources`，默认 `8`），`BackpressureChecker` 会主动拒绝把上层的小 SST 继续合并成同等大小的 Run，避免“小文件越合越多、下层消化不良”的连锁雪崩。

来看 `ConflictChecker` 与 `BackpressureChecker` 的核心实现：

```rust
// slatedb/src/size_tiered_compaction.rs:25-51
pub(crate) struct ConflictChecker {
    sources_used: HashSet<SourceId>,
}

impl ConflictChecker {
    fn check_compaction(&self, sources: &VecDeque<CompactionSource>, dst: u32) -> bool {
        for source in sources.iter() {
            if !self.check_source(source.source) {
                return false;
            }
        }
        // 目标 SortedRun ID 也不能与其他在途任务冲突
        self.check_source(SourceId::SortedRun(dst))
    }
}

// slatedb/src/size_tiered_compaction.rs:113-137
fn check_estimated_size(
    &self,
    estimated_result_size: u64,
    next_sr: Option<&CompactionSource>,
) -> bool {
    if let Some(next_sr) = next_sr {
        // 如果合并后的预估大小与下一层 Run 处于同一量级（受 include_size_threshold 控制，默认 4.0）
        if next_sr.size <= ((estimated_result_size as f32) * self.include_size_threshold) as u64 {
            // 且下一层已经积压了足够多待合并的 Run，则暂缓本次上层合并
            if self
                .longest_compactable_runs_by_sr
                .get(&next_sr.source.unwrap_sorted_run())
                .map(|r| r.len())
                .unwrap_or(0)
                >= self.max_compaction_sources
            {
                return false;
            }
        }
    }
    true
}
```

此外，对于超大 SortedRun 的压缩，SlateDB 还支持 **Subcompaction（子压缩并行切分）** 与 **增量提交（Incremental Commit，`INCREMENTAL_COMMIT_INTERVAL = 60s`）**，即使压缩器中途重启，也不必从头重做数小时的合并工作。

---

## 5.3 安全垃圾回收：`GarbageCollector` 如何做到绝不误删？

因为 SlateDB 的对象存储里全是不可变文件，随着写入和 Compaction 进行，旧的 WAL SST、被合并掉的旧 L0/SortedRun SST、历史 Manifest 以及旧 Compactions 记录会不断累积，必须由 `GarbageCollector`（`slatedb/src/garbage_collector.rs`）定期回收。

但在分布式异步环境下，**误删正在被读取或正在被上传/压缩的文件是致命事故**。SlateDB 的 GC 设计了四重安全护栏：

### 护栏 1：按资源类型分任务独立调度
`GarbageCollector` 将回收工作拆分为独立的 `GcTask`（`slatedb/src/garbage_collector.rs:74-81`）：
- `WalGcTask`（`wal_gc.rs`）：清理已刷入 L0 的旧 WAL SST。
- `CompactedGcTask`（`compacted_gc.rs`）：清理不再被引用的 L0 / SortedRun SST。
- `ManifestGcTask`（`manifest_gc.rs`）：清理过期的历史 Manifest 文件（永远保留最新一份！）。
- `CompactionsGcTask`（`compactions_gc.rs`）：清理旧的 Compactions 状态文件。
- `DetachGcTask`（`detach_gc.rs`）：清理克隆库解除依赖后的外部 Checkpoint。

每个任务都有各自独立的轮询周期（`interval`）和最小保留年龄（`min_age`），并且并发删除上限受 `GC_DELETE_CONCURRENCY = 8` 约束，防止删除风暴打满对象存储配额。

### 护栏 2：活跃 Manifest + Checkpoint 引用集保护
任何文件只要被 **最新 Manifest** 或 **任意未过期 Checkpoint 所指向的历史 Manifest** 引用，就绝对禁止删除：
- 在 `WalGcTask::referenced_wal_ranges`（`slatedb/src/garbage_collector/wal_gc.rs:48-71`）中，最新 Manifest 会保留 `[replay_after_wal_id, +∞)` 的全部 WAL；而每个历史 Checkpoint 会精确保护它所需的 `(replay_after_wal_id, next_wal_sst_id)` 区间。
- 在 `CompactedGcTask::list_active_l0_and_compacted_ssts`（`slatedb/src/garbage_collector/compacted_gc.rs:69-79`）中，会遍历所有活跃 Manifest，汇总出受保护的 `HashSet<SsTableId>`。

### 护栏 3：最小年龄保留窗口（`min_age`）
即使一个文件目前不在任何 Manifest 里，它也可能是 **刚刚上传完成、但还没来得及写入 Manifest 的在途文件**！因此每类 GC 任务都会强制检查文件的创建时间（对象 `last_modified` 或 ULID 时间戳），只有 **创建时间早于 `now - min_age`**（默认如 `300s` 至 `86400s`）的孤儿文件才允许删除。

### 护栏 4：Compaction 低水位保护（`compaction_low_watermark_dt`）
如果某个 Compaction 正在运行，它的输出 SST 可能刚写完、甚至跑了十几分钟还没提交到 Manifest，可能已经超过了 `min_age`！
`CompactedGcTask::compaction_low_watermark_dt`（`slatedb/src/garbage_collector/compacted_gc.rs:103-113`）巧妙利用了 **Compaction ID 是 ULID（内含启动时间戳）** 这一特性：取所有正在运行的 Compaction 以及最近一次完成 Compaction 的最小启动时间作为低水位线，**绝不删除时间戳晚于该低水位线的任何 SST**！

```rust
// slatedb/src/garbage_collector/compacted_gc.rs:103-113
fn compaction_low_watermark_dt(compactions: &Option<VersionedCompactions>) -> DateTime<Utc> {
    match compactions {
        Some(compactions) => compactions
            .compactions
            .iter()
            .map(|c| DateTime::<Utc>::from(c.id().datetime()))
            .min()
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
        // 若无法读取 compactions 状态，保守退回 UNIX_EPOCH，宁可暂不删除也绝不误删！
        None => DateTime::<Utc>::UNIX_EPOCH,
    }
}
```

### GC 默认安全策略速览

| GC 子任务 | 保护范围 | 典型 `min_age` 配置 |
| :--- | :--- | :--- |
| `wal_gc` | 最新 Manifest 的 `[replay_after_wal_id, ∞)` + 所有活跃 Checkpoint 的 WAL 区间 | 60 s - 300 s |
| `compacted_gc` | 所有活跃 Manifest 引用的 SST + 晚于 Compaction 低水位线的所有 SST | 300 s - 86400 s |
| `manifest_gc` | 最新 Manifest + 所有活跃 Checkpoint 引用的历史 Manifest | 300 s - 86400 s |
| `compactions_gc` | 最新 Compactions 状态文件 | 300 s - 86400 s |

---

## 5.4 从 SlateDB 源码学到的 6 条 Rust 系统工程启示

读完 SlateDB v0.18.1 的核心实现，除了云原生存储架构本身，它的 Rust 代码质量也非常值得借鉴：

1. **用类型系统做抽象边界（`slatedb-txn-obj`）**
   将“基于对象存储 CAS 的版本化状态机与 Epoch Fencing”完全抽离为泛型 crate `slatedb-txn-obj`，同时复用于 `Manifest` 和 `Compactions` 两种截然不同的元数据，既消除重复代码，又让核心并发协议可以独立做极限单测。
2. **读路径极致零拷贝与 COW 状态视图**
   `DbState` 将可变部分（`WritableKVTable`）与不可变部分（`Arc<COWDbState>`）拆开，`SortedRun` 内部用 `Arc<[SsTableView]>`，配合 `bytes::Bytes` 引用计数切片，让高并发点查和范围扫描几乎不持有锁、几乎不做深拷贝。
3. **统一异步任务框架（`MessageHandlerExecutor`）**
   写事件循环（`writer`）、WAL 刷盘（`wal_writer`）、Compactor、GC 全部实现统一的 `MessageHandler` trait，内置 `tickers()` 定时器和 `cleanup()` 优雅退出钩子。任何一个核心后台任务遇到致命错误（如 `Fenced`），通过共享的 `WatchableOnceCell` 立刻广播关闭整个 `Db`，绝不留下僵尸协程。
4. **面向确定性模拟测试（DST）的依赖注入**
   注意整个代码库严禁直接调用 `std::time::SystemTime::now()` 或全局随机源（甚至在 `slatedb-txn-obj/src/lib.rs:64` 用 `#![deny(clippy::disallowed_types, clippy::disallowed_methods)]` 在编译期封杀！）。所有时间走 `SystemClock`，所有随机走 `DbRand`，所有故障注入走 `fail_point!`，这才支撑起了 `slatedb-dst` 强大的确定性模拟测试，把对象存储乱序、丢包、超时、脑裂在单机毫秒级复现并彻底消灭。
5. **合作式异步调度（`tokio::task::coop::consume_budget`）**
   在纯内存循环（如 `MemTableIterator::seek`、`stream_imm_ssts` 编码大 MemTable）中，主动调用 `tokio::task::coop::consume_budget().await`，防止 CPU 密集型循环霸占 Tokio worker 线程拖慢网络 IO。
6. **把“估算与背压”当作一等公民**
   无论是 `DbInner::maybe_apply_backpressure` 防止 S3 抖动撑爆内存，还是 `BackpressureChecker` 防止 Compaction 产生过多同量级 Run，系统在设计第一天就把流控写进了核心状态机，而不是等线上 OOM 再打补丁。

至此，SlateDB 的核心原理与源码脉络已经全部打通。如果你在阅读中对某些专业缩写或 Rust 概念有疑问，可以随时查阅最后一篇术语表：[glossary.md](./glossary.md)。
