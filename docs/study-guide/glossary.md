# 术语表（Glossary）

本文用通俗易懂的中文解释 SlateDB 源码与本系列指南中高频出现的存储引擎、对象存储、分布式协议与 Rust 异步编程术语。

---

## 一、LSM-Tree 与存储引擎核心术语

| 术语 | 中文解释与在 SlateDB 中的角色 |
| :--- | :--- |
| **LSM-Tree（Log-Structured Merge-Tree）** | 日志结构合并树。先把随机写转换为内存有序结构（MemTable）和顺序日志（WAL），写满后不可变地刷成有序文件（SSTable），再由后台异步合并（Compaction）。天然契合对象存储“不可变、高吞吐顺序写”的特性。 |
| **MemTable（`WritableKVTable` / `KVTable`）** | 驻留在内存中的可写键值表。SlateDB 底层使用无锁跳表 `crossbeam_skiplist::SkipMap<SequencedKey, RowEntry>`，按 `(user_key ASC, seq DESC)` 排序，承接实时写入与最新数据读取。 |
| **Immutable MemTable（`ImmutableMemtable`）** | 当活跃 MemTable 达到阈值（默认 64 MiB）或 WAL 积压过多时，会被“冻结”为只读内存表，放入 `imm_memtable` 队列等待后台 `MemtableFlusher` 刷写为 L0 SST。 |
| **WAL（Write-Ahead Log，预写日志）** | 在数据刷入 L0 SST 之前，先将写操作顺序持久化，用于进程崩溃后恢复内存数据。SlateDB 的 WAL 不是可追加文件，而是一个个按递增 `u64` 命名的不可变 WAL SST（`wal/00000000000000000001.sst`）。 |
| **Group Commit（组提交）** | 将一段时间内（默认 `flush_interval = 100ms`）到达的多个并发写入聚合进同一个 `WalBuffer`，打包成一次 S3 PUT 请求，从而大幅降低 API 成本并摊薄单次写延迟。 |
| **SSTable（Sorted String Table）** | 不可变的有序键值文件。由 Data Blocks、Filter Block、Index Block、Stats Block、SsTableInfo 和固定 10 字节 Footer 组成，每个块后附带 CRC32 校验和。 |
| **L0 SST** | 由 `ImmutableMemtable` 直接刷盘生成的 SST 文件，存放在 `compacted/<ULID>.sst`。不同 L0 SST 的 Key 范围可能重叠，读路径必须从新到旧逐个检查。 |
| **SortedRun（有序层）** | 由 Compactor 将多个 L0 SST 或旧 SortedRun 归并排序后生成的一组 SST 视图（`Arc<[SsTableView]>`）。同一个 SortedRun 内部各 SST 的 Key 范围互不重叠，点查时可直接二分定位单个 SST。 |
| **Tombstone（墓碑标记）** | LSM-Tree 中的逻辑删除标记。因为 SST 不可变，删除一个 Key 时不会原地抹除旧文件，而是写入一条 `ValueDeletable::Tombstone` 记录；读路径遇到墓碑即停止查找并返回不存在，直到 Compaction 到达最底层才真正回收空间。 |
| **MVCC（多版本并发控制）** | 通过单调递增的序列号 `seq` 为同一 Key 保留多个历史版本。读操作根据 `max_seq` 过滤掉更新的版本，从而在不加锁的情况下实现一致性的快照读（Snapshot）与事务隔离。 |
| **Bloom Filter（布隆过滤器）** | 一种极省空间概率数据结构。查询返回 `false` 时，能 100% 确定该 Key 不在对应 SST 中，直接省去一次昂贵的 S3 Range GET；返回 `true` 时可能存在极低概率误判，再继续读索引与数据块确认。SlateDB 还支持前缀布隆过滤器以加速 `scan_prefix`。 |
| **Restart Points（重启点）** | SST V2 数据块内用于前缀压缩的锚点。每隔若干条记录存一次完整 Key，中间记录只存与前一条 Key 的后缀差异；既节省空间，又能通过重启点数组在块内做二分查找。 |
| **Merge Operator（合并算子）** | 允许用户以“增量操作数”形式写入（例如计数器 `+1`、列表追加），无需先读再写（Read-Modify-Write）；多个操作数在读取、MemTable 刷盘或 Compaction 时再自动折叠计算最终值。 |

---

## 二、对象存储、CAS 栅栏与云原生架构术语

| 术语 | 中文解释与在 SlateDB 中的角色 |
| :--- | :--- |
| **Object Storage（对象存储）** | 如 AWS S3、GCP Cloud Storage、Azure Blob Storage。特点是高持久性（11 个 9）、按量付费、对象完全不可变、延迟高（几十毫秒），支持按字节范围读取（Range GET）。 |
| **`object_store` crate** | Apache Arrow 生态的 Rust 对象存储统一抽象库。SlateDB 基于它编写所有存储交互逻辑，从而无缝切换 S3、GCS、Azure、本地磁盘与内存存储。 |
| **Manifest（清单文件）** | 记录数据库在某一时刻完整元数据的不可变版本文件（`manifest/00000000000000000001.manifest`），用 FlatBuffers 编码，包含 `writer_epoch`、`compactor_epoch`、L0、SortedRun、Checkpoints 与 `external_dbs`。 |
| **CAS（Compare-And-Swap / 条件写）** | 乐观并发控制原语。SlateDB 利用对象存储的 `PutMode::Create`（底层即 S3 的 HTTP 头 `If-None-Match: *`），仅在目标版本号文件尚不存在时才允许创建，借此实现无锁原子状态推进。 |
| **Epoch Fencing（任期栅栏）** | 防止脑裂和僵尸写者的核心机制。新写者启动时必须先将 `writer_epoch` 加 1 并 CAS 提交新 Manifest，同时向下一个 WAL ID 写入 0 字节空文件；旧写者一旦尝试继续写 WAL 或提交 Manifest，立刻收到 `AlreadyExists` / `Fenced` 并终止。 |
| **Zombie Writer（僵尸写者）** | 因网络分区或长时间 GC 停顿而被新节点接管、但自己尚未察觉并试图继续写入的旧写者节点。 |
| **Checkpoint（检查点）** | 持久化在 Manifest 中的命名/定时引用，指向某个历史 `manifest_id`。只要 Checkpoint 未过期，GC 就会保护该历史 Manifest 及其依赖的 SST 和 WAL 不被删除。 |
| **Zero-Copy Clone（零拷贝克隆）** | 不拷贝任何历史 SST 数据文件，仅在源库打一个 Checkpoint 并在新库写入一份包含 `ExternalDb` 引用的 Manifest，毫秒级分叉出一个独立可写的数据库。 |
| **Size-Tiered Compaction** | 按大小分层合并策略。倾向于把大小相近的多个 L0 SST 或 SortedRun 一次性多路归并，相比 Leveled Compaction 写放大更低、S3 API 次数更少。 |
| **Compaction Low Watermark（压缩低水位线）** | 当前所有正在运行及最近完成压缩任务的最小启动时间（直接从任务 ULID 提取）。GC 绝不删除晚于该水位线的 SST，防止误删仍在途的压缩输出。 |
| **Hybrid Cache（混合缓存）** | 如 `FoyerHybridCache`，同时利用进程内存（微秒级）和节点本地临时 NVMe 盘（亚毫秒级）缓存 S3 上的热点 SST 块，兼顾极速读取与节点无状态特性。 |
| **SplitCache（分离缓存）** | 将元数据缓存（Index / Bloom Filter / Stats）与数据块缓存（Data Block）隔离配额，防止大范围扫描把热点索引和布隆过滤器冲刷出内存。 |
| **ULID（Universally Unique Lexicographically Sortable Identifier）** | 128 位字典序可排序全局唯一 ID，前 48 位是毫秒级时间戳，后 80 位是随机数。SlateDB 用它命名 Compacted SST 和 Compaction 任务，既防冲突、又按时间有序，还自带创建时间供 GC 判断。 |
| **DST（Deterministic Simulation Testing，确定性模拟测试）** | 通过注入可控虚拟时钟（`SystemClock`）、固定种子伪随机数（`DbRand`）和故障点（`fail_point!`），在单机上以确定性方式高速模拟网络丢包、脑裂、宕机等极端并发故障，是 `slatedb-dst` 的核心测试武器。 |

---

## 三、Rust 与异步工程术语

| 术语 | 中文解释与在 SlateDB 中的角色 |
| :--- | :--- |
| **`Arc<T>`（原子引用计数指针）** | 多线程/多协程间共享不可变所有权的智能指针。克隆 `Arc` 仅做一次原子加一，成本极低。SlateDB 用 `Arc<COWDbState>` 和 `Arc<[SsTableView]>` 实现无锁读视图。 |
| **COW（Copy-on-Write，写时复制）** | 修改共享状态时不原地改动，而是克隆一份小结构体修改后整体替换 `Arc` 指针，让已拿到旧视图的读协程完全无锁且不受干扰。 |
| **`bytes::Bytes`** | 支持零拷贝切片（`slice`）的引用计数只读字节缓冲区。解析 SST 块、Key/Value 切片时无需重复分配和拷贝内存。 |
| **`oneshot` 通道** | Tokio 提供的一次性单值异步通道。调用方把 `WriteBatchRequest` 发给单写者事件循环后，通过 `oneshot::Receiver` 异步等待返回的 `WriteHandle`。 |
| **`WatchableOnceCell`** | SlateDB 内部封装的一次性可监听广播原语。用于通知多个等待者某个不可逆事件已发生（例如数据库已关闭、`ImmutableMemtable` 已完成上传）。 |
| **Backpressure（背压）** | 当下游处理速度（如 S3 刷盘）慢于上游写入速度时，主动挂起上游写入请求（见 `maybe_apply_backpressure` 和 `BackpressureChecker`），防止内存无限膨胀导致 OOM。 |
| **Single-Flight（并发回源合并）** | 多个并发协程同时请求同一个未命中缓存的冷 Key/Block 时，只发起一次底层 S3 GET，其余协程复用同一次回源结果（见 `DbCache::CacheLoader`），防止缓存击穿。 |
| **FlatBuffers** | Google 开源的高性能零拷贝二进制序列化格式。无需完整反序列化即可直接按偏移量读取字段，SlateDB 用它编码 Manifest、SST 索引与元信息（见 `schemas/*.fbs`）。 |
