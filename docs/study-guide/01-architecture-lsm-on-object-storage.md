# 第一章：架构总览——构建在对象存储之上的 LSM-Tree

## 1.1 对象存储的物理约束：为什么不能直接照搬 RocksDB？

要理解 SlateDB 的每一处架构决策，首先要看清 **云对象存储（如 AWS S3）** 与 **本地 NVMe SSD** 在物理特性上的巨大鸿沟：

| 特性维度 | 本地 NVMe SSD | 云对象存储（S3 等） | 对存储引擎的设计倒逼 |
| :--- | :--- | :--- | :--- |
| 单次写延迟 | 0.05-0.2 ms | 30-100 ms | 绝不能每次 `put` 都做一次 PUT，必须做内存组提交（Group Commit） |
| 单次读延迟 | 0.05-0.1 ms | 20-80 ms | 必须靠 Bloom Filter 过滤与多级本地缓存（内存 + 本地盘）掩盖延迟 |
| 文件修改语义 | 支持随机写与追加写（Append） | 对象完全不可变（只能整对象覆盖或新建） | WAL 不能原地追加，必须定期打包成一个个不可变的 WAL SST |
| 计费模型 | 按容量/带宽包月，IOPS 几乎免费 | 按容量 + **每次 API 请求数（PUT/GET/LIST）** 计费 | 减少小对象数量、批量合并请求、避免频繁 `LIST` |
| 并发控制原语 | 本地文件锁（`flock`） | 条件写（`If-None-Match: *`） | 用 CAS 条件创建新版本号实现无锁并发控制与 Epoch 栅栏 |

正是这五条物理约束，决定了 SlateDB 的核心架构：

1. **全不可变对象设计**：不仅 L0 和下层 SortedRun 是不可变 SST 文件，连 **WAL 也是不可变 SST 文件**，每次刷盘生成一个新的递增编号对象。
2. **批量与异步解耦**：写入先进入内存，通过 `flush_interval`（默认 100 ms）将并发请求打包成一次 S3 PUT，摊薄延迟和 API 费用。
3. **基于 `object_store` 统一抽象**：SlateDB 依赖 Apache Arrow 生态的 `object_store` crate（`0.14.2`），屏蔽 S3、GCS、Azure Blob、本地文件系统与内存存储的差异。
4. **计算与状态分离**：数据库的权威真相（Source of Truth）全部在对象存储的 `manifest/`、`wal/`、`compacted/` 目录中，内存与本地盘只存易失状态和缓存。
5. **双层 CAS 栅栏（Fencing）**：利用对象存储的 `PutMode::Create`（底层对应 S3 `If-None-Match: *`），通过递增 `writer_epoch` 和 `compactor_epoch` 保证任意时刻只有一个合法写者和一个合法压缩器能提交状态。

---

## 1.2 对象存储目录布局：一切状态皆文件

打开一个 SlateDB 数据库根目录 `<root_path>`，它在对象存储中的文件布局非常克制且规整：

```text
<root_path>/
├── manifest/
│   ├── 00000000000000000001.manifest   # 20 位补零递增版本号（FlatBuffers 编码）
│   ├── 00000000000000000002.manifest
│   └── ...
├── wal/
│   ├── 00000000000000000001.sst        # 20 位补零递增 u64 ID 的 WAL SST（按 seq 顺序）
│   ├── 00000000000000000002.sst
│   └── ...
├── compacted/
│   ├── 01J79C21YKR31J2BS1EFXJZ7MR.sst  # ULID 命名的 L0 / SortedRun SST（按 key 排序）
│   └── ...
├── compactions/                        # Compactor 持久化的压缩任务状态（版本化文件）
└── gc/                                 # GC 边界标记文件（如 manifest.boundary）
```

这里有一个非常精妙的命名细节：
- **WAL SST 使用单调递增的 20 位十进制 `u64`**（如 `00000000000000000003.sst`），既方便按字典序扫描重放，又允许新写者准确预测下一个 WAL ID 并写入 0 字节栅栏文件来阻断旧写者。
- **Compacted SST（包含 L0 和 SortedRun）使用 ULID**（如 `01J79C21YKR31J2BS1EFXJZ7MR.sst`），ULID 自带毫秒级时间戳前缀且全局唯一，不仅天然避免并发冲突，还让 GC 可以直接从 ID 中读出文件创建时间。

看看路径解析器 `PathResolver` 的源码实现（`slatedb/src/paths.rs:9-150`）：

```rust
// slatedb/src/paths.rs:9-12
const WAL_PATH: &str = "wal";
const COMPACTED_PATH: &str = "compacted";
const SST_EXTENSION: &[u8] = b".sst";
const SST_FILE_NAME_LEN: usize = ULID_LEN + SST_EXTENSION.len();

// slatedb/src/paths.rs:30-38
#[derive(Clone, Debug)]
pub struct PathResolver {
    root_path: Path,
    /// `<root_path>/compacted`，预计算路径以减少读路径内存分配
    pub(crate) compacted_dir: Path,
    /// 外部数据库（零拷贝克隆来源）的 SST 所属目录映射表
    external_compacted_dirs: HashMap<SsTableId, Path>,
}

// slatedb/src/paths.rs:141-149
/// 返回指定 WAL ID 对应的对象存储路径，格式为 `<root>/wal/<20位补零>.sst`
pub(crate) fn wal_sst_path(&self, wal_file_id: &WalFileId) -> Path {
    Path::from(format!(
        "{}/{}/{:020}.sst",
        self.root_path,
        WAL_PATH,
        wal_file_id.value()
    ))
}
```

注意 `PathResolver::sst_path`（`slatedb/src/paths.rs:113-139`）还专门做了栈上缓冲区拼接优化：因为读路径上每次定位 SST 都会调用它，直接在 256 字节的栈数组上拼接 `<compacted_dir>/<ULID>.sst`，避免多次堆分配。

---

## 1.3 核心句柄与内存架构：`Db`、`DbInner` 与 `DbState`

在代码层面，用户拿到的 `Db` 是一个轻量级、可自由 `Clone` 的句柄，它内部包裹着共享状态 `Arc<DbInner>` 和后台任务调度器 `Arc<MessageHandlerExecutor>`。所有后台异步组件（单写者事件循环、WAL 刷盘器、MemTable 刷盘器、可选的内嵌 Compactor 和 GarbageCollector）都由 `MessageHandlerExecutor` 统一管理生命周期与优雅关闭。

```text
                       用户代码（并发调用 put / delete / write / get / scan）
                                              │
                                              ▼
                                        Db (Clone)
                                              │
                         ┌────────────────────┴────────────────────┐
                         ▼                                         ▼
                  Arc<DbInner>                      Arc<MessageHandlerExecutor>
        ┌────────────────┴────────────────┐               (管理所有后台异步任务)
        │ state: Arc<RwLock<DbState>>     │               ├── writer (单写者事件循环)
        │   ├── memtable: WritableKVTable │               ├── wal_writer (WAL 组提交刷盘)
        │   └── state: Arc<COWDbState>    │               ├── memtable_flusher (L0 刷盘)
        │         ├── imm_memtable        │               ├── compactor (可选内嵌)
        │         └── manifest            │               └── garbage_collector (可选内嵌)
        │ table_store: Arc<TableStore>    │
        │ reader: Reader                  │
        │ oracle: Arc<DbOracle>           │
        └─────────────────────────────────┘
```

来看 `Db` 和 `DbInner` 的真实定义：

```rust
// slatedb/src/db.rs:569-573
#[derive(Clone)]
pub struct Db {
    pub(crate) inner: Arc<DbInner>,
    task_executor: Arc<MessageHandlerExecutor>,
}

// slatedb/src/db.rs:85-120 (节选核心字段)
pub(crate) struct DbInner {
    pub(crate) state: Arc<RwLock<DbState>>,            // 活跃 MemTable + COW 不可变状态
    pub(crate) settings: Settings,                     // 全局配置（刷盘间隔、L0 阈值等）
    pub(crate) table_store: Arc<TableStore>,           // 封装 object_store 与 DbCache
    pub(crate) memtable_flusher: Arc<MemtableFlusher>, // 将 ImmutableMemtable 刷成 L0 SST
    pub(crate) write_notifier: SafeSender<BatchWriterMessage>, // 发往单写者循环的通道
    pub(crate) mono_clock: Arc<MonotonicClock>,        // 单调时钟（用于 TTL 与时间戳）
    pub(crate) oracle: Arc<DbOracle>,                  // 维护 last_seq / committed / persisted seq
    pub(crate) reader: Reader,                         // 统一读路径引擎
    pub(crate) wal_observer: DbWalObserver,            // 观察 WAL 刷盘水位与状态
    pub(crate) wal_enabled: bool,                      // 是否开启 WAL
    pub(crate) txn_manager: Arc<TransactionManager>,   // 事务冲突检测管理
    pub(crate) snapshot_manager: Arc<SnapshotManager>, // 内存快照管理
    pub(crate) status_manager: Arc<DbStatusManager>,   // 持久化水位通知与关闭状态
}
```

而在 `slatedb/src/db_state.rs` 中，`DbState` 采用了一种非常漂亮的 **写时复制（COW）视图设计**：

```rust
// slatedb/src/db_state.rs:822-845
pub(crate) struct DbState {
    memtable: WritableKVTable,     // 当前可写的活跃 MemTable
    state: Arc<COWDbState>,        // 不可变队列与 Manifest，变更时整体替换 Arc
}

#[derive(Clone)]
pub(crate) struct COWDbState {
    pub(crate) imm_memtable: VecDeque<Arc<ImmutableMemtable>>, // 待刷盘的只读 MemTable 队列
    pub(crate) manifest: DirtyObject<Manifest>,                // 当前最新 Manifest 快照
}

// 供读路径使用的轻量级一致性视图，仅需复制两个 Arc 指针
#[derive(Clone)]
pub(crate) struct DbStateView {
    pub(crate) memtable: Arc<KVTable>,
    pub(crate) state: Arc<COWDbState>,
}
```

当 `get` 或 `scan` 到来时（见 `slatedb/src/db.rs:220`），只需短暂持有 `self.state.read()` 读锁，克隆出 `DbStateView`（本质是两次 `Arc::clone`，纳秒级完成），立刻释放锁，然后整个耗时的网络读取过程完全无锁！

---

## 1.4 WAL SST vs. L0 SST vs. SortedRun

SlateDB 的 LSM-Tree 层次结构比传统 RocksDB 更简洁，没有复杂的 L1..L6 固定层级概念，而是抽象为三类物理 SST：

1. **WAL SST（`wal/*.sst`）**
   - 存放刚写入、尚未刷入 L0 的变更记录。
   - **不按 Key 排序，而是按写入顺序（Sequence Number 递增）排列**，省去排序开销，专供崩溃恢复时顺序回放。
2. **L0 SST（`compacted/<ULID>.sst`）**
   - 由 `ImmutableMemtable` 刷盘生成，内部按 `(user_key ASC, seq DESC)` 严格有序。
   - 不同 L0 SST 之间的 Key 范围**可能重叠**，因此在 Manifest 中按从新到旧排列，读路径必须依次检查。
3. **SortedRun（`compacted/<ULID>.sst` 的有序集合）**
   - 由 `Compactor` 将多个 L0 SST 或旧 SortedRun 归并排序后生成。
   - 一个 `SortedRun` 包含一组 **Key 范围互不重叠** 的 `SsTableView`，并且通过 `Arc<[SsTableView]>` 共享（见 `slatedb/src/db_state.rs:621-630`），点查时只需二分查找 `partition_point` 即可定位唯一可能包含目标 Key 的 SST！

```rust
// slatedb/src/db_state.rs:620-630
#[derive(Clone, PartialEq, Serialize, Debug)]
pub struct SortedRun {
    /// SortedRun 的唯一递增 ID（ID 越大越新）
    pub id: u32,
    /// 内部按 key 严格有序且互不重叠的 SST 视图切片，用 Arc 包装避免读路径深拷贝
    sst_views: Arc<[SsTableView]>,
}
```

---

## 1.5 单写者安全：基于 S3 条件写的 Epoch Fencing 概览

由于对象存储没有服务器端的会话锁，如果旧写者发生网络分区或长时间 GC 停顿（变成“僵尸写者”），而新写者已经接管数据库，如何保证旧写者不会把新写者的数据覆盖掉？

SlateDB 通过 **双层 CAS 栅栏** 彻底解决脑裂问题（详细协议见第四章）：

1. **Manifest 层栅栏**：Manifest 文件以 `00000000000000000001.manifest`、`00000000000000000002.manifest` 的形式严格递增命名。所有更新都通过 `object_store::PutMode::Create`（S3 `If-None-Match: *`）原子创建下一个版本号。新写者启动时先通过 `FenceableManifest::init_writer` 将 `writer_epoch` 加 1 并提交新 Manifest；旧写者再尝试提交 Manifest 时，要么 CAS 冲突后刷新发现自己的 `local_epoch < writer_epoch` 被立即拦截，返回 `SlateDBError::Fenced`。
2. **WAL 层栅栏**：旧写者在下一次提交 Manifest 之前，可能还会继续往 `wal/` 目录刷出新的 WAL SST。因此新写者还会向旧写者尚未写入的下一个 WAL ID 写入一个 **0 字节的空对象（WAL Fence）**，同样使用 `PutMode::Create`。旧写者一旦尝试写同一个 WAL ID，对象存储直接返回 `AlreadyExists`，引擎立刻将其翻译为 `SlateDBError::Fenced` 并终止写入。

---

## 1.6 默认关键参数速览

在深入读写路径之前，先记住 `Settings::default()`（`slatedb/src/config.rs:1113-1138`）中的几个核心默认阈值，它们直接决定了 SlateDB 的吞吐、延迟与内存占用：

| 配置项 | 默认值 | 含义与作用 |
| :--- | :--- | :--- |
| `flush_interval` | `100 ms` | WAL 组提交定时刷盘间隔 |
| `l0_sst_size_bytes` | `64 MiB` | 单个 MemTable / WAL 触发冻结与刷盘的目标大小 |
| `max_unflushed_bytes` | `1 GiB` | 内存中未刷盘数据（活跃 MemTable + Imm + WAL）上限，超出则触发写背压 |
| `l0_max_ssts` | `8` | L0 层允许的最大 SST 数量参考阈值 |
| `l0_flush_parallelism` | `4` | MemTable 刷写到对象存储的并发上传槽位数 |
| `max_wal_flushes_before_l0_flush` | `4096` | 两次 L0 刷盘之间最多允许积累的 WAL 文件数，防止恢复时回放过慢 |
| `min_filter_keys` | `1000` | SST 至少包含多少个 Key 才生成 Bloom Filter |
| `manifest_poll_interval` | `1 s` | 写者/读者轮询远端 Manifest 变更的周期 |

下一章，我们将沿着一次 `db.put(k, v)` 的轨迹，逐行拆解 SlateDB 的写路径、内存表与 WAL 组提交机制：[02-write-path-memtable-and-wal-batching.md](./02-write-path-memtable-and-wal-batching.md)。
