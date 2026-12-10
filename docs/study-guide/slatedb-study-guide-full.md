# SlateDB 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [slatedb-study-guide-zh-CN.epub](slatedb-study-guide-zh-CN.epub)。

## 目录

- [SlateDB 源码与架构深度解析（v0.18.1）](#part-0)
- [第一章：架构总览——构建在对象存储之上的 LSM-Tree](#part-1)
- [第二章：写路径——MemTable、单写者事件循环与 WAL 组提交](#part-2)
- [第三章：读路径——分层查找、SST 块格式、Bloom Filter 与多级缓存](#part-3)
- [第四章：Manifest、CAS 栅栏（Fencing）、克隆与无状态崩溃恢复](#part-4)
- [第五章：独立 Compactor、安全垃圾回收与 Rust 工程实践总结](#part-5)
- [术语表（Glossary）](#part-6)

---

<a id="part-0"></a>

## SlateDB 源码与架构深度解析（v0.18.1）

> 一套面向云原生对象存储的嵌入式 LSM-Tree 存储引擎深度指南：**原理博客 + 核心源码导读 + 术语表**。
> 本文档所有架构描述、文件路径、行号与代码片段均 100% 源自仓库 `/usr/local/google/home/warrenzhu/github/oss-study/repos/slatedb`（`slatedb v0.18.1`）。

---

## 为什么 SlateDB 是一次范式转移？

过去二十年里，嵌入式键值存储引擎（如 LevelDB、RocksDB、Pebble）都建立在一个隐含假设之上：**本地 NVMe / SSD 磁盘既快又持久**。在这个假设下，引擎把 WAL（预写日志）和 SSTable 直接写到本地文件系统，通过 `fsync` 保证落盘，再靠上层分布式系统（如 Raft、Multi-Paxos 或主从复制）把数据复制到多个节点的本地盘，换取跨可用区的高可用与持久性。

但在云原生时代，这套架构的隐性成本越来越高：

1. **存储与复制账单昂贵**：为了 3 副本高可用，不仅要买 3 份高速本地 NVMe 或云盘（EBS/PD），还要承担跨可用区（Cross-AZ）网络复制流量费。
2. **节点有状态，扩缩容与故障恢复慢**：一台机器挂了，新节点必须从其他副本全量搬运几十 GB 甚至数 TB 的 SST 文件，恢复时间以分钟乃至小时计。
3. **运维与存储分离困难**：Compaction（压缩合并）和业务读写抢占同一台机器的 CPU、内存与磁盘 IOPS，极易引发尾延迟毛刺。

**SlateDB 换了一条完全不同的路**：它是一个直接构建在 **对象存储（S3 / GCS / Azure Blob / 本地文件系统 / 内存）** 之上的嵌入式 LSM-Tree 存储引擎，**对本地磁盘的持久性要求为零**。

- **持久性交给对象存储**：S3 天然提供 11 个 9 的持久性、跨可用区多副本与近乎无限的弹性容量，不再需要自建 Raft 复制层。
- **计算节点彻底无状态**：本地内存和本地 NVMe 仅用作易失性缓存（如 Foyer 混合缓存）。哪怕实例瞬间宕机，新节点只需读取 S3 上最新的 Manifest 并回放少量未刷盘的 WAL SST，几秒内即可恢复服务。
- **单写者安全靠 CAS 而不是分布式锁服务**：借助 S3 原生条件写（`If-None-Match: *`，在 Rust `object_store` 中对应 `PutMode::Create`），SlateDB 用无锁的 Epoch 栅栏（Fencing）防止脑裂与僵尸写者，无需 ZooKeeper 或 etcd。
- **Compaction 与 GC 可完全外置**：压缩合并器（`Compactor`）与垃圾回收器（`GarbageCollector`）既可以嵌入在 `Db` 进程内运行，也可以独立部署到专用无状态计算节点上，彻底隔离后台计算对在线读写的影响。

### SlateDB 与传统嵌入式引擎对比

| 维度 | RocksDB / Pebble | SlateDB（v0.18.1） |
| :--- | :--- | :--- |
| 持久化介质 | 本地磁盘（NVMe / EBS） | 云对象存储（S3 / GCS / Azure Blob） |
| 本地磁盘要求 | 必须持久化，丢盘即丢数据 | 零持久性要求（仅可选作易失缓存） |
| 跨 AZ 高可用 | 依赖上层 Raft / 主从复制（3x 成本） | 由对象存储原生提供（免跨 AZ 复制费） |
| 单次写入延迟 | 微秒至亚毫秒级（本地 `fsync`） | 内存返回微秒级；等待 S3 持久化约 50-150 ms（组提交） |
| 文件可变性 | WAL 支持追加写（Append） | 所有对象不可变，WAL 也打包为不可变 SST |
| 故障恢复速度 | 依赖本地盘留存或跨节点拷贝 | 无状态秒级接管（读 Manifest + 回放 WAL） |
| Compaction 部署 | 紧耦合在存储节点进程内 | 可内嵌，也可拆分为独立无状态 `Compactor` 进程 |
| 零拷贝克隆 | 依赖硬链接或拷贝文件 | 仅写一份引用 `ExternalDb` 的 Manifest，毫秒级完成 |

---

## 阅读路线图

本系列共 7 篇文档，建议按顺序阅读，也可以按需跳转：

| 序号 | 文档 | 核心内容 |
| :--- | :--- | :--- |
| 0 | [README.md](./README.md) | 范式转移背景、系列导读与仓库代码地图 |
| 1 | [01-architecture-lsm-on-object-storage.md](./01-architecture-lsm-on-object-storage.md) | 对象存储特性约束、`Db`/`DbInner` 总览、WAL 与 L0/SortedRun 目录布局、Epoch Fencing 概览 |
| 2 | [02-write-path-memtable-and-wal-batching.md](./02-write-path-memtable-and-wal-batching.md) | 写路径全链路：单写者事件循环、`WritableKVTable`、`ImmutableMemtable`、WAL 组提交与延迟/持久性权衡 |
| 3 | [03-read-path-sst-format-bloom-and-caching.md](./03-read-path-sst-format-bloom-and-caching.md) | 读路径分层查找、SST 物理块布局（FlatBuffers 索引 + Bloom Filter + 压缩）、`DbCache`（Moka/Foyer 混合缓存） |
| 4 | [04-manifest-fencing-and-crash-recovery.md](./04-manifest-fencing-and-crash-recovery.md) | 版本化不可变 Manifest、`FenceableTransactionalObject` 与 0 字节 WAL 栅栏、零拷贝克隆、无状态崩溃恢复 |
| 5 | [05-compaction-garbage-collection-and-lessons.md](./05-compaction-garbage-collection-and-lessons.md) | 独立 `Compactor`（Size-Tiered 调度与防冲突）、`GarbageCollector` 安全清理策略、Rust 工程实践总结 |
| 6 | [glossary.md](./glossary.md) | LSM-Tree、对象存储、CAS Fencing、Compaction、Bloom Filter 与 Rust 异步编程术语表 |

---

## 仓库结构地图（Workspace Layout）

SlateDB 采用 Rust Cargo Workspace 组织（见根目录 `Cargo.toml:1-13`），核心功能清晰拆分为多个 crate：

```text
slatedb/                           # 仓库根目录（v0.18.1）
├── Cargo.toml                     # Workspace 配置与全局依赖版本
├── schemas/                       # FlatBuffers 模式定义
│   ├── sst.fbs                    # SSTable 元信息、索引与 SortedRun 结构
│   ├── manifest.fbs               # ManifestV1 / ManifestV2 / Checkpoint / ExternalDb
│   ├── compactor.fbs              # Compactor 持久化状态结构
│   └── common.fbs                 # ULID、UUID、BytesRange 等公共类型
├── slatedb-txn-obj/               # 通用对象存储事务与 Epoch Fencing 原语
│   └── src/
│       ├── lib.rs                 # TransactionalObject、FenceableTransactionalObject
│       └── object_store.rs        # ObjectStoreSequencedStorageProtocol（基于 PutMode::Create）
├── slatedb/                       # 核心存储引擎 crate
│   └── src/
│       ├── db.rs                  # Db 与 DbInner 门面、WriteHandle、背压控制
│       ├── db_state.rs            # DbState、COWDbState、SsTableHandle、SortedRun
│       ├── batch_write.rs         # 单写者事件循环（WriteBatchEventHandler）
│       ├── mem_table.rs           # KVTable（SkipMap）、WritableKVTable、ImmutableMemtable
│       ├── wal/slatedb/           # WAL 缓冲（WalBuffer）、组提交刷盘与 0 字节栅栏
│       ├── memtable_flusher/      # ImmutableMemtable 刷写 L0 SST 并提交 Manifest
│       ├── reader.rs              # 点查与范围扫描入口（Reader）
│       ├── format/sst.rs          # SST 编解码、Footer 与块校验
│       ├── sst_builder.rs         # EncodedSsTableBuilder（构建数据块/过滤块/索引块）
│       ├── filter.rs              # BloomFilter 与前缀过滤实现
│       ├── db_cache/              # DbCache 抽象、SplitCache、Moka、Foyer 内存/磁盘混合缓存
│       ├── manifest/              # ManifestStore、StoredManifest、FenceableManifest
│       ├── fence.rs               # WriterFencer（Manifest + WAL 双重栅栏）
│       ├── wal_replay.rs          # WalReplayIterator（崩溃恢复回放）
│       ├── clone.rs               # 零拷贝克隆（ExternalDb）
│       ├── compactor.rs           # 独立 Compactor 编排器
│       ├── size_tiered_compaction.rs # Size-Tiered 调度器、冲突与背压检查
│       ├── garbage_collector.rs   # GarbageCollector 主循环
│       └── garbage_collector/     # wal_gc、compacted_gc、manifest_gc 等子任务
├── slatedb-common/                # 抽象时钟（SystemClock）、随机数（DbRand）、指标
├── slatedb-dst/                   # 确定性模拟测试（Deterministic Simulation Testing）
├── slatedb-cli/                   # 运维命令行工具
├── slatedb-bencher/               # 压测工具
└── bindings/uniffi/               # 多语言绑定（Python / Go / Java 等）
```

准备好后，请进入第一章：[01-architecture-lsm-on-object-storage.md](./01-architecture-lsm-on-object-storage.md)，看看 SlateDB 是如何针对对象存储的物理特性重新设计 LSM-Tree 的。


---

<a id="part-1"></a>

## 第一章：架构总览——构建在对象存储之上的 LSM-Tree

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


---

<a id="part-2"></a>

## 第二章：写路径——MemTable、单写者事件循环与 WAL 组提交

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


---

<a id="part-3"></a>

## 第三章：读路径——分层查找、SST 块格式、Bloom Filter 与多级缓存

## 3.1 读路径核心挑战：如何把 S3 的 50 ms GET 压到亚毫秒？

写路径可以靠组提交把 S3 延迟摊薄，但在线点查（`db.get(key)`）往往无法等待批处理——用户发来一个请求，就希望几毫秒甚至亚毫秒拿到结果。如果每次 `get` 都要去 S3 逐个 SST 文件发网络请求，P99 延迟会瞬间飙升到几百毫秒。

SlateDB 的读路径用了四道防线来消灭不必要的对象存储 IO：

1. **严格由新到旧的分层短路**：从内存到远端按新旧顺序查找，一旦命中最新版本（或删除墓碑 Tombstone），立即停止，绝不继续向下层发起 S3 请求。
2. **精确的 Key 范围剪枝**：每个 SST 的 `SsTableInfo` 都记录了 `first_entry` 和 `last_entry`，SortedRun 内部各 SST 互不重叠，通过二分查找直接定位到唯一候选 SST。
3. **Bloom Filter（含前缀过滤）**：在读取真正的数据块（Data Block）之前，先查询该 SST 的布隆过滤器，99% 以上不存在的 Key 直接被拦截，省去一次数据块 S3 Range GET。
4. **可插拔多级缓存（`DbCache`）**：利用 `SplitCache` 将 **元数据（Index / Filter / Stats）** 和 **数据块（Data Block）** 分开缓存，默认集成 **Foyer**（支持内存 + 本地 NVMe 混合缓存），同时提供 **Moka** 纯内存缓存，把热数据彻底留在本地。

---

## 3.2 分层查找顺序与 MVCC 可见性控制

当用户调用 `db.get(key)` 时，会经过 `DbInner::get_key_value_with_options`（`slatedb/src/db.rs:214-224`）获取一份无锁的 `DbStateView`，然后交由 `Reader::get_key_value_with_options_inner`（`slatedb/src/reader.rs:251-312`）执行。

完整的数据源优先级从新到旧如下：

```text
  1. WriteBatch（仅在事务 DbTransaction 内读取自己尚未提交的写入）
       │ 未命中
       ▼
  2. Active MemTable（当前活跃 WritableKVTable 的 Arc<KVTable>）
       │ 未命中
       ▼
  3. Immutable MemTables（imm_memtable 队列，从最新到最旧）
       │ 未命中
       ▼
  4. L0 SSTs（Manifest 中记录的 L0 列表，Key 范围可能重叠，需从最新到最旧逐个检查）
       │ 未命中
       ▼
  5. SortedRuns（Manifest 中记录的已压缩层，ID 从大到小；每个 Run 内用二分查找定位单个 SST）
```

在真正查数据之前，`Reader::prepare_max_seq`（`slatedb/src/reader.rs:110-138`）会先计算本次读取允许看到的 **最大序列号（`max_seq`）**，统一支持事务隔离、内存快照（Snapshot）和持久化级别过滤：

```rust
// slatedb/src/reader.rs:110-138
fn prepare_max_seq(
    &self,
    max_seq_by_user: Option<u64>,
    durability_filter: DurabilityLevel,
    dirty: bool,
) -> Option<u64> {
    let mut max_seq: Option<u64> = None;

    // 若用户要求只读已持久化到 S3 的数据（DurabilityLevel::Remote），
    // 上限被截断为 last_remote_persisted_seq
    if matches!(durability_filter, DurabilityLevel::Remote) {
        max_seq = Some(self.oracle.last_remote_persisted_seq());
    }

    // 默认不允许脏读，上限不超过 last_committed_seq
    if !dirty {
        max_seq = max_seq
            .map(|seq| seq.min(self.oracle.last_committed_seq()))
            .or(Some(self.oracle.last_committed_seq()));
    }

    // 若来自快照（DbSnapshot）或事务，再取与用户指定 max_seq 的最小值
    if let Some(max_seq_by_user) = max_seq_by_user {
        max_seq = max_seq
            .map(|seq| seq.min(max_seq_by_user))
            .or(Some(max_seq_by_user));
    }

    max_seq
}
```

而在点查路径 `get_key_value_with_options_inner` 中，SlateDB 非常巧妙地将点查复用了范围迭代器（区间 `key..=key`），并结合 `DbIterator` 按优先级合并；对于单 Key 查找，代码特意将并发源数控制在按需推进，避免在热 Key 已命中内存时白白向更老的 L0/SortedRun 发起预取请求（见 `slatedb/src/reader.rs:362-368` 注释）。

在 `SortedRun` 内部，定位包含目标 `key` 的 SST 只需一次二分查找 `partition_point`：

```rust
// slatedb/src/db_state.rs:677-687
pub(crate) fn find_last_sst_with_range_covering_key(&self, key: &[u8]) -> Option<usize> {
    // 找到第一个 start_key > key 的位置，其前一个 SST 即为候选目标
    let first_sst = self
        .sst_views
        .partition_point(|sst| sst.compacted_effective_start_key() <= key);
    if first_sst > 0 {
        return Some(first_sst - 1);
    }
    // 所有 SST 的起始 key 都大于目标 key，直接短路返回 None
    None
}
```

---

## 3.3 SSTable 物理格式：自描述、可范围读、带校验

SlateDB 的 SSTable 专为对象存储的 **字节范围读（Range GET）** 优化设计，所有元信息都集中在文件尾部，布局定义在 `slatedb/src/sst_builder.rs:11-27` 和 `schemas/sst.fbs`：

```text
+---------------------------------------------------------------+
|  Data Block 0  | CRC32 (4B) |  Data Block 1  | CRC32 (4B) ... |  <- 可选压缩 + BlockTransformer
+---------------------------------------------------------------+
|  Filter Block (复合 Bloom Filter)               | CRC32 (4B)  |  <- 加速点查与前缀扫描
+---------------------------------------------------------------+
|  Index Block (FlatBuffers: SsTableIndex)        | CRC32 (4B)  |  <- 记录每个 Data Block 的 offset 和 first_key
+---------------------------------------------------------------+
|  Stats Block (FlatBuffers: SstStats)            | CRC32 (4B)  |  <- 记录 puts/deletes/merges 统计
+---------------------------------------------------------------+
|  SST Info (FlatBuffers: SsTableInfo)            | CRC32 (4B)  |  <- 记录各块偏移/长度、首尾 key、压缩算法
+---------------------------------------------------------------+
|  Metadata Offset (8B, u64)   |   Format Version (2B, u16)     |  <- 固定 10 字节 Footer
+---------------------------------------------------------------+
```

这个格式有几个非常值得学习的工程细节：

1. **Manifest 内联 `SsTableInfo`**：在打开正常 Compacted SST 时，其实根本不需要多发一次 S3 GET 去读尾部 10 字节 Footer 和 `SsTableInfo`——因为 Manifest 里已经直接存了每个 SST 的 `SsTableInfo`（包含 `filter_offset/len`、`index_offset/len`、`compression_codec` 等）！读路径可以直接用一次 Range GET 拉取 Filter 或 Index，省掉至少一次网络往返。
2. **V2 块格式前缀压缩**：默认采用 `SST_FORMAT_VERSION_V2`（`slatedb/src/format/sst.rs:30-32`），Data Block 内部使用 Restart Points（重启点）做 Key 前缀压缩，既减小 S3 存储与带宽开销，又支持块内二分查找。
3. **逐块压缩与加密扩展**：支持 `Snappy`、`LZ4`、`Zstd`、`Zlib` 按块压缩，并抽象出异步 `BlockTransformer` trait（`slatedb/src/format/sst.rs:186-200`），允许在压缩之后、校验和之前插入自定义加密（如 KMS 信封加密）。
4. **FlatBuffers 零拷贝索引**：`SsTableIndex`、`SsTableInfo`、`SstStats` 均用 FlatBuffers 序列化（见 `schemas/sst.fbs:29-108`），缓存反序列化开销极低。

来看 Footer 解析代码（`slatedb/src/format/sst.rs:744-768`）：

```rust
// slatedb/src/format/sst.rs:27-32
const NUM_FOOTER_BYTES: usize = 10; // 8 字节 metadata offset + 2 字节 format version
pub(crate) const SST_FORMAT_VERSION: u16 = 1;
pub(crate) const SST_FORMAT_VERSION_V2: u16 = 2;

// slatedb/src/format/sst.rs:744-768
async fn read_length_and_metadata_offset_and_version(
    &self,
    obj: &impl ReadOnlyBlob,
) -> Result<LengthOffsetAndVersion, SlateDBError> {
    let obj_len = obj.len().await?;
    // 0 字节文件是 WAL 栅栏标记，直接返回 EmptySSTable
    if obj_len == 0 {
        return Err(SlateDBError::EmptySSTable);
    }
    if obj_len <= NUM_FOOTER_BYTES_LONG {
        return Err(SlateDBError::TruncatedSSTable {
            path: None,
            len: obj_len,
        });
    }
    let header = obj
        .read_range((obj_len - NUM_FOOTER_BYTES_LONG)..obj_len)
        .await?;
    assert_eq!(header.len(), NUM_FOOTER_BYTES);

    let version = header.slice(8..NUM_FOOTER_BYTES).get_u16();
    let sst_metadata_offset = header.slice(0..8).get_u64();
    Ok((obj_len, sst_metadata_offset, version))
}
```

---

## 3.4 Bloom Filter：拦截不存在的 Key 与前缀扫描加速

当某个 SST 的 Key 数量达到 `min_filter_keys`（默认 `1000`）时，`EncodedSsTableBuilder` 会为其构建布隆过滤器（`slatedb/src/filter.rs`）。

SlateDB 的 `BloomFilter` 使用 **SipHasher13** 计算 64 位哈希，并通过双哈希推导 `num_probes` 个探测位。它还同时支持 **全 Key 过滤（Whole-Key Filtering）** 和 **前缀过滤（Prefix Filtering）**：如果配置了 `PrefixExtractor`，在构建 SST 时会自动对相邻相同前缀去重，把前缀哈希也写入过滤器，从而让前缀扫描（`scan_prefix`）也能直接跳过不相关的 SST！

```rust
// slatedb/src/filter.rs:40-63
pub(crate) fn add_key(&mut self, key: &Bytes) {
    // SST 构建时 key 按序到达，因此只需比对 last_prefix 即可 O(1) 去重前缀哈希
    if let Some(ref extractor) = self.prefix_extractor {
        let target = PrefixTarget::Point(key.clone());
        if let Some(len) = extractor.prefix_len(&target) {
            let prefix = &key[..len];
            let is_same_prefix = self.last_prefix.as_deref() == Some(prefix);
            if !is_same_prefix {
                self.key_hashes.push(filter_hash(prefix));
                self.last_prefix = Some(prefix.to_vec());
            }
        }
    }
    // 开启全 Key 过滤时写入完整 key 的哈希
    if self.whole_key_filtering {
        self.key_hashes.push(filter_hash(key));
    }
}

// slatedb/src/filter.rs:124-132
fn might_contain(&self, hash: u64) -> bool {
    if self.buffer.is_empty() {
        return false;
    }
    probes_for_key(hash, self.num_probes, self.filter_bits())
        .all(|p| check_bit(p as usize, &self.buffer))
}
```

如果 `might_match` 返回 `false`，说明目标 Key **100% 不在此 SST 中**，读路径直接跳过该 SST 的 Index 和 Data Block 读取。

---

## 3.5 多级缓存体系：`DbCache`、`SplitCache`、Moka 与 Foyer 混合缓存

对象存储的冷读延迟在几十毫秒级别，但热读必须做到微秒级。SlateDB 在 `slatedb/src/db_cache/` 中设计了高度可插拔的 `DbCache` trait，并给出了三层关键工程实践：

### 1. 元数据与数据块分离（`SplitCache`）
如果把大体积的 Data Block 和极小的 Index / Filter 混在同一个 LRU 缓存里，一次大范围全表扫描就会把所有热点 SST 的索引和布隆过滤器全部冲刷出缓存，导致随后的点查性能雪崩。
`SplitCache`（`slatedb/src/db_cache/mod.rs:525-580`）把缓存拆成两块独立配额：
- `meta_cache`：专存 Index、Filter、Stats（默认容量 `DEFAULT_META_CACHE_CAPACITY = 128 MiB`）
- `block_cache`：专存 Data Block（默认容量 `DEFAULT_BLOCK_CACHE_CAPACITY = 512 MiB`）

```rust
// slatedb/src/db_cache/mod.rs:525-530
pub struct SplitCache {
    // 专用于缓存 SST Data Block
    block_cache: Option<Arc<dyn DbCache>>,
    // 专用于缓存 SST Index、Bloom Filter 和 Stats
    meta_cache: Option<Arc<dyn DbCache>>,
}
```

### 2. 并发请求合并（Single-Flight / `CacheLoader`）
在 `slatedb/src/db_cache/mod.rs:53-54` 中，`DbCache` 定义了 `CacheLoader` 回调，支持在缓存未命中时由缓存层做 **并发回源合并**：当 100 个并发请求同时读同一个冷 Data Block 时，只会向 S3 发送 **1 次** Range GET，其余 99 个请求等待并共享同一份结果，彻底杜绝“缓存击穿（Thundering Herd）”把 S3 API 费用和延迟打爆。

### 3. 三种内置缓存后端对比

| 缓存实现 | 源码路径 | 存储介质 | 典型适用场景 |
| :--- | :--- | :--- | :--- |
| `FoyerCache`（默认开启） | `slatedb/src/db_cache/foyer.rs` | 纯内存 | 默认内存缓存，高并发性能优秀 |
| `FoyerHybridCache` | `slatedb/src/db_cache/foyer_hybrid.rs` | **内存 + 本地 NVMe 磁盘** | 生产首选！利用云主机廉价的本地临时 NVMe 缓存数百 GB 热 SST 块，节点挂了直接丢弃重建 |
| `MokaCache` | `slatedb/src/db_cache/moka.rs` | 纯内存（支持 TTL / TTI） | 需要基于时间淘汰或轻量级内存缓存的场景 |

通过 `FoyerHybridCache`（`slatedb/src/db_cache/foyer_hybrid.rs:69-118`），SlateDB 完美实现了 **“S3 管持久性，本地临时 NVMe + 内存管性能”** 的云原生分层存储理念：
- **L1（内存 MemTable + Foyer Memory）**：微秒级命中
- **L2（Foyer Disk Cache，本地临时 NVMe）**：亚毫秒级命中，且免 S3 GET 费用
- **L3（S3 对象存储）**：兜底冷读，几十毫秒级，无限容量

接下来进入第四章，看看 SlateDB 在没有任何分布式锁服务（无 ZooKeeper/etcd）的前提下，如何靠 S3 条件写实现强一致 Manifest、防脑裂 Fencing、零拷贝克隆与秒级崩溃恢复：[04-manifest-fencing-and-crash-recovery.md](./04-manifest-fencing-and-crash-recovery.md)。


---

<a id="part-4"></a>

## 第四章：Manifest、CAS 栅栏（Fencing）、克隆与无状态崩溃恢复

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


---

<a id="part-5"></a>

## 第五章：独立 Compactor、安全垃圾回收与 Rust 工程实践总结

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


---

<a id="part-6"></a>

## 术语表（Glossary）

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

