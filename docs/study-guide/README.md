> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/slatedb-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/slatedb-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](slatedb-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](slatedb-study-guide-zh-CN.epub)

# SlateDB 源码与架构深度解析（v0.18.1）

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
