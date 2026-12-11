> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](slatedb-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](slatedb-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# SlateDB 原理与架构设计：零门槛通关云原生对象存储 LSM-Tree

欢迎来到 **SlateDB 原理与架构设计** 系列博客！

如果你用过 RocksDB、LevelDB 或 SQLite 这类嵌入式存储引擎，习惯了把数据直接写进本地 SSD；又或者你运维过分布式数据库，被三副本云盘账单、跨可用区复制流量费、节点宕机后漫长的数据搬运以及 Compaction 引发的延迟毛刺折磨过——这套小书就是为你写的。

SlateDB 提出了一个极具颠覆性的思路：**彻底放弃对本地持久化磁盘的依赖，把经典的 LSM-Tree 键值存储引擎直接建在 S3 / GCS 这类云对象存储之上**。

## 这套书适合谁？

- **通用后端工程师与架构师**：不需要提前懂 LSM-Tree、不需要背过 RocksDB 源码、不需要了解 S3 条件写（`If-None-Match`）或 Fencing Token，也不需要会 Rust。每一章都会从零门槛的生活类比与计算机基础讲起。
- **想看懂云原生存储范式转移的人**：为什么过去十年“本地盘 + Raft 三副本”是主流，而今天越来越多的新一代系统（如 SlateDB、Turbopuffer、WarpStream）开始把对象存储当成主存？这套书帮你把背后的成本账、延迟账与架构权衡彻底算清。
- **准备深入 SlateDB 源码的读者**：在打开 Rust 仓库之前，先建立完整的“为什么这样设计”的心智地图，再去对照 [SlateDB 源码与架构深度解析](../study-guide/README.md)，阅读效率会高出一个数量级。

## 写作风格与每章结构

为了避免一上来就贴满源码让人云里雾里，本系列**不堆砌源码、不逐行翻译符号**，每一章都严格按照五个环节展开：

1. **前置背景知识**（零门槛）：用到任何底层术语之前，先用大白话和直观类比讲清楚它是什么。
2. **现有方案的痛点与竞品对比**：横向对比 RocksDB、DynamoDB、TiKV 与 SlateDB，看清旧架构在云上踩过哪些坑。
3. **核心设计原理与架构权衡**：用简洁的 ASCII 架构图、数据流图和对比表，讲透 SlateDB 的解法以及它主动放弃了什么。
4. **性能、成本收益与适用边界**：算清真实场景下的成本与延迟收益，同时诚实指出它的局限和适用边界。
5. **下一步看源码**：精准指向对应的源码导读章节，方便你随时无缝衔接。

## 推荐阅读顺序

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 0 章 | [00-why-slatedb.md](00-why-slatedb.md) | 为什么需要 SlateDB | RocksDB 在云原生时代的三大痛点，以及把对象存储当硬盘带来的范式革命 |
| 第 1 章 | [01-lsm-tree-on-object-storage.md](01-lsm-tree-on-object-storage.md) | 把 LSM-Tree 直接建在 S3 上 | LSM-Tree 的核心机制，以及如何驯服对象存储的 50ms 延迟、不可变对象与按次计费陷阱 |
| 第 2 章 | [02-manifest-cas-and-fencing.md](02-manifest-cas-and-fencing.md) | 无协调服务的单写者防脑裂 | 为什么分布式写者会发生脑裂，如何仅靠 S3 条件写与 Epoch 栅栏彻底干掉 ZooKeeper |
| 第 3 章 | [03-write-path-wal-and-group-commit.md](03-write-path-wal-and-group-commit.md) | 写入路径与组提交 | 内存表、S3 WAL 批刷与刷盘机制，以及延迟、持久性与 API 成本的三角权衡 |
| 第 4 章 | [04-read-path-bloom-and-tiered-cache.md](04-read-path-bloom-and-tiered-cache.md) | 读取加速的艺术 | 如何用 Bloom Filter、SST 块索引与内存加本地 NVMe 多级缓存，把 S3 读延迟压到微秒级 |
| 第 5 章 | [05-decoupled-compaction-clones-and-tradeoffs.md](05-decoupled-compaction-clones-and-tradeoffs.md) | 独立 Compactor、零拷贝克隆与选型边界 | 无状态外置压缩、毫秒级零拷贝数据库克隆，以及 SlateDB 与 RocksDB 各自的终极主场 |

## 与源码导读的配合方式

建议先通读本系列的 6 篇文章，建立完整的系统直觉；如果对某一章的底层实现产生了兴趣，直接点击该章末尾的链接，跳转到 [SlateDB 源码与架构深度解析](../study-guide/README.md) 查看真实 Rust 仓库中的数据结构与关键路径，也可以随时查阅 [核心术语表](../study-guide/glossary.md)。

准备好出发了吗？让我们从 [第 0 章：为什么需要 SlateDB](00-why-slatedb.md) 开始。
