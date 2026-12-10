# 第三章：读路径——分层查找、SST 块格式、Bloom Filter 与多级缓存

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
