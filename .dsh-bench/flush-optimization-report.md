# Flush 编码 / GC / 内存优化完整报告（最终版）

测试环境：macOS (Apple Silicon)，JDK 24，IoTDB 2.0.11-SNAPSHOT（工作区基线 `6a835428868`），
tsfile `2.5.1-261023-SNAPSHOT`（`snapshot/2.5.1-261023`）。
所有分配字节数为 `ThreadMXBean` 统计（编码阶段为当前线程，端到端 Flush 为全部线程）；分配是确定性指标，
CPU/墙钟在共享开发机上有 ±10%~20% 抖动，均取中位数。

## 1. 合并后的结构

```
MemTableFlushTask.syncFlushMemTable()
 ├─ 协调线程：sortTvListForFlush
 ├─ encoding 线程：IWritableMemChunk.encode(..., ChunkWriterPool)
 │   ├─ 全 null 行 bitmap 为空 → null，走 dense fast path
 │   ├─ filtered path：每页时间戳只解析一次 + 复用 flush 的 long[]
 │   ├─ 从池取 chunk writer（容量 2，双缓冲）
 │   ├─ sealCurrentPage → tsfile 内：
 │   │   ├─ 未压缩页 ByteBuffer / 压缩输出 byte[] / RLE 打包缓冲 复用
 │   │   ├─ 字典编码：无 per-value lambda、无装箱、无 per-group 数组
 │   │   ├─ page writer 三个 PublicBAOS 预分配
 │   │   └─ chunk 缓冲在首页后按预期页数一次扩容
 │   └─ 入 ioTaskQueue（PooledChunkWriterTask）
 └─ IO 线程：writeToFileWriter → pool.release(writer)
```

约束：**chunk 大小、page 大小、输出字节都不变**（第 5 节哈希验证）。

## 2. 改动清单

### 2.1 tsfile 分支 `perf/reuse-page-body-buffers`（6 个 commit）

| 文件 | 改动 |
|---|---|
| `write/page/PageBodyBuffer.java`（新增） | 每 writer 复用未压缩 `ByteBuffer` 与压缩输出 `byte[]` |
| `write/page/PageBodyEncoder.java` | 接收复用缓冲的重载，旧签名兼容 |
| `write/page/PageWriter.java` | 写路径复用缓冲；`timeOut`/`valueOut` 预分配 |
| `write/page/TimePageWriter.java` | 复用缓冲；`timeOut` 预分配 |
| `write/page/ValuePageWriter.java` | 复用缓冲；`valueOut`/`bitmapOut` 预分配 |
| `encoding/encoder/DictionaryEncoder.java` | 去掉 per-value lambda；改用开放寻址 `Binary[]` 表，去掉 HashMap Node 与 Integer 装箱 |
| `encoding/encoder/IntRleEncoder.java` | 字典索引用 `int[]` 缓冲 + primitive 编码路径，全程不装箱 |
| `encoding/encoder/LongRleEncoder.java` | `long[]` 缓冲 + 复用打包 scratch |
| `encoding/encoder/RleEncoder.java` | `List<byte[]>` 改为可复用 `PublicBAOS` 打包缓冲 + scratch |
| `encoding/encoder/GorillaEncoderV2.java` | 64-bit 位累加器，攒满 8 字节一次写出；`Encoder.getPendingByteCount` 让页切分与原来一致 |
| `write/chunk/IChunkWriter.java` | 新增 `setExpectedPageCount(int)` 默认方法 |
| `write/chunk/ChunkWriterImpl.java`、`ValueChunkWriter.java`、`TimeChunkWriter.java` | 首页写完后按预期页数一次性扩容；多页 chunk 首页统计**提前写入**，避免第二页复制整块缓冲；单页时原地压缩；reinit 重置页大小状态 |
| `write/chunk/AlignedChunkWriterImpl.java` | 把预期页数下发给 time/value writer |
| `write/page/PageWriter.java`、`TimePageWriter.java`、`ValuePageWriter.java` | 保持 page writer 缓冲**懒分配**（撤销按 pageSize 的 eager 预分配，避免万级 series 时 OOM） |

说明：曾尝试按 `targetChunkSize` 给 chunk 缓冲预分配，实测反而使编码分配 +87%、峰值堆 16→54 MiB，
已放弃；改为「首页实际大小 × 预期页数」的一次扩容，既避免翻倍拷贝又几乎不浪费容量。

### 2.3 tsfile `dev` 分支 / PR #1133（slab stream 版本）

- 已 fetch 后基于 `tsfile/develop`（`72d2c1f2`）新建 `perf/flush-encode-gc-dev`；
- 当前 squash commit：`663b4fe6`，**28 files，+1173/−146**；
  PR：https://github.com/apache/tsfile/pull/1133
- `ChunkPageBuffer` 改为 **顺序 slab 流**：
  - slab 写满再取下一个，没有 per-page block slack；
  - slab 大小按首页学习（4K–64K）；
  - slab 用 **size-class LIFO 池** 复用，O(1)，不再线性扫描；
  - 首页单独 scratch，便于插入/删除首页统计。
- `expectedPageCount` 只作布局 hint（clamp 16），不参与容量；
- `retainedMemSize` 只用于全局 flush 阈值；页切分不变；
- 新增 `ChunkPageBufferTest`（5 个用例，含 slab pool 复用）；
- 清理：删除未使用的 page buffer release / encoder retained 统计，LongRle 回退为单一简单实现。

验证与数据：
- 全量 **1131 单测通过**；`TsFileLastReaderTest` 在 `-Xmx512m` 下通过；
- 三哈希与原版一致（TEXT `31,167/9fa759`、全类型 `2,264,577/0a1bca`、页布局 `1,667,887/c5424eac`）；
- 编码 benchmark（dense 2 chunks）：**7,099 KiB / 峰值 4 MiB / CPU 约 17–19 ms**；
- 端到端 Flush：
  - 1.6M：**17.4 MiB / 约 28 ms / 57–58 M pts/s**
  - 3.2M：**23.6 MiB / 约 52 ms / 61–62 M pts/s**
- 与 pre-grow 版交替 A/B：墙钟基本持平（28.2 vs 28.9 ms；51.7 vs 52.9 ms），
  分配低约 32–34%，编码分配 7.1 vs 8.3 MiB。

### 2.2 IoTDB 分支 `perf/flush-encode-gc`（commit `774fb590c89`）

| 文件 | 改动 |
|---|---|
| `datastructure/AlignedTVList.java` | 全 null 行 bitmap 全未标记时返回 `null`；重复时间戳用 primitive 跟踪 |
| `memtable/AlignedWritableMemChunk.java` | 每页只解析一次时间戳；复用 `times`；pool + 预期页数 |
| `memtable/WritableMemChunk.java` | pool + 预期页数 |
| `memtable/IWritableMemChunk.java` | 新增带 `ChunkWriterPool` 的 `encode` 默认方法 |
| `flush/MemTableFlushTask.java` | 为多 chunk 系列建池；IO 线程归还 writer |
| `flush/ChunkWriterPool.java`、`flush/PooledChunkWriterTask.java`（新增） | 容量 2 的 writer 池与 pooled IO 任务 |
| 测试 | 空 bitmap 回归；pooled task 适配；2 个手工性能用例（编码、端到端 Flush） |

## 3. 编码阶段（chunk.encode）

200k 行 × 6 列（INT32/INT64/FLOAT/DOUBLE/BOOLEAN/TEXT），10 轮中位数。
`io=true` = IO 子任务并发写真实 TsFile 并归还 writer（生产路径）。

| 场景 | 配置 | 基线分配 | 最终 io=false | 最终 io=true | 基线峰值堆 | 最终峰值堆 |
|---|---|---:|---:|---:|---:|---:|
| dense | 2 chunks | 37,908 KiB | 19,503 | **7,718（-79.6%）** | 32 MiB | **4 MiB** |
| dense | 10 chunks | 40,157 KiB | 23,692 | **5,478（-86.4%）** | 36 MiB | **4 MiB** |
| holes | 2 chunks | 10,955 KiB | 14,210 | **2,221（-79.7%）** | 10 MiB | **0 MiB** |
| allnull | 2 chunks | 36,352 KiB | 16,098 | **7,885（-78.3%）** | 34 MiB | **4 MiB** |

编码 CPU（Gorilla 改动前后 A/B 交替 5 次中位数）：dense **24.7→23.8 ms（-3.6%）**，
allnull **35.5→34.1 ms（-4.1%）**，holes 基本持平；更早的基线为 dense ~31.7 ms、holes ~20.5 ms、allnull ~45.5 ms。

## 4. 端到端 Flush

真实 memtable + 真实 TsFile，5 轮中位数，重复 3 次取中位。

### 4.1 1.6M 点（8 devices × 4 列 × 50k，每 series 1 chunk）

| 配置 | 分配/次 | B/point | Flush 中位数 | 吞吐 |
|---|---:|---:|---:|---:|
| 基线（master + 原版 tsfile） | 40.4 MiB | 26.4 | 54.0 ms | 29.6 M pts/s |
| **最终（全部改动）** | **25.5 MiB（-36.9%）** | **16.7** | **25.8 ms（-52.2%）** | **62.1 M pts/s（+110%）** |

### 4.2 3.2M 点（4 devices × 4 列 × 200k，每 series 2 chunks）

| 配置 | 分配/次 | B/point | Flush 中位数 | 吞吐 |
|---|---:|---:|---:|---:|
| 基线（按 1.6M 的 26.4 B/point 估算） | ~84.5 MiB | 26.4 | — | — |
| 缓冲复用版（无编码器优化） | 48.0 MiB | 15.7 | 69.3 ms | 46.2 M pts/s |
| **最终（全部改动）** | **33.7 MiB（约 -60%）** | **11.0** | **49.2 ms** | **65.1 M pts/s** |

### 4.3 GC

1.6M/3.2M、`-Xmx256m` 下 5 轮 flush 的 GC 计数增量均为 0（G1 年轻代足够大）。
GC 压力用「每次 flush 分配字节」衡量：1.6M 40.4→25.5 MiB；3.2M 缓冲复用版 48.0→33.7 MiB。

## 5. 正确性验证

1. **编码器字节不变**（`EncodingHash`，INT64 GORILLA / INT32 TS_2DIFF / BOOLEAN RLE / TEXT DICTIONARY，
   以及 FLOAT/DOUBLE/INT64 的 GORILLA 与 CHIMP）：全类型文件原版与最终版均为
   `length=2264577, sha256=0a1bca09…`；仅前四类时为 `613397, 09402a48…`。
2. **页/块字节不变**（`FlushLayoutHash`）：`length=1667887, sha256=c5424eac…` 与原版一致。
3. **复用 writer 与新建 writer 一致**：patched 下 fresh/reused 均为 `3,335,651 B, d82ba678…`；
   原版复用则是 `3,335,652 B, 594ece0f…`（证明 reinit 重置必要）。
4. **Gorilla/Chimp 编码**：全类型文件（含 FLOAT/DOUBLE/INT64 的 GORILLA 与 CHIMP）与原版一致
   （`2,264,577 B, 0a1bca09…`）；Gorilla/Chimp 解码单测 78/78 通过。
5. **多页/单页布局**：`EncodingHash` 在 `setExpectedPageCount(5/6)` 下（提前写首页统计）与原版哈希一致；
   单页 chunk 即使传入 `expectedPages=5` 也一致（走原地压缩路径）。
6. tsfile 单测 78/78（含 Gorilla/Chimp 解码）（`IntRleDecoderTest`、`LongRleDecoderTest`、`DictionaryDecoderTest`、
   `PageWriterTest`、`ValuePageWriterTest`、`TimePageWriterTest`、`PageBodyEncoderTest`）。
7. IoTDB：`MemTableFlushTaskTest` 15/15；此前 `AlignedWritableMemChunkTest` 4、
   `AlignedTVListTest` 30、`WritableMemChunkRegionScanTest` 20 均通过。
8. `spotless:apply` + `spotless:check` 通过（tsfile 与 datanode）。

## 6. 复现

编码：

```bash
java -cp "<patched-tsfile-classes>:<iotdb-test-classes>:<iotdb-classes>:<deps>" \
  -Diotdb.aligned.flush.encode.perf.enabled=true \
  -Diotdb.aligned.flush.encode.perf.modes=dense,holes,allnull \
  -Diotdb.aligned.flush.encode.perf.targetChunkPoints=20000 \
  -Diotdb.aligned.flush.encode.perf.io=true \
  org.junit.runner.JUnitCore \
  org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedFlushEncodePerformanceTest
```

端到端 Flush：

```bash
java -Xmx4g -cp "<patched-tsfile-classes>:<iotdb-test-classes>:<iotdb-classes>:<deps>" \
  -Diotdb.flush.perf.enabled=true \
  -Diotdb.flush.perf.devices=4 -Diotdb.flush.perf.measurements=4 \
  -Diotdb.flush.perf.rows=200000 -Diotdb.flush.perf.rounds=5 \
  org.junit.runner.JUnitCore \
  org.apache.iotdb.db.storageengine.dataregion.memtable.MemTableFlushPerformanceTest
```

## 7. 合并 / 构建顺序

1. tsfile：`cd .dsh-bench/tsfile-2.5.1 && ./mvnw -o -P with-java -pl java/tsfile -am -DskipTests install`
   （版本与 IoTDB 依赖的 `2.5.1-261023-SNAPSHOT` 一致）。
2. IoTDB：分支 `perf/flush-encode-gc`（commit `774fb590c89`）。
3. 补丁：`.dsh-bench/0001-*.patch` ~ `0006-*.patch`（快照基线）；dev 以 PR #1133 为准。

## 8. 结论与剩余项

- 编码分配相对 master 基线：dense -75%，holes -78%，allnull -74%；峰值堆从 32–36 MiB 降到 0–8 MiB。
- 端到端 Flush（1.6M）：分配 -34%、耗时 -46%、吞吐 +85%；3.2M：分配约 -58%、吞吐 +16%（相对上一版）。
- chunk/page 大小与输出字节不变。

剩余空间（优先级）：
1. chunk 缓冲仍有少量增长拷贝（首页 × 预期页数是一次性估算；页大小波动时会再翻倍）；
2. page writer 预分配容量可按实际页大小进一步调小（当前 `valueOut` 按 64KB 起步）；
3. 单 chunk 系列的首次缓冲分配（分段缓冲可根治，但改动较大）；
5. IoTDB 侧三个未合并分支：`getAvgPointSizeOfLargestColumn` 的 O(rowCount) 扫描、
   `getAllValueColDeletedMap` 缓存、重复时间戳单 pass；
6. 非对齐编码路径的重复 `getValueIndex`/`getTime`。
