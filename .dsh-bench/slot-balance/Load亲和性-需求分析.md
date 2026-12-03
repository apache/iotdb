# V2.0.13-存储模块-Load 亲和性-需求分析（开源）

## 版本变更记录

| 操作日期 | 文档版本 | 操作人 | 内容 |
| --- | --- | --- | --- |
| 2026.11.16 | V0.1（初始版本） | （待填） | 创建初始文档 |
| 2026.11.25 | V0.2 | （待填） | 补充写入入口一致性与 TTL |
| 2026.11.26 | V1.0（正式评审版本） | （待填） | 正式评审版本 |
| 2026.11.27 | V1.1 | （待填） | 评审后补充读取一致性与配套规整工具定义 |

## 1. 需求背景

现场、边缘或内网隔离环境通常无法直连 IoTDB 集群：采集程序只能把数据持续写成 TsFile（按设备或时间片落盘，形成万级以上的小文件），再拷回中心，用 LOAD 导入新建的集群。导入时存在三个问题：海量小文件的每文件固定开销被放大；小文件持续触发 compaction、抢占 CPU/IO；DataRegion 由均衡策略摆放，LOAD 节点通常不是第一副本，写入和查询都要跨网络。

本需求要解决的是：让加载节点承载自己写入的 DataRegion（写本地、读本地），并配套按库规整工具，使海量小文件导入新集群的速度大幅提升，且导入后可查到最新数据。

## 2. 产品调研

### 2.1 客户使用场景调研

某工业/管网客户的典型用法：

- **现场侧**：设备与采集程序部署在无网或弱网环境，按设备或时间片持续落盘 TsFile，一个现场会形成多个库（每个库一套设备），单库数据量从 GB 到数十 GB，文件数可达万级。
- **回传**：现场不直连集群，运维人员定期把文件目录整体拷回中心。
- **导入**：在中心用 `LOAD` 把每个库的文件导入新建的 IoTDB 集群，多个库、多个现场的数据一起导入。
- **使用**：导入完成后，业务系统通过 SQL 查询这些数据；部分场景要求导入过程中就能查到已导入的数据。

### 2.2 支持 Bulk Load 的时序数据库调研

只列本身支持批量导入的时序数据库：

| 系统 | Bulk Load 机制 | 数据落点/本地性 | 与本需求的差异 |
| --- | --- | --- | --- |
| TDengine | `taosdump`/`taosimport`、`taosBenchmark` 批量导入 | 按表名 hash 到 vnode 组（dnodes） | 无请求级亲和性 |
| InfluxDB | `influxd restore`（portable backup）、`influx write` 批量写入 | 按 shard group 时间划分，shard 落在所属节点 | 无请求级亲和性 |
| TimescaleDB | `COPY`、`timescaledb-parallel-copy`、`pg_dump/restore` | PostgreSQL 单机本地表（hypertable 按时间分块） | 单机无跨节点放置 |

参考资料：[TDengine taosdump](https://docs.tdengine.com/operations-and-tooling/tools/taosdump/)、[InfluxDB restore](https://docs.influxdata.com/influxdb/v1/tools/influxd/restore/)、[TimescaleDB timescaledb-parallel-copy](https://docs.timescale.com/use-timescale/latest/ingest-data/about-timescaledb-parallel-copy/)。

## 3. 功能定义

### 3.1 功能描述

- LOAD 新增可选属性 `prefer-local-node`：新建 DataRegion 时把发起 LOAD 的 DataNode 固定为第一副本，其余副本仍由均衡策略选择。
- 写入入口一致性：IoTConsensus 下写路径以第一副本为入口，因此本机即写入口；为使读路径与写路径一致，Region 的 leader 在 TTL 内取第一副本（默认 30 分钟，可配置，也可由 LOAD 参数指定），到期回落到心跳 leader。
- 读取一致性：`read_consistency_level` 默认 `strong`，读请求走 leader；亲和性与 leader TTL 保证 leader 是加载节点，LOAD 提交后即可读到最新数据。
- 配套规整工具默认按库分堆，不拆 slot。

本功能除新增 LOAD 属性与一个配置项外，不引入其他 API、配置项改动。

### 3.2 功能定义

#### 3.2.1 Load 亲和性

```sql
LOAD '/data/example' WITH ('database' = 'db1', 'prefer-local-node' = 'true');
```

- 只影响本次新建的 DataRegion：本机为第一副本；已有 Region 不移动，不影响 SchemaRegion。
- 仅当本机 Running 且在放置候选中生效（best-effort）；后续副本增删会重排顺序，本地性不永久粘滞。
- Pipe 生成的 LOAD 不设置；属性值非法报 701。

#### 3.2.2 写入入口一致性与 TTL

- IoTConsensus 以第一副本为写入口，亲和性让加载写入走本机；leader 在 TTL 内取第一副本，读写入口一致。
- TTL 默认 30 分钟（`load_local_node_leader_ttl_in_ms`），可由 LOAD 参数覆盖：

```sql
LOAD '/data/example' WITH ('database' = 'db1', 'prefer-local-node' = 'true', 'local-node-leader-ttl-in-ms' = '600000');
```

- 每次带亲和性的 DataPartition 请求刷新 TTL；到期回落到心跳 leader；ConfigNode 重启/主切换清空 pin；Ratis 不受影响。

#### 3.2.3 读取一致性

- `read_consistency_level` 默认 `strong`，读请求走 Region 第一副本（leader）；`weak` 随机选副本，可能读到旧数据。
- LOAD 的 PREPARE/PIECE/COMMIT 在 leader 上同步完成：COMMIT 前暂存不可见，COMMIT 后立即可查；LOAD 返回时已提交数据全部可见。

#### 3.2.4 展示

`SHOW REGIONS` 每个 Region 的每个副本一行，在现有 `Role` 列后新增 `LeaderTtl(ms)` 列，表示 leader pin 的剩余时间：

```text
+--------+----------+---------+-------------+---------------+----------+----------------+
|RegionId|Type      |Database |SeriesSlotNum|DataNodeId     |Role      |LeaderTtl(ms)   |
+--------+----------+---------+-------------+---------------+----------+----------------+
|52      |DataRegion|consist1 |378          |192.168.130.18 |Leader    |600000          |
|52      |DataRegion|consist1 |378          |192.168.130.19 |Follower  |null            |
+--------+----------+---------+-------------+---------------+----------+----------------+
```

- `Leader` 行：`LeaderTtl(ms)` 为剩余毫秒数（TTL 内），如 600000 表示还剩 10 分钟；
- `Follower` 行、未 pin 的 Region、TTL 已到期：该列为 `null`，`Role` 恢复心跳 leader；
- 其余列与现有格式不变。

#### 3.2.5 配套规整工具

- 用途：把一批 TsFile 按库规整成 N 堆（N = 节点数），每堆总字节均衡；各节点加载自己那堆并开亲和性，导入提速。
- 行为：按库整份分堆、不拆 slot；按库大小 LPT + 局部交换均衡；`nodeK/<库名>/...` 默认硬链接（`--copy` 复制）；输出 `manifest.tsv`、`plan.txt`；支持 `--dry-run` 与幂等。
- 边界：单库超大时整库一堆；跨盘自动回退复制；`--by-slot` 为可选模式（保留源 TableSchema）。
- schema 完整性：每个输出文件必须写入**该堆涉及的所有表的 TableSchema 并集**（而不是只写第一个源文件的表），否则 LOAD 分析会逐文件回查 IoTDB 的 schema，产生大量跨网络请求（实测可把单库加载从 15 分钟拖到 57 分钟）。
- 合并模式（`--merge`）：把每个（库, 时间分区）内的所有 TsFile 合并成一个大文件（`<库>_p<分区>.tsfile`），chunk 直接拷贝、不重编码，适合文件时间有序的场景；若同一设备的 chunk 时间重叠（乱序数据），工具会报错并提示需要 IoTDB compaction 的乱序合并路径。时间分区默认 7 天，可用 `--time-interval` 配置。
- 合并用法：`SplitTsFileDirs --input /data/tsfiles --output /data/merged --merge`
- 合并 + 分堆模式（`--pack-merge`）：先按（库, 时间分区）把 TsFile 合并成大文件，再按库整份均衡到 `nodeK`（库不拆、DataRegion 都建在同一节点）。时间分区可指定：`--time-interval <毫秒>`（默认 `604800000`，即 7 天）、`--time-origin <毫秒>`；间隔调小可得到更多、更小的文件（如 1 天约 1GB）。
- 用法示例：

```bash
SplitTsFileDirs --input /data/tsfiles --output /data/db-piles --nodes 3 \
  --pack-merge --time-interval 86400000
```

```bash
SplitTsFileDirs --input /data/tsfiles --output /data/db-piles --nodes 3
rsync -a /data/db-piles/node1/ node1-host:/data/db-piles/node1/
LOAD '/data/db-piles/node1/<db>' WITH ('database'='<db>', 'prefer-local-node'='true');
```

#### 3.2.6 亲和性对 DataRegion 分布的影响

- `prefer-local-node` 会把本次 LOAD 新建的 DataRegion 固定到加载节点，因此**加载节点上的 Region 数/数据量会高于其它节点**，即 DataRegion 分布不再严格均衡；
- 这是有意的、请求级的偏好：只影响本次新建的 Region，已存在的 Region 不移动；长期均衡仍由 GCR/GREEDY/PGP 与 leader 均衡器负责；
- 影响范围：Region 数、leader 数在节点间不均，leader 在 TTL 到期后可迁移；数据副本本身不会因此丢失；
- 使用建议：配合按库分堆，让各节点加载的库大小接近，避免单节点 Region 过多；对均衡敏感的场景可关闭亲和性，或加载后人工均衡。

### 3.3 非功能定义

#### 3.3.1 一致性要求

- `strong` 读：LOAD 返回后，任一节点上的查询都能读到本次已提交的数据（读走 leader）。
- `weak` 读：只保证最终一致，复制完成前可能读到旧数据。
- Leader 在 TTL 到期后可能迁移，迁移完成后 strong 读仍读 leader，数据不丢。

#### 3.3.2 兼容性要求

| 功能 | 影响分析 |
| --- | --- |
| 不带属性的 LOAD | 行为与现网一致 |
| 旧版本客户端 | 属性可选，语句兼容 |
| Ratis 集群 | leader 覆盖不生效 |
| Pipe | 生成的 LOAD 不设置亲和性 |
| 升级/回滚 | pin 为内存态，重启即清空，可安全回滚 |

#### 3.3.3 安全性要求

| 自查内容 | 说明 | 结果 |
| --- | --- | --- |
| 身份验证和授权 | 沿用 LOAD 所需权限，不新增权限 | 是 |
| 审计日志 | 新增 LOAD 属性记入审计日志 | 是 |
| 输入验证 | 属性值校验，非法值报 701 | 是 |
| 默认配置安全 | 默认不开启亲和性、TTL 30 分钟 | 是 |

#### 3.3.4 手册要求

需要在用户手册中补充：LOAD 的 `prefer-local-node`、`local-node-leader-ttl-in-ms` 属性，配置项 `load_local_node_leader_ttl_in_ms`，以及 `SHOW REGIONS` 的 Leader 语义说明。

### 3.4 场景示例

- 按库整份加载：每台加载自己负责的库，验证第一副本与 leader 为加载节点。
- 按库分堆加载：配套规整工具分堆后各节点加载自己那堆，验证每个库只在一台上、各节点字节均衡。
- 按槽拆分（可选模式）：`--by-slot` 生成 slot 文件后并行加载，校验 schema 与 slot/partition 对应关系。
- 一致性验证：LOAD 期间并发查询（同节点与其他节点），验证能读到已提交的最新数据。

### 3.5 完成计划

| 功能内容 | 预计排期 |
| --- | --- |
| Load 亲和性（`prefer-local-node`） | 本版本完成 |
| 写入入口一致性与 TTL | 本版本完成 |
| 读取一致性（strong 读走 leader） | 本版本完成 |
| `SHOW REGIONS` 增加 `LeaderTtl(ms)` 列 | 本版本完成 |
| 配套规整工具（默认按库分堆，供 Load 亲和性使用） | 本版本完成 |
| 配套规整工具按槽拆分（`--by-slot`，可选） | 本版本完成 |

## 4. 自测及测试场景建议

- **Load 亲和性**：带/不带 `prefer-local-node` 对比，确认新建 Region 第一副本是加载节点；已有 Region 不移动、不影响 SchemaRegion；多库混合、Pipe 不设置、Ratis 不受影响；停一台 DataNode 时请求不失败。
- **写入入口一致性与 TTL**：短 TTL（如 60 秒）加载后 Leader = 加载节点，到期回落；连续 LOAD 刷新 TTL；LOAD 参数 `local-node-leader-ttl-in-ms` 覆盖全局值；重启 ConfigNode 清空 pin；非法参数报 701。
- **读取一致性**：LOAD 期间从加载节点和其它节点各开会话并发查询，能读到已提交数据；LOAD 返回后 `count(*)`、`max(time)` 与源一致；`weak` 读作为对照可能滞后。
- **导入速度**：同一批数据对比“规整 + 亲和加载”与“直接加载”，观察导入耗时、各节点均衡、网卡/磁盘是否接近线速；再与 `--by-slot` 对比文件数与 compaction 压力。
- **兼容性**：不带属性的 LOAD 行为与现网一致；旧客户端可用；升级/回滚安全。

## 5. 性能对比（历史测试记录）

### 5.1 拆分/规整工具

| 模式 | 做法 | 输出 | 适用 |
| --- | --- | --- | --- |
| 按库分堆（默认） | 每个库整份一堆，按库大小均衡到 N 个节点 | `nodeK/<库名>/`，文件数与原始一致（如 135 个，单文件约 800MB） | 海量小文件导入前的规整，配合亲和性 |
| 按槽拆分（`--by-slot`） | 每个库再按（时间分区, 序列槽）拆 | 每个（库, 分区, 槽）一个文件（如 40000 个，单文件约 3MB） | 需要 slot 粒度并行/校验的场合 |

### 5.2 测试环境

3C3D（3 CN + 3 DN），单机 16 核 / 31GB / NVMe，1GbE，IoTConsensus；数据 16 个库、135 个文件、约 114GB，单库 0.8–17GB。

### 5.3 Load 性能对比（4 组干净集群，RF=2）

每组测试前清空 DataNode 与 ConfigNode 数据并重启集群，避免历史数据与 compaction 干扰。

磁盘效率按每节点 38GB 源数据估算：读 = 源字节 / 耗时；写 = 源字节 × 2（RF=2 的本地副本 + 接收对端副本）/ 耗时。

| 场景 | 文件数 / 单文件 | 副本 | 亲和 | 各节点耗时 | 各节点磁盘读 / 写 (MB/s) | 总耗时 |
| --- | --- | --- | --- | --- | --- | --- |
| 脚本合并 + 按库分堆 3 堆 | 135 个 / 约 800MB | RF=2 | 开 | 3m53s / 4m01s / 3m51s | 163/327；158/315；165/329 | **7m00s** |
| 脚本合并 + 按库分堆 3 堆 | 135 个 / 约 800MB | RF=2 | 未开 | 13m52s / 12m27s / 15m32s | 46/91；51/102；41/82 | **18m41s** |
| 海量小文件（40000 个，关闭 compaction） | 40000 个 / 约 3MB | RF=2 | 开 | 1h03m / 2h02m / 6h19m | 约 10/20；5/10；1.7/3.3 | **6h22m**（完成） |
| 海量小文件（40000 个） | 40000 个 / 约 3MB | RF=2 | 未开 | 未取得有效数据 | — | 一次 40 分钟卡死；一次因磁盘满中断，均不可用 |

说明：

- “脚本合并”指 `--pack-merge`：先按（库, 时间分区）合并成大文件，再按库整份分到 nodeK；
- 开亲和时每节点磁盘写约 **315–329MB/s**、读约 **158–165MB/s**；未开时写降到 **82–102MB/s**、读 41–51MB/s（写读跨网络，磁盘更闲但整体更慢）；
- 海量小文件关闭 compaction 后能跑完，但总耗时 **6h22m**（.12 节点 6h19m，明显偏慢），磁盘读仅 1.7–10MB/s：瓶颈是每文件固定开销（分析 + 暂存 + 两阶段提交），不是 compaction；
- 小文件直载的两个有效优化（实测）：① 规整工具写全表 schema 并集，.12 首库 56m48s → 14m48s（3.8×）；② 预建库/表/device 后再 Load，4000 文件 13m20s → **3m58s（3.4×）**；Arthas 火焰图显示预建后剩余成本：51% 等 RPC、34% 锁内 fsync/resource/progress 写；
- 小文件「不开亲和」两次尝试分别因 compaction 长尾卡死、磁盘满中断，没有可用的完整对比数据；如需同条件对比，需在干净环境重跑。

### 5.4 结论

- **按库分堆 + 亲和性**：干净集群、RF=2 下总耗时 **7m00s**（各节点 3m53s / 4m01s / 3m51s），写入与 Leader 都在加载节点；
- **按库分堆、不开亲和**：同样数据总耗时 **18m41s**（各节点 13m52s / 12m27s / 15m32s），写读跨网络；
- 同一批数据、同一干净集群下，**开亲和比不开亲和快约 2.7 倍**；
- 合并工具把 135 个文件按（库, 7 天分区）合并成 40 个约 2.85GB 的文件，114GB 用时 249s，可直接配合亲和性加载。

## 附录：历史内容及讨论记录

2026 年 11 月 16 日 内部讨论

- 讨论录屏：
- 讨论关键记录及结论：LOAD 增加 `prefer-local-node`，固定第一副本；只影响新建 Region；Pipe 不设置。

2026 年 11 月 25 日 内部讨论

- 讨论录屏：
- 讨论关键记录及结论：IoTConsensus 写路径以第一副本为入口；为让读路径与写路径一致，leader 在 TTL 内取第一副本，默认 30 分钟，可由 LOAD 参数覆盖。

2026 年 11 月 26 日 评审

- 讨论录屏：
- 讨论关键记录及结论：需求通过；补充读取一致性目标（写入后能查到最新数据）；配套规整工具默认按库分堆、不拆 slot，`--by-slot` 作为可选。

