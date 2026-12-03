# LOAD 本地节点亲和（prefer-local-node）需求文档

| 项目 | 内容 |
| --- | --- |
| 文档编号 | IOTDB-LOAD-AFFINITY-001 |
| 版本 | v1.0（草案） |
| 日期 | 2026-11-18 |
| 关联分支 | `feature/load-local-node-affinity` |
| 关联提交 | `af2a8473028` Prefer the local DataNode when LOAD creates DataRegions |
| 目标版本 | 2.0.11-SNAPSHOT |
| 文档状态 | 待评审（含 2026-11-17 集群实测结论与待确认问题） |

---

## 1. 背景

IoTDB 2.0 的 `LOAD` 语句在加载 TsFile 时，如果目标库还没有对应的 DataRegion，会由 ConfigNode 现场创建 RegionGroup。Region 的三副本位置完全由分配策略决定，默认是 `GCR`（GreedyCopySet，随机权重 + 贪心），也支持 `GREEDY`（按空闲盘）和 `PGP`（Partite Graph Placement）。**分配过程完全不感知"这个 TsFile 是从哪台 DataNode 上来的"**。

于是出现一个很常见的部署形态：数据本身就是按 DataNode 分区产生的（例如每个 DataNode 负责一批设备的写入，TsFile 天然带着"产地"），运维修机器 / 迁移 / 回灌时，从 A 节点 `LOAD` 这批文件，Region 却大概率落在 B、C 节点：

- 写入路径要把解析后的点**跨网络转发**到 Region 的第一副本，A 节点白读一遍文件；
- 后续读这些数据也要跨网络；
- 数据"就近"这件事在物理上本来成立，结果被 Region 分配抹掉了。

`LOAD` 是唯一清楚自己"在哪个节点、加载哪批文件"的操作，因此适合在这个入口提供一个**按请求开启、尽力而为**的亲和提示。

## 2. 问题陈述

| 编号 | 问题 |
| --- | --- |
| P1 | LOAD 创建 DataRegion 时无法指定/影响第一副本所在节点，数据"产地"与"存放地"脱节 |
| P2 | 跨节点转发带来额外网络开销与写延迟，LOAD 与后续查询都受影响 |
| P3 | 用户没有"我想让这批数据留在我这台机器上"的表达手段；改全局分配策略又会影响整个集群的均衡 |
| P4 | 现有可观测性无法证明亲和是否生效（见 §11，这是本次实测暴露的最大缺口） |

## 3. 目标

| 编号 | 目标 | 衡量方式 |
| --- | --- | --- |
| G1 | 提供按请求开启的语法：`LOAD ... WITH ('prefer-local-node'='true')` | 语法可用、非法值有明确报错 |
| G2 | 该 Node 被 pin 为本请求新建 DataRegion 的**第一副本**（即写入口） | 三种分配器单测断言 `dataNodeLocations.get(0) == preferred` |
| G3 | 其余 `rf-1` 个副本仍由既有策略决定，不破坏均衡策略的其它决策键 | 单测：pin 之外副本与不带提示时一致 |
| G4 | 默认关闭、尽力而为：任何异常情况都退化为原有行为，不影响 LOAD 成功 | 故障注入用例 |

## 4. 非目标

| 编号 | 非目标 | 说明 |
| --- | --- | --- |
| NG1 | 不做 Region 迁移 / 重平衡 | 只影响"本请求新建"的 DataRegion，已有 Region 一律不动 |
| NG2 | 不给 SchemaRegion 加提示 | SchemaRegion 走 Ratis，副本语义不同，不参与亲和 |
| NG3 | 不保证永久本地 | 后续增删副本会重排副本顺序，亲和是"尽力而为"，不是 sticky |
| NG4 | 不改变 `LOAD` 之外的写入路径 | INSERT / Pipe 导入等不受影响 |
| NG5 | 不引入新的集群级配置开关 | 纯 per-request 属性，避免"开了忘了关" |

## 5. 术语

| 术语 | 含义 |
| --- | --- |
| 第一副本 | `TRegionReplicaSet.dataNodeLocations` 的第 0 个元素，写路径的路由入口 |
| 亲和提示 | `prefer-local-node` 属性，最终以 `TDataPartitionReq.preferredDataNodeId` 下发 |
| 本地节点 | 执行 LOAD 语句的那台 DataNode（`IoTDBConfig.getDataNodeId()`） |
| 尽力而为 | 条件不满足时静默丢弃提示，按原策略分配，请求照常成功 |

## 6. 用户故事

- **US1**（运维，多副本集群）：我把某台 DataNode 上的 TsFile 回灌进集群，希望这批数据的第一副本就落在这台机器上，避免写入全部跨网络。
- **US2**（边缘 / 分区场景）：设备数据按节点分区产生，我希望"谁产生、谁承载"，读的时候不再跨节点。
- **US3**（性能测试）：我需要一个开关来对比"亲和 LOAD"与"普通 LOAD"的吞吐/耗时，因此必须能按请求开关、默认不影响他人。
- **US4**（普通用户）：我完全不关心这个功能，我的既有脚本应当行为不变。

## 7. 功能需求

### FR-1 语法与校验

`LOAD` 语句（表模型与树模型）支持可选属性 `prefer-local-node`，取值为布尔字符串 `true`/`false`（大小写不敏感）。

```sql
-- 开启
LOAD '/data/example' WITH ('database' = 'db1', 'prefer-local-node' = 'true');
-- 关闭（等价于不写）
LOAD '/data/example' WITH ('database' = 'db1', 'prefer-local-node' = 'false');
```

- 默认值 `false`（`PREFER_LOCAL_NODE_DEFAULT_VALUE`）。
- 非法值（如 `maybe`）返回语义错误：`Given prefer-local-node value 'maybe' is not supported, please input a valid boolean value.`（`PARAMETER_VALUE_NOT_SUPPORTED_BOOLEAN`）。
- 属性键大小写：与现有 `load` 属性一致，按 `LoadTsFileConfigurator` 的解析规则处理。

**验收要点**：`LoadTsFileConfiguratorTest` / `LoadTsFileStatementTest` 覆盖默认值、显式 true/false、非法值报错、大小写。

### FR-2 作用域：只影响本请求新建的 DataRegion

- 提示只对"因本次 LOAD 而创建"的 DataRegion 生效；已存在的 Region 不迁移、不改副本顺序。
- SchemaRegion 永不参与。
- 若目标分区在分区表中已存在（缓存命中或前序请求已创建），本次提示不产生任何效果（幂等、无副作用）。

**验收要点**：单测模拟"Region 已存在"路径，断言不调用带提示的分区创建；集成用例先建 Region 再 LOAD，副本分布与不带提示一致。

### FR-3 第一副本 = 本地节点

当提示被采纳时：

- `TRegionReplicaSet.dataNodeLocations.get(0)` 必须是本地 DataNode；
- 其余 `rf-1` 个副本由策略按原有排序键继续挑选（GCR 的 regionCount/databaseRegionCount/randomWeight、GREEDY 的空闲盘、PGP 的子图切分），**不挤占策略本会选择的副本**；
- 因为第一副本就是写入口，该 RegionGroup 的写入随之落在本地节点。

**验收要点**：`GreedyCopySetRegionGroupAllocatorTest`、`GreedyRegionGroupAllocatorTest`、`PartiteGraphPlacementRegionGroupAllocatorTest` 各自断言 `get(0) == preferredDataNodeId`，且其余副本与无提示时一致；`rf = 1` 时结果只有本地节点。

### FR-4 与三种分配策略共存

| 策略 | 期望行为 |
| --- | --- |
| `GCR`（默认） | 固定 `fixedReplicaSet[0] = preferred`，DFS 选其余副本，随机权重键仍生效 |
| `GREEDY` | 把 preferred 放到 `replicaLocations[0]`，再按空闲盘权重列表补齐，跳过重复节点 |
| `PGP` | 把 preferred 映射到 fake id 作为固定顶点，子图切分其余副本；不可行时回退为"仅在 greedy 兜底时 pin" |
| 策略关闭 / 节点不在候选集 | 忽略提示，等价于原逻辑 |

**验收要点**：三种策略的单测各覆盖"pin 成功 / preferred 不在候选集 / rf=1 / rf=节点数"。

### FR-5 健康检查与静默降级

提示被采纳的前置条件（由 ConfigNode 判定）：

1. `consensusGroupType == DataRegion`；
2. preferred 节点状态为 `Running`（`NodeStatus.isNormalStatus`）；
3. preferred 节点仍在放置候选集内（`isRegionCandidate`，且不在 `RemoveDataNodesProcedure` 的移除中集合）。

任一条不满足 → `preferredDataNodeId` 置 `-1`，按原策略分配，**请求不失败**。

**验收要点**：`RegionBalancer` 相关单测覆盖：Unknown / Stopped / ReadOnly / Removing 状态、以及 preferred 不在候选集时，LOAD 仍返回成功且副本数正确。

### FR-6 传递链完整（属性不能在中途丢）

`prefer-local-node` 必须沿以下路径完整传递：

| 环节 | 位置 |
| --- | --- |
| 语法解析（表模型） | `LoadTsFile`（relational AST）→ `isPreferLocalNode()` |
| 语法解析（树模型） | `LoadTsFileStatement` → `isPreferLocalNode()` |
| 规划 → 调度 | `TableModelPlanner` / `TreeModelPlanner` → `LoadTsFileScheduler(..., preferLocalNode)` |
| 分区请求 | `DataPartitionBatchFetcher.getPreferredDataNodeId()` → `IPartitionFetcher.getOrCreateDataPartition(..., preferredDataNodeId)` |
| 分析期 tablet 转换 | `LoadTsFileDataTypeConverter` 设置线程上下文（`ClusterPartitionFetcher.setLoadPreferredDataNodeId` / `clearLoadPreferredDataNodeId`） |
| 失败回退 / 重写 | `LoadFallbackHandler`、`TabletRewriteLoadStrategy` 透传属性 |
| 异步 / 活跃加载 | 异步 handoff 与 `ActiveLoadPathHelper` 重试路径透传 |
| Pipe 生成的 LOAD | **永不设置**（Pipe 语义与此无关） |

**验收要点**：`DataPartitionBatchFetcherTest`、`LoadFallbackHandlerTest`、`ActiveLoadPathHelperTest`、`LoadTsFileSchedulerTest`、`TabletRewriteLoadStrategyTest` 覆盖各环节的透传。

### FR-7 协议

`TDataPartitionReq` 增加可选字段：

```thrift
struct TDataPartitionReq {
  1: required map<string, map<common.TSeriesPartitionSlot, TTimeSlotList>> partitionSlotsMap
  // Optional best-effort hint: ...
  2: optional i32 preferredDataNodeId
}
```

- 缺省 / `-1` 表示无提示，老客户端行为不变。
- ConfigNode 侧 `GetDataPartitionPlan` / `GetOrCreateDataPartitionPlan` 携带该值，兼容性由 thrift optional 保证。

**验收要点**：老版本 DataNode 请求（不带该字段）走原逻辑；新老混部时不报错。

### FR-8 分区缓存一致性

- 分区缓存命中时直接返回，不触发带提示的创建请求（提示自然失效，符合 FR-2）。
- 并发多个 LOAD 同时请求同一分区：由 ConfigNode 串行化创建，先创建者的提示生效，后到者命中缓存。

**验收要点**：并发用例不出现重复创建、不出现副本数异常。

### FR-9 日志与可诊断性（建议项）

建议在采纳/丢弃提示时输出 DEBUG 日志（含 nodeId、database、region 数），便于现场排查"为什么没生效"（见 §15 待确认问题）。

## 8. 非功能需求

| 编号 | 需求 | 说明 |
| --- | --- | --- |
| NFR-1 | 兼容性 | 属性可选、默认关闭；thrift 字段 optional；滚动升级期间新老节点互通 |
| NFR-2 | 性能 | 纯属性透传，无额外 RPC / 无额外扫描；分区请求开销不变；开启后 LOAD 墙钟时间不应劣化（目标 ≤ 3%） |
| NFR-3 | 可观测性 | **必须能让用户验证"到底生效没"**（当前不满足，见 §11） |
| NFR-4 | 安全 | 属性不改变权限模型，沿用 LOAD 的库/表权限检查 |
| NFR-5 | i18n | 新增用户可见错误信息须走 `*Messages` 常量，中英双份（`mvn test-compile -DskipTests -P with-zh-locale` 必须通过） |
| NFR-6 | 幂等 | 同一语句重复执行不产生额外副作用 |

## 9. 接口与协议变更

| 层 | 变更 |
| --- | --- |
| SQL（表/树） | 新增 `prefer-local-node` 属性 |
| Thrift（confignode） | `TDataPartitionReq` 新增 `2: optional i32 preferredDataNodeId` |
| DataNode 内部 | `IPartitionFetcher` 新增带 `preferredDataNodeId` 的重载；`ClusterPartitionFetcher` 增加线程上下文（分析期使用） |
| ConfigNode 内部 | `RegionBalancer.genRegionGroupsAllocationPlan(..., preferredDataNodeId)`；三个分配器接口新增带 `preferredDataNodeId` 的重载 |
| 兼容性 | thrift optional 字段，老客户端/老节点不受影响 |

## 10. 约束与边界条件

| 场景 | 期望行为 |
| --- | --- |
| 属性未设置 | 完全走原逻辑，分布与基线一致 |
| Region 已存在 | 提示不生效，Region 不动 |
| 本地节点 Unknown / Stopped / ReadOnly / Removing | 提示丢弃，LOAD 成功 |
| 本地节点不在候选集（如被移除中） | 提示丢弃 |
| `rf = 1` | 结果就是本地节点（若提示采纳） |
| `rf = 节点数` | 本地节点排第一，其余节点依次补齐 |
| Pipe 生成或 enriched 的 LOAD | 不设置提示 |
| 异步 load / active load 重试 | 属性透传，行为一致 |
| Region 后续增删副本 | 副本顺序重排，本地性可能丢失（非 sticky） |
| 多库 / 多文件目录 LOAD | 每条子语句/每个库独立生效 |

## 11. 可观测性与验证手段（当前缺口）

### 11.1 现状问题

1. **LOAD 的 `leader_quantity_total` 是合成值，不能证明亲和**。
   `LoadPointCountMetrics` 中：

   ```java
   // Because we cannot accurately judge who is the leader here,
   // we directly divide the writePointCount by the replicationNum to ensure the
   // correctness of this metric, which will be accurate in most cases
   ```

   即 LOAD 路径上报的 leader 点数 = `写点数 / 副本数`，**每台节点恒为 1/rf**。
   实测：2026-11-17 三轮 LOAD，`sum(rate(leader_quantity_total)) / sum(rate(quantity_total))` 恒等于 **33.3%**，与是否开启亲和无关。

2. **`SHOW REGIONS` 的 `Role` 列对 IoTConsensus 不可靠**。
   `IoTConsensus.isLeader()` 恒返回 `true`（所有副本都自认 leader），ConfigNode 的 `ConsensusGroupCache` 中 leader 由心跳统计写入；当所有副本都自报 leader 时，该值**不可依赖**（实测三轮均呈随机分布）。
   因此不能用它判断"第一副本是不是本地节点"。

3. **`show regions` 不展示副本顺序**，只按 nodeId 排序展示副本列表。

### 11.2 需求（建议新增）

| 编号 | 指标 | 说明 |
| --- | --- | --- |
| OBS-1 | `load_affinity_hit_total{nodeId}` / `load_affinity_miss_total{nodeId}` | 本次 LOAD 创建的 Region 中，第一副本=本地节点的数量 / 未命中数量 |
| OBS-2 | `quantity_total{type="load_point_count"}` 拆分 `role="local"` / `role="forwarded"` | 区分本地写入与转发写入的点数 |
| OBS-3 | ConfigNode 侧 `prefer_local_node_applied_total{result="applied\|dropped_not_running\|dropped_not_candidate"}` | 直达现场排查"为什么没生效" |
| OBS-4 | `SHOW REGIONS` 增加副本顺序列，或提供 `SHOW REGION <id> DETAILS` | 便于人工核对 |

### 11.3 仪表盘侧（本次已交付）

- 3C3D Load 仪表盘（uid `iotdb-3c3d-load`，v5）：
  - 3 个吞吐面板的 `type` 由 `memtable_point_count` 改为 `memtable_point_count|load_point_count`，修复 LOAD 期间面板空白；
  - 新增 "DataNode CPU load (per node)" 面板，作为亲和性的替代观察信号。
- 注意：Leader 面板对 LOAD 无意义，建议在面板上加注释，或改用 OBS-2。

## 12. 验收标准（AC）

| 编号 | 验收项 | 通过条件 |
| --- | --- | --- |
| AC-1 | 语法与校验 | `prefer-local-node` 的 true/false/缺省/非法值行为符合 FR-1，单测通过 |
| AC-2 | 分配器 pin | 三种策略单测均断言第一副本 = 本地节点，其余副本与基线一致 |
| AC-3 | 端到端（集群） | 3C3D 集群、全新库、从单节点 LOAD，**新建 Region 的第一副本应为该节点**（需 OBS-1/OBS-4 之一可用） |
| AC-4 | 默认关闭 | 不带属性时副本分布与基线统计一致（无系统性偏移） |
| AC-5 | 故障注入 | 本地节点 Unknown/Removing 时 LOAD 仍成功，副本数正确 |
| AC-6 | 性能 | 开启亲和后 LOAD 墙钟时间不劣化超过 3% |
| AC-7 | 兼容性 | 不带字段的请求、滚动升级场景无异常 |
| AC-8 | i18n | `-P with-zh-locale` 编译通过，新增消息中英一致 |

> **状态**：AC-1、AC-2、AC-4（部分）、AC-5、AC-7、AC-8 有单测覆盖；**AC-3 目前无法在现网验证**（§11），AC-6 实测未观察到收益（§13）。

## 13. 测试计划与实测记录

### 13.1 单元测试（提交内已含）

`LoadTsFileConfiguratorTest`、`LoadTsFileStatementTest`、`DataPartitionBatchFetcherTest`、`LoadFallbackHandlerTest`、`ActiveLoadPathHelperTest`、`ActiveLoadDirScannerTest`、`LoadTsFileSchedulerTest`、`TabletRewriteLoadStrategyTest`、`DataPartitionRouterTest`、`GreedyCopySetRegionGroupAllocatorTest`、`GreedyRegionGroupAllocatorTest`、`PartiteGraphPlacementRegionGroupAllocatorTest`、`PartitionManagerProactiveExtensionTest`。

### 13.2 集群实测（2026-11-17，3C3D）

**环境**：3 台机器（.18/.19/.12，各 1 ConfigNode + 1 DataNode），IoTDB 2.0.11-SNAPSHOT (af2a847)，`replication_factor = 3`，DataRegion 用 IoTConsensus，SchemaRegion 用 Ratis；Prometheus + Grafana 在 .20。

**数据**：`/ssd/tsfile-tests/all`，16 个库、135 个 TsFile、114 GB（表模型）；每库 2 个 DataRegion（500 序列槽/个）。

**变体与结果**：

| 变体 | 文件摆放 | prefer-local-node | 开始 | 结束 | 墙钟 |
| --- | --- | --- | --- | --- | --- |
| V1 | 135 文件全在 .18 | 关 | 12:26:57 | 13:04:12 | **37 分 15 秒** |
| V2 | 135 文件全在 .18 | 开 | 13:07:42 | 13:45:55 | **38 分 13 秒** |
| V3（对照） | 均衡 43/47/45（.18/.19/.12） | 关 | 13:54:57 | 14:17:13 | **22 分 16 秒** |

- 平均 CPU（DataNode）：V1 = 11.7 / 12.7 / 13.1；V2 = 12.1 / 13.1 / 12.9（无明显差异）。
- `leader_quantity_total / quantity_total` 在两轮里均为 **33.3%**（合成值的必然结果，见 §11）。

**A/B 探针（关键证据）**：新建 `affx`（带 `prefer-local-node=true`）与 `affc`（不带），各 LOAD 同一份文件后用 INSERT 写 1000 点，读取真实 leader 计数：

| 库 | quantity（每节点） | leader 分布 |
| --- | --- | --- |
| `affx`（带提示） | 1000 / 1000 / 1000 | .18 = 750，.19 = 250 |
| `affc`（不带提示） | 1000 / 1000 / 1000 | .18 = 750，.12 = 250 |

**结论**：两组 leader 分布同样分散，**未见提示生效**；结合 V2 相对 V1 无收益，端到端未达 AC-3/AC-6。

### 13.3 后续测试建议

1. 为 AC-3 提供可判定的观测手段（OBS-1/OBS-3/OBS-4），避免依赖不可靠的 `show regions` Role。
2. 复测时用"单库 + 单文件 + 空分区表"最小场景，逐跳确认 `preferredDataNodeId` 是否下发到 ConfigNode（可在 ConfigNode 侧加临时日志或用 OBS-3）。
3. 增加"分区缓存已命中"场景的用例，确认提示不会在缓存命中路径上被误认为生效。

## 14. 风险与对策

| 风险 | 影响 | 对策 |
| --- | --- | --- |
| 用户误以为开启后数据一定本地 | 期望落差 | 文档明确"尽力而为、非 sticky、仅第一副本" |
| 大量 LOAD 同时开启亲和 | 第一副本集中到少数节点，负载倾斜 | 建议仅对"按节点产出的数据"使用；必要时配合后续 rebalance |
| 现网无法验证效果 | 功能上线后无人能确认 | 先补 OBS-1/OBS-3（建议列为同版本 P1） |
| 与后续 Region 迁移/重平衡冲突 | 本地性丢失 | 已在文档中声明非目标 |
| 语句拆分/异步路径丢属性 | 部分文件不亲和 | 单测已覆盖；现场用 OBS-3 兜底观测 |

## 15. 待确认问题（Open Issues）

| 编号 | 问题 | 现状 / 初步判断 |
| --- | --- | --- |
| OI-1 | 2026-11-17 实测为何未观察到亲和效果？ | 待定位。候选原因：① DataRegion 由分析期路径先创建，该路径未带上提示；② 分区表/缓存已被前序请求填充；③ 目录级 LOAD 的语句拆分/子语句复制丢属性；④ IoTConsensus 的"第一副本=写入口"假设需要实测确认（`isLeader()` 恒 true） |
| OI-2 | 是否需要在 ConfigNode 侧记录提示的采纳/丢弃原因？ | 建议新增 OBS-3，便于现场排查 |
| OI-3 | `SHOW REGIONS` 是否增加副本顺序列？ | 建议提供，成本低、对用户价值高 |
| OI-4 | 是否需要"仅允许本地节点为 leader 的强保证"模式？ | 当前设计明确为 best-effort，暂不做 |
| OI-5 | 目录级 LOAD（多库多文件）是否需要"整体原子性"的亲和语义？ | 当前按子语句逐条生效，可接受 |

## 16. 附录

### 附录 A：代码位置

| 模块 | 关键类 |
| --- | --- |
| 属性定义与校验 | `storageengine/load/config/LoadTsFileConfigurator`（`PREFER_LOCAL_NODE_KEY`、`validatePreferLocalNodeParam`、`parseOrGetDefaultPreferLocalNode`） |
| 语句/AST | `plan/statement/crud/LoadTsFileStatement`、`plan/relational/sql/ast/LoadTsFile` |
| 规划与调度 | `plan/planner/TreeModelPlanner`、`plan/relational/planner/TableModelPlanner`、`plan/scheduler/load/LoadTsFileScheduler` |
| 分区请求 | `plan/scheduler/load/DataPartitionBatchFetcher`、`plan/analyze/IPartitionFetcher`、`plan/analyze/ClusterPartitionFetcher` |
| 回退/重写/异步 | `LoadFallbackHandler`、`TabletRewriteLoadStrategy`、`ActiveLoadPathHelper`、`storageengine/load/converter/LoadTsFileDataTypeConverter` |
| ConfigNode | `confignode/manager/load/balancer/RegionBalancer`、`.../region/{GreedyCopySetGreedyPartiteGraph}*Allocator`、`consensus/request/read/partition/Get{OrCreate}DataPartitionPlan` |
| 协议 | `iotdb-protocol/thrift-confignode/src/main/thrift/confignode.thrift`（`TDataPartitionReq.preferredDataNodeId`） |
| 指标（现状） | `storageengine/load/metrics/LoadPointCountMetrics` |
| 集群控制脚本 | `/root/cluster-ctl.sh`、`/root/reset_cluster.sh`、`/root/run_load_all.sh`、`/root/run_load_all_flag.sh`（.18/.19/.12） |

### 附录 B：属性一览

| 属性 | 类型 | 默认 | 作用域 |
| --- | --- | --- | --- |
| `prefer-local-node` | boolean | `false` | 单条 LOAD 请求创建的 DataRegion |

### 附录 C：实测原始数据

- 变体耗时：见 §13.2 表格（来自各节点 `/ssd/load-v*.log` 的 START/END 行）。
- Prometheus 查询窗口（Unix 秒，Asia/Shanghai）：V1 `1794889617–1794891852`，V2 `1794892062–1794894356`，V3 `1794894897–1794896233`。
- 仪表盘：`http://192.168.130.20:3000/d/iotdb-3c3d-load/iotdb-3c3d-load-test-iotconsensus`（时间窗 2026-11-17 12:20–14:30，`var-run=iotv1`）。

---

**变更记录**

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1.0 | 2026-11-18 | 初稿：基于 af2a847 实现与 2026-11-17 3C3D 实测 |
