# 缺陷报告（REV2）：备份并发启动历史数据传输时，DN 侧 pipe 元数据同步超时导致整个备份失败

| 项 | 内容 |
|---|---|
| 版本 | TimechoDB 2.0.13.1 **RC5**（`v20131rc5_1201_f188dde`，commit `f188dde2a3`，branch `rc/2.0.13.1`） |
| 组件 | Pipe（CN↔DN 的 PIPE_PUSH_ALL_META / PIPE_HEARTBEAT） + `tools/tsfile-backup.sh`（TsFileBackup） |
| 用例 | `tc2026_5c20d_nottl_now_backup.sh`（5C20D：5 CN + 20 DN） |
| 失败时刻 | **2026-12-01 23:06:30**（用例 19:59:07 启动，23:07:07 判失败） |
| 结果 | FAIL，耗时 11733 秒；导出仅完成 **20/60** 个 tsfile（每库） |
| 对照 | 同版本前一轮 19:58 **PASS**（导出 3907 秒、60/60 文件、数据 100% 一致） |
| 严重程度 | 中高：pipe 元数据同步一次超时即让 65 分钟的备份整体失败，需从头重跑 |

---

## 一、结论

**触发链**：

1. 23:05:56 两个备份 pipe（`usr_sod0` / `tod_sod0`）创建成功，20 台 DN 开始**并发启动 historical source**（每 pipe 18 个 DataRegion，合计约 240 个事件待传）。
2. **23:06:30** CN 向 DataNode 推送 pipe 元数据时，**三台 DN 同时超时**：

   ```
   Failed to PIPE_PUSH_ALL_META on DataNode: {id=5,  ip:172.20.70.100}
   Failed to PIPE_PUSH_ALL_META on DataNode: {id=10, ip:172.20.70.105}
   Failed to PIPE_PUSH_ALL_META on DataNode: {id=12, ip:172.20.70.107}
   ERROR Timeout during PIPE_PUSH_ALL_META. Retry: 0/1
   ```
3. 元数据同步过程 `ProcedureId 423` 在 `[OPERATE_ON_DATA_NODES]` 状态重试 **1/1** 仍失败：

   ```
   ProcedureId 423: Encountered error when trying to SYNC_PIPE_META at state [OPERATE_ON_DATA_NODES], retry [1/1]
   org.apache.iotdb.pipe.api.exception.PipeException:
     Failed to push pipe meta to dataNodes, details: DataNodeId: 5,
     Message: Internal error while processing pushPipeMeta on dataNodes.
   ```
4. pipe 因此带上异常信息 → RC5 的备份工具按设计判为失败（`STOPPED` + 非空 `ExceptionMessage` → `PipeWaitResult.failed`），两个备份进程在 23:06:34~23:07:07 之间以非 0 退出。
5. 备份中断，目标机只留下 20/60 个 tsfile。

**关键判断**：工具行为**正确**（宁可失败也不静默丢数据，这是 TDB-1655 修复的预期效果）。真正的问题是 **pipe 元数据同步对"并发启动 historical source 导致的瞬时拥塞"没有容忍**——一次超时、重试 1 次即失败，进而让备份整体失败。

---

## 二、证据

### 2.1 CN 日志（172.20.70.100，取自失败现场日志备份）

```
23:05:55,988  CreatePipePluginProcedure / TSFILE_REMOTE_SINK
23:05:56,527  CreatePipePluginProcedure: executeFromUnlock
23:06:30,411  ERROR AsyncRequestManager:155 - Timeout during PIPE_PUSH_ALL_META. Retry: 0/1
23:06:30,412  WARN  PipePushMetaRPCHandler:81 - Failed to PIPE_PUSH_ALL_META on DataNode: {id=5,  ip:172.20.70.100}
23:06:30,412  WARN  PipePushMetaRPCHandler:81 - Failed to PIPE_PUSH_ALL_META on DataNode: {id=10, ip:172.20.70.105}
23:06:30,412  WARN  PipePushMetaRPCHandler:81 - Failed to PIPE_PUSH_ALL_META on DataNode: {id=12, ip:172.20.70.107}
23:06:30,571  WARN  AbstractOperatePipeProcedureV2:314 -
                ProcedureId 423: Encountered error when trying to SYNC_PIPE_META
                at state [OPERATE_ON_DATA_NODES], retry [1/1]
              org.apache.iotdb.pipe.api.exception.PipeException: Failed to push pipe meta to dataNodes,
                details: DataNodeId: 5, Message: Internal error while processing pushPipeMeta on dataNodes.
                at PipeMetaSyncProcedure.executeFromOperateOnDataNodes(PipeMetaSyncProcedure.java:221)
                at AbstractOperatePipeProcedureV2.executeFromState(AbstractOperatePipeProcedureV2.java:301)
```

### 2.2 时间相关性（DN 侧启动 historical source）

DN 日志（.100 / .105 / .110 / .119 等）：

```
23:05:58,000  PipeTaskAgent:869 - Pipe tsfile_backup_...603 has been created.
23:05:58,033  PipeHistoricalDataRegionTsFileAndDeletionSource:923 - Pipe ...@34: historical TsFile ...
23:05:59,246  PipeTaskAgent:869 - Pipe tsfile_backup_...699 has been created.
23:06:00,2xx  Pipe ...@97 / @57 / @124: 启动 historical source
```

即：**DN 在 23:05:58~23:06:00 集中启动历史数据源，30 秒后（23:06:30）CN 的元数据推送开始超时**。两者在时间上高度吻合。

### 2.3 用例侧

```
23:06:07  show pipes Running = 2，剩余事件数 240 / 242
23:06:34  122 → .105/.106/.107 的多个 JDBC 会话关闭
23:07:07  wait 31055 → 非 0；wait 31056 → 非 0
23:07:07  备份恢复场景失败
```

### 2.4 产物

```
object_backup/tc2026_5c20d_nottl_now_backup_20261201_195907/
    usr_sod0 = 20 个 tsfile   （正常 60）
    tod_sod0 = 20 个 tsfile   （正常 60）
```

### 2.5 后续 Mass 心跳失败是"集群关闭"所致，非本次根因

```
23:13:33  Failed to PIPE_HEARTBEAT on DataNode: {id=5,6,7,...,24}   ← 几乎全部 DN
23:14:43  Failed to UPDATE_REGION_ROUTE_MAP after 6 retries
```

用例 23:07 判失败后进入失败取证与 `stop_cluster`，因此 23:13 之后的批量心跳失败属于**停机过程**，不应与 23:06:30 的元数据超时混为一谈。

---

## 三、环境侧排除项

| 检查 | 结果 |
|---|---|
| 宿主机内存（122） | 62 GB 总量、61 GB 可用，无 OOM |
| BM 写入日志 | 23:00–23:10 共 5151 行，**0 条 ERROR/WARN** |
| GC（.105/.110/.119） | 最大停顿 149 / 102 / 80 ms，无长停顿 |
| 目标机 sshd | `MaxStartups 100:30:200`，无 drop 记录 |
| DN 进程 | 无 ERROR、无重启；23:06:42 起仍正常输出 region 完成日志 |
| 同版本前一轮 | PASS（导出 3907 秒，60/60 文件） |

**结论**：不是节点故障、不是内存/GC、不是 SSH 限制。问题出在 **pipe 元数据同步在并发 historical source 启动窗口内的超时容忍度**。

---

## 四、影响

1. **备份成功率与并发度负相关**：本用例固定并发 2 个 pipe（usr + tod），每个 18 个 DataRegion，启动瞬间对 DN 的 pipe agent 压力集中；
2. **失败代价高**：单轮 3 小时以上，失败必须从头重跑；
3. **不可自愈**：`SYNC_PIPE_META` 只重试 1 次（日志 `retry [1/1]`），窗口很短。

---

## 五、建议

### 5.1 pipe 元数据同步增加容忍（核心）

- `PIPE_PUSH_ALL_META` / `SYNC_PIPE_META` 的超时与重试次数适当放大（例如 3~5 次，退避重试），避免 historical source 启动瞬间的拥塞直接判死；
- 或对"管道元数据同步"与"历史数据传输"做轻量隔离（启动期降低并发/错峰）。

### 5.2 与已有提交的关系

RC5 中有一笔相关优化：`088f98ae0e [Pipe] Reduce DataRegion write-lock duration for historical source startup (#19353)`。本次现象与该方向一致（历史源启动期的锁/处理耗时影响元数据同步），建议研发结合该提交复核。

### 5.3 工具侧（次要）

- `STOPPED` + 异常时，建议把 **exceptionMessage 原文 + 受影响 DN** 打到 stderr（本次需从 CN 日志反查）；
- 支持 `--log <file>` 由工具自己写按运行区分的日志（本次异常文本因共用日志文件被覆盖而丢失，见 6.1）。

---

## 六、日志与证据

### 6.1 完整日志备份（位于各集群节点本地）

```
每个节点：/data/iotdb/v20131rc5_1201_f188dde/logs_tc2026_5c20d_nottl_now_backup_2026_12_01_23_20_05/
  log_confignode_all.log / _error.log / _warn.log
  log_datanode_all.log   / _error.log / _warn.log
  gc.log  conf/ ...
```

`log_datanode_all.log` 覆盖 **20:03:41 ~ 23:14:58**，完整包含失败窗口。

### 6.2 本次已打包的证据

`rc5_backup_fail_20261201_2306.tgz`：

| 目录 | 内容 |
|---|---|
| `confignode/<ip>/` | 5 个 CN 的 all+error+warn 日志 |
| `datanode/<ip>/` | 20 个 DN 的 23:00~23:15 窗口日志 + 全量 error + 窗口 warn（.105/.106/.107 含 gc） |
| `case_output/` | 失败轮与通过轮的用例完整输出 |
| `defect_report.md` | 本报告 |
| `README.md` | 包说明与关键证据索引 |

### 6.3 其它路径

| 内容 | 路径 |
|---|---|
| 结果库 | `root.test.ip122_5c20d`，`testTimechoDB='v20131rc5_1201_f188dde'`，`testResult=FAIL` |
| 失败轮用例输出 | `/data/testcase/testcase/v20131rc5_1201_f188dde/tc2026_5c20d_nottl_now_backup_2026_12_01_19_59_07_res.out` |
| 失败轮备份产物 | `172.20.70.119:/data/iotdb/object_backup/tc2026_5c20d_nottl_now_backup_20261201_195907/` |
| 通过轮备份产物 | `172.20.70.119:/data/iotdb/object_backup/tc2026_5c20d_nottl_now_backup_20261201_150059/` |

> 注：`stall_evidence/run_20261201_232026/` 里的 `logs_*.txt.gz` 均为 101 字节——现场取证脚本取日志路径写错（`${log_home}/logs/...`），属**测试脚本问题**，已单独记录待修，与本次缺陷无关。

---

## 七、与 TDB-1655 的关系

| | TDB-1655（RC3） | 本次（RC5） |
|---|---|---|
| 触发 | 元数据推送超时后**工具仍返回成功** | 元数据同步失败后**工具正确返回失败** |
| 结果 | 静默丢 73% 数据 | 明确失败，无半成品 |
| 评价 | 产品缺陷（已修，本版生效） | 修复后暴露的**pipe 元数据同步容忍度**问题 |
