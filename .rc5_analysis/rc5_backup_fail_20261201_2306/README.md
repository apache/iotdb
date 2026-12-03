# RC5 备份失败现场日志（2026-12-01 23:06:30）

版本：TimechoDB 2.0.13.1 RC5（v20131rc5_1201_f188dde / f188dde2a3）
用例：tc2026_5c20d_nottl_now_backup（5C20D：5 CN + 20 DN）
失败：2026-12-01 23:07:07；导出仅完成 20/60 个 tsfile（每库）

## 日志来源

各集群节点本地的失败现场备份目录：
/data/iotdb/v20131rc5_1201_f188dde/logs_tc2026_5c20d_nottl_now_backup_2026_12_01_23_20_05/

（注意：备份在集群节点上，不在测试机 122 上）

## 包内结构

- case_output/      失败轮（19:59:07）与通过轮（15:00:59）的用例完整输出
- confignode/<ip>/  CN 的 all+error+warn 日志（172.20.70.100~.104）
- datanode/<ip>/    DN 的 23:00~23:15 窗口日志 + 全量 error + 窗口 warn
                    （.105 / .106 / .107 额外含该窗口 gc.log）
- defect_report.md  完整缺陷分析

## 关键证据（CN 172.20.70.100 的 error/warn 日志）

23:06:30,411  ERROR Timeout during PIPE_PUSH_ALL_META. Retry: 0/1
23:06:30,412  WARN  Failed to PIPE_PUSH_ALL_META on DataNode: {id=5,  ip:172.20.70.100}
23:06:30,412  WARN  Failed to PIPE_PUSH_ALL_META on DataNode: {id=10, ip:172.20.70.105}
23:06:30,412  WARN  Failed to PIPE_PUSH_ALL_META on DataNode: {id=12, ip:172.20.70.107}
23:06:30,571  WARN  ProcedureId 423: SYNC_PIPE_META at state [OPERATE_ON_DATA_NODES], retry [1/1]
              PipeException: Failed to push pipe meta to dataNodes, details: DataNodeId: 5,
                Message: Internal error while processing pushPipeMeta on dataNodes.
                at PipeMetaSyncProcedure.executeFromOperateOnDataNodes(PipeMetaSyncProcedure.java:221)

## 时间相关性

- 23:05:56 两个备份 pipe 创建成功，20 台 DN 开始并发启动 historical source
- 23:05:58~23:06:00 DN 日志：PipeTaskAgent "has been created"、"historical TsFile..."、"启动 historical source"
- **23:06:30** CN 元数据推送在 3 台 DN 上同时超时
- 23:06:34~23:07:07 两个备份工具进程非 0 退出
- 23:13:33 之后出现的大批 PIPE_HEARTBEAT 失败属于用例失败后的**停机过程**，非本次根因

## 注意

工具有 6MB 以上的 CN 日志，已包含 23:13 之后的停机期心跳失败，
分析时请以 23:06:30 前后的 PIPE_PUSH_ALL_META / SYNC_PIPE_META 为准。

## 期望

pipe 元数据同步对"并发启动 historical source 造成的瞬时拥塞"增加容忍
（放宽超时/重试次数），而不是一次超时、重试 1 次即让整个备份失败。
