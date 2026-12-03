# PR #19335 本地留档

- 仓库: apache/iotdb (PR head 在 fork luoluoyuyu/iotdb)
- PR: https://github.com/apache/iotdb/pull/19335
- 标题: feat(load): load single-region TsFiles as whole-file pieces through consensus
- 作者: luoluoyuyu (Zhenyu Luo)
- base: master, head: feat/load-whole-file-2pc
- head commit: a7502a2b5def60531c1fce4e8c587d73bf26eab6
- 备份时间: 2026-11-25 18:19 +08:00
- 备份分支: backup/pr-19335-20261125

## 内容
- 0001..0011-*.patch: iotdb/master..a7502a2b5de 的 11 个提交
- full.diff: 同一范围的合并 diff (4402 行)
- ../worktree-20261125/: 当时工作区(perf/flush-encode-gc)的未提交改动快照

## 恢复
    git checkout -b restore/pr-19335 backup/pr-19335-20261125
或
    git am .pr-backups/pr-19335-20261125/*.patch
工作区改动: tracked.diff + untracked.tar.gz

注意: .pr-backups/ 未跟踪、不会被提交，也不应推送。
