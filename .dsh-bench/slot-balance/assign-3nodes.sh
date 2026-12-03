#!/bin/bash
# 按指定的序列槽哈希和时间分区，把现有 TsFile 硬链接分成 3 堆。
# 不改文件内容。同一个序列槽尽量只分给一台机器，因为这个槽的所有时间分区
# 会写入同一个 DataRegion。
#
# 支持的哈希：BKDR、AP、JS、SDBM，也可以写完整类名。
#
#   assign-3nodes.sh --hash BKDR --slots 1000 --time-interval 604800000
#   assign-3nodes.sh --hash AP --slots 1000 --time-interval 86400000 --dry-run

set -euo pipefail

IOTDB_HOME="${IOTDB_HOME:-/ssd/iotdb-loadtest/iotdb}"
HERE="$(cd "$(dirname "$0")" && pwd)"

if [[ ! -f "${HERE}/AssignThreePiles.class" || "${HERE}/AssignThreePiles.java" -nt "${HERE}/AssignThreePiles.class" ]]; then
  javac --release 17 -cp "${IOTDB_HOME}/lib/*" -d "${HERE}" "${HERE}/AssignThreePiles.java"
fi

exec java -Xms1G -Xmx4G -cp "${IOTDB_HOME}/lib/*:${HERE}" AssignThreePiles "$@"
