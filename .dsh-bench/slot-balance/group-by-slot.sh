#!/bin/bash
# 不改 TsFile。按每个库里的时间分区和序列槽覆盖，把原文件硬链接分成一堆。
#
#   group-by-slot.sh [输入目录] [分堆目录] [槽位数] [节点数]
#
# 默认输入 /ssd/tsfile-tests/all
# 默认输出 /ssd/tsfile-tests/piles
#   <库>/t<时间分区>_slots<槽数>/  同一时间分区的原文件
#   node{1,2,3}/<库>/            按字节把这些堆摊到三台，供 run_load_all.sh 使用

set -euo pipefail

IOTDB_HOME="${IOTDB_HOME:-/ssd/iotdb-loadtest/iotdb}"
HERE="$(cd "$(dirname "$0")" && pwd)"

if [[ ! -f "${HERE}/GroupBySlotTime.class" || "${HERE}/GroupBySlotTime.java" -nt "${HERE}/GroupBySlotTime.class" ]]; then
  javac --release 17 -cp "${IOTDB_HOME}/lib/*" -d "${HERE}" "${HERE}/GroupBySlotTime.java"
fi

input="${1:-/ssd/tsfile-tests/all}"
output="${2:-/ssd/tsfile-tests/piles}"
slots="${3:-1000}"
nodes="${4:-3}"
exec java -Xms1G -Xmx4G -cp "${IOTDB_HOME}/lib/*:${HERE}" GroupBySlotTime \
  "${input}" "${output}" "${slots}" "${nodes}"
