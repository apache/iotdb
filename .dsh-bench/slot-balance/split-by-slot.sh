#!/bin/bash
# 分堆入口转给 split-tsfile-dirs.sh。
# 单槽源文件不拆。多槽源文件按完整 Chunk 拆槽，同一个槽再合成尽量大的文件。
#
#   split-by-slot.sh split  [输入目录] [输出目录] [槽位数] [节点数] [目标字节]
#   split-by-slot.sh verify [输出目录] [槽位数]
#
# 默认输入 /ssd/tsfile-tests/all
# 默认输出 /ssd/tsfile-tests/slot-balanced

set -euo pipefail

IOTDB_HOME="${IOTDB_HOME:-/ssd/iotdb-loadtest/iotdb}"
HERE="$(cd "$(dirname "$0")" && pwd)"
CP="${IOTDB_HOME}/lib/*:${HERE}"

if [[ ! -f "${HERE}/SplitBySlotTime.class" || "${HERE}/SplitBySlotTime.java" -nt "${HERE}/SplitBySlotTime.class" ]]; then
  javac --release 17 -cp "${IOTDB_HOME}/lib/*" -d "${HERE}" "${HERE}/SplitBySlotTime.java"
fi

cmd="${1:?用法: split-by-slot.sh split|verify}"
shift

if [[ "${cmd}" == "split" ]]; then
  input="${1:-/ssd/tsfile-tests/all}"
  output="${2:-/ssd/tsfile-tests/piles}"
  slots="${3:-1000}"
  nodes="${4:-3}"
  target="${5:-2147483648}"
  exec "${HERE}/split-tsfile-dirs.sh" \
    --input "${input}" \
    --output "${output}" \
    --slots "${slots}" \
    --nodes "${nodes}" \
    --hash BKDR \
    --target-bytes "${target}"
fi

if [[ "${cmd}" == "verify" ]]; then
  output="${1:-/ssd/tsfile-tests/slot-balanced}"
  slots="${2:-1000}"
  nodes="${3:-3}"
  exec java -Xms1G -Xmx4G -cp "${CP}" SplitBySlotTime verify "${output}" "${slots}" "${nodes}"
fi

echo "未知命令: ${cmd}" >&2
exit 2
