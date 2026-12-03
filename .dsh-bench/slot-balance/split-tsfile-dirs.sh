#!/bin/bash
# 把一个目录里的 TsFile 分成 N 堆。
# 已经是同一个槽的源文件不拆，直接链接。
# 有多个槽的源文件按槽拆开，只在完整 Chunk 之间切开。
# 多个槽文件按 --read-threads 同时写。攒批由后台线程异步写出，文件结束时再强制落盘。
# 写完并落盘后记到输出目录的 _build/slots-done.tsv，再次运行会跳过。
# 拆出来的同一个槽合成一个文件；没到目标大小就继续拼相邻槽。文件可以大于目标。
# --batch-bytes 默认 16777216。换 Device 不把缓冲提前写出。
# 同一个槽可以同时留在不拆的原文件里。同一个库的文件放在同一台机器。
# 读和写分线程进行。耗时写到输出目录的 timing.txt。
#
#   split-tsfile-dirs.sh --input /ssd/tsfile-tests/all --nodes 3
#   split-tsfile-dirs.sh --input /data/tree --output /data/out --hash AP --time-interval 86400000 --target-bytes 2147483648

set -euo pipefail

IOTDB_HOME="${IOTDB_HOME:-/ssd/iotdb-loadtest/iotdb}"
HERE="$(cd "$(dirname "$0")" && pwd)"

need_compile=0
if [[ ! -f "${HERE}/SplitTsFileDirs.class" || ! -f "${HERE}/SplitBySlotTime.class" ]]; then
  need_compile=1
fi
if [[ "${HERE}/SplitTsFileDirs.java" -nt "${HERE}/SplitTsFileDirs.class" ]]; then
  need_compile=1
fi
if [[ "${HERE}/SplitBySlotTime.java" -nt "${HERE}/SplitBySlotTime.class" ]]; then
  need_compile=1
fi
if [[ "${need_compile}" == "1" ]]; then
  javac --release 17 -cp "${IOTDB_HOME}/lib/*" -d "${HERE}" \
    "${HERE}/SplitTsFileDirs.java" "${HERE}/SplitBySlotTime.java"
fi

exec java -Xms1G -Xmx8G -cp "${IOTDB_HOME}/lib/*:${HERE}" SplitTsFileDirs "$@"
