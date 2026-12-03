# tvlist_sort_threshold IT sweep notes

Config under test (scratch worktree `.wt/tvlist-it-sweep`, branch `test/tvlist-sort-threshold-it`,
based on apache/iotdb master `49c46279f63` which already contains PR #19313):

- `iotdb-core/node-commons/src/assembly/resources/conf/iotdb-system.properties.template`:
  `tvlist_sort_threshold=1000`
- `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/conf/IoTDBConfig.java`:
  `tvListSortThreshold = 1000`

Verification that nodes use it: `unzip -p integration-test/target/template-node-share/lib/node-commons-2.0.13-SNAPSHOT.jar iotdb-system.properties.template | grep tvlist_sort_threshold` -> 1000.
The generated per-node `conf/iotdb-system.properties` does not contain the key, so
`IoTDBDescriptor` falls back to the template default.

Build quirk of git worktrees: `git-commit-id-plugin` silently skips (no `git.properties`) when
building from a linked worktree, so `IoTDBConstant.BUILD_INFO` is `UNKNOWN`. This makes
`IoTDBSetConfigurationIT#testHotReloadRegionGroupExtensionConfiguration` fail with
"RegionGroup policy hot reload requires identical ConfigNode versions and builds".
Workaround: write `iotdb-core/node-commons/target/classes/git.properties`; the class then passes.

## SimpleIT (tree 1C1D, forkCount=3), 2026-11-19

- 310 classes, 3305 tests, 81 skipped, 3 failures (~18 min)
- Failures:
  1. `IoTDBIPv6ExternalServiceIT` - cluster init over `::1` fails (`Failed to get connection to
     ConfigNode-Leader ... [::1]:PORT`); fails identically when run alone with forkCount=1, before
     any write. Environment issue on this macOS host, unrelated to the threshold.
  2. `IoTDBIPv6ClientIT` - same.
  3. `IoTDBSetConfigurationIT#testHotReloadRegionGroupExtensionConfiguration` - missing
     `git.properties` in the worktree build (see above). Whole class passes 11/11 after the fix.
- No data-path / memtable / query correctness failures on the threshold path.

## TableSimpleIT (table 1C1D, forkCount=3)

- 262 classes, 2909 tests, 0 failures, 612 skipped (~20 min)

## ClusterIT (tree 1C3D, forkCount=2) - first attempt

- Killed by SIGTERM at ~305/308 started classes (my own long `sleep` tool call timed out and the
  executor terminated the process group; not a product crash). Partial result: 3091 tests, 2
  failures, both IPv6 (see below); no data-path failures.
- IPv6 tests also fail in the 1C3D profile: `TTransportException: java.net.SocketException:
  Connection reset` from a DataNode to the ConfigNode at `[::1]:port`. Reproduced when the class
  runs alone; happens before any write. Environment-specific (macOS/JDK), not threshold-related.
- Re-run: 342 classes, 3307 tests, 66 skipped, 2 failures (both IPv6), ~60 min.

## TableClusterIT (table 1C3D)

- First attempt used the default 256 MB node heaps and hit a query-memory error in
  `IoTDBWindowFunctionIT#testPartitionByAndOrderByWithNulls` (719: not enough memory). CI's 1C3D
  jobs set `-DConfigNodeMaxHeapSize=1024 -DDataNodeMaxHeapSize=1024`; restarted with those and the
  error disappeared, confirming it was a heap artifact rather than the threshold path.
- Final: 267 classes, 2898 tests, 0 failures, 611 skipped, ~29 min.

## Base summary (threshold=1000, default chunk config)

| profile | classes | tests | failures |
| --- | --- | --- | --- |
| SimpleIT (tree 1C1D) | 310 | 3305 | 2 IPv6 env + 1 build-artifact (fixed) |
| TableSimpleIT (table 1C1D) | 262 | 2909 | 0 |
| ClusterIT (tree 1C3D) | 342 | 3307 | 2 IPv6 env |
| TableClusterIT (table 1C3D) | 267 | 2898 | 0 |

No data-path failures on the tvlist_sort_threshold path.

## Stress config (threshold=1000 + target_chunk_point_num=15000)

- Non-multiple of the 10000-point page cap, so every flush with >15000 points per series hits the
  chunk cap in the middle of a page - the exact condition of PR #19313.
- Results:
  - SimpleIT: 310 classes, 3305 tests, 2 failures (both IPv6 env), 0 data-path failures.
  - TableSimpleIT (forkCount=2, DataNodeMaxHeapSize=1024): 262 classes, 2909 tests, 0 failures.
- The partial-page chunk-cap condition of PR #19313 is therefore exercised with no new failures.
- `target_chunk_point_num` was reverted to 100000 afterwards; the branch keeps only the threshold
  change.

## Unit tests (datanode memtable, field default tvListSortThreshold=1000)

- `AlignedWritableMemChunkTest`, `MemTableFlushTaskTest`, `AlignedTVListIteratorTest`,
  `NonAlignedTVListIteratorTest`, `MemChunkDeserializeTest`, `WritableMemChunkRegionScanTest`
- 77 tests, 0 failures.
