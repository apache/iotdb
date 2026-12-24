<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at
    
        http://www.apache.org/licenses/LICENSE-2.0
    
    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->
# README

Use the following command to build the UDF JAR with its bundled dependencies.
The DataNode supplies `node-commons` and `ratis-thirdparty-misc` at runtime.

```sh
mvn clean package -DskipTests -P get-jar-with-dependencies
```

## Table-model library functions

Build from the IoTDB source root with JDK 17. Install a single copy of the resulting
`library-udf/target/*-jar-with-dependencies.jar` in the UDF directory (by default
`ext/udf`) of **each** DataNode, or in the corresponding directory of an Edge installation.

```sh
mvn clean package -pl library-udf -am -DskipTests -P get-jar-with-dependencies
```

Execute [register-table-UDF.sql](src/assembly/tools/register-table-UDF.sql) in a table
SQL session. The class names include a literal `$`. Use `SHOW FUNCTIONS` to verify
registration. The original `register-UDF.sh` and `register-UDF.bat` register tree functions.

```sql
SELECT regexsplit('a,b,c', ','), regexsplit('a,b,c', ',', 1);
-- 3, b

CREATE DATABASE udf_demo;
USE udf_demo;
CREATE TABLE readings (device STRING TAG, x DOUBLE FIELD, y INT32 FIELD);
INSERT INTO readings(time, device, x, y) VALUES
  (1000,'d1',1,2), (2000,'d1',2,4), (3000,'d1',3,3), (4000,'d1',10,1);

SELECT device, dtw(time, x, y) FROM readings GROUP BY device;
-- d1, 11.0

SELECT bucket, frequency, device FROM histogram(
  DATA => (SELECT time, device, x FROM readings) PARTITION BY device ORDER BY time,
  "COUNT" => 4, "MIN" => 0.0, "MAX" => 12.0) ORDER BY device, bucket;
-- (0,2,d1), (1,1,d1), (2,0,d1), (3,1,d1)
```

### Scalar and aggregate expressions

- `regexmatch(s, pattern[, group])` extracts the first match (group 0 by default).
  `regexsplit(s, pattern)` counts parts, while `regexsplit(s, pattern, index)`
  selects one zero-based part. Unmatched or out-of-range selections return NULL.
  `regexreplace(s, pattern, replacement[, limit[, offset[, reverse]]])`
  accepts capture references such as `$1`, with defaults `-1, 0, false`.
- Group by all device keys. The first aggregate argument is an explicit TIMESTAMP or
  INT64 ordering key. Retained timestamps within a group must be unique. Partial states
  preserve samples and are sorted after merging. `completeness(time,x[,downtime])`,
  `consistency(time,x)`, `timeliness(time,x)` and `validity(time,x)` need more than ten
  rows and at least two finite values, otherwise they return NULL. The optional
  downtime flag defaults to true and must be constant per group.
- `dtw(time,x,y)` computes the cumulative absolute-distance DTW score over finite
  pairs. `"period"(time,x)` returns the estimated period in samples (0 if undetected).

### Table functions

Use the `DATA` syntax shown above. Order by exactly one strictly increasing TIMESTAMP
or INT64 column within each partition. Select only partition keys, the order key and the
value columns, in the desired value order. The engine appends partition keys to the
result. All parameters below are optional unless marked **required**. Use double
quotes around argument names that are SQL keywords. Durations and time origins use
the server timestamp precision unless otherwise stated.

| Function | Value columns and parameters | Result before partition keys |
| --- | --- | --- |
| histogram | x, COUNT=1, MIN/MAX default to data bounds | bucket (zero-based), frequency |
| zscore | x, optional AVG and SD together, defaults to population statistics | time, value (NULL for zero variance) |
| acf | x, raw lag products with library normalization | lag_index, value |
| pacf | x, LAG=-1 (automatic, explicit maximum 128) | lag_index, value |
| qlb | x, LAG=0 (automatic) | lag_index, correlation, p_value |
| segment | x, METHOD=bottom-up or swab, ERROR=0.1, WINDOW_SIZE=10, OUTPUT=first or all | time, value |
| spline | x, **POINTS**, at least five samples | time, value |
| re_sample | x, **EVERY**, AGGR=mean (also min, max, first, last, median), INTERP=nan (also ffill, bfill, linear), START_TIME inclusive, END_TIME exclusive | time, value |
| consecutivesequences | one or more columns, GAP=0 (infer from first 128 rows) | time, point_count |
| consecutivewindows | same, plus **LENGTH** (inclusive span) | time, point_count |
| ptnsym | x, WINDOW_SIZE=10, THRESHOLD defaults to no cutoff | time, value |
| iqr | x, optional Q1 and Q3 together | time, value |
| ksigma | x, WINDOW_SIZE=10000, K=3.0 | time, value |
| lof | one or more columns, K=3, WINDOW_SIZE=10000, METHOD=default or series (one column, EMBEDDING=5) | time, value |
| twosidedfilter | x, LEN=5 (points and seconds per side), THRESHOLD=0.4 | time, value |
| outlier | x, W=1000, S=500, R=5.0, K=3. As in the tree library, the next sample triggers each full window. | time, value |
| missdetect | x, MINLEN=10 (minimum 10) | time, is_missing |
| timestamprepair | x, INTERVAL_SIZE=0 (infer), METHOD=median, mode or cluster | time, value |
| valuerepair | x, METHOD=screen with optional MIN_SPEED/MAX_SPEED or lsgreedy with CENTER=0.0 and optional SIGMA | time, value |
| conv | x, y | idx, value |
| deconv | dividend, divisor, RESULT=quotient or remainder | idx, value |
| dwt, idwt | x, power-of-two input, METHOD=haar or db2/db4/db6/db8, LAYER=1, optional comma-separated COEF | time, value |
| ifft | real, imaginary ordered by zero-based bin, N=0 (infer), STEP defaults to one second, START_TIME=0 | time, value |
| envelope | x, FREQUENCY=0.0 (infer Hz), AMPLIFICATION=1 | frequency, value |
| ar | x, P=1 | lag_index, coefficient |
| cluster | x, **L**, **K**, METHOD=kmeans, kshape or medoidshape, NORM=true, MAXITER=200, SAMPLE_RATE=0.3, OUTPUT=label or centroid | time, label or cluster_id, idx, value |

Values are numeric and computed as doubles. Most functions skip rows with null or
non-finite values. The continuity functions accept any value type and break at NULL.
`acf` keeps sample positions, `conv` and `deconv` compact each column separately,
and `valuerepair` keeps missing positions for interpolation.

The functions buffer bounded partitions. The general limit is 65,536 rows and
1,048,576 input values per partition. Quality scores accept up to 32,768 rows per
group. `dtw`, `period`, `acf`, `pacf`, `qlb`, `segment`, `lof`, `timestamprepair`,
`valuerepair`, `conv`, `deconv`, and `cluster` accept up to 4,096 rows or samples.
Further limits apply to expanded grids, pairwise comparisons, and matrix sizes.
Use explicit time ranges for expensive algorithms. Splitting a series into separate
partitions changes its statistics and boundary conditions.
