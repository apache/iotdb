-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Run in the table SQL dialect after installing the library and its dependencies.
CREATE FUNCTION "regexmatch" AS 'org.apache.iotdb.library.table.RegexFunctions$Match';
CREATE FUNCTION "regexsplit" AS 'org.apache.iotdb.library.table.RegexFunctions$Split';
CREATE FUNCTION "regexreplace" AS 'org.apache.iotdb.library.table.RegexFunctions$Replace';
CREATE FUNCTION "completeness" AS 'org.apache.iotdb.library.table.SeriesAggregates$Completeness';
CREATE FUNCTION "consistency" AS 'org.apache.iotdb.library.table.SeriesAggregates$Consistency';
CREATE FUNCTION "timeliness" AS 'org.apache.iotdb.library.table.SeriesAggregates$Timeliness';
CREATE FUNCTION "validity" AS 'org.apache.iotdb.library.table.SeriesAggregates$Validity';
CREATE FUNCTION "dtw" AS 'org.apache.iotdb.library.table.SeriesAggregates$Dtw';
CREATE FUNCTION "period" AS 'org.apache.iotdb.library.table.SeriesAggregates$Period';
CREATE FUNCTION "histogram" AS 'org.apache.iotdb.library.table.ProfileFunctions$Histogram';
CREATE FUNCTION "zscore" AS 'org.apache.iotdb.library.table.ProfileFunctions$ZScore';
CREATE FUNCTION "acf" AS 'org.apache.iotdb.library.table.ProfileFunctions$Acf';
CREATE FUNCTION "pacf" AS 'org.apache.iotdb.library.table.ProfileFunctions$Pacf';
CREATE FUNCTION "qlb" AS 'org.apache.iotdb.library.table.ProfileFunctions$Qlb';
CREATE FUNCTION "spline" AS 'org.apache.iotdb.library.table.ProfileFunctions$Spline';
CREATE FUNCTION "segment" AS 'org.apache.iotdb.library.table.ProfileFunctions$Segments';
CREATE FUNCTION "re_sample" AS 'org.apache.iotdb.library.table.SequenceFunctions$Resample';
CREATE FUNCTION "consecutivesequences" AS 'org.apache.iotdb.library.table.SequenceFunctions$ConsecutiveSequences';
CREATE FUNCTION "consecutivewindows" AS 'org.apache.iotdb.library.table.SequenceFunctions$ConsecutiveWindows';
CREATE FUNCTION "ptnsym" AS 'org.apache.iotdb.library.table.SequenceFunctions$PtnSym';
CREATE FUNCTION "iqr" AS 'org.apache.iotdb.library.table.AnomalyFunctions$Iqr';
CREATE FUNCTION "ksigma" AS 'org.apache.iotdb.library.table.AnomalyFunctions$KSigma';
CREATE FUNCTION "lof" AS 'org.apache.iotdb.library.table.AnomalyFunctions$Lof';
CREATE FUNCTION "twosidedfilter" AS 'org.apache.iotdb.library.table.AnomalyFunctions$TwoSidedFilter';
CREATE FUNCTION "outlier" AS 'org.apache.iotdb.library.table.AnomalyFunctions$Outlier';
CREATE FUNCTION "missdetect" AS 'org.apache.iotdb.library.table.AnomalyFunctions$MissDetect';
CREATE FUNCTION "timestamprepair" AS 'org.apache.iotdb.library.table.RepairFunctions$Timestamps';
CREATE FUNCTION "valuerepair" AS 'org.apache.iotdb.library.table.RepairFunctions$Values';
CREATE FUNCTION "conv" AS 'org.apache.iotdb.library.table.SignalFunctions$Conv';
CREATE FUNCTION "deconv" AS 'org.apache.iotdb.library.table.SignalFunctions$Deconv';
CREATE FUNCTION "dwt" AS 'org.apache.iotdb.library.table.SignalFunctions$Dwt';
CREATE FUNCTION "idwt" AS 'org.apache.iotdb.library.table.SignalFunctions$Idwt';
CREATE FUNCTION "ifft" AS 'org.apache.iotdb.library.table.SignalFunctions$Ifft';
CREATE FUNCTION "envelope" AS 'org.apache.iotdb.library.table.SignalFunctions$Envelope';
CREATE FUNCTION "ar" AS 'org.apache.iotdb.library.table.LearningFunctions$Ar';
CREATE FUNCTION "cluster" AS 'org.apache.iotdb.library.table.LearningFunctions$Cluster';
