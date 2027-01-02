/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.library.i18n;

public final class LibraryUdfMessages {

  // UDTFRange, UDTFTwoSidedFilter
  public static final String NO_SUCH_DATA_TYPE = "不支持此数据类型。";

  // UDTFLOF
  public static final String EXCEPTION_LOF_WORKING_MEMORY_EXCEEDS_THE_64_MIB_LIMIT_A21CB57F =
      "LOF 工作内存超过 64 MiB 限制。";
  public static final String
      EXCEPTION_LOF_SERIES_CALCULATION_EXCEEDS_THE_256_MI_DISTANCE_COORDINATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_048BA136 =
          "LOF series 模式每个访问窗口的距离坐标运算次数超过 256 Mi 限制。";
  public static final String
      EXCEPTION_LOF_NEIGHBOR_GRAPH_EXCEEDS_THE_64_MIB_WORKING_MEMORY_LIMIT_7BF9B997 =
          "LOF 邻居图的工作内存超过 64 MiB 限制。";
  public static final String
      EXCEPTION_LOF_CALCULATION_EXCEEDS_THE_256_MI_DISTANCE_COORDINATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_8FBB65B4 =
          "LOF 计算在每个访问窗口的距离坐标运算次数超过 256 Mi 限制。";
  public static final String
      EXCEPTION_LOF_CALCULATION_EXCEEDS_THE_128_MI_NEIGHBOR_HEAP_UPDATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_B6DF8A7C =
          "LOF 计算在每个访问窗口的邻居堆更新操作次数超过 128 Mi 限制。";
  public static final String FAIL_TO_GET_LOF = "获取 LOF 失败 ";

  // TimeSeriesQuality, ValueRepair
  public static final String AT_LEAST_TWO_NON_NAN_VALUES_NEEDED = "至少需要两个非 NaN 值";

  // dmatch/util/CrossCorrelation, dprofile/util/CrossCorrelation, dprofile/util/Segment, Util
  public static final String UTILITY_CLASS = "工具类";

  // LinearRegression
  public static final String EMPTY_INPUT_ARRAYS = "输入数组为空。";
  public static final String DIFFERENT_INPUT_ARRAY_LENGTH = "输入数组长度不一致。";
  public static final String INPUT_SERIES_SHOULD_BE_LONGER_THAN_1 = "输入序列长度应大于 1。";
  public static final String ALL_INPUT_X_ARE_SAME = "所有输入 x 值相同。";

  // Util
  public static final String FAIL_TO_GET_DATA_TYPE_IN_ROW = "获取行数据类型失败，行时间戳：";

  // CircularQueue, LongCircularQueue, DoubleCircularQueue, BooleanCircularQueue
  public static final String QUEUE_IS_EMPTY = "错误：队列为空！";

  // UDTFValueFill, UDTFTimestampRepair, UDTFValueRepair
  public static final String ILLEGAL_METHOD = "非法方法";
  public static final String ILLEGAL_METHOD_WITH_DOT = "非法方法。";
  public static final String INVALID_TIME_FORMAT_FOR_INTERVAL = "时间间隔格式无效。";

  // ARFill
  public static final String CANNOT_FIT_AR1_MODEL = "无法拟合 AR(1) 模型，请尝试其他方法。";

  // ValueFill
  public static final String ALL_VALUES_ARE_NAN = "所有值均为 NaN";

  // UDFEnvelopeAnalysis
  public static final String EXCEPTION_THE_PARAM_FREQUENCY_MUST_BE_GREATER_THAN_0_45820CF9 = "参数 'frequency' 必须大于 0。";
  public static final String EXCEPTION_THE_PARAM_AMPLIFICATION_MUST_BE_GREATER_THAN_OR_EQUAL_TO_1_D64050EB =
      "参数 'amplification' 必须大于或等于 1。";
  public static final String UNSUPPORTED_TIME_UNIT = "不支持的时间单位。";

  // UDTFAR
  public static final String ILLEGAL_INPUT = "非法输入。";

  // UDTFDeconv
  public static final String DIVIDED_BY_ZERO = "除以零。";

  // DWTUtil
  public static final String DATA_VECTOR_SIZE_NOT_POWER_OF_2 = "数据向量大小不是 2 的幂。";

  // UDTFCluster
  public static final String UNSUPPORTED_METHOD = "不支持的方法：";

  // FFTUtil
  public static final String ITS_IMPOSSIBLE = "这不可能发生";

  // KShape, MedoidShape, KMeans
  public static final String SAMPLES_MUST_BE_NON_EMPTY = "样本不能为空。";
  public static final String K_MUST_SATISFY_RANGE = "k 必须满足 2 <= k <= samples.length。";
  public static final String MAX_ITERATIONS_MUST_BE_AT_LEAST_1 = "maxIterations 至少为 1。";
  public static final String SAMPLE_DIMENSION_MUST_BE_POSITIVE = "样本维度必须为正数。";
  public static final String ALL_SAMPLES_MUST_HAVE_SAME_LENGTH = "所有样本必须具有相同的长度。";

  // MedoidShape
  public static final String SAMPLE_RATE_MUST_BE_IN_RANGE = "sampleRate 必须在 (0, 1] 范围内。";
  public static final String FAST_KSHAPE_EMPTY_CANDIDATE_POOL = "fastKShape：候选池为空。";
  public static final String FAST_KSHAPE_NO_CANDIDATE_SELECTED = "fastKShape：未选出候选项。";
  public static final String K_MUST_BE_AT_LEAST_2 = "k 至少为 2。";
  public static final String K_MUST_NOT_EXCEED_SAMPLES = "k 不能超过样本数量。";

  // UDAFPatternMatch, UDAFDTWMatch
  public static final String UNSUPPORTED_DATATYPE = "不支持的数据类型 %s";

  // ExactOrderStatistics
  public static final String EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_B411C29E = "不支持的数据类型：%s";

  // UDAFQuantile
  public static final String EXCEPTION_UNSUPPORTED_DATA_TYPE_A8CA7BE7 = "不支持的数据类型";
  public static final String EXCEPTION_SIZE_K_HAS_TO_BE_GREATER_THAN_OR_EQUAL_TO_100_C514D1C3 = "K 的大小必须大于或等于 100。";
  public static final String EXCEPTION_RANK_HAS_TO_BE_GREATER_THAN_0_AND_LESS_THAN_OR_EQUAL_TO_1_0F16AF94 =
      "rank 必须大于 0 且小于或等于 1。";

  // LinearScale
  public static final String DOMAIN_START_MUST_BE_LESS_THAN_DOMAIN_END =
      "domainStart 必须小于 domainEnd";
  public static final String VALUE_OUT_OF_DOMAIN_RANGE = "值超出域范围";

  // MADSketch
  public static final String NO_VALUES_IN_TIME_SERIES = "时间序列中没有值";

  // UDAFMad
  public static final String
      EXCEPTION_MAD_SKETCH_CANNOT_PRODUCE_A_RESULT_WITH_THE_GIVEN_ERROR_PLEASE_RETRY_WITH_A_SMALLER_ERROR_OR_USE_ERROR_0_FOR_THE_EXACT_RESULT_E168B5FE =
          "在给定的 error 下，MAD 近似计算无法得出结果。请减小 error 后重试，或使用 error=0 进行精确计算。";

  // SlidingCollector
  public static final String COMBINING_NOT_POSSIBLE = "无法合并";

  // Resampler
  public static final String ILLEGAL_AGGREGATION_ALGORITHM = "错误：非法聚合算法。";
  public static final String ILLEGAL_INTERPOLATION_ALGORITHM = "错误：非法插值算法。";

  // Util
  public static final String EXCEPTION_THE_PROVIDED_TIME_PRECISION_IS_HIGHER_THAN_THE_SYSTEM_S_TIME_PRECISION_MS_PLEASE_CHECK_YOUR_INPUT_92667537 =
      "提供的时间精度高于系统时间精度（ms）。请检查输入。";
  public static final String EXCEPTION_THE_PROVIDED_TIME_PRECISION_IS_HIGHER_THAN_THE_SYSTEM_S_TIME_PRECISION_US_PLEASE_CHECK_YOUR_INPUT_07596E70 =
      "提供的时间精度高于系统时间精度（us）。请检查输入。";

  // DWTUtil
  public static final String EXCEPTION_THE_DATA_VECTOR_SIZE_IS_LESS_THAN_WAVELET_COEFFICIENT_SIZE_AC6652FF =
      "数据向量大小小于 wavelet 系数大小。";

  // UDTFCluster
  public static final String EXCEPTION_TIME_SERIES_LENGTH_MUST_BE_AT_LEAST_L_GOT_322C35E3 =
      "时间序列长度必须至少为 l，实际为 ";
  public static final String EXCEPTION_NOT_ENOUGH_NON_OVERLAPPING_WINDOWS_GOT_192388D0 =
      "非重叠窗口数量不足，实际为 ";
  public static final String EXCEPTION_TIME_SERIES_LENGTH_MUST_BE_AT_LEAST_L_GOT_ARG_POINTS_L_ARG_8C796580 =
      "时间序列长度必须至少为 l，实际为 %d 个点，l=%d。";
  public static final String EXCEPTION_NOT_ENOUGH_NON_OVERLAPPING_WINDOWS_GOT_ARG_WINDOWS_NEED_AT_LEAST_K_ARG_9E42BA1F =
      "非重叠窗口数量不足，实际为 %d 个窗口，至少需要 k=%d。";

  // UDAFPatternMatch
  public static final String EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_MUST_BE_LONG_LONG_B2DEE922 =
      "非法参数，timePattern 必须为 long,long...";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_VALUEPATTERN_MUST_BE_DOUBLE_DOUBLE_BAD1419C =
      "非法参数，valuePattern 必须为 double,double...";

  // OnePassBucketizer
  public static final String EXCEPTION_CAN_T_PRODUCE_1EF5D1BB = "无法生成 ";
  public static final String EXCEPTION_CAN_T_PRODUCE_ARG_BUCKETS_FROM_AN_INPUT_SERIES_OF_ARG_ELEMENTS_D17D0135 =
      "无法生成 %d 个 bucket，输入序列包含 %d 个元素";

  // UDFEnvelopeAnalysis
  public static final String EXCEPTION_FAIL_TO_GET_DATA_TYPE_IN_ROW_8CD82629 =
      "获取该行数据类型失败，行时间戳为 ";

  // Parameter validation and utility exceptions added for UDF edge cases.
  public static final String EXCEPTION_PARAMETER_Q1_AND_Q3_SHOULD_BE_FINITE_AND_Q1_SHOULD_BE_SMALLER_THAN_Q3_EB122E6C = "参数 $q1$ 和 $q3$ 必须为有限值，且 $q1$ 必须小于 $q3$";
  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_FINITE_AND_LARGER_THAN_0_ECE1B163 = "参数 k 必须为有限且大于 0。";
  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_A_POSITIVE_INTEGER_62AC8458 = "参数 k 必须为正整数。";
  public static final String EXCEPTION_PARAMETER_WINDOW_SHOULD_BE_A_POSITIVE_INTEGER_54FB7DBB = "参数 window 必须为正整数。";
  public static final String EXCEPTION_METHOD_SHOULD_BE_DEFAULT_OR_SERIES_181EEECF = "method 必须为 default 或 series。";
  public static final String EXCEPTION_PARAMETER_R_SHOULD_BE_FINITE_AND_NON_NEGATIVE_4FFDF663 = "参数 r 必须为有限且非负。";
  public static final String EXCEPTION_PARAMETER_W_SHOULD_BE_A_POSITIVE_INTEGER_C6C838D2 = "参数 w 必须为正整数。";
  public static final String EXCEPTION_PARAMETER_S_SHOULD_BE_A_POSITIVE_INTEGER_B941BE85 = "参数 s 必须为正整数。";
  public static final String EXCEPTION_PARAMETER_LOWER_BOUND_AND_UPPER_BOUND_SHOULD_BE_FINITE_AND_LOWER_BOUND_SHOULD_BE_SMALLER_THAN_UPPER_BOUND_06A9FCA8 = "参数 lower_bound 和 upper_bound 必须为有限值，且 lower_bound 必须小于 upper_bound。";
  public static final String EXCEPTION_PARAMETER_LEN_SHOULD_BE_FINITE_AND_LARGER_THAN_0_F93F1EC9 = "参数 len 必须为有限且大于 0。";
  public static final String EXCEPTION_PARAMETER_THRESHOLD_SHOULD_BE_FINITE_AND_NON_NEGATIVE_93B393D7 = "参数 threshold 必须为有限且非负。";
  public static final String EXCEPTION_PARAMETER_P_SHOULD_BE_A_POSITIVE_INTEGER_D7914C8A = "参数 p 必须为正整数。";
  public static final String EXCEPTION_THRESHOLD_HAS_TO_BE_FINITE_AND_NON_NEGATIVE_45C26FD0 = "threshold 必须为有限且非负。";
  public static final String EXCEPTION_PARAMETER_END_SHOULD_BE_FINITE_AND_LARGER_THAN_START_A5FB7AEC = "参数 $end$ 必须为有限值且大于 $start$。";
  public static final String EXCEPTION_PARAMETER_MIN_AND_MAX_SHOULD_BE_FINITE_AND_MIN_SHOULD_BE_SMALLER_THAN_MAX_1EDB33AF = "参数 $min$ 和 $max$ 必须为有限值，且 $min$ 必须小于 $max$。";
  public static final String EXCEPTION_ERROR_BOUND_SHOULD_BE_FINITE_AND_NO_LESS_THAN_0_E2C80B2C = "误差界必须为有限且不小于 0。";
  public static final String EXCEPTION_PARAMETER_POINTS_SHOULD_BE_AT_LEAST_2_A4F55048 = "参数 points 至少为 2。";
  public static final String EXCEPTION_PARAMETER_AVG_IS_ILLEGAL_IT_SHOULD_BE_FINITE_D4B6B4FF = "参数 avg 无效，必须为有限值。";
  public static final String EXCEPTION_PARAMETER_SD_IS_ILLEGAL_IT_SHOULD_BE_FINITE_AND_LARGER_THAN_0_CCE0B275 = "参数 sd 无效，必须为有限且大于 0。";
  public static final String EXCEPTION_PARAMETER_WINDOW_SHOULD_BE_A_POSITIVE_DURATION_OR_A_POSITIVE_INTEGER_41E4F4DB = "参数 window 必须为正时长或正整数。";
  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_IN_0_INTEGER_MAX_VALUE_52F02FF6 = "窗口大小必须在 (0, Integer.MAX_VALUE] 范围内。";
  public static final String EXCEPTION_METHOD_SHOULD_BE_MEDIAN_MODE_OR_CLUSTER_7C3B0F56 = "method 必须为 Median、Mode 或 Cluster。";
  public static final String EXCEPTION_ILLEGAL_FILL_METHOD_45FB5556 = "填充方法无效。";
  public static final String EXCEPTION_PARAMETER_SIGMA_SHOULD_BE_FINITE_AND_LARGER_THAN_0_538FEDBA = "参数 $sigma$ 必须为有限且大于 0。";
  public static final String EXCEPTION_PARAMETER_MINSPEED_AND_MAXSPEED_SHOULD_BE_FINITE_AND_MINSPEED_SHOULD_BE_SMALLER_THAN_MAXSPEED_5998EA69 = "参数 $minSpeed$ 和 $maxSpeed$ 必须为有限值，且 $minSpeed$ 必须小于 $maxSpeed$。";
  public static final String EXCEPTION_PARAMETER_CENTER_SHOULD_BE_FINITE_21F289A3 = "参数 $center$ 必须为有限值。";
  public static final String EXCEPTION_METHOD_SHOULD_BE_SCREEN_OR_LSGREEDY_B5975D7A = "method 必须为 screen 或 lsgreedy。";
  public static final String EXCEPTION_COEF_SHOULD_BE_FINITE_DOUBLE_DOUBLE_WHEN_METHOD_IS_BLANK_F72B1092 = "method 为空时，coef 必须为有限的 double,double,...。";
  public static final String EXCEPTION_WAVELET_COEFFICIENTS_SHOULD_NOT_BE_EMPTY_2C78B047 = "Wavelet 系数不能为空。";
  public static final String EXCEPTION_WAVELET_COEFFICIENTS_SHOULD_BE_FINITE_D764C838 = "Wavelet 系数必须为有限值。";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_PATTERN_MUST_BE_FINITE_DOUBLE_DOUBLE_612DE434 = "非法参数，pattern 必须为有限的 double,double,...。";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_THRESHOLD_MUST_BE_A_FINITE_NON_NEGATIVE_NUMBER_1C438942 = "非法参数，threshold 必须为有限且非负数。";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_VALUEPATTERN_VALUES_MUST_BE_FINITE_FFD05AC9 = "非法参数，valuePattern 的值必须为有限数。";
  public static final String EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AND_HAS_TO_BE_A_VALID_REGULAR_EXPRESSION_751072ED = "regex 不能为空且必须是有效的正则表达式。";
  public static final String EXCEPTION_CAPACITY_SHOULD_BE_LARGER_THAN_0_055372C7 = "容量必须大于 0。";
  public static final String EXCEPTION_TIME_VALUE_SHOULD_BE_FINITE_A661DDB0 = "时间值必须为有限值。";
  public static final String EXCEPTION_INVALID_DATETIME_FORMAT_A3DC435A = "日期时间格式无效。";
  public static final String
      EXCEPTION_DTW_INPUT_EXCEEDS_THE_MAXIMUM_SUPPORTED_NUMBER_OF_DISTINCT_TIMESTAMPS_ARG_8EC7ACC3 =
          "DTW 输入的不同时间戳数量超过支持上限（%d）。";
  public static final String
      EXCEPTION_SPREAD_EXCEEDS_THE_SUPPORTED_OUTPUT_RANGE_FOR_THE_INPUT_TYPE_AF96EC95 =
          "Spread 超出该输入类型的输出范围。";

  private LibraryUdfMessages() {}

  public static final String EXCEPTION_CAN_T_OBTAIN_MAX_AREA_TRIANGLE_8BE13344 = "无法获取面积最大的三角形";

  public static final String EXCEPTION_THE_VALUE_OF_THE_INPUT_TIME_SERIES_IS_NOT_NUMERIC_02437974 =
      "输入时间序列的值不是数值。\n";

  public static final String EXCEPTION_TARGET_SHOULD_NOT_BE_EMPTY_1B2C02C6 = "target 不应为空";

  public static final String
      EXCEPTION_LIMIT_HAS_TO_BE_1_FOR_REPLACING_ALL_MATCHES_OR_NON_NEGATIVE_INTEGERS_FOR_LIMITED_TIMES_30768594 =
          "limit 必须为 -1（替换所有匹配项）或非负整数（限制替换次数）。";

  public static final String
      EXCEPTION_OFFSET_HAS_TO_BE_NON_NEGATIVE_TO_SKIP_FIRST_SEVERAL_MATCHES_2284C622 =
          "offset 必须为非负数，以跳过前几个匹配项。";

  public static final String EXCEPTION_REGEXP_HAS_TO_BE_A_VALID_REGULAR_EXPRESSION_FA012C63 =
      "regexp 必须为有效的正则表达式。";

  public static final String
      EXCEPTION_INDEX_MUST_A_NON_NEGATIVE_INTEGER_TO_FETCH_SPLIT_RESULTS_OR_1_TO_GET_LENGTH_ABAF4445 =
          "index 必须为非负整数（获取拆分结果）或 -1（获取长度）。";

  public static final String EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AED1BC73 = "regex 不应为空";

  public static final String EXCEPTION_GROUP_INDEX_HAS_TO_BE_A_NON_NEGATIVE_INTEGER_A1B9B0F2 =
      "分组索引必须为非负整数。";

  public static final String EXCEPTION_GAP_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_EDAA139C =
      "gap 应为时间间隔，单位为 ms、s、m、h。";

  public static final String
      EXCEPTION_LENGTH_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_BE421588 =
          "length 应为时间间隔，单位为 ms、s、m、h。";

  public static final String
      EXCEPTION_PARAMETER_COMPUTE_IS_ILLEGAL_PLEASE_USE_BATCH_FOR_DEFAULT_OR_STREAM_C46DD729 =
          "参数 \"compute\" 无效。请使用 \"batch\"（默认）或 \"stream\"。";

  public static final String EXCEPTION_PARAMETER_SD_IS_ILLEGAL_IT_SHOULD_BE_LARGER_THAN_0_61264233 =
      "参数 \"sd\" 无效，应大于 0。";

  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_A_POSITIVE_INTEGER_AF4CCC06 =
      "窗口大小应为正整数。";

  public static final String EXCEPTION_ERROR_BOUND_SHOULD_BE_NO_LESS_THAN_0_1C260253 =
      "误差界限应不小于 0。";

  public static final String EXCEPTION_METHOD_IS_ILLEGAL_4B26E375 = "方法无效。";

  public static final String EXCEPTION_OUTPUT_TYPE_IS_INVALID_75CA99CF = "输出类型无效。";

  public static final String EXCEPTION_K_SHOULD_BE_A_POSITIVE_INTEGER_8B9C3E96 = "k 应为正整数。";

  public static final String EXCEPTION_ILLEGAL_SAMPLING_METHOD_4E8BB494 = "采样方法无效。";

  public static final String
      EXCEPTION_GAP_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_D_0B4CA46A =
          "gap 应为时间间隔，单位为 ms、s、m、h、d。";

  public static final String EXCEPTION_AGGR_SHOULD_BE_MIN_MAX_MEAN_MEDIAN_FIRST_LAST_3588D6DE =
      "aggr 应为 min、max、mean、median、first、last。";

  public static final String
      EXCEPTION_START_SHOULD_CONFORM_TO_THE_FORMAT_YYYY_MM_DD_HH_MM_SS_3FAAA2A2 =
          "start 应符合格式 yyyy-MM-dd HH:mm:ss。";

  public static final String
      EXCEPTION_END_SHOULD_CONFORM_TO_THE_FORMAT_YYYY_MM_DD_HH_MM_SS_F7135FE6 =
          "end 应符合格式 yyyy-MM-dd HH:mm:ss。";

  public static final String
      EXCEPTION_PARAMETER_LAG_SHOULD_BE_AN_POSITIVE_INTEGER_OR_0_FOR_DEFAULT_VALUE_2401EAB3 =
          "参数 $lag$ 应为正整数，或使用 '0' 表示默认值。";

  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_LARGER_THAN_0_F4C2184C = "窗口大小应大于 0。";

  public static final String EXCEPTION_PARAMETER_MIN_SHOULD_BE_SMALLER_THAN_MAX_91D250E1 =
      "参数 $min$ 应小于 $max$。";

  public static final String EXCEPTION_PARAMETER_COUNT_SHOULD_BE_LARGER_THAN_0_8E8FFF68 =
      "参数 $count$ 应大于 0";

  public static final String
      EXCEPTION_PARAMETER_END_SHOULD_BE_LARGER_THAN_OR_EQUAL_TO_START_FBDBED0B =
          "参数 $end$ 应大于或等于 $start$";

  public static final String
      EXCEPTION_ERROR_HAS_TO_BE_GREATER_THAN_OR_EQUAL_TO_0_AND_LESS_THAN_1_2A840865 =
          "error 必须大于或等于 0 且小于 1。";

  public static final String
      EXCEPTION_UNKNOWN_TIME_UNIT_INPUT_SUPPORTED_UNITS_ARE_NS_US_MS_S_M_H_D_69C56AE2 =
          "输入的时间单位未知。支持的单位为 ns、us、ms、s、m、h、d。";

  public static final String EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_SIZE_MUST_LARGER_1_35FEDD60 =
      "参数无效，timePattern 的大小必须大于 1。";

  public static final String
      EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_VALUE_MUST_BE_IN_ASCENDING_ORDER_C07440BB =
          "参数无效，timePattern 的值必须按升序排列。";

  public static final String
      EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_SIZE_MUST_EQUALS_VALUEPATTERN_SIZE_00A547B1 =
          "参数无效，timePattern 与 valuePattern 的大小必须相等。";

  public static final String EXCEPTION_WINDOW_HAS_TO_BE_A_POSITIVE_INTEGER_4A4AC181 =
      "window 必须为正整数。";

  public static final String EXCEPTION_THRESHOLD_HAS_TO_BE_NON_NEGATIVE_4A7BED9A =
      "threshold 必须为非负数。";

  public static final String EXCEPTION_WPASS_SHOULD_BE_WITHIN_0_1_24771828 = "Wpass 应在 (0,1) 范围内。";

  public static final String
      EXCEPTION_INTERVAL_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_D_AF16953B =
          "interval 应为时间间隔，单位为 ms、s、m、h、d。";

  public static final String
      EXCEPTION_METHOD_NOT_SUPPORTED_PLEASE_INPUT_COEFFICIENT_AND_LEAVE_METHOD_BLANK_2D687DFE =
          "不支持此方法，请输入 coefficient 并将 method 留空。";

  public static final String EXCEPTION_LAYER_HAS_TO_BE_A_POSITIVE_INTEGER_43638533 =
      "layer 必须为正整数。";

  public static final String EXCEPTION_TYPE_SHOULD_BE_UNIFORM_OR_NONUNIFORM_DC4A47B1 =
      "Type 应为 'uniform' 或 'nonuniform'。";

  public static final String EXCEPTION_RESULT_SHOULD_BE_REAL_IMAG_ABS_OR_ANGLE_F16F02C8 =
      "Result 应为 'real'、'imag'、'abs' 或 'angle'。";

  public static final String EXCEPTION_COMPRESS_SHOULD_BE_WITHIN_0_1_263845C8 =
      "Compress 应在 (0,1] 范围内。";

  public static final String EXCEPTION_RESULT_SHOULD_BE_QUOTIENT_OR_REMAINDER_ABBEA7C4 =
      "Result 应为 'quotient' 或 'remainder'。";

  public static final String EXCEPTION_PARAMETER_SIGMA_SHOULD_BE_LARGER_THAN_0_48732F14 =
      "参数 $sigma$ 应大于 0。";

  public static final String EXCEPTION_PARAMETER_MINSPEED_SHOULD_BE_SMALLER_THAN_MAXSPEED_31BD6787 =
      "参数 $minSpeed$ 应小于 $maxSpeed$。";

  public static final String
      EXCEPTION_INVALID_TIME_UNIT_INPUT_SUPPORTED_UNITS_ARE_NS_US_MS_S_M_H_D_15CD3A00 =
          "输入的时间单位无效。支持的单位为 ns、us、ms、s、m、h、d。";

  public static final String EXCEPTION_PARAMETER_L_MUST_BE_A_POSITIVE_INTEGER_1DBBDE06 =
      "参数 l 必须为正整数。";

  public static final String EXCEPTION_PARAMETER_K_MUST_BE_AT_LEAST_2_D6C929C3 = "参数 k 必须至少为 2。";

  public static final String
      EXCEPTION_PARAMETER_METHOD_MUST_BE_ONE_OF_KMEANS_KSHAPE_MEDOIDSHAPE_1015186E =
          "参数 method 必须为 kmeans、kshape、medoidshape 之一。";

  public static final String EXCEPTION_PARAMETER_MAXITER_MUST_BE_A_POSITIVE_INTEGER_D64DD725 =
      "参数 maxiter 必须为正整数。";

  public static final String EXCEPTION_PARAMETER_OUTPUT_MUST_BE_LABEL_OR_CENTROID_153DFB81 =
      "参数 output 必须为 label 或 centroid。";

  public static final String EXCEPTION_PARAMETER_SAMPLE_RATE_MUST_BE_IN_0_1_79A35554 =
      "参数 sample_rate 必须在 (0, 1] 范围内。";

  public static final String
      EXCEPTION_MINLEN_SHOULD_BE_AN_INTEGER_GREATER_THAN_OR_EQUAL_TO_10_D160A79D =
          "minlen 应为大于或等于 10 的整数。";

  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_LARGER_THAN_0_9F12BFC9 = "参数 k 应大于 0。";

  public static final String EXCEPTION_PARAMETER_Q1_SHOULD_BE_SMALLER_THAN_Q3_74CEA186 =
      "参数 $q1$ 应小于 $q3$";

  public static final String EXCEPTION_CHARACTER_TO_BE_ESCAPED_IS_MISSING_C97FB1AB =
      "缺少待转义字符";

  public static final String EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE = "非法的分组引用";

  public static final String EXCEPTION_NAMED_CAPTURING_GROUP_IS_MISSING_TRAILING_5B98E9CA =
      "命名捕获组缺少右花括号 '}'";
  public static final String EXCEPTION_INVALID_ARGUMENTS_FOR_ARG_EXPECTED_ARG_08860FCB = "%s 的参数无效。应为 %s。";
  public static final String EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099 = "参数 %s 的值无效，函数为 %s。";
  public static final String EXCEPTION_FUNCTION_ARG_REQUIRES_STRICTLY_INCREASING_NON_NULL_TIMESTAMPS_IN_EACH_PARTITION_3C4D4D26 = "函数 %s 要求每个分区内的时间戳严格递增且非空。";
  public static final String EXCEPTION_FUNCTION_ARG_EXCEEDED_THE_LIMIT_OF_ARG_ARG_REDUCE_THE_INPUT_RANGE_OR_PARTITION_SIZE_0F0B5A27 = "函数 %s 超过了 %d %s 的上限。请缩小输入范围或分区大小。";
  public static final String EXCEPTION_CANNOT_EVALUATE_ARG_FOR_ARG_INPUT_ROWS_7CE48D1C = "无法计算 %s，输入行数为 %d。";
  public static final String EXCEPTION_DUPLICATE_TIMESTAMP_ARG_IN_ARG_GROUP_BY_ALL_DEVICE_KEYS_DBFCDF24 = "时间戳 %d 在 %s 中重复。请按全部设备键分组。";
  public static final String EXCEPTION_INVALID_SERIALIZED_STATE_FOR_ARG_ARG_BYTES_9F0EBF65 = "%s 的序列化状态无效（%d 字节）。";
  public static final String EXCEPTION_ROWS_DF347A37 = "行";
  public static final String EXCEPTION_CELLS_5C203840 = "单元格";
  public static final String EXCEPTION_OUTPUT_ROWS_1F73947F = "输出行";
  public static final String EXCEPTION_SAMPLES_6EF9161B = "样本";
  public static final String EXCEPTION_ARG_REQUIRES_BETWEEN_ARG_AND_ARG_VALUE_COLUMNS_31C5395D = "%s 需要 %d 到 %d 列输入值。";
  public static final String EXCEPTION_ARG_NEEDS_ONE_TIMESTAMP_OR_INT64_ORDERING_COLUMN_OUTSIDE_PARTITION_BY_E09FFD81 = "%s 需要一个不在 PARTITION BY 中的 TIMESTAMP 或 INT64 排序列。";
  public static final String EXCEPTION_ARG_REQUIRES_A_PARTITION_OF_AT_LEAST_ARG_SAMPLES_573976D3 = "%s 要求每个分区至少包含 %d 个样本。";
  public static final String EXCEPTION_INVALID_INPUT_SHAPE_OR_PARAMETER_COMBINATION_FOR_ARG_396272F6 = "%s 的输入形状或参数组合无效。";
  public static final String EXCEPTION_ARG_EXPECTS_NUMERIC_VALUES_AND_AN_EXPLICIT_TIMESTAMP_OR_INT64_TIME_ARGUMENT_F2735D07 = "%s 需要数值输入和显式的 TIMESTAMP 或 INT64 时间参数。";
  public static final String EXCEPTION_ARG_REQUIRES_A_CONSTANT_FLAG_WITHIN_A_GROUP_F211881C = "%s 要求同一组内的标志参数保持不变。";
  public static final String EXCEPTION_ARG_CANNOT_USE_PARTITION_COLUMN_ARG_AS_AN_OUTPUT_COLUMN_23896A53 = "%s 不能将分区列 %s 用作输出列。";
  public static final String EXCEPTION_FUNCTION_ARG_REQUIRES_EXACTLY_ARG_VALUE_COLUMNS_BUT_GOT_ARG_54137F37 = "函数 %s 需要 %d 个值列，实际有 %d 个。";
  public static final String EXCEPTION_LSGREEDY_DID_NOT_CONVERGE_WITHIN_ARG_UPDATES_CHECK_CENTER_AND_SIGMA_OR_REDUCE_THE_INPUT_RANGE_EDC9089E = "LsGreedy 在 %d 次更新内未收敛。请检查 center 和 sigma，或缩小输入范围。";
  public static final String EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_MIN_SPEED_AND_MAX_SPEED_WHEN_SPEEDS_VARY_BUT_THEIR_MAD_IS_WITHIN_ROUNDING_ERROR_EA8A0A3D = "速度存在变化但其 MAD 在舍入误差范围内时，valuerepair 需要显式指定 MIN_SPEED 和 MAX_SPEED。";
  public static final String EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_SIGMA_WHEN_THE_MAD_OF_SPEED_CHANGES_IS_WITHIN_ROUNDING_ERROR_EFA49B69 = "速度变化量的 MAD 在舍入误差范围内时，valuerepair 需要显式指定 SIGMA。";
}
