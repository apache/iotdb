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
  public static final String NO_SUCH_DATA_TYPE = "No such kind of data type.";

  // UDTFLOF
  public static final String EXCEPTION_LOF_WORKING_MEMORY_EXCEEDS_THE_64_MIB_LIMIT_A21CB57F =
      "LOF working memory exceeds the 64 MiB limit.";
  public static final String
      EXCEPTION_LOF_SERIES_CALCULATION_EXCEEDS_THE_256_MI_DISTANCE_COORDINATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_048BA136 =
          "LOF series calculation exceeds the 256 Mi distance-coordinate operation limit per access window.";
  public static final String
      EXCEPTION_LOF_NEIGHBOR_GRAPH_EXCEEDS_THE_64_MIB_WORKING_MEMORY_LIMIT_7BF9B997 =
          "LOF neighbor graph exceeds the 64 MiB working-memory limit.";
  public static final String
      EXCEPTION_LOF_CALCULATION_EXCEEDS_THE_256_MI_DISTANCE_COORDINATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_8FBB65B4 =
          "LOF calculation exceeds the 256 Mi distance-coordinate operation limit per access window.";
  public static final String
      EXCEPTION_LOF_CALCULATION_EXCEEDS_THE_128_MI_NEIGHBOR_HEAP_UPDATE_OPERATION_LIMIT_PER_ACCESS_WINDOW_B6DF8A7C =
          "LOF calculation exceeds the 128 Mi neighbor-heap update-operation limit per access window.";
  public static final String FAIL_TO_GET_LOF = "Fail to get LOF ";

  // TimeSeriesQuality, ValueRepair
  public static final String AT_LEAST_TWO_NON_NAN_VALUES_NEEDED =
      "At least two non-NaN values are needed";

  // dmatch/util/CrossCorrelation, dprofile/util/CrossCorrelation, dprofile/util/Segment, Util
  public static final String UTILITY_CLASS = "Utility class";

  // LinearRegression
  public static final String EMPTY_INPUT_ARRAYS = "Empty input array(s).";
  public static final String DIFFERENT_INPUT_ARRAY_LENGTH = "Different input array length.";
  public static final String INPUT_SERIES_SHOULD_BE_LONGER_THAN_1 =
      "Input series should be longer than 1.";
  public static final String ALL_INPUT_X_ARE_SAME = "All input x are same.";

  // Util
  public static final String FAIL_TO_GET_DATA_TYPE_IN_ROW = "Fail to get data type in row ";

  // CircularQueue, LongCircularQueue, DoubleCircularQueue, BooleanCircularQueue
  public static final String QUEUE_IS_EMPTY = "Error: Queue is Empty!";

  // UDTFValueFill, UDTFTimestampRepair, UDTFValueRepair
  public static final String ILLEGAL_METHOD = "Illegal method";
  public static final String ILLEGAL_METHOD_WITH_DOT = "Illegal method.";
  public static final String INVALID_TIME_FORMAT_FOR_INTERVAL = "Invalid time format for interval.";

  // ARFill
  public static final String CANNOT_FIT_AR1_MODEL =
      "Cannot fit AR(1) model. Please try another method.";

  // ValueFill
  public static final String ALL_VALUES_ARE_NAN = "All values are NaN";

  // UDFEnvelopeAnalysis
  public static final String EXCEPTION_THE_PARAM_FREQUENCY_MUST_BE_GREATER_THAN_0_45820CF9 =
      "The param 'frequency' must be greater than 0.";
  public static final String EXCEPTION_THE_PARAM_AMPLIFICATION_MUST_BE_GREATER_THAN_OR_EQUAL_TO_1_D64050EB =
      "The param 'amplification' must be greater than or equal to 1.";
  public static final String UNSUPPORTED_TIME_UNIT = "Unsupported time unit.";

  // UDTFAR
  public static final String ILLEGAL_INPUT = "Illegal input.";

  // UDTFDeconv
  public static final String DIVIDED_BY_ZERO = "Divided by zero.";

  // DWTUtil
  public static final String DATA_VECTOR_SIZE_NOT_POWER_OF_2 =
      "The data vector size is not a power of 2.";

  // UDTFCluster
  public static final String UNSUPPORTED_METHOD = "Unsupported method: ";

  // FFTUtil
  public static final String ITS_IMPOSSIBLE = "It's impossible";

  // KShape, MedoidShape, KMeans
  public static final String SAMPLES_MUST_BE_NON_EMPTY = "samples must be non-empty.";
  public static final String K_MUST_SATISFY_RANGE = "k must satisfy 2 <= k <= samples.length.";
  public static final String MAX_ITERATIONS_MUST_BE_AT_LEAST_1 =
      "maxIterations must be at least 1.";
  public static final String SAMPLE_DIMENSION_MUST_BE_POSITIVE =
      "sample dimension must be positive.";
  public static final String ALL_SAMPLES_MUST_HAVE_SAME_LENGTH =
      "All samples must have the same length.";

  // MedoidShape
  public static final String SAMPLE_RATE_MUST_BE_IN_RANGE = "sampleRate must be in (0, 1].";
  public static final String FAST_KSHAPE_EMPTY_CANDIDATE_POOL =
      "fastKShape: empty candidate pool.";
  public static final String FAST_KSHAPE_NO_CANDIDATE_SELECTED =
      "fastKShape: no candidate selected.";
  public static final String K_MUST_BE_AT_LEAST_2 = "k must be at least 2.";
  public static final String K_MUST_NOT_EXCEED_SAMPLES = "k must not exceed the number of samples.";

  // UDAFPatternMatch, UDAFDTWMatch
  public static final String UNSUPPORTED_DATATYPE = "Unsupported datatype %s";

  // ExactOrderStatistics
  public static final String EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_B411C29E =
      "Unsupported data type: %s";

  // UDAFQuantile
  public static final String EXCEPTION_UNSUPPORTED_DATA_TYPE_A8CA7BE7 = "Unsupported data type";
  public static final String EXCEPTION_SIZE_K_HAS_TO_BE_GREATER_THAN_OR_EQUAL_TO_100_C514D1C3 =
      "Size K has to be greater than or equal to 100.";
  public static final String EXCEPTION_RANK_HAS_TO_BE_GREATER_THAN_0_AND_LESS_THAN_OR_EQUAL_TO_1_0F16AF94 =
      "rank has to be greater than 0 and less than or equal to 1.";

  // LinearScale
  public static final String DOMAIN_START_MUST_BE_LESS_THAN_DOMAIN_END =
      "domainStart must be less than domainEnd";
  public static final String VALUE_OUT_OF_DOMAIN_RANGE = "Value out of domain range";

  // MADSketch
  public static final String NO_VALUES_IN_TIME_SERIES = "No values in the time series";

  // UDAFMad
  public static final String
      EXCEPTION_MAD_SKETCH_CANNOT_PRODUCE_A_RESULT_WITH_THE_GIVEN_ERROR_PLEASE_RETRY_WITH_A_SMALLER_ERROR_OR_USE_ERROR_0_FOR_THE_EXACT_RESULT_E168B5FE =
          "MAD sketch cannot produce a result with the given error. Please retry with a smaller"
              + " 'error', or use 'error'=0 for the exact result.";

  // SlidingCollector
  public static final String COMBINING_NOT_POSSIBLE = "Combining not possible";

  // Resampler
  public static final String ILLEGAL_AGGREGATION_ALGORITHM =
      "Error: Illegal Aggregation Algorithm.";
  public static final String ILLEGAL_INTERPOLATION_ALGORITHM =
      "Error: Illegal Interpolation Algorithm.";

  // Util
  public static final String EXCEPTION_THE_PROVIDED_TIME_PRECISION_IS_HIGHER_THAN_THE_SYSTEM_S_TIME_PRECISION_MS_PLEASE_CHECK_YOUR_INPUT_92667537 =
      "The provided time precision is higher than the system's time precision (ms). Please check your input.";
  public static final String EXCEPTION_THE_PROVIDED_TIME_PRECISION_IS_HIGHER_THAN_THE_SYSTEM_S_TIME_PRECISION_US_PLEASE_CHECK_YOUR_INPUT_07596E70 =
      "The provided time precision is higher than the system's time precision (us). Please check your input.";

  // DWTUtil
  public static final String EXCEPTION_THE_DATA_VECTOR_SIZE_IS_LESS_THAN_WAVELET_COEFFICIENT_SIZE_AC6652FF =
      "The data vector size is less than wavelet coefficient size.";

  // UDTFCluster
  public static final String EXCEPTION_TIME_SERIES_LENGTH_MUST_BE_AT_LEAST_L_GOT_322C35E3 =
      "Time series length must be at least l; got ";
  public static final String EXCEPTION_NOT_ENOUGH_NON_OVERLAPPING_WINDOWS_GOT_192388D0 =
      "Not enough non-overlapping windows: got ";
  public static final String EXCEPTION_TIME_SERIES_LENGTH_MUST_BE_AT_LEAST_L_GOT_ARG_POINTS_L_ARG_8C796580 =
      "Time series length must be at least l; got %d points, l=%d.";
  public static final String EXCEPTION_NOT_ENOUGH_NON_OVERLAPPING_WINDOWS_GOT_ARG_WINDOWS_NEED_AT_LEAST_K_ARG_9E42BA1F =
      "Not enough non-overlapping windows: got %d windows, need at least k=%d.";

  // UDAFPatternMatch
  public static final String EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_MUST_BE_LONG_LONG_B2DEE922 =
      "Illegal parameter, timePattern must be long,long...";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_VALUEPATTERN_MUST_BE_DOUBLE_DOUBLE_BAD1419C =
      "Illegal parameter, valuePattern must be double,double...";

  // OnePassBucketizer
  public static final String EXCEPTION_CAN_T_PRODUCE_1EF5D1BB = "Can't produce ";
  public static final String EXCEPTION_CAN_T_PRODUCE_ARG_BUCKETS_FROM_AN_INPUT_SERIES_OF_ARG_ELEMENTS_D17D0135 =
      "Can't produce %d buckets from an input series of %d elements";

  // UDFEnvelopeAnalysis
  public static final String EXCEPTION_FAIL_TO_GET_DATA_TYPE_IN_ROW_8CD82629 =
      "Fail to get data type in row ";

  // Parameter validation and utility exceptions added for UDF edge cases.
  public static final String EXCEPTION_PARAMETER_Q1_AND_Q3_SHOULD_BE_FINITE_AND_Q1_SHOULD_BE_SMALLER_THAN_Q3_EB122E6C = "parameter $q1$ and $q3$ should be finite, and $q1$ should be smaller than $q3$";
  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_FINITE_AND_LARGER_THAN_0_ECE1B163 = "Parameter k should be finite and larger than 0.";
  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_A_POSITIVE_INTEGER_62AC8458 = "Parameter k should be a positive integer.";
  public static final String EXCEPTION_PARAMETER_WINDOW_SHOULD_BE_A_POSITIVE_INTEGER_54FB7DBB = "Parameter window should be a positive integer.";
  public static final String EXCEPTION_METHOD_SHOULD_BE_DEFAULT_OR_SERIES_181EEECF = "Method should be default or series.";
  public static final String EXCEPTION_PARAMETER_R_SHOULD_BE_FINITE_AND_NON_NEGATIVE_4FFDF663 = "Parameter r should be finite and non-negative.";
  public static final String EXCEPTION_PARAMETER_W_SHOULD_BE_A_POSITIVE_INTEGER_C6C838D2 = "Parameter w should be a positive integer.";
  public static final String EXCEPTION_PARAMETER_S_SHOULD_BE_A_POSITIVE_INTEGER_B941BE85 = "Parameter s should be a positive integer.";
  public static final String EXCEPTION_PARAMETER_LOWER_BOUND_AND_UPPER_BOUND_SHOULD_BE_FINITE_AND_LOWER_BOUND_SHOULD_BE_SMALLER_THAN_UPPER_BOUND_06A9FCA8 = "parameter \"lower_bound\" and \"upper_bound\" should be finite, and \"lower_bound\" should be smaller than \"upper_bound\".";
  public static final String EXCEPTION_PARAMETER_LEN_SHOULD_BE_FINITE_AND_LARGER_THAN_0_F93F1EC9 = "Parameter len should be finite and larger than 0.";
  public static final String EXCEPTION_PARAMETER_THRESHOLD_SHOULD_BE_FINITE_AND_NON_NEGATIVE_93B393D7 = "Parameter threshold should be finite and non-negative.";
  public static final String EXCEPTION_PARAMETER_P_SHOULD_BE_A_POSITIVE_INTEGER_D7914C8A = "Parameter p should be a positive integer.";
  public static final String EXCEPTION_THRESHOLD_HAS_TO_BE_FINITE_AND_NON_NEGATIVE_45C26FD0 = "threshold has to be finite and non-negative.";
  public static final String EXCEPTION_PARAMETER_END_SHOULD_BE_FINITE_AND_LARGER_THAN_START_A5FB7AEC = "parameter $end$ should be finite and larger than $start$";
  public static final String EXCEPTION_PARAMETER_MIN_AND_MAX_SHOULD_BE_FINITE_AND_MIN_SHOULD_BE_SMALLER_THAN_MAX_1EDB33AF = "parameter $min$ and $max$ should be finite, and $min$ should be smaller than $max$.";
  public static final String EXCEPTION_ERROR_BOUND_SHOULD_BE_FINITE_AND_NO_LESS_THAN_0_E2C80B2C = "Error bound should be finite and no less than 0.";
  public static final String EXCEPTION_PARAMETER_POINTS_SHOULD_BE_AT_LEAST_2_A4F55048 = "Parameter points should be at least 2.";
  public static final String EXCEPTION_PARAMETER_AVG_IS_ILLEGAL_IT_SHOULD_BE_FINITE_D4B6B4FF = "Parameter \"avg\" is illegal. It should be finite.";
  public static final String EXCEPTION_PARAMETER_SD_IS_ILLEGAL_IT_SHOULD_BE_FINITE_AND_LARGER_THAN_0_CCE0B275 = "Parameter \"sd\" is illegal. It should be finite and larger than 0.";
  public static final String EXCEPTION_PARAMETER_WINDOW_SHOULD_BE_A_POSITIVE_DURATION_OR_A_POSITIVE_INTEGER_41E4F4DB = "Parameter window should be a positive duration or a positive integer.";
  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_IN_0_INTEGER_MAX_VALUE_52F02FF6 = "Window size should be in (0, Integer.MAX_VALUE].";
  public static final String EXCEPTION_METHOD_SHOULD_BE_MEDIAN_MODE_OR_CLUSTER_7C3B0F56 = "Method should be Median, Mode, or Cluster.";
  public static final String EXCEPTION_ILLEGAL_FILL_METHOD_45FB5556 = "Illegal fill method.";
  public static final String EXCEPTION_PARAMETER_SIGMA_SHOULD_BE_FINITE_AND_LARGER_THAN_0_538FEDBA = "Parameter $sigma$ should be finite and larger than 0.";
  public static final String EXCEPTION_PARAMETER_MINSPEED_AND_MAXSPEED_SHOULD_BE_FINITE_AND_MINSPEED_SHOULD_BE_SMALLER_THAN_MAXSPEED_5998EA69 = "parameter $minSpeed$ and $maxSpeed$ should be finite, and $minSpeed$ should be smaller than $maxSpeed$.";
  public static final String EXCEPTION_PARAMETER_CENTER_SHOULD_BE_FINITE_21F289A3 = "Parameter $center$ should be finite.";
  public static final String EXCEPTION_METHOD_SHOULD_BE_SCREEN_OR_LSGREEDY_B5975D7A = "Method should be screen or lsgreedy.";
  public static final String EXCEPTION_COEF_SHOULD_BE_FINITE_DOUBLE_DOUBLE_WHEN_METHOD_IS_BLANK_F72B1092 = "coef should be finite double,double... when method is blank.";
  public static final String EXCEPTION_WAVELET_COEFFICIENTS_SHOULD_NOT_BE_EMPTY_2C78B047 = "Wavelet coefficients should not be empty.";
  public static final String EXCEPTION_WAVELET_COEFFICIENTS_SHOULD_BE_FINITE_D764C838 = "Wavelet coefficients should be finite.";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_PATTERN_MUST_BE_FINITE_DOUBLE_DOUBLE_612DE434 = "Illegal parameter, pattern must be finite double,double...";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_THRESHOLD_MUST_BE_A_FINITE_NON_NEGATIVE_NUMBER_1C438942 = "Illegal parameter, threshold must be a finite non-negative number.";
  public static final String EXCEPTION_ILLEGAL_PARAMETER_VALUEPATTERN_VALUES_MUST_BE_FINITE_FFD05AC9 = "Illegal parameter, valuePattern values must be finite.";
  public static final String EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AND_HAS_TO_BE_A_VALID_REGULAR_EXPRESSION_751072ED = "regex should not be empty and has to be a valid regular expression.";
  public static final String EXCEPTION_CAPACITY_SHOULD_BE_LARGER_THAN_0_055372C7 = "Capacity should be larger than 0.";
  public static final String EXCEPTION_TIME_VALUE_SHOULD_BE_FINITE_A661DDB0 = "Time value should be finite.";
  public static final String EXCEPTION_INVALID_DATETIME_FORMAT_A3DC435A = "Invalid datetime format.";
  public static final String
      EXCEPTION_DTW_INPUT_EXCEEDS_THE_MAXIMUM_SUPPORTED_NUMBER_OF_DISTINCT_TIMESTAMPS_ARG_8EC7ACC3 =
          "DTW input exceeds the maximum supported number of distinct timestamps (%d).";
  public static final String
      EXCEPTION_SPREAD_EXCEEDS_THE_SUPPORTED_OUTPUT_RANGE_FOR_THE_INPUT_TYPE_AF96EC95 =
          "Spread exceeds the supported output range for the input type.";

  private LibraryUdfMessages() {}

  public static final String EXCEPTION_CAN_T_OBTAIN_MAX_AREA_TRIANGLE_8BE13344 =
      "Can't obtain max area triangle";

  public static final String EXCEPTION_THE_VALUE_OF_THE_INPUT_TIME_SERIES_IS_NOT_NUMERIC_02437974 =
      "The value of the input time series is not numeric.\n";

  public static final String EXCEPTION_TARGET_SHOULD_NOT_BE_EMPTY_1B2C02C6 =
      "target should not be empty";

  public static final String
      EXCEPTION_LIMIT_HAS_TO_BE_1_FOR_REPLACING_ALL_MATCHES_OR_NON_NEGATIVE_INTEGERS_FOR_LIMITED_TIMES_30768594 =
          "limit has to be -1 for replacing all matches or non-negative integers for limited"
              + " times.";

  public static final String
      EXCEPTION_OFFSET_HAS_TO_BE_NON_NEGATIVE_TO_SKIP_FIRST_SEVERAL_MATCHES_2284C622 =
          "offset has to be non-negative to skip first several matches.";

  public static final String EXCEPTION_REGEXP_HAS_TO_BE_A_VALID_REGULAR_EXPRESSION_FA012C63 =
      "regexp has to be a valid regular expression.";

  public static final String
      EXCEPTION_INDEX_MUST_A_NON_NEGATIVE_INTEGER_TO_FETCH_SPLIT_RESULTS_OR_1_TO_GET_LENGTH_ABAF4445 =
          "index must a non-negative integer to fetch split results or -1 to get length.";

  public static final String EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AED1BC73 =
      "regex should not be empty";

  public static final String EXCEPTION_GROUP_INDEX_HAS_TO_BE_A_NON_NEGATIVE_INTEGER_A1B9B0F2 =
      "group index has to be a non-negative integer.";

  public static final String EXCEPTION_GAP_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_EDAA139C =
      "gap should be a time period whose unit is ms, s, m, h.";

  public static final String
      EXCEPTION_LENGTH_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_BE421588 =
          "length should be a time period whose unit is ms, s, m, h.";

  public static final String
      EXCEPTION_PARAMETER_COMPUTE_IS_ILLEGAL_PLEASE_USE_BATCH_FOR_DEFAULT_OR_STREAM_C46DD729 =
          "Parameter \"compute\" is illegal. Please use \"batch\" (for default) or \"stream\".";

  public static final String EXCEPTION_PARAMETER_SD_IS_ILLEGAL_IT_SHOULD_BE_LARGER_THAN_0_61264233 =
      "Parameter \"sd\" is illegal. It should be larger than 0.";

  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_A_POSITIVE_INTEGER_AF4CCC06 =
      "Window size should be a positive integer.";

  public static final String EXCEPTION_ERROR_BOUND_SHOULD_BE_NO_LESS_THAN_0_1C260253 =
      "Error bound should be no less than 0.";

  public static final String EXCEPTION_METHOD_IS_ILLEGAL_4B26E375 = "Method is illegal.";

  public static final String EXCEPTION_OUTPUT_TYPE_IS_INVALID_75CA99CF = "Output type is invalid.";

  public static final String EXCEPTION_K_SHOULD_BE_A_POSITIVE_INTEGER_8B9C3E96 =
      "k should be a positive integer.";

  public static final String EXCEPTION_ILLEGAL_SAMPLING_METHOD_4E8BB494 =
      "Illegal sampling method.";

  public static final String
      EXCEPTION_GAP_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_D_0B4CA46A =
          "gap should be a time period whose unit is ms, s, m, h, d.";

  public static final String EXCEPTION_AGGR_SHOULD_BE_MIN_MAX_MEAN_MEDIAN_FIRST_LAST_3588D6DE =
      "aggr should be min, max, mean, median, first, last.";

  public static final String
      EXCEPTION_START_SHOULD_CONFORM_TO_THE_FORMAT_YYYY_MM_DD_HH_MM_SS_3FAAA2A2 =
          "start should conform to the format yyyy-MM-dd HH:mm:ss.";

  public static final String
      EXCEPTION_END_SHOULD_CONFORM_TO_THE_FORMAT_YYYY_MM_DD_HH_MM_SS_F7135FE6 =
          "end should conform to the format yyyy-MM-dd HH:mm:ss.";

  public static final String
      EXCEPTION_PARAMETER_LAG_SHOULD_BE_AN_POSITIVE_INTEGER_OR_0_FOR_DEFAULT_VALUE_2401EAB3 =
          "Parameter $lag$ should be an positive integer, or '0' for default value.";

  public static final String EXCEPTION_WINDOW_SIZE_SHOULD_BE_LARGER_THAN_0_F4C2184C =
      "Window size should be larger than 0.";

  public static final String EXCEPTION_PARAMETER_MIN_SHOULD_BE_SMALLER_THAN_MAX_91D250E1 =
      "parameter $min$ should be smaller than $max$.";

  public static final String EXCEPTION_PARAMETER_COUNT_SHOULD_BE_LARGER_THAN_0_8E8FFF68 =
      "parameter $count$ should be larger than 0";

  public static final String
      EXCEPTION_PARAMETER_END_SHOULD_BE_LARGER_THAN_OR_EQUAL_TO_START_FBDBED0B =
          "parameter $end$ should be larger than or equal to $start$";

  public static final String
      EXCEPTION_ERROR_HAS_TO_BE_GREATER_THAN_OR_EQUAL_TO_0_AND_LESS_THAN_1_2A840865 =
          "error has to be greater than or equal to 0 and less than 1.";

  public static final String
      EXCEPTION_UNKNOWN_TIME_UNIT_INPUT_SUPPORTED_UNITS_ARE_NS_US_MS_S_M_H_D_69C56AE2 =
          "Unknown time unit input. Supported units are ns, us, ms, s, m, h, d.";

  public static final String EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_SIZE_MUST_LARGER_1_35FEDD60 =
      "Illegal parameter, timePattern size must larger 1.";

  public static final String
      EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_VALUE_MUST_BE_IN_ASCENDING_ORDER_C07440BB =
          "Illegal parameter, timePattern value must be in ascending order.";

  public static final String
      EXCEPTION_ILLEGAL_PARAMETER_TIMEPATTERN_SIZE_MUST_EQUALS_VALUEPATTERN_SIZE_00A547B1 =
          "Illegal parameter, timePattern size must equals valuePattern size.";

  public static final String EXCEPTION_WINDOW_HAS_TO_BE_A_POSITIVE_INTEGER_4A4AC181 =
      "window has to be a positive integer.";

  public static final String EXCEPTION_THRESHOLD_HAS_TO_BE_NON_NEGATIVE_4A7BED9A =
      "threshold has to be non-negative.";

  public static final String EXCEPTION_WPASS_SHOULD_BE_WITHIN_0_1_24771828 =
      "Wpass should be within (0,1).";

  public static final String
      EXCEPTION_INTERVAL_SHOULD_BE_A_TIME_PERIOD_WHOSE_UNIT_IS_MS_S_M_H_D_AF16953B =
          "interval should be a time period whose unit is ms, s, m, h, d.";

  public static final String
      EXCEPTION_METHOD_NOT_SUPPORTED_PLEASE_INPUT_COEFFICIENT_AND_LEAVE_METHOD_BLANK_2D687DFE =
          "Method not supported, please input coefficient and leave method blank.";

  public static final String EXCEPTION_LAYER_HAS_TO_BE_A_POSITIVE_INTEGER_43638533 =
      "layer has to be a positive integer.";

  public static final String EXCEPTION_TYPE_SHOULD_BE_UNIFORM_OR_NONUNIFORM_DC4A47B1 =
      "Type should be 'uniform' or 'nonuniform'.";

  public static final String EXCEPTION_RESULT_SHOULD_BE_REAL_IMAG_ABS_OR_ANGLE_F16F02C8 =
      "Result should be 'real', 'imag', 'abs' or 'angle'.";

  public static final String EXCEPTION_COMPRESS_SHOULD_BE_WITHIN_0_1_263845C8 =
      "Compress should be within (0,1].";

  public static final String EXCEPTION_RESULT_SHOULD_BE_QUOTIENT_OR_REMAINDER_ABBEA7C4 =
      "Result should be 'quotient' or 'remainder'.";

  public static final String EXCEPTION_PARAMETER_SIGMA_SHOULD_BE_LARGER_THAN_0_48732F14 =
      "Parameter $sigma$ should be larger than 0.";

  public static final String EXCEPTION_PARAMETER_MINSPEED_SHOULD_BE_SMALLER_THAN_MAXSPEED_31BD6787 =
      "parameter $minSpeed$ should be smaller than $maxSpeed$.";

  public static final String
      EXCEPTION_INVALID_TIME_UNIT_INPUT_SUPPORTED_UNITS_ARE_NS_US_MS_S_M_H_D_15CD3A00 =
          "Invalid time unit input. Supported units are ns, us, ms, s, m, h, d.";

  public static final String EXCEPTION_PARAMETER_L_MUST_BE_A_POSITIVE_INTEGER_1DBBDE06 =
      "Parameter l must be a positive integer.";

  public static final String EXCEPTION_PARAMETER_K_MUST_BE_AT_LEAST_2_D6C929C3 =
      "Parameter k must be at least 2.";

  public static final String
      EXCEPTION_PARAMETER_METHOD_MUST_BE_ONE_OF_KMEANS_KSHAPE_MEDOIDSHAPE_1015186E =
          "Parameter method must be one of: kmeans, kshape, medoidshape.";

  public static final String EXCEPTION_PARAMETER_MAXITER_MUST_BE_A_POSITIVE_INTEGER_D64DD725 =
      "Parameter maxiter must be a positive integer.";

  public static final String EXCEPTION_PARAMETER_OUTPUT_MUST_BE_LABEL_OR_CENTROID_153DFB81 =
      "Parameter output must be label or centroid.";

  public static final String EXCEPTION_PARAMETER_SAMPLE_RATE_MUST_BE_IN_0_1_79A35554 =
      "Parameter sample_rate must be in (0, 1].";

  public static final String
      EXCEPTION_MINLEN_SHOULD_BE_AN_INTEGER_GREATER_THAN_OR_EQUAL_TO_10_D160A79D =
          "minlen should be an integer greater than or equal to 10.";

  public static final String EXCEPTION_PARAMETER_K_SHOULD_BE_LARGER_THAN_0_9F12BFC9 =
      "Parameter k should be larger than 0.";

  public static final String EXCEPTION_PARAMETER_Q1_SHOULD_BE_SMALLER_THAN_Q3_74CEA186 =
      "parameter $q1$ should be smaller than $q3$";

  public static final String EXCEPTION_CHARACTER_TO_BE_ESCAPED_IS_MISSING_C97FB1AB =
      "character to be escaped is missing";

  public static final String EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE =
      "Illegal group reference";

  public static final String EXCEPTION_NAMED_CAPTURING_GROUP_IS_MISSING_TRAILING_5B98E9CA =
      "Named capturing group is missing trailing '}'";
  public static final String EXCEPTION_INVALID_ARGUMENTS_FOR_ARG_EXPECTED_ARG_08860FCB = "Invalid arguments for %s. Expected %s.";
  public static final String EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099 = "Invalid %s value for %s.";
  public static final String EXCEPTION_FUNCTION_ARG_REQUIRES_STRICTLY_INCREASING_NON_NULL_TIMESTAMPS_IN_EACH_PARTITION_3C4D4D26 = "Function %s requires strictly increasing, non-null timestamps in each partition.";
  public static final String EXCEPTION_FUNCTION_ARG_EXCEEDED_THE_LIMIT_OF_ARG_ARG_REDUCE_THE_INPUT_RANGE_OR_PARTITION_SIZE_0F0B5A27 = "Function %s exceeded the limit of %d %s. Reduce the input range or partition size.";
  public static final String EXCEPTION_CANNOT_EVALUATE_ARG_FOR_ARG_INPUT_ROWS_7CE48D1C = "Cannot evaluate %s for %d input rows.";
  public static final String EXCEPTION_DUPLICATE_TIMESTAMP_ARG_IN_ARG_GROUP_BY_ALL_DEVICE_KEYS_DBFCDF24 = "Duplicate timestamp %d in %s. Group by all device keys.";
  public static final String EXCEPTION_INVALID_SERIALIZED_STATE_FOR_ARG_ARG_BYTES_9F0EBF65 = "Invalid serialized state for %s (%d bytes).";
  public static final String EXCEPTION_ROWS_DF347A37 = "rows";
  public static final String EXCEPTION_CELLS_5C203840 = "cells";
  public static final String EXCEPTION_OUTPUT_ROWS_1F73947F = "output rows";
  public static final String EXCEPTION_SAMPLES_6EF9161B = "samples";
  public static final String EXCEPTION_ARG_REQUIRES_BETWEEN_ARG_AND_ARG_VALUE_COLUMNS_31C5395D = "%s requires between %d and %d value columns.";
  public static final String EXCEPTION_ARG_NEEDS_ONE_TIMESTAMP_OR_INT64_ORDERING_COLUMN_OUTSIDE_PARTITION_BY_E09FFD81 = "%s needs one TIMESTAMP or INT64 ordering column outside PARTITION BY.";
  public static final String EXCEPTION_ARG_REQUIRES_A_PARTITION_OF_AT_LEAST_ARG_SAMPLES_573976D3 = "%s requires a partition of at least %d samples.";
  public static final String EXCEPTION_INVALID_INPUT_SHAPE_OR_PARAMETER_COMBINATION_FOR_ARG_396272F6 = "Invalid input shape or parameter combination for %s.";
  public static final String EXCEPTION_ARG_EXPECTS_NUMERIC_VALUES_AND_AN_EXPLICIT_TIMESTAMP_OR_INT64_TIME_ARGUMENT_F2735D07 = "%s expects numeric values and an explicit TIMESTAMP or INT64 time argument.";
  public static final String EXCEPTION_ARG_REQUIRES_A_CONSTANT_FLAG_WITHIN_A_GROUP_F211881C = "%s requires a constant flag within a group.";
  public static final String EXCEPTION_ARG_CANNOT_USE_PARTITION_COLUMN_ARG_AS_AN_OUTPUT_COLUMN_23896A53 = "%s cannot use partition column %s as an output column.";
  public static final String EXCEPTION_FUNCTION_ARG_REQUIRES_EXACTLY_ARG_VALUE_COLUMNS_BUT_GOT_ARG_54137F37 = "Function %s requires exactly %d value columns, but got %d.";
  public static final String EXCEPTION_LSGREEDY_DID_NOT_CONVERGE_WITHIN_ARG_UPDATES_CHECK_CENTER_AND_SIGMA_OR_REDUCE_THE_INPUT_RANGE_EDC9089E = "LsGreedy did not converge within %d updates. Check center and sigma or reduce the input range.";
  public static final String EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_MIN_SPEED_AND_MAX_SPEED_WHEN_SPEEDS_VARY_BUT_THEIR_MAD_IS_WITHIN_ROUNDING_ERROR_EA8A0A3D = "valuerepair needs explicit MIN_SPEED and MAX_SPEED when speeds vary but their MAD is within rounding error.";
  public static final String EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_SIGMA_WHEN_THE_MAD_OF_SPEED_CHANGES_IS_WITHIN_ROUNDING_ERROR_EFA49B69 = "valuerepair needs explicit SIGMA when the MAD of speed changes is within rounding error.";
}
