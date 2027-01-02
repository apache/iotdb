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

package org.apache.iotdb.rpc.i18n;

public final class RpcMessages {

  // TElasticFramedTransport - FrameError
  public static final String FRAME_ERROR_HTTP_REQUEST =
      "Singular frame size (%d) detected, you may be sending HTTP GET/POST%s "
          + "requests to the Thrift-RPC port, please confirm that you are using the right port";
  public static final String FRAME_ERROR_TLS_REQUEST =
      "Singular frame size (%d) detected, you may be sending TLS ClientHello "
          + "requests%s to the Non-SSL Thrift-RPC port, please confirm that you are using "
          + "the right configuration";
  public static final String FRAME_ERROR_NEGATIVE_FRAME_SIZE =
      "Read a negative frame size (%d)%s!";
  public static final String FRAME_ERROR_FRAME_SIZE_EXCEEDED =
      "Frame size (%d) larger than protect max size (%d)%s!";
  public static final String
      EXCEPTION_FRAME_SIZE_ARG_EXCEEDS_THE_MAXIMUM_SUPPORTED_MESSAGE_SIZE_E83C0952 =
      "Frame size (%d) exceeds the maximum supported message size!";
  public static final String FRAME_ERROR_STRING_LENGTH_EXCEEDED =
      "String length (%d) larger than protect max size (%d)%s!";
  public static final String
      EXCEPTION_REQUIRED_READ_SIZE_ARG_EXCEEDS_REMAINING_FRAME_SIZE_ARG_ARG_9C0541EE =
          "Required read size (%d) exceeds remaining frame size (%d)%s!";

  // TElasticFramedTransport - SSL
  public static final String NON_SSL_TO_SSL_PORT =
      "You may be sending non-SSL requests"
          + "%s to the SSL-enabled Thrift-RPC port, please confirm that you are "
          + "using the right configuration";

  // ConfigurableTByteBuffer
  public static final String UNEXPECTED_END_OF_INPUT = "Unexpected end of input buffer";
  public static final String NOT_ENOUGH_ROOM_IN_OUTPUT = "Not enough room in output buffer";

  // BaseRpcTransportFactory
  public static final String COULD_NOT_LOAD_KEYSTORE =
      "Could not load keystore or truststore file";

  // AutoResizingBuffer
  public static final String AUTO_RESIZING_BUFFER_ALLOCATE_INTERRUPTED =
      "AutoResizingBuffer was interrupted while allocating %d bytes";
  public static final String AUTO_RESIZING_BUFFER_ALLOCATE_FAILED =
      "AutoResizingBuffer failed to allocate %d bytes after %d retries";

  // IoTDBRpcDataSet / IoTDBJDBCDataSet
  public static final String CLOSE_OPERATION_SERVER_ERROR =
      "Error occurs for close operation in server side because ";
  public static final String CLOSE_OPERATION_CONNECTION_ERROR =
      "Error occurs when connecting to server for close operation ";
  public static final String DATASET_ALREADY_CLOSED = "This DataSet is already closed";
  public static final String COLUMN_INDEX_SHOULD_START_FROM_1 =
      "column index should start from 1";
  public static final String COLUMN_INDEX_OUT_OF_RANGE =
      "column index %d out of range %d";
  public static final String UNKNOWN_COLUMN_NAME = "Unknown column name: ";
  public static final String NO_RECORD_REMAINS = "No record remains";
  public static final String CANNOT_READ_BOOLEAN_FROM_TIME_COLUMN =
      "Cannot read boolean from time column";
  public static final String CANNOT_READ_DOUBLE_FROM_TIME_COLUMN =
      "Cannot read double from time column";
  public static final String CANNOT_READ_FLOAT_FROM_TIME_COLUMN =
      "Cannot read float from time column";
  public static final String CANNOT_READ_INT32_FROM_TIME_COLUMN =
      "Cannot read int32 from time column";
  public static final String CANNOT_READ_BINARY_FROM_TIME_COLUMN =
      "Cannot read binary from time column";
  public static final String CANNOT_READ_VARIANT_FROM_TIME_COLUMN_A47B670D =
      "Cannot read variant from time column";
  public static final String CANNOT_CLOSE_DATASET =
      "Cannot close dataset, because of network connection: {} ";

  // RpcUtils
  public static final String UNKNOWN_TIME_PRECISION = "Unknown time precision: ";
  public static final String UNKNOWN_TIME_FACTOR = "Unknown time factor: ";

  // PreparedParameterSerde
  public static final String FAILED_TO_SERIALIZE_PARAMETERS =
      "Failed to serialize parameters";
  public static final String INVALID_PARAMETER_COUNT = "Invalid parameter count: ";
  public static final String UNSUPPORTED_TYPE = "Unsupported type: ";

  // SynchronizedHandler
  public static final String ERROR_IN_CALLING_METHOD = "Error in calling method ";

  // Shared fragments
  public static final String EMPTY_MESSAGE = "";
  public static final String REMOTE_ADDRESS_PREFIX = " from ";

  private RpcMessages() {}
  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_SIZE_COLUMNINDEX2TSBLOCKCOLUMNINDEXLIST_ARG_DOESN_T_EQUAL_SIZE_COLUMNNAMELIST_ARG_F1209A2B = "Size of columnIndex2TsBlockColumnIndexList %s doesn't equal to size of columnNameList %s.";
  public static final String EXCEPTION_CANNOT_FETCH_RESULT_SERVER_BECAUSE_NETWORK_CONNECTION_ARG_24BE1326 = "Cannot fetch result from server, because of network connection: {} ";
  public static final String EXCEPTION_ARG_ARG_046AFB8B = "%d: %s";
  public static final String EXCEPTION_LATER_REQUEST_SAME_GROUP_WILL_REDIRECTED_0A61CB0B = "later request in same group will be redirected to ";
  public static final String EXCEPTION_NO_SUPPORTED_KEYSTORE_OR_TRUSTSTORE_TYPE_IS_AVAILABLE_B6EA1528 =
      "No supported keystore or truststore type is available";
  public static final String EXCEPTION_FAILED_TO_LOAD_KEYSTORE_OR_TRUSTSTORE_FILE_F3306313 =
      "Failed to load keystore or truststore file";
  public static final String EXCEPTION_KEYSTORE_OR_TRUSTSTORE_FILE_NOT_FOUND_5A6845B2 =
      "keystore or truststore file not found: ";

  public static final String EXCEPTION_MULTIPLE_ERROR_OCCUR_MESSAGES_75A34A00 =
      "Multiple error occur, messages: ";

  public static final String EXCEPTION_THE_VALUE_GOT_BY_ARG_COLUMN_NAME_IS_NULL_65408BDE =
      "The value got by %s (column name) is NULL.";

  public static final String EXCEPTION_DATA_TYPE_ARG_IS_NOT_SUPPORTED_31213160 =
      "Data type %s is not supported.";

  public static final String EXCEPTION_EMPTY_FRAGMENT_RECEIVED_WHEN_ASSEMBLING_A_CHUNKED_QUERY_RESULT_03A0EF39 =
      "Empty fragment received when assembling a chunked query result";
  public static final String
      EXCEPTION_FRAGMENT_OFFSET_ARG_DOES_NOT_MATCH_THE_ACCUMULATED_LENGTH_ARG_1EB45347 =
          "Fragment offset %d does not match the accumulated length %d";
  public static final String EXCEPTION_MISSING_TOTALLENGTH_FOR_THE_FIRST_FRAGMENT_OF_A_CHUNKED_TSBLOCK_1D11374F =
      "Missing totalLength for the first fragment of a chunked TsBlock";
  public static final String
      EXCEPTION_ASSEMBLED_FRAGMENT_LENGTH_ARG_DOES_NOT_MATCH_THE_TOTAL_LENGTH_ARG_925DCB15 =
          "Assembled fragment length %d does not match the total length %d";

  public static final String EXCEPTION_INVALID_BUFFER_SIZE_ARG_5131C6CA =
      "Invalid buffer size: %d";

  public static final String EXCEPTION_WRITE_BUFFER_SIZE_ARG_LARGER_THAN_MAXIMUM_BUFFER_SIZE_ARG_C0A47F3D =
      "Write buffer size (%d) larger than maximum buffer size (%d)!";

  public static final String EXCEPTION_INVALID_COMPRESSION_BUFFER_SIZE_ARG_D677543D =
      "Invalid compression buffer size: %d";

  public static final String EXCEPTION_SERIALIZED_FRAME_SIZE_IS_AT_LEAST_ARG_BYTES_EXCEEDING_THE_MAXIMUM_JAVA_ARRAY_SIZE_OF_ARG_BYTES_E21E05CA =
      "Serialized frame size is at least %d bytes, exceeding the maximum Java array size of %d bytes.";

  public static final String EXCEPTION_SERIALIZED_FRAME_SIZE_IS_AT_LEAST_ARG_BYTES_EXCEEDING_THE_CONFIGURED_THRIFT_MAX_FRAME_SIZE_OF_ARG_BYTES_1CDD4BB9 =
      "Serialized frame size is at least %d bytes, exceeding the configured Thrift max frame size of %d bytes.";

  public static final String EXCEPTION_SERIALIZED_FRAME_SIZE_IS_AT_LEAST_ARG_BYTES_EXCEEDING_THE_MAXIMUM_JAVA_ARRAY_SIZE_OF_ARG_BYTES_TO_ARG_6F166F0C =
      "Serialized frame size is at least %d bytes, exceeding the maximum Java array size of %d bytes to %s.";

  public static final String EXCEPTION_SERIALIZED_FRAME_SIZE_IS_AT_LEAST_ARG_BYTES_EXCEEDING_THE_CONFIGURED_THRIFT_MAX_FRAME_SIZE_OF_ARG_BYTES_TO_ARG_7EF64898 =
      "Serialized frame size is at least %d bytes, exceeding the configured Thrift max frame size of %d bytes to %s.";

  public static final String EXCEPTION_CANNOT_READ_VARIANT_FROM_A_COLUMN_OF_TYPE_ARG_EDA6D907 =
      "Cannot read VARIANT from a column of type %s.";
}
