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

package org.apache.iotdb.jdbc;

import org.apache.iotdb.jdbc.i18n.JdbcMessages;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.IoTDBRpcDataSet;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TSTracingInfo;

import org.apache.thrift.TException;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.lang3.ObjectUtils;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.rowset.serial.SerialBlob;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class IoTDBJDBCResultSet implements ResultSet {

  public static final String OBJECT_ERR_MSG =
      JdbcMessages.EXCEPTION_OBJECT_TYPE_ONLY_SUPPORT_GETSTRING_B4BD14B4;

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBJDBCResultSet.class);

  protected IoTDBStatement statement;
  protected SQLWarning warningChain = null;
  protected List<String> columnTypeList;
  protected IoTDBRpcDataSet ioTDBRpcDataSet;
  protected IoTDBTracingInfo ioTDBRpcTracingInfo;
  private String operationType = "";
  private List<String> columns = null;
  private List<String> sgColumns = null;
  private Charset charset = TSFileConfig.STRING_CHARSET;
  private String timeFormat = RpcUtils.DEFAULT_TIME_FORMAT;
  private final long queryId;
  private final int maxRows;
  private int rowsReturned;
  private boolean explicitlyClosed = false;

  @SuppressWarnings("squid:S107") // ignore Methods should not have too many parameters
  public IoTDBJDBCResultSet(
      IoTDBStatement statement,
      List<String> columnNameList,
      List<String> columnTypeList,
      Map<String, Integer> columnNameIndex,
      boolean ignoreTimeStamp,
      IClientRPCService.Iface client,
      String sql,
      long queryId,
      long sessionId,
      List<ByteBuffer> dataSet,
      TSTracingInfo tracingInfo,
      long timeout,
      boolean moreData,
      ZoneId zoneId,
      Charset charset,
      boolean tableModel,
      List<Integer> columnIndex2TsBlockColumnIndexList,
      boolean offsetSet,
      int offset,
      int totalLength)
      throws SQLException {
    this.queryId = queryId;
    this.maxRows = statement.getMaxRowsInternal();
    this.ioTDBRpcDataSet =
        new IoTDBRpcDataSet(
            sql,
            columnNameList,
            columnTypeList,
            columnNameIndex,
            ignoreTimeStamp,
            moreData,
            queryId,
            statement.getStmtId(),
            getResultSetClient(client, queryId),
            sessionId,
            dataSet,
            statement.getFetchSizeInternal(),
            timeout,
            zoneId,
            timeFormat,
            statement.getTimeFactor(),
            tableModel,
            columnIndex2TsBlockColumnIndexList,
            offsetSet,
            offset,
            totalLength);
    this.statement = statement;
    this.columnTypeList = columnTypeList;
    if (tracingInfo != null) {
      ioTDBRpcTracingInfo = new IoTDBTracingInfo();
      ioTDBRpcTracingInfo.setTsTracingInfo(tracingInfo);
    }
    this.charset = charset;
  }

  @SuppressWarnings("squid:S107") // ignore Methods should not have too many parameters
  public IoTDBJDBCResultSet(
      IoTDBStatement statement,
      List<String> columnNameList,
      List<String> columnTypeList,
      Map<String, Integer> columnNameIndex,
      boolean ignoreTimeStamp,
      IClientRPCService.Iface client,
      String sql,
      long queryId,
      long sessionId,
      List<ByteBuffer> dataSet,
      TSTracingInfo tracingInfo,
      long timeout,
      boolean moreData,
      ZoneId zoneId,
      Charset charset,
      boolean tableModel,
      List<Integer> columnIndex2TsBlockColumnIndexList)
      throws SQLException {
    this(
        statement,
        columnNameList,
        columnTypeList,
        columnNameIndex,
        ignoreTimeStamp,
        client,
        sql,
        queryId,
        sessionId,
        dataSet,
        tracingInfo,
        timeout,
        moreData,
        zoneId,
        charset,
        tableModel,
        columnIndex2TsBlockColumnIndexList,
        false,
        0,
        0);
  }

  @SuppressWarnings("squid:S107") // ignore Methods should not have too many parameters
  public IoTDBJDBCResultSet(
      Statement statement,
      List<String> columnNameList,
      List<String> columnTypeList,
      Map<String, Integer> columnNameIndex,
      boolean ignoreTimeStamp,
      IClientRPCService.Iface client,
      String sql,
      long queryId,
      long sessionId,
      List<ByteBuffer> dataSet,
      TSTracingInfo tracingInfo,
      long timeout,
      boolean moreData,
      ZoneId zoneId,
      boolean offsetSet,
      int offset,
      int totalLength)
      throws SQLException {
    this.queryId = queryId;
    this.ioTDBRpcDataSet =
        new IoTDBRpcDataSet(
            sql,
            columnNameList,
            columnTypeList,
            columnNameIndex,
            ignoreTimeStamp,
            moreData,
            queryId,
            ((IoTDBStatement) statement).getStmtId(),
            getResultSetClient(client, queryId),
            sessionId,
            dataSet,
            ((IoTDBStatement) statement).getFetchSizeInternal(),
            timeout,
            zoneId,
            timeFormat,
            ((IoTDBStatement) statement).getTimeFactor(),
            false,
            IntStream.range(0, columnNameList.size()).boxed().collect(Collectors.toList()),
            offsetSet,
            offset,
            totalLength);
    this.statement = (IoTDBStatement) statement;
    this.maxRows = this.statement.getMaxRowsInternal();
    this.columnTypeList = columnTypeList;
    if (tracingInfo != null) {
      ioTDBRpcTracingInfo = new IoTDBTracingInfo();
      ioTDBRpcTracingInfo.setTsTracingInfo(tracingInfo);
    }
  }

  @SuppressWarnings("squid:S107") // ignore Methods should not have too many parameters
  public IoTDBJDBCResultSet(
      Statement statement,
      List<String> columnNameList,
      List<String> columnTypeList,
      Map<String, Integer> columnNameIndex,
      boolean ignoreTimeStamp,
      IClientRPCService.Iface client,
      String sql,
      long queryId,
      long sessionId,
      List<ByteBuffer> dataSet,
      TSTracingInfo tracingInfo,
      long timeout,
      boolean moreData,
      ZoneId zoneId)
      throws SQLException {
    this(
        statement,
        columnNameList,
        columnTypeList,
        columnNameIndex,
        ignoreTimeStamp,
        client,
        sql,
        queryId,
        sessionId,
        dataSet,
        tracingInfo,
        timeout,
        moreData,
        zoneId,
        false,
        0,
        0);
  }

  private static IClientRPCService.Iface getResultSetClient(
      IClientRPCService.Iface client, long queryId) {
    return queryId == -1 ? null : client;
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    checkOpen();
    return JdbcWrapperUtils.isWrapperFor(this, iface);
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    checkOpen();
    return JdbcWrapperUtils.unwrap(this, iface);
  }

  @Override
  public boolean absolute(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void afterLast() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void beforeFirst() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void cancelRowUpdates() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void clearWarnings() throws SQLException {
    checkOpen();
    warningChain = null;
  }

  @Override
  public void close() throws SQLException {
    if (explicitlyClosed && ioTDBRpcDataSet.isClosed()) {
      return;
    }
    try {
      ioTDBRpcDataSet.close();
      statement.clearQueryId(queryId);
    } catch (StatementExecutionException e) {
      throw new SQLException(JdbcMessages.CLOSE_SERVER_SIDE_ERROR, e);
    } catch (TException e) {
      throw new SQLException(JdbcMessages.CLOSE_CONNECTING_ERROR, e);
    } finally {
      explicitlyClosed = true;
    }
  }

  @Override
  public void deleteRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public int findColumn(String columnName) throws SQLException {
    checkOpen();
    if (!ioTDBRpcDataSet.getColumnNameList().contains(columnName)) {
      throw new SQLException(
          String.format(JdbcMessages.EXCEPTION_UNKNOWN_COLUMN_NAME_ARG_F8369278, columnName));
    }
    return ioTDBRpcDataSet.findColumn(columnName);
  }

  @Override
  public boolean first() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Array getArray(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Array getArray(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public InputStream getAsciiStream(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public InputStream getAsciiStream(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
    return parseBigDecimal(getString(columnIndex));
  }

  @Override
  public BigDecimal getBigDecimal(String columnName) throws SQLException {
    return parseBigDecimal(getString(columnName));
  }

  private static BigDecimal parseBigDecimal(String value) throws SQLException {
    if (value == null) {
      return null;
    }
    try {
      return new BigDecimal(value);
    } catch (NumberFormatException e) {
      throw new SQLException(e.getMessage(), e);
    }
  }

  @Override
  public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
    try {
      if (scale < 0) {
        throw new IllegalArgumentException();
      }
      BigDecimal value = getBigDecimal(columnIndex);
      return value == null ? null : value.setScale(scale, RoundingMode.HALF_UP);
    } catch (IllegalArgumentException e) {
      throw new SQLException(e.getMessage(), e);
    }
  }

  @Override
  public BigDecimal getBigDecimal(String columnName, int scale) throws SQLException {
    return getBigDecimal(findColumn(columnName), scale);
  }

  @Override
  public InputStream getBinaryStream(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public InputStream getBinaryStream(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Blob getBlob(int arg0) throws SQLException {
    checkOpen();
    try {
      final TSDataType dataType = ioTDBRpcDataSet.getRowDataType(arg0);
      if (dataType == null) {
        return null;
      }

      if (dataType.equals(TSDataType.OBJECT)) {
        throw new SQLException(OBJECT_ERR_MSG);
      }
      Binary binary = ioTDBRpcDataSet.getBinary(arg0);
      if (ObjectUtils.isNotEmpty(binary)) {
        return new SerialBlob(binary.getValues());
      }
      return null;
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public Blob getBlob(String arg0) throws SQLException {
    checkOpen();
    try {
      final TSDataType dataType = ioTDBRpcDataSet.getRowDataType(arg0);
      if (dataType == null) {
        return null;
      }

      if (dataType.equals(TSDataType.OBJECT)) {
        throw new SQLException(OBJECT_ERR_MSG);
      }
      Binary binary = ioTDBRpcDataSet.getBinary(arg0);
      if (ObjectUtils.isNotEmpty(binary)) {
        return new SerialBlob(binary.getValues());
      }
      return null;
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public boolean getBoolean(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getBoolean(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public boolean getBoolean(String columnName) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getBoolean(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public byte getByte(int columnIndex) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public byte getByte(String columnName) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public byte[] getBytes(int columnIndex) throws SQLException {
    checkOpen();
    try {
      final TSDataType dataType = ioTDBRpcDataSet.getRowDataType(columnIndex);
      if (dataType == null) {
        return null;
      }

      if (dataType.equals(TSDataType.OBJECT)) {
        throw new SQLException(OBJECT_ERR_MSG);
      } else if (dataType.equals(TSDataType.BLOB)) {
        Binary binary = ioTDBRpcDataSet.getBinary(columnIndex);
        return binary == null ? null : binary.getValues();
      } else {
        String s = ioTDBRpcDataSet.getString(columnIndex);
        return s == null ? null : s.getBytes(charset);
      }
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public byte[] getBytes(String columnName) throws SQLException {
    checkOpen();
    try {
      final TSDataType dataType = ioTDBRpcDataSet.getRowDataType(columnName);
      if (dataType == null) {
        return null;
      }
      if (dataType.equals(TSDataType.OBJECT)) {
        throw new SQLException(OBJECT_ERR_MSG);
      } else if (dataType.equals(TSDataType.BLOB)) {
        Binary binary = ioTDBRpcDataSet.getBinary(columnName);
        return binary == null ? null : binary.getValues();
      } else {
        String s = ioTDBRpcDataSet.getString(columnName);
        return s == null ? null : s.getBytes(charset);
      }
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public Reader getCharacterStream(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Reader getCharacterStream(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Clob getClob(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Clob getClob(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public int getConcurrency() throws SQLException {
    checkOpen();
    return ResultSet.CONCUR_READ_ONLY;
  }

  @Override
  public String getCursorName() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Date getDate(int columnIndex) throws SQLException {
    int date = getInt(columnIndex);
    return wasNull() ? null : DateUtils.parseIntToDate(date);
  }

  @Override
  public Date getDate(String columnName) throws SQLException {
    return getDate(findColumn(columnName));
  }

  @Override
  public Date getDate(int arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Date getDate(String arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public double getDouble(int columnIndex) throws SQLException {
    checkOpen();
    try {
      if (TSDataType.FLOAT == ioTDBRpcDataSet.getDataType(columnIndex)) {
        return ioTDBRpcDataSet.getFloat(columnIndex);
      }
      return ioTDBRpcDataSet.getDouble(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public double getDouble(String columnName) throws SQLException {
    checkOpen();
    try {
      if (TSDataType.FLOAT == ioTDBRpcDataSet.getDataType(columnName)) {
        return ioTDBRpcDataSet.getFloat(columnName);
      }
      return ioTDBRpcDataSet.getDouble(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public int getFetchDirection() throws SQLException {
    checkOpen();
    return ResultSet.FETCH_FORWARD;
  }

  @Override
  public void setFetchDirection(int direction) throws SQLException {
    checkOpen();
    if (direction != ResultSet.FETCH_FORWARD) {
      throw new SQLException(String.format(JdbcMessages.DIRECTION_NOT_SUPPORTED, direction));
    }
  }

  @Override
  public int getFetchSize() throws SQLException {
    checkOpen();
    return ioTDBRpcDataSet.getFetchSize();
  }

  @Override
  public void setFetchSize(int fetchSize) throws SQLException {
    checkOpen();
    if (fetchSize < 0) {
      throw new SQLException(
          String.format(JdbcMessages.FETCH_SIZE_MUST_BE_NON_NEGATIVE, fetchSize));
    }
    ioTDBRpcDataSet.setFetchSize(fetchSize == 0 ? Config.DEFAULT_FETCH_SIZE : fetchSize);
  }

  @Override
  public float getFloat(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getFloat(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public float getFloat(String columnName) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getFloat(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public int getHoldability() throws SQLException {
    checkOpen();
    return ResultSet.HOLD_CURSORS_OVER_COMMIT;
  }

  @Override
  public int getInt(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getInt(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public int getInt(String columnName) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getInt(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public long getLong(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getLong(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public long getLong(String columnName) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getLong(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public ResultSetMetaData getMetaData() throws SQLException {
    checkOpen();
    String operationTypeColumn = "";
    boolean nonAlign = false;
    try {
      if (statement.getResultSet() != null) {
        operationTypeColumn = ((IoTDBJDBCResultSet) statement.getResultSet()).getOperationType();
        this.sgColumns = ((IoTDBJDBCResultSet) statement.getResultSet()).getSgColumns();
      }
    } catch (SQLException throwables) {
      LOGGER.error(JdbcMessages.GET_METADATA_ERROR, throwables.getMessage());
    }
    return new IoTDBResultMetadata(
        nonAlign,
        sgColumns,
        operationTypeColumn,
        ioTDBRpcDataSet.getColumnNameList(),
        ioTDBRpcDataSet.getColumnTypeList(),
        ioTDBRpcDataSet.isIgnoreTimeStamp());
  }

  @Override
  public Reader getNCharacterStream(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Reader getNCharacterStream(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public NClob getNClob(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public NClob getNClob(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public String getNString(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public String getNString(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Object getObject(int columnIndex) throws SQLException {
    checkOpen();
    try {
      ioTDBRpcDataSet.findColumnNameByIndex(columnIndex);
      if (ioTDBRpcDataSet.getDataType(columnIndex) == TSDataType.VARIANT) {
        return ioTDBRpcDataSet.getVariant(columnIndex);
      }
      return ioTDBRpcDataSet.getObject(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public Object getObject(String columnName) throws SQLException {
    checkOpen();
    return getObjectByName(columnName);
  }

  @Override
  public Object getObject(int arg0, Map<String, Class<?>> arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Object getObject(String arg0, Map<String, Class<?>> arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
    checkOpen();
    if (type == null) {
      throw new SQLException(JdbcMessages.EXCEPTION_TARGET_TYPE_GETOBJECT_MUST_NOT_NULL_2E310BEC);
    }
    try {
      // Rejects a bad index before getDataType fails on it with an unchecked exception
      ioTDBRpcDataSet.findColumnNameByIndex(columnIndex);
      TSDataType dataType = ioTDBRpcDataSet.getDataType(columnIndex);
      if (dataType == TSDataType.VARIANT) {
        TsPrimitiveType cell = ioTDBRpcDataSet.getVariant(columnIndex);
        if (cell == null || type == TsPrimitiveType.class) {
          return type.cast(cell);
        }
        dataType = cell.getDataType();
      }
      final Object value;
      if (type == String.class) {
        value = ioTDBRpcDataSet.getString(columnIndex);
      } else if (type == byte[].class) {
        value = getBytes(columnIndex);
      } else if (type == Timestamp.class && dataType == TSDataType.TIMESTAMP) {
        value = ioTDBRpcDataSet.getTimestamp(columnIndex);
      } else if (type == LocalDate.class && dataType == TSDataType.DATE) {
        value = ioTDBRpcDataSet.getDate(columnIndex);
      } else if (type == Boolean.class && dataType == TSDataType.BOOLEAN) {
        value = nullIfLastReadWasNull(ioTDBRpcDataSet.getBoolean(columnIndex));
      } else if (type == Integer.class && dataType == TSDataType.INT32) {
        value = nullIfLastReadWasNull(ioTDBRpcDataSet.getInt(columnIndex));
      } else if (type == Long.class
          && (dataType == TSDataType.INT32
              || dataType == TSDataType.INT64
              || dataType == TSDataType.TIMESTAMP)) {
        value = nullIfLastReadWasNull(ioTDBRpcDataSet.getLong(columnIndex));
      } else if (type == Float.class && dataType == TSDataType.FLOAT) {
        value = nullIfLastReadWasNull(ioTDBRpcDataSet.getFloat(columnIndex));
      } else if (type == Double.class && dataType == TSDataType.FLOAT) {
        value = nullIfLastReadWasNull((double) ioTDBRpcDataSet.getFloat(columnIndex));
      } else if (type == Double.class && dataType == TSDataType.DOUBLE) {
        value = nullIfLastReadWasNull(ioTDBRpcDataSet.getDouble(columnIndex));
      } else {
        throw new SQLException(
            String.format(
                JdbcMessages.EXCEPTION_CANNOT_CONVERT_ARG_COLUMN_ARG_FBFBC158,
                dataType,
                type.getName()));
      }
      return type.cast(value);
    } catch (StatementExecutionException e) {
      throw new SQLException(e.getMessage());
    }
  }

  // The primitive getters return a default value such as 0 for SQL NULL
  private Object nullIfLastReadWasNull(Object value) {
    return ioTDBRpcDataSet.isLastReadWasNull() ? null : value;
  }

  @Override
  public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
    checkOpen();
    return getObject(findColumnIndex(columnLabel), type);
  }

  // findColumn() fails with an unchecked exception for an unknown label
  private int findColumnIndex(String columnLabel) throws SQLException {
    int index = ioTDBRpcDataSet.getColumnNameList().indexOf(columnLabel);
    if (index < 0) {
      throw new SQLException(
          String.format(JdbcMessages.EXCEPTION_UNKNOWN_COLUMN_NAME_ARG_F8369278, columnLabel));
    }
    return index + 1;
  }

  @Override
  public Ref getRef(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Ref getRef(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public int getRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public RowId getRowId(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public RowId getRowId(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public SQLXML getSQLXML(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public SQLXML getSQLXML(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public short getShort(int columnIndex) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public short getShort(String columnName) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Statement getStatement() throws SQLException {
    checkOpen();
    return this.statement;
  }

  @Override
  public String getString(int columnIndex) throws SQLException {
    checkOpen();
    try {
      ioTDBRpcDataSet.findColumnNameByIndex(columnIndex);
      return ioTDBRpcDataSet.getString(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public String getString(String columnName) throws SQLException {
    checkOpen();
    return getValueByName(columnName);
  }

  @Override
  public Time getTime(int columnIndex) throws SQLException {
    long time = getLong(columnIndex);
    return wasNull() ? null : new Time(statement.getMilliSecond(time));
  }

  @Override
  public Time getTime(String columnName) throws SQLException {
    return getTime(findColumn(columnName));
  }

  @Override
  public Time getTime(int arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Time getTime(String arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Timestamp getTimestamp(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getTimestamp(columnIndex);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public Timestamp getTimestamp(String columnName) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getTimestamp(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  @Override
  public Timestamp getTimestamp(int arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public Timestamp getTimestamp(String arg0, Calendar arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public int getType() throws SQLException {
    checkOpen();
    return ResultSet.TYPE_FORWARD_ONLY;
  }

  @Override
  public URL getURL(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public URL getURL(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public InputStream getUnicodeStream(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public InputStream getUnicodeStream(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    checkOpen();
    return warningChain;
  }

  @Override
  public void insertRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean isAfterLast() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean isBeforeFirst() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean isClosed() {
    return explicitlyClosed;
  }

  private void checkOpen() throws SQLException {
    if (explicitlyClosed) {
      throw new SQLException(JdbcMessages.EXCEPTION_RESULTSET_HAS_BEEN_CLOSED_45F3BF52);
    }
  }

  private SQLException unsupportedOperation() throws SQLException {
    checkOpen();
    return new SQLException(Constant.METHOD_NOT_SUPPORTED);
  }

  @Override
  public boolean isFirst() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean isLast() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean last() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void moveToCurrentRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void moveToInsertRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean next() throws SQLException {
    checkOpen();
    try {
      if (maxRows == 0) {
        return ioTDBRpcDataSet.next();
      }
      if (ioTDBRpcDataSet.next(maxRows - rowsReturned)) {
        rowsReturned++;
        return true;
      }
      statement.clearQueryId(queryId);
      return false;
    } catch (StatementExecutionException | IoTDBConnectionException e) {
      throw new SQLException(e.getMessage(), e);
    }
  }

  @Override
  public boolean previous() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void refreshRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean relative(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean rowDeleted() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean rowInserted() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean rowUpdated() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateArray(int arg0, Array arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateArray(String arg0, Array arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(int arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(String arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(int arg0, InputStream arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(String arg0, InputStream arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(int arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateAsciiStream(String arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBigDecimal(int arg0, BigDecimal arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBigDecimal(String arg0, BigDecimal arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(int arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(String arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(int arg0, InputStream arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(String arg0, InputStream arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(int arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBinaryStream(String arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(int arg0, Blob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(String arg0, Blob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(int arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(String arg0, InputStream arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(int arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBlob(String arg0, InputStream arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBoolean(int arg0, boolean arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBoolean(String arg0, boolean arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateByte(int arg0, byte arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateByte(String arg0, byte arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBytes(int arg0, byte[] arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateBytes(String arg0, byte[] arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(int arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(String arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(int arg0, Reader arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(String arg0, Reader arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(int arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateCharacterStream(String arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(int arg0, Clob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(String arg0, Clob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(int arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(String arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(int arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateClob(String arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateDate(int arg0, Date arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateDate(String arg0, Date arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateDouble(int arg0, double arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateDouble(String arg0, double arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateFloat(int arg0, float arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateFloat(String arg0, float arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateInt(int arg0, int arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateInt(String arg0, int arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateLong(int arg0, long arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateLong(String arg0, long arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNCharacterStream(int arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNCharacterStream(String arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNCharacterStream(int arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNCharacterStream(String arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(int arg0, NClob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(String arg0, NClob arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(int arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(String arg0, Reader arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(int arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNClob(String arg0, Reader arg1, long arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNString(int arg0, String arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNString(String arg0, String arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNull(int arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateNull(String arg0) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateObject(int arg0, Object arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateObject(String arg0, Object arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateObject(int arg0, Object arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateObject(String arg0, Object arg1, int arg2) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateRef(int arg0, Ref arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateRef(String arg0, Ref arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateRow() throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateRowId(int arg0, RowId arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateRowId(String arg0, RowId arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateSQLXML(int arg0, SQLXML arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateSQLXML(String arg0, SQLXML arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateShort(int arg0, short arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateShort(String arg0, short arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateString(int arg0, String arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateString(String arg0, String arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateTime(int arg0, Time arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateTime(String arg0, Time arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateTimestamp(int arg0, Timestamp arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public void updateTimestamp(String arg0, Timestamp arg1) throws SQLException {
    throw unsupportedOperation();
  }

  @Override
  public boolean wasNull() throws SQLException {
    checkOpen();
    return ioTDBRpcDataSet.isLastReadWasNull();
  }

  protected String getValueByName(String columnName) throws SQLException {
    try {
      return ioTDBRpcDataSet.getString(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  protected Object getObjectByName(String columnName) throws SQLException {
    try {
      if (ioTDBRpcDataSet.getDataType(columnName) == TSDataType.VARIANT) {
        return ioTDBRpcDataSet.getVariant(columnName);
      }
      return ioTDBRpcDataSet.getObject(columnName);
    } catch (StatementExecutionException | IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }

  public boolean isSetTracingInfo() throws SQLException {
    checkOpen();
    if (ioTDBRpcTracingInfo == null) {
      return false;
    }
    return ioTDBRpcTracingInfo.isSetTracingInfo();
  }

  public List<String> getActivityList() throws SQLException {
    checkOpen();
    return ioTDBRpcTracingInfo.getActivityList();
  }

  public List<Long> getElapsedTimeList() throws SQLException {
    checkOpen();
    return ioTDBRpcTracingInfo.getElapsedTimeList();
  }

  public long getStatisticsByName(String name) throws Exception {
    checkOpen();
    return ioTDBRpcTracingInfo.getStatisticsByName(name);
  }

  public String getStatisticsInfoByName(String name) throws Exception {
    checkOpen();
    return ioTDBRpcTracingInfo.getStatisticsInfoByName(name);
  }

  public boolean isIgnoreTimeStamp() throws SQLException {
    checkOpen();
    return ioTDBRpcDataSet.isIgnoreTimeStamp();
  }

  /**
   * The time zone that should be used to render timestamp columns of this result: the TZ() of the
   * query if it has one, otherwise the session time zone.
   */
  public ZoneId getTimeZone() {
    return ioTDBRpcDataSet.getZoneId();
  }

  public String getOperationType() throws SQLException {
    checkOpen();
    return this.operationType;
  }

  public List<String> getColumns() throws SQLException {
    checkOpen();
    return this.columns;
  }

  public List<String> getSgColumns() throws SQLException {
    checkOpen();
    return sgColumns;
  }

  public TSDataType getColumnTypeByIndex(int columnIndex) throws SQLException {
    checkOpen();
    try {
      return ioTDBRpcDataSet.getDataType(columnIndex);
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      throw new SQLException(e.getMessage());
    }
  }
}
