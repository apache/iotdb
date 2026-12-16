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

package org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.read.TsFileSequenceReader;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;

/** Shared file discovery and validation for external table and tree scans. */
abstract class AbstractTsFileSchemaCollector<T> {
  private final MPPQueryContext mppQueryContext;
  private final List<File> tsFiles = new ArrayList<>();

  AbstractTsFileSchemaCollector(MPPQueryContext mppQueryContext) {
    this.mppQueryContext = mppQueryContext;
  }

  void collect(List<String> tsFilePaths) {
    for (String tsFilePath : tsFilePaths) {
      Path path = new File(tsFilePath).toPath();
      if (!Files.exists(path)) {
        throw new UDFArgumentNotValidException(
            DataNodeQueryMessages.TSFILE_PATH_DOES_NOT_EXIST + tsFilePath);
      }
      if (Files.isRegularFile(path)) {
        collectFile(path.toFile(), true);
        continue;
      }
      if (!Files.isDirectory(path)) {
        throw new UDFArgumentNotValidException(
            DataNodeQueryMessages.TSFILE_PATH_IS_NEITHER_A_FILE_NOR_A_DIRECTORY + tsFilePath);
      }
      collectFromDirectory(tsFilePath, path);
    }
    if (tsFiles.isEmpty()) {
      throw new UDFArgumentNotValidException(noMatchingFilesMessage());
    }
  }

  String noMatchingFilesMessage() {
    return DataNodeQueryMessages.NO_VALID_TSFILES_FOUND;
  }

  List<File> getTsFiles() {
    return tsFiles;
  }

  private void collectFromDirectory(String tsFilePath, Path path) {
    try (Stream<Path> walkedPaths = Files.walk(path)) {
      Iterator<Path> iterator =
          walkedPaths.filter(Files::isRegularFile).filter(this::hasTsFileSuffix).iterator();
      while (iterator.hasNext()) {
        collectFile(iterator.next().toFile(), false);
      }
    } catch (IOException e) {
      UDFArgumentNotValidException failure =
          new UDFArgumentNotValidException(
              DataNodeQueryMessages.FAILED_TO_SCAN_TSFILE_PATH + tsFilePath);
      failure.initCause(e);
      throw failure;
    }
  }

  private boolean hasTsFileSuffix(Path filePath) {
    Path fileName = filePath.getFileName();
    return fileName != null && fileName.toString().endsWith(TsFileConstant.TSFILE_SUFFIX);
  }

  private void checkTimeOutIfNeeded() {
    if (mppQueryContext != null) {
      mppQueryContext.checkTimeOut();
    }
  }

  private void collectFile(File file, boolean failOnInvalidTsFile) {
    checkTimeOutIfNeeded();
    T schema = readSchema(file, failOnInvalidTsFile);
    if (schema != null) {
      merge(schema);
      tsFiles.add(file);
    }
  }

  abstract T readSchema(File file, TsFileSequenceReader reader) throws IOException;

  abstract void merge(T schema);

  private T readSchema(File tsFile, boolean failOnInvalidTsFile) {
    if (!tsFile.canRead()) {
      if (failOnInvalidTsFile) {
        throw invalidTsFileException(tsFile);
      }
      return null;
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      if (!isValidTsFile(reader)) {
        if (failOnInvalidTsFile) {
          throw invalidTsFileException(tsFile);
        }
        return null;
      }
      return readSchema(tsFile, reader);
    } catch (UDFArgumentNotValidException e) {
      throw e;
    } catch (Exception e) {
      if (failOnInvalidTsFile) {
        UDFArgumentNotValidException failure = invalidTsFileException(tsFile);
        failure.initCause(e);
        throw failure;
      }
      return null;
    }
  }

  private boolean isValidTsFile(TsFileSequenceReader reader) throws IOException {
    return TSFileConfig.MAGIC_STRING.equals(reader.readHeadMagic())
        && reader.readVersionNumber() == TSFileConfig.VERSION_NUMBER
        && TSFileConfig.MAGIC_STRING.equals(reader.readTailMagic());
  }

  private UDFArgumentNotValidException invalidTsFileException(File tsFile) {
    return new UDFArgumentNotValidException(
        DataNodeQueryMessages.FILE_IS_NOT_A_VALID_TSFILE + tsFile.getAbsolutePath());
  }
}
