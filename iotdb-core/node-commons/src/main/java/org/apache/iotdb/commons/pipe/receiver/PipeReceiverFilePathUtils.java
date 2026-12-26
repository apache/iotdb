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

package org.apache.iotdb.commons.pipe.receiver;

import org.apache.iotdb.commons.i18n.PipeMessages;

import java.io.IOException;
import java.nio.file.Path;

public final class PipeReceiverFilePathUtils {

  public static final String LEGACY_MOD_FILE_SUFFIX = ".mods";
  public static final String MOD_FILE_SUFFIX = ".mods2";

  private PipeReceiverFilePathUtils() {
    // Utility class
  }

  public static boolean isExpectedModSidecarFileName(
      final String fileName, final String tsFileName) {
    return tsFileName != null
        && fileName != null
        && (fileName.equals(tsFileName + LEGACY_MOD_FILE_SUFFIX)
            || fileName.equals(tsFileName + MOD_FILE_SUFFIX));
  }

  public static Path resolveFilePath(final Path baseDir, final String fileName) throws IOException {
    final Path normalizedBaseDir = baseDir.toAbsolutePath().normalize();
    final Path normalizedTargetPath =
        normalizedBaseDir.resolve(fileName).toAbsolutePath().normalize();

    if (!normalizedTargetPath.startsWith(normalizedBaseDir)) {
      throw new IOException(String.format(PipeMessages.ILLEGAL_FILENAME_PATH_TRAVERSAL, fileName));
    }

    return normalizedTargetPath;
  }
}
