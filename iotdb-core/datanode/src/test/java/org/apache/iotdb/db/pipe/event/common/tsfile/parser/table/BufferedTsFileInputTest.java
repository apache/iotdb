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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.tsfile.fileSystem.FSFactoryProducer;
import org.apache.tsfile.read.reader.TsFileInput;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Random;

public class BufferedTsFileInputTest {

  private static File writeFile(final int size) throws Exception {
    final File file = File.createTempFile("buffered-tsfile-input", ".bin");
    file.deleteOnExit();
    final byte[] content = new byte[size];
    new Random(2024).nextBytes(content);
    Files.write(file.toPath(), content);
    return file;
  }

  private static byte[] read(final TsFileInput input, final long position, final int length)
      throws Exception {
    final ByteBuffer buffer = ByteBuffer.allocate(length);
    final int read = input.read(buffer, position);
    Assert.assertEquals(length, read);
    final byte[] bytes = new byte[length];
    buffer.flip();
    buffer.get(bytes);
    return bytes;
  }

  @Test
  public void testPositionedReadsMatchTheFile() throws Exception {
    final File file = writeFile(200 * 1024);
    final byte[] content = Files.readAllBytes(file.toPath());
    final TsFileInput input =
        new BufferedTsFileInput(
            FSFactoryProducer.getFileInputFactory().getTsFileInput(file.getPath()));
    try {
      // Small reads, reads that cross the edge of the window and reads larger than the window
      for (final int length :
          new int[] {
            1,
            6,
            13,
            100,
            BufferedTsFileInput.WINDOW_SIZE - 1,
            BufferedTsFileInput.WINDOW_SIZE,
            BufferedTsFileInput.WINDOW_SIZE + 1,
            100 * 1024
          }) {
        for (int position = 0; position + length <= content.length; position += 7 * 1024 + 13) {
          final byte[] actual = read(input, position, length);
          for (int i = 0; i < length; ++i) {
            Assert.assertEquals(
                "byte " + (position + i) + " of a read of " + length,
                content[position + i],
                actual[i]);
          }
        }
      }
    } finally {
      input.close();
    }
  }

  @Test
  public void testSequentialPositionsOfTheSameWindow() throws Exception {
    final File file = writeFile(64 * 1024);
    final byte[] content = Files.readAllBytes(file.toPath());
    final TsFileInput input =
        new BufferedTsFileInput(
            FSFactoryProducer.getFileInputFactory().getTsFileInput(file.getPath()));
    try {
      // What the parser does for one chunk group: a header at an offset, then the body right after
      // the header, then the header of the next chunk, all inside one window
      long position = 0;
      while (position < content.length) {
        final int length = (int) Math.min(100, content.length - position);
        Assert.assertArrayEquals(
            java.util.Arrays.copyOfRange(content, (int) position, (int) position + length),
            read(input, position, length));
        position += length;
      }
    } finally {
      input.close();
    }
  }

  @Test
  public void testReadPastTheEndOfTheFile() throws Exception {
    final File file = writeFile(1024);
    final TsFileInput input =
        new BufferedTsFileInput(
            FSFactoryProducer.getFileInputFactory().getTsFileInput(file.getPath()));
    try {
      Assert.assertEquals(-1, input.read(ByteBuffer.allocate(8), 4096));
      Assert.assertEquals(1024, input.size());
    } finally {
      input.close();
    }
  }

  @Test
  public void testPartialReadAtTheEndOfTheFile() throws Exception {
    final File file = writeFile(4096);
    final byte[] content = Files.readAllBytes(file.toPath());
    final TsFileInput input =
        new BufferedTsFileInput(
            FSFactoryProducer.getFileInputFactory().getTsFileInput(file.getPath()));
    try {
      // A read that starts inside the file but reaches past its end returns the bytes that exist,
      // and the next read at that position reports the end of the file
      final int read = input.read(ByteBuffer.allocate(1024), 4000);
      Assert.assertEquals(96, read);
      Assert.assertEquals(-1, input.read(ByteBuffer.allocate(1024), 4096));
      final byte[] last = read(input, 4000, 96);
      Assert.assertArrayEquals(java.util.Arrays.copyOfRange(content, 4000, 4096), last);
    } finally {
      input.close();
    }
  }
}
