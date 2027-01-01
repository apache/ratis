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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.ratis.util;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

class TestAtomicFileOutputStream {
  private static final byte[] OLD_DATA = "old".getBytes(StandardCharsets.UTF_8);
  private static final byte[] NEW_DATA = "new data".getBytes(StandardCharsets.UTF_8);

  @Test
  void temporaryFileNameHasTmpSuffix(@TempDir Path dir) {
    final File outFile = dir.resolve("out").toFile();
    final File tmpFile = AtomicFileOutputStream.getTemporaryFile(outFile);
    Assertions.assertEquals(outFile.getParentFile(), tmpFile.getParentFile());
    Assertions.assertEquals("out" + AtomicFileOutputStream.TMP_EXTENSION, tmpFile.getName());
  }

  @Test
  void closeCommitsTemporaryFile(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();
    final File tmpFile = AtomicFileOutputStream.getTemporaryFile(outFile);

    final AtomicFileOutputStream out = new AtomicFileOutputStream(outFile);
    out.write(NEW_DATA);
    Assertions.assertFalse(out.isClosed());
    Assertions.assertFalse(outFile.exists());
    Assertions.assertTrue(tmpFile.exists());

    out.close();
    Assertions.assertTrue(out.isClosed());
    Assertions.assertFalse(tmpFile.exists());
    Assertions.assertArrayEquals(NEW_DATA, Files.readAllBytes(outFile.toPath()));
  }

  @Test
  void closeOverwritesExistingFile(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();
    Files.write(outFile.toPath(), OLD_DATA);

    try (AtomicFileOutputStream out = new AtomicFileOutputStream(outFile)) {
      out.write(NEW_DATA);
      Assertions.assertArrayEquals(OLD_DATA, Files.readAllBytes(outFile.toPath()));
    }
    Assertions.assertArrayEquals(NEW_DATA, Files.readAllBytes(outFile.toPath()));
  }

  @Test
  void abortKeepsExistingFileAndRemovesTemporaryFile(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();
    final File tmpFile = AtomicFileOutputStream.getTemporaryFile(outFile);
    Files.write(outFile.toPath(), OLD_DATA);

    final AtomicFileOutputStream out = new AtomicFileOutputStream(outFile);
    out.write(NEW_DATA);
    Assertions.assertTrue(tmpFile.exists());

    out.abort();
    Assertions.assertFalse(tmpFile.exists());
    Assertions.assertArrayEquals(OLD_DATA, Files.readAllBytes(outFile.toPath()));
  }

  @Test
  void abortDoesNotCreateOutputFile(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();
    final File tmpFile = AtomicFileOutputStream.getTemporaryFile(outFile);

    final AtomicFileOutputStream out = new AtomicFileOutputStream(outFile);
    out.write(NEW_DATA);
    out.abort();

    Assertions.assertFalse(outFile.exists());
    Assertions.assertFalse(tmpFile.exists());
  }

  @Test
  void closeTwiceIsNoOp(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();

    final AtomicFileOutputStream out = new AtomicFileOutputStream(outFile);
    out.write(NEW_DATA);
    out.close();
    out.close();

    Assertions.assertTrue(out.isClosed());
    Assertions.assertArrayEquals(NEW_DATA, Files.readAllBytes(outFile.toPath()));
  }

  @Test
  void existingTemporaryFileIsTruncated(@TempDir Path dir) throws IOException {
    final File outFile = dir.resolve("out").toFile();
    final File tmpFile = AtomicFileOutputStream.getTemporaryFile(outFile);
    Files.write(tmpFile.toPath(), "stale temporary content".getBytes(StandardCharsets.UTF_8));

    try (AtomicFileOutputStream out = new AtomicFileOutputStream(outFile)) {
      out.write(NEW_DATA);
    }

    Assertions.assertFalse(tmpFile.exists());
    Assertions.assertArrayEquals(NEW_DATA, Files.readAllBytes(outFile.toPath()));
  }
}
