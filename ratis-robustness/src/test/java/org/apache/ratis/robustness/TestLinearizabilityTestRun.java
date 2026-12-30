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
package org.apache.ratis.robustness;

import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter.Operation;
import org.apache.ratis.thirdparty.com.google.gson.JsonObject;
import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "ratis.robustness.enabled", matches = "true")
public class TestLinearizabilityTestRun {
  @TempDir
  private Path directory;

  private LinearizabilityTestRun<Operation, Long> run(Path report, LinearizabilityChecker checker) {
    return new LinearizabilityTestRun<>(CounterHistoryAdapter.INSTANCE, report, 42, checker);
  }

  private LinearizabilityChecker missingChecker() {
    return new LinearizabilityChecker(directory.resolve("missing-checker"), 1000);
  }

  private void query(ClientHistory<Operation, Long> history, int value) {
    final ByteBuffer bytes = ByteBuffer.allocate(Integer.BYTES).putInt(value);
    bytes.flip();
    history.record(0, "client", Operation.QUERY, "s0", () -> CompletableFuture.completedFuture(
        RaftClientReply.newBuilder().setClientId(ClientId.randomId()).setServerId(RaftPeerId.valueOf("s0"))
            .setGroupId(RaftGroupId.randomId()).setSuccess().setMessage(Message.valueOf(bytes)).build())).join();
  }

  private JsonObject history() throws IOException {
    try (Reader reader = Files.newBufferedReader(directory.resolve("history.json"), StandardCharsets.UTF_8)) {
      return JsonParser.parseReader(reader).getAsJsonObject();
    }
  }

  @Test
  public void testSuccessSavesMetadataAndChecksAfterCleanup() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, LinearizabilityChecker.fromSystemProperties());
    run.execute(() -> query(run.getHistory(), 0), () -> {
      assertFalse(Files.exists(directory.resolve("result.json")));
      run.getHistory().putMetadata("cleanup", "complete");
    });
    final JsonObject metadata = history().getAsJsonObject("metadata");
    assertEquals("42", metadata.get("seed").getAsString());
    assertEquals(System.getProperty("ratis.robustness.revision", "unknown"), metadata.get("revision").getAsString());
    assertEquals(System.getProperty("ratis.robustness.dirty", "unknown"),
        metadata.get("workingTreeDirty").getAsString());
    assertEquals(System.getProperty("java.version"), metadata.get("javaVersion").getAsString());
    assertEquals("complete", metadata.get("cleanup").getAsString());
    assertFalse(metadata.has("harnessFailure"));
    assertEquals("valid", new String(Files.readAllBytes(directory.resolve("verdict.txt")),
        StandardCharsets.UTF_8).trim());
  }

  @Test
  public void testAsyncProgrammingErrorCannotBeIgnoredByWorker() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final IllegalArgumentException failure = new IllegalArgumentException("bad request");
    final IllegalStateException recorded = assertThrows(IllegalStateException.class, () -> run.execute(() -> {
      final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
      run.getHistory().record(0, "client", Operation.INCREMENT, "leader", () -> request);
      request.completeExceptionally(failure);
    }));
    assertSame(failure, recorded.getCause());
    assertTrue(history().getAsJsonObject("metadata").has("harnessFailure"));
    assertEquals("error", history().getAsJsonArray("operations").get(0).getAsJsonObject().get("outcome").getAsString());
  }

  @Test
  public void testMalformedReplyDuringCleanupSkipsChecker() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final RaftClientReply malformed = RaftClientReply.newBuilder().setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0")).setGroupId(RaftGroupId.randomId())
        .setSuccess().setMessage(Message.valueOf("bad")).build();
    final IllegalStateException error = assertThrows(IllegalStateException.class, () -> run.execute(
        () -> run.getHistory().record(0, "client", Operation.QUERY, "s0", () -> request),
        () -> request.complete(malformed)));
    assertInstanceOf(IllegalArgumentException.class, error.getCause());
    assertTrue(history().getAsJsonObject("metadata").has("harnessFailure"));
    assertFalse(Files.exists(directory.resolve("checker-stdout.json")));
  }

  @Test
  public void testWorkloadFailureSavesHistoryAndSkipsChecker() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final IOException original = new IOException("workload failed");
    final AtomicBoolean cleaned = new AtomicBoolean();
    assertSame(original, assertThrows(IOException.class, () -> run.execute(() -> {
      query(run.getHistory(), 0);
      throw original;
    }, () -> cleaned.set(true))));
    assertTrue(cleaned.get());
    assertEquals(original.toString(), history().getAsJsonObject("metadata").get("harnessFailure").getAsString());
    assertEquals(1, history().getAsJsonArray("operations").size());
    assertFalse(Files.exists(directory.resolve("checker-stdout.json")));
  }

  @Test
  public void testCleanupFailureSavesHistoryAndSkipsChecker() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final IOException original = new IOException("cleanup failed");
    assertSame(original, assertThrows(IOException.class, () -> run.execute(() -> query(run.getHistory(), 0), () -> {
      throw original;
    })));
    assertEquals(original.toString(), history().getAsJsonObject("metadata").get("harnessFailure").getAsString());
  }

  @Test
  public void testTrafficAssertionFailureIsPreserved() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final AssertionError original = new AssertionError("insufficient successful writes");
    assertSame(original, assertThrows(AssertionError.class, () -> run.execute(() -> {
      query(run.getHistory(), 0);
      throw original;
    })));
    assertEquals(original.toString(), history().getAsJsonObject("metadata").get("harnessFailure").getAsString());
  }

  @Test
  public void testCleanupAndSaveFailuresDoNotReplaceWorkloadFailure() throws Exception {
    final Path blocked = directory.resolve("blocked");
    Files.write(blocked, new byte[]{1});
    final LinearizabilityTestRun<Operation, Long> run = run(blocked, missingChecker());
    final AssertionError original = new AssertionError("workload failed");
    final IOException cleanup = new IOException("cleanup failed");
    assertSame(original, assertThrows(AssertionError.class, () -> run.execute(() -> {
      throw original;
    }, () -> {
      throw cleanup;
    })));
    assertEquals(2, original.getSuppressed().length);
    assertSame(cleanup, original.getSuppressed()[0]);
    assertInstanceOf(IOException.class, original.getSuppressed()[1]);
  }

  @Test
  public void testSaveFailureAfterSuccessfulWorkloadIsPropagated() throws Exception {
    final Path blocked = directory.resolve("blocked");
    Files.write(blocked, new byte[]{1});
    final LinearizabilityTestRun<Operation, Long> run = run(blocked, missingChecker());
    final AtomicBoolean cleaned = new AtomicBoolean();
    final IOException failure = assertThrows(IOException.class,
        () -> run.execute(() -> query(run.getHistory(), 0), () -> cleaned.set(true)));
    assertTrue(cleaned.get());
    assertTrue(failure.getMessage().contains("blocked"), failure.toString());
  }

  @Test
  public void testInvalidHistoryFailsWithReportsRetained() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, LinearizabilityChecker.fromSystemProperties());
    assertThrows(AssertionError.class, () -> run.execute(() -> query(run.getHistory(), 1)));
    assertFalse(history().getAsJsonObject("metadata").has("harnessFailure"));
    assertEquals("invalid", new String(Files.readAllBytes(directory.resolve("verdict.txt")),
        StandardCharsets.UTF_8).trim());
    assertTrue(Files.size(directory.resolve("history.html")) > 0);
  }

  @Test
  @EnabledOnOs({OS.LINUX, OS.MAC})
  public void testInconclusiveHistoryFailsWithReportsRetained() throws Exception {
    final Path executable = directory.resolve("inconclusive-checker");
    final String result = "{\"version\":1,\"checker\":\"porcupine/v1.3.1\",\"model\":\"counter\","
        + "\"result\":\"inconclusive\",\"operations\":1,\"unknown\":0,\"durationNanos\":0}";
    final String script = "#!/bin/sh\ncd \"$4\" || exit 3\nprintf inconclusive > verdict.txt\n"
        + "printf '%s' '" + result + "' > result.json\nprintf '[{}]' > normalized.json\nprintf HTML > history.html\n"
        + "exit 2\n";
    Files.write(executable, script.getBytes(StandardCharsets.UTF_8));
    assertTrue(executable.toFile().setExecutable(true));
    final LinearizabilityTestRun<Operation, Long> run = run(directory, new LinearizabilityChecker(executable, 1000));
    assertThrows(AssertionError.class, () -> run.execute(() -> query(run.getHistory(), 0)));
    assertEquals("inconclusive", new String(Files.readAllBytes(directory.resolve("verdict.txt")),
        StandardCharsets.UTF_8).trim());
    assertFalse(history().getAsJsonObject("metadata").has("harnessFailure"));
  }

  @Test
  public void testCheckerFailureKeepsTheSavedHistory() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = run(directory, missingChecker());
    final IOException failure = assertThrows(IOException.class, () -> run.execute(() -> query(run.getHistory(), 0)));
    assertTrue(failure.getMessage().contains("executable"), failure.toString());
    assertEquals(1, history().getAsJsonArray("operations").size());
    assertFalse(history().getAsJsonObject("metadata").has("harnessFailure"));
  }
}
