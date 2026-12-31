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
package org.apache.ratis.server.impl;

import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.ReadIndexReplyProto;
import org.apache.ratis.proto.RaftProtos.ReadRequestTypeProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class TestReadIndexBatching {
  @Test
  void testElementLimitConfiguration() {
    final RaftProperties properties = new RaftProperties();
    Assertions.assertEquals("raft.server.read.read-index.batch.element-limit",
        RaftServerConfigKeys.Read.ReadIndex.Batch.ELEMENT_LIMIT_KEY);
    Assertions.assertEquals(4096, RaftServerConfigKeys.Read.ReadIndex.Batch.elementLimit(properties));
    for (int limit : new int[]{1, 2, 4}) {
      RaftServerConfigKeys.Read.ReadIndex.Batch.setElementLimit(properties, limit);
      Assertions.assertEquals(limit, RaftServerConfigKeys.Read.ReadIndex.Batch.elementLimit(properties));
    }
    for (int invalid : new int[]{0, -1}) {
      Assertions.assertThrows(IllegalArgumentException.class,
          () -> RaftServerConfigKeys.Read.ReadIndex.Batch.setElementLimit(properties, invalid));
      properties.setInt(RaftServerConfigKeys.Read.ReadIndex.Batch.ELEMENT_LIMIT_KEY, invalid);
      Assertions.assertThrows(IllegalArgumentException.class,
          () -> RaftServerConfigKeys.Read.ReadIndex.Batch.elementLimit(properties));
    }
  }

  @Test
  void testLargeBatchRejectsExcessReadsAndRecovers() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 4096, 1, (clientId, type) -> {
      readIndexCount.incrementAndGet();
      return CompletableFuture.completedFuture(reply);
    });
    try {
      final List<CompletableFuture<ReadIndexReplyProto>> admitted = new ArrayList<>();
      admitted.add(batching.submit(null, null));
      Assertions.assertEquals(1, executor.getTaskCount(), "The first read must schedule a drain immediately.");
      for (int i = 1; i < 4096; i++) {
        admitted.add(batching.submit(null, null));
      }
      assertResourceUnavailableException(batching.submit(null, null));
      Assertions.assertEquals(1, executor.getTaskCount());
      Assertions.assertTrue(admitted.stream().noneMatch(CompletableFuture::isDone));

      executor.runNext();
      Assertions.assertEquals(1, readIndexCount.get());
      Assertions.assertEquals(1, executor.getTaskCount());
      Assertions.assertTrue(admitted.stream().noneMatch(CompletableFuture::isDone));
      executor.runNext();
      for (CompletableFuture<ReadIndexReplyProto> future : admitted) {
        Assertions.assertSame(reply, future.get(5, TimeUnit.SECONDS));
      }
      Assertions.assertEquals(1, readIndexCount.get());
      Assertions.assertEquals(0, executor.getTaskCount());
      final CompletableFuture<ReadIndexReplyProto> next = batching.submit(null, null);
      Assertions.assertFalse(next.isDone(), "Overload must not close the batcher.");
      executor.runNext();
      Assertions.assertEquals(2, readIndexCount.get());
      Assertions.assertEquals(1, executor.getTaskCount());
      executor.runNext();
      Assertions.assertSame(reply, next.get(5, TimeUnit.SECONDS));
      Assertions.assertEquals(0, executor.getTaskCount());
    } finally {
      batching.close();
    }
  }

  @Test
  void testAdmissionCountsQueuedAndInFlightMembers() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final List<CompletableFuture<ReadIndexReplyProto>> rpcs = new ArrayList<>();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 3, 2, (clientId, type) -> {
      final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
      rpcs.add(rpc);
      return rpc;
    });
    try {
      final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      executor.runNext();
      final CompletableFuture<ReadIndexReplyProto> third = batching.submit(null, null);
      assertResourceUnavailableException(batching.submit(null, null));
      executor.runNext();
      Assertions.assertEquals(2, rpcs.size());
      assertResourceUnavailableException(batching.submit(null, null));

      final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
      rpcs.get(1).complete(reply);
      assertResourceUnavailableException(batching.submit(null, null));
      executor.runNext();
      Assertions.assertSame(reply, third.get(5, TimeUnit.SECONDS));
      Assertions.assertFalse(first.isDone());
      Assertions.assertFalse(second.isDone());
      final CompletableFuture<ReadIndexReplyProto> fourth = batching.submit(null, null);
      assertResourceUnavailableException(batching.submit(null, null));
      executor.runNext();
      Assertions.assertEquals(3, rpcs.size());

      rpcs.get(0).complete(reply);
      rpcs.get(2).complete(reply);
      executor.runNext();
      executor.runNext();
      Assertions.assertSame(reply, first.get(5, TimeUnit.SECONDS));
      Assertions.assertSame(reply, second.get(5, TimeUnit.SECONDS));
      Assertions.assertSame(reply, fourth.get(5, TimeUnit.SECONDS));
      Assertions.assertEquals(0, executor.getTaskCount());
    } finally {
      batching.close();
    }
  }

  @Test
  void testAdmissionHeldThroughReentrantBatchCompletionCallbacks() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 2, 2,
        (clientId, type) -> CompletableFuture.completedFuture(reply));
    try {
      final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      final CompletableFuture<Void> firstCallback = first.thenRun(() -> {
        Assertions.assertFalse(second.isDone());
        assertResourceUnavailableException(batching.submit(null, null));
      });
      final CompletableFuture<Void> lastCallback = second.thenRun(() -> {
        Assertions.assertTrue(first.isDone());
        assertResourceUnavailableException(batching.submit(null, null));
      });
      executor.runNext();
      executor.runNext();
      firstCallback.get(5, TimeUnit.SECONDS);
      lastCallback.get(5, TimeUnit.SECONDS);
      Assertions.assertFalse(batching.submit(null, null).isDone());
      Assertions.assertFalse(batching.submit(null, null).isDone());
      assertResourceUnavailableException(batching.submit(null, null));
    } finally {
      batching.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCancellationDoesNotReleaseAdmissionEarly(boolean inFlight) throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 2, 1, (clientId, type) -> rpc);
    try {
      final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      if (inFlight) {
        executor.runNext();
      }
      Assertions.assertTrue(first.cancel(false));
      assertResourceUnavailableException(batching.submit(null, null));
      if (!inFlight) {
        executor.runNext();
      }
      final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
      rpc.complete(reply);
      executor.runNext();
      Assertions.assertTrue(first.isCancelled());
      Assertions.assertSame(reply, second.get(5, TimeUnit.SECONDS));
      Assertions.assertFalse(batching.submit(null, null).isDone());
      Assertions.assertFalse(batching.submit(null, null).isDone());
    } finally {
      batching.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRpcFailureReturnsAdmissionCapacity(boolean synchronousFailure) throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger sends = new AtomicInteger();
    final RuntimeException failure = new RuntimeException("read index failed");
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 2, 1, (clientId, type) -> {
      if (sends.incrementAndGet() == 1) {
        if (synchronousFailure) {
          throw failure;
        }
        final CompletableFuture<ReadIndexReplyProto> failed = new CompletableFuture<>();
        failed.completeExceptionally(new CompletionException(failure));
        return failed;
      }
      return CompletableFuture.completedFuture(reply);
    });
    try {
      final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      executor.runNext();
      Assertions.assertFalse(first.isDone());
      Assertions.assertFalse(second.isDone());
      Assertions.assertEquals(1, executor.getTaskCount());
      assertResourceUnavailableException(batching.submit(null, null));
      executor.runNext();
      for (CompletableFuture<ReadIndexReplyProto> future : Arrays.asList(first, second)) {
        Assertions.assertSame(failure,
            Assertions.assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS)).getCause());
      }
      final CompletableFuture<ReadIndexReplyProto> next = batching.submit(null, null);
      final CompletableFuture<ReadIndexReplyProto> last = batching.submit(null, null);
      executor.runNext();
      executor.runNext();
      Assertions.assertSame(reply, next.get(5, TimeUnit.SECONDS));
      Assertions.assertSame(reply, last.get(5, TimeUnit.SECONDS));
    } finally {
      batching.close();
    }
  }

  @Test
  void testBatcherCloseFromCompletionCallback() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 3, 1, (clientId, type) -> {
      readIndexCount.incrementAndGet();
      return CompletableFuture.completedFuture(reply);
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
    final CompletableFuture<Void> closing = first.thenRun(batching::close);
    executor.runNext();
    final CompletableFuture<ReadIndexReplyProto> queued = batching.submit(null, null);
    assertResourceUnavailableException(batching.submit(null, null));
    executor.runNext();
    closing.get(5, TimeUnit.SECONDS);
    executor.runNext(); // The next drain was scheduled before the first completion closed the batcher.
    Assertions.assertSame(reply, first.get(5, TimeUnit.SECONDS));
    assertReadIndexException(second);
    assertReadIndexException(queued);
    assertReadIndexException(batching.submit(null, null));
    Assertions.assertEquals(1, readIndexCount.get());
    Assertions.assertEquals(0, executor.getTaskCount());
  }

  @Test
  void testConcurrentSubmittersCannotExceedAdmissionLimit() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final ExecutorService submitters = Executors.newFixedThreadPool(4);
    final CountDownLatch start = new CountDownLatch(1);
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(executor, executor, 32, 2,
        (clientId, type) -> CompletableFuture.completedFuture(reply));
    final List<CompletableFuture<List<CompletableFuture<ReadIndexReplyProto>>>> submissions = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        submissions.add(CompletableFuture.supplyAsync(() -> {
          final List<CompletableFuture<ReadIndexReplyProto>> reads = new ArrayList<>();
          try {
            Assertions.assertTrue(start.await(5, TimeUnit.SECONDS));
            for (int j = 0; j < 64; j++) {
              reads.add(batching.submit(null, null));
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
          }
          return reads;
        }, submitters));
      }
      start.countDown();
      final List<CompletableFuture<ReadIndexReplyProto>> admitted = new ArrayList<>();
      for (CompletableFuture<List<CompletableFuture<ReadIndexReplyProto>>> submission : submissions) {
        for (CompletableFuture<ReadIndexReplyProto> read : submission.get(5, TimeUnit.SECONDS)) {
          if (read.isCompletedExceptionally()) {
            assertResourceUnavailableException(read);
          } else {
            admitted.add(read);
          }
        }
      }
      Assertions.assertEquals(32, admitted.size());
      Assertions.assertEquals(1, executor.getTaskCount());
      executor.runNext();
      executor.runNext();
      for (CompletableFuture<ReadIndexReplyProto> read : admitted) {
        Assertions.assertSame(reply, read.get(5, TimeUnit.SECONDS));
      }
    } finally {
      start.countDown();
      batching.close();
      submitters.shutdownNow();
      Assertions.assertTrue(submitters.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void testMaxInFlightConfiguration() {
    final RaftProperties properties = new RaftProperties();
    Assertions.assertFalse(RaftServerConfigKeys.Read.ReadIndex.Batch.enabled(properties));
    Assertions.assertEquals(1, RaftServerConfigKeys.Read.ReadIndex.Batch.maxInFlight(properties));

    RaftServerConfigKeys.Read.ReadIndex.Batch.setMaxInFlight(properties, 4);
    Assertions.assertEquals(4, RaftServerConfigKeys.Read.ReadIndex.Batch.maxInFlight(properties));
    for (int invalid : new int[]{0, -1}) {
      Assertions.assertThrows(IllegalArgumentException.class,
          () -> RaftServerConfigKeys.Read.ReadIndex.Batch.setMaxInFlight(properties, invalid));
      properties.setInt(RaftServerConfigKeys.Read.ReadIndex.Batch.MAX_IN_FLIGHT_KEY, invalid);
      Assertions.assertThrows(IllegalArgumentException.class,
          () -> RaftServerConfigKeys.Read.ReadIndex.Batch.maxInFlight(properties));
    }
  }

  @Test
  void testRejectedDrainFailsActiveAndQueuedReadsAsynchronously() throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(dispatch, completion, 2, 1, (clientId, type) -> rpc);
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    dispatch.runNext();
    final CompletableFuture<ReadIndexReplyProto> queued = batching.submit(null, null);
    final CompletableFuture<Thread> callback = queued.handle((reply, failure) -> Thread.currentThread());

    dispatch.rejectNewTasks();
    rpc.complete(ReadIndexReplyProto.getDefaultInstance());
    Assertions.assertNotSame(Thread.currentThread(), callback.get(5, TimeUnit.SECONDS));
    assertReadIndexException(first);
    assertReadIndexException(queued);
    assertReadIndexException(batching.submit(null, null));
    while (completion.getTaskCount() > 0) {
      completion.runNext();
    }
    assertReadIndexException(first);
  }

  @ParameterizedTest
  @CsvSource({"1, false", "1, true", "2, true", "4, true"})
  void testCloseCompletesQueuedAndInFlightBatchesExceptionally(int maxInFlight, boolean replyBeforeClose)
      throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final List<CompletableFuture<ReadIndexReplyProto>> rpcs = new ArrayList<>();
    final int elementLimit = 2 * (maxInFlight + 1);
    final ReadIndexBatching batching = new ReadIndexBatching(
        executor, executor, elementLimit, maxInFlight, (clientId, type) -> {
      final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
      rpcs.add(rpc);
      return rpc;
    });
    final List<CompletableFuture<ReadIndexReplyProto>> replies = new ArrayList<>();
    for (int i = 0; i < maxInFlight; i++) {
      replies.add(batching.submit(null, null));
      replies.add(batching.submit(null, null));
      executor.runNext();
    }
    replies.add(batching.submit(null, null));
    replies.add(batching.submit(null, null));
    Assertions.assertEquals(maxInFlight, rpcs.size());
    assertResourceUnavailableException(batching.submit(null, null));

    if (replyBeforeClose) {
      rpcs.get(0).complete(ReadIndexReplyProto.getDefaultInstance());
    }
    Assertions.assertFalse(replies.get(0).isDone());
    batching.close();
    batching.close();
    for (CompletableFuture<ReadIndexReplyProto> reply : replies) {
      assertReadIndexException(reply);
    }

    rpcs.forEach(rpc -> rpc.complete(ReadIndexReplyProto.getDefaultInstance()));
    while (executor.getTaskCount() > 0) {
      executor.runNext();
    }
    Assertions.assertEquals(maxInFlight, rpcs.size());
    for (CompletableFuture<ReadIndexReplyProto> reply : replies) {
      assertReadIndexException(reply);
    }
    assertReadIndexException(batching.submit(null, null));
  }

  @Test
  void testScheduleFailureClosesBatching() throws Exception {
    final ReadIndexBatching batching = new ReadIndexBatching(
        command -> {
          throw new RejectedExecutionException("closed");
        }, Runnable::run, 4096, 1, (clientId, readRequestType) -> CompletableFuture.completedFuture(
            ReadIndexReplyProto.getDefaultInstance()));

    final CompletableFuture<ReadIndexReplyProto> rejected = batching.submit(null, null);
    assertReadIndexException(rejected);

    final CompletableFuture<ReadIndexReplyProto> afterClose = batching.submit(null, null);
    assertReadIndexException(afterClose);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  void testCompletionScheduleFailureClosesBatching(int maxInFlight) throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final List<CompletableFuture<ReadIndexReplyProto>> rpcs = new ArrayList<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        dispatch, completion, 4096, maxInFlight, (clientId, readRequestType) -> {
      final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
      rpcs.add(rpc);
      return rpc;
    });
    final List<CompletableFuture<ReadIndexReplyProto>> replies = new ArrayList<>();
    for (int i = 0; i < maxInFlight; i++) {
      replies.add(batching.submit(null, null));
      dispatch.runNext();
    }
    replies.add(batching.submit(null, null));
    Assertions.assertEquals(maxInFlight, rpcs.size());

    completion.rejectNewTasks();
    rpcs.get(0).complete(ReadIndexReplyProto.getDefaultInstance());

    for (CompletableFuture<ReadIndexReplyProto> reply : replies) {
      assertReadIndexException(reply);
    }
    Assertions.assertEquals(0, dispatch.getTaskCount());
    assertReadIndexException(batching.submit(null, null));
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 4})
  void testBoundsInFlightBatchesAndCompletesOutOfOrder(int maxInFlight) throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final List<ClientId> sent = new ArrayList<>();
    final ReadRequestTypeProto readRequestType = RaftClientRequest.readRequestType().getRead();
    final List<CompletableFuture<ReadIndexReplyProto>> rpcs = new ArrayList<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        dispatch, completion, 4096, maxInFlight, (clientId, type) -> {
      sent.add(clientId);
      Assertions.assertSame(readRequestType, type);
      final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
      rpcs.add(rpc);
      return rpc;
    });
    final List<ClientId> clientIds = new ArrayList<>();
    final List<CompletableFuture<ReadIndexReplyProto>> replies = new ArrayList<>();
    for (int i = 0; i <= maxInFlight; i++) {
      for (int j = 0; j < 2; j++) {
        final ClientId clientId = ClientId.randomId();
        clientIds.add(clientId);
        replies.add(batching.submit(clientId, readRequestType));
      }
      if (i < maxInFlight) {
        Assertions.assertEquals(1, dispatch.getTaskCount());
        dispatch.runNext();
        Assertions.assertEquals(i + 1, rpcs.size());
        Assertions.assertSame(clientIds.get(2 * i), sent.get(i));
      }
    }
    Assertions.assertEquals(0, dispatch.getTaskCount());

    final ReadIndexReplyProto laterReply = ReadIndexReplyProto.newBuilder().setReadIndex(10L * maxInFlight).build();
    rpcs.get(maxInFlight - 1).complete(laterReply);
    dispatch.runNext();
    Assertions.assertEquals(maxInFlight + 1, rpcs.size());
    Assertions.assertSame(clientIds.get(2 * maxInFlight), sent.get(maxInFlight));
    Assertions.assertFalse(replies.get(2 * (maxInFlight - 1)).isDone());

    completion.runNext();
    Assertions.assertSame(laterReply, replies.get(2 * (maxInFlight - 1)).get(5, TimeUnit.SECONDS));
    Assertions.assertSame(laterReply, replies.get(2 * (maxInFlight - 1) + 1).get(5, TimeUnit.SECONDS));
    Assertions.assertFalse(replies.get(0).isDone());

    for (int i = 0; i <= maxInFlight; i++) {
      if (i == maxInFlight - 1) {
        continue;
      }
      final ReadIndexReplyProto reply = ReadIndexReplyProto.newBuilder().setReadIndex(10L * (i + 1)).build();
      rpcs.get(i).complete(reply);
      completion.runNext();
      Assertions.assertSame(reply, replies.get(2 * i).get(5, TimeUnit.SECONDS));
      Assertions.assertSame(reply, replies.get(2 * i + 1).get(5, TimeUnit.SECONDS));
    }
    Assertions.assertEquals(0, dispatch.getTaskCount());
    Assertions.assertEquals(0, completion.getTaskCount());
  }

  @Test
  void testReleasesRpcSlotBeforeCompletion() throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final List<CompletableFuture<ReadIndexReplyProto>> rpcs = new ArrayList<>();
    final ReadIndexBatching batching = new ReadIndexBatching(dispatch, completion, 2, 1, (clientId, type) -> {
      final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
      rpcs.add(rpc);
      return rpc;
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    dispatch.runNext();
    final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
    Assertions.assertEquals(0, dispatch.getTaskCount());

    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    rpcs.get(0).complete(reply);
    Assertions.assertEquals(1, completion.getTaskCount());
    Assertions.assertEquals(1, dispatch.getTaskCount());
    dispatch.runNext();
    Assertions.assertEquals(2, rpcs.size());
    Assertions.assertFalse(first.isDone());
    assertResourceUnavailableException(batching.submit(null, null));

    completion.runNext();
    Assertions.assertSame(reply, first.get(5, TimeUnit.SECONDS));
    Assertions.assertFalse(second.isDone());
    final CompletableFuture<ReadIndexReplyProto> third = batching.submit(null, null);
    Assertions.assertFalse(third.isDone());
    rpcs.get(1).complete(reply);
    dispatch.runNext();
    Assertions.assertEquals(3, rpcs.size());

    // Shutdown must find both a batch awaiting completion and an RPC still in flight.
    batching.close();
    completion.runNext();
    rpcs.get(2).complete(reply);
    assertReadIndexException(second);
    assertReadIndexException(third);
    Assertions.assertEquals(0, completion.getTaskCount());
  }

  @Test
  void testSubmitDuringSendDoesNotScheduleAnotherDrain() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final CompletableFuture<Void> sending = new CompletableFuture<>();
    final CompletableFuture<Void> resume = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        executor, executor, 4096, 2, (clientId, readRequestType) -> {
      if (readIndexCount.incrementAndGet() == 1) {
        sending.complete(null);
        resume.join();
      }
      return new CompletableFuture<>();
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    final CompletableFuture<Void> drain = CompletableFuture.runAsync(executor::runNext);
    try {
      sending.get(5, TimeUnit.SECONDS);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      Assertions.assertEquals(0, executor.getTaskCount());
      Assertions.assertEquals(1, readIndexCount.get());

      resume.complete(null);
      drain.get(5, TimeUnit.SECONDS);
      Assertions.assertEquals(1, executor.getTaskCount());
      executor.runNext();
      Assertions.assertEquals(2, readIndexCount.get());
      Assertions.assertFalse(first.isDone());
      Assertions.assertFalse(second.isDone());
      Assertions.assertEquals(0, executor.getTaskCount());
    } finally {
      resume.complete(null);
      drain.get(5, TimeUnit.SECONDS);
      batching.close();
    }
    assertReadIndexException(first);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testReadIndexFailuresAreBatchLocal(boolean synchronousFailure) throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final CompletableFuture<ReadIndexReplyProto> firstRpc = new CompletableFuture<>();
    final RuntimeException failure = new RuntimeException("read index failed");
    final ReadIndexReplyProto success = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(
        dispatch, completion, 4096, 2, (clientId, readRequestType) -> {
      final int count = readIndexCount.incrementAndGet();
      if (count == 1) {
        return firstRpc;
      } else if (count == 2) {
        if (synchronousFailure) {
          throw failure;
        }
        final CompletableFuture<ReadIndexReplyProto> failed = new CompletableFuture<>();
        failed.completeExceptionally(failure);
        return failed;
      }
      return CompletableFuture.completedFuture(success);
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    dispatch.runNext();
    final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
    dispatch.runNext();
    final CompletableFuture<ReadIndexReplyProto> third = batching.submit(null, null);
    dispatch.runNext();
    Assertions.assertEquals(3, readIndexCount.get());
    Assertions.assertFalse(second.isDone());

    completion.runNext();
    Assertions.assertSame(failure,
        Assertions.assertThrows(ExecutionException.class, () -> second.get(5, TimeUnit.SECONDS)).getCause());
    Assertions.assertFalse(first.isDone());
    Assertions.assertFalse(third.isDone());
    completion.runNext();
    Assertions.assertSame(success, third.get(5, TimeUnit.SECONDS));
    Assertions.assertFalse(first.isDone());

    firstRpc.complete(success);
    completion.runNext();
    Assertions.assertSame(success, first.get(5, TimeUnit.SECONDS));
    Assertions.assertEquals(0, dispatch.getTaskCount());
    Assertions.assertEquals(0, completion.getTaskCount());
  }

  @Test
  void testCloseBeforeScheduledDrainDoesNotSend() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final ReadIndexBatching batching = new ReadIndexBatching(
        executor, executor, 4096, 2, (clientId, readRequestType) -> {
      readIndexCount.incrementAndGet();
      return new CompletableFuture<>();
    });
    final CompletableFuture<ReadIndexReplyProto> reply = batching.submit(null, null);
    batching.close();
    assertReadIndexException(batching.submit(null, null));
    executor.runNext();
    assertReadIndexException(reply);
    Assertions.assertEquals(0, readIndexCount.get());
    Assertions.assertEquals(0, executor.getTaskCount());
  }

  @Test
  void testNextDrainScheduleFailureClosesBatching() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final CompletableFuture<Void> sending = new CompletableFuture<>();
    final CompletableFuture<Void> resume = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        executor, executor, 4096, 2, (clientId, readRequestType) -> {
      readIndexCount.incrementAndGet();
      sending.complete(null);
      resume.join();
      return new CompletableFuture<>();
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    final CompletableFuture<Void> drain = CompletableFuture.runAsync(executor::runNext);
    try {
      sending.get(5, TimeUnit.SECONDS);
      final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
      executor.rejectNewTasks();
      resume.complete(null);
      drain.get(5, TimeUnit.SECONDS);
      assertReadIndexException(first);
      assertReadIndexException(second);
      assertReadIndexException(batching.submit(null, null));
      Assertions.assertEquals(1, readIndexCount.get());
    } finally {
      resume.complete(null);
      drain.get(5, TimeUnit.SECONDS);
      batching.close();
    }
  }

  @Test
  void testCloseDuringBatchCompletionSettlesRemainingMembers() throws Exception {
    final CapturingExecutor dispatch = new CapturingExecutor();
    final CapturingExecutor completion = new CapturingExecutor();
    final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        dispatch, completion, 4096, 1, (clientId, readRequestType) -> rpc);
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
    dispatch.runNext();
    final CompletableFuture<ReadIndexReplyProto> queued = batching.submit(null, null);

    final CountDownLatch completing = new CountDownLatch(1);
    final CompletableFuture<Void> resume = new CompletableFuture<>();
    final CompletableFuture<Void> continuation = first.thenRun(() -> {
      completing.countDown();
      resume.join();
    });
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    rpc.complete(reply);
    final CompletableFuture<Void> completingBatch = CompletableFuture.runAsync(completion::runNext);
    try {
      Assertions.assertTrue(completing.await(5, TimeUnit.SECONDS));
      batching.close();
      Assertions.assertSame(reply, first.get(5, TimeUnit.SECONDS));
      assertReadIndexException(second);
      assertReadIndexException(queued);
    } finally {
      resume.complete(null);
      completingBatch.get(5, TimeUnit.SECONDS);
      continuation.get(5, TimeUnit.SECONDS);
      batching.close();
    }
    dispatch.runNext();
    assertReadIndexException(second);
    Assertions.assertEquals(0, dispatch.getTaskCount());
    Assertions.assertEquals(0, completion.getTaskCount());
  }

  @Test
  void testCloseDuringSendDoesNotWaitForSender() throws Exception {
    final CapturingExecutor executor = new CapturingExecutor();
    final AtomicInteger readIndexCount = new AtomicInteger();
    final CountDownLatch sending = new CountDownLatch(1);
    final CompletableFuture<Void> resume = new CompletableFuture<>();
    final CompletableFuture<ReadIndexReplyProto> rpc = new CompletableFuture<>();
    final ReadIndexBatching batching = new ReadIndexBatching(
        executor, executor, 4096, 2, (clientId, readRequestType) -> {
      readIndexCount.incrementAndGet();
      sending.countDown();
      resume.join();
      return rpc;
    });
    final CompletableFuture<ReadIndexReplyProto> first = batching.submit(null, null);
    final CompletableFuture<ReadIndexReplyProto> second = batching.submit(null, null);
    final CompletableFuture<Void> drain = CompletableFuture.runAsync(executor::runNext);
    try {
      Assertions.assertTrue(sending.await(5, TimeUnit.SECONDS));
      batching.close();
      assertReadIndexException(first);
      assertReadIndexException(second);
    } finally {
      resume.complete(null);
      drain.get(5, TimeUnit.SECONDS);
      batching.close();
    }
    rpc.complete(ReadIndexReplyProto.getDefaultInstance());
    while (executor.getTaskCount() > 0) {
      executor.runNext();
    }
    Assertions.assertEquals(1, readIndexCount.get());
    assertReadIndexException(first);
    assertReadIndexException(second);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testConcurrentSubmittersTerminate(boolean closeWhileSubmitting) throws Exception {
    final ExecutorService dispatch = Executors.newSingleThreadExecutor();
    final ExecutorService completion = Executors.newFixedThreadPool(4);
    final ExecutorService submitters = Executors.newFixedThreadPool(4);
    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch submitted = new CountDownLatch(4);
    final ReadIndexReplyProto reply = ReadIndexReplyProto.getDefaultInstance();
    final ReadIndexBatching batching = new ReadIndexBatching(dispatch, completion, 4096, 2,
        (clientId, readRequestType) -> CompletableFuture.completedFuture(reply));
    final List<CompletableFuture<List<CompletableFuture<ReadIndexReplyProto>>>> submissions = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        submissions.add(CompletableFuture.supplyAsync(() -> {
          final List<CompletableFuture<ReadIndexReplyProto>> replies = new ArrayList<>();
          try {
            Assertions.assertTrue(start.await(5, TimeUnit.SECONDS));
            replies.add(batching.submit(null, null));
            submitted.countDown();
            Assertions.assertTrue(submitted.await(5, TimeUnit.SECONDS));
            for (int j = 1; j < 100; j++) {
              replies.add(batching.submit(null, null));
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
          }
          return replies;
        }, submitters));
      }
      start.countDown();
      Assertions.assertTrue(submitted.await(5, TimeUnit.SECONDS));
      if (closeWhileSubmitting) {
        batching.close();
      }
      for (CompletableFuture<List<CompletableFuture<ReadIndexReplyProto>>> submission : submissions) {
        final List<CompletableFuture<ReadIndexReplyProto>> replies = submission.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(100, replies.size());
        for (CompletableFuture<ReadIndexReplyProto> future : replies) {
          if (!closeWhileSubmitting || !future.isCompletedExceptionally()) {
            Assertions.assertSame(reply, future.get(5, TimeUnit.SECONDS));
          } else {
            assertReadIndexException(future);
          }
        }
      }
    } finally {
      start.countDown();
      batching.close();
      submitters.shutdownNow();
      dispatch.shutdownNow();
      completion.shutdownNow();
      Assertions.assertTrue(submitters.awaitTermination(5, TimeUnit.SECONDS));
      Assertions.assertTrue(dispatch.awaitTermination(5, TimeUnit.SECONDS));
      Assertions.assertTrue(completion.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static void assertResourceUnavailableException(CompletableFuture<ReadIndexReplyProto> future) {
    Assertions.assertTrue(future.isCompletedExceptionally(), "Admission rejection must be immediate.");
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
        () -> future.get(5, TimeUnit.SECONDS));
    Assertions.assertInstanceOf(ResourceUnavailableException.class, failure.getCause());
  }

  private static void assertReadIndexException(CompletableFuture<ReadIndexReplyProto> future) throws Exception {
    final ExecutionException e = Assertions.assertThrows(ExecutionException.class,
        () -> future.get(5, TimeUnit.SECONDS));
    Assertions.assertTrue(e.getCause() instanceof ReadIndexException);
  }

  private static class CapturingExecutor implements Executor {
    private final List<Runnable> tasks = new ArrayList<>();
    private boolean rejectNewTasks;

    public synchronized int getTaskCount() {
      return tasks.size();
    }

    @Override
    public synchronized void execute(Runnable command) {
      if (rejectNewTasks) {
        throw new RejectedExecutionException("closed");
      }
      tasks.add(command);
    }

    void runNext() {
      final Runnable task;
      synchronized (this) {
        task = tasks.remove(0);
      }
      task.run();
    }

    synchronized void rejectNewTasks() {
      rejectNewTasks = true;
    }
  }
}
