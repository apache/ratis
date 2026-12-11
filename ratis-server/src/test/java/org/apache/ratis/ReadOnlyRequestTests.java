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
package org.apache.ratis;

import org.apache.ratis.ReadOnlyRequestWithLongTimeoutTests.BlockingCounterStateMachine;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.RaftRetryFailureException;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ServerNotReadyException;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.Slf4jUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.ratis.server.impl.RaftServerTestUtil.readIndexAsync;
import static org.apache.ratis.server.impl.RaftServerTestUtil.readOnlyAsync;

public abstract class ReadOnlyRequestTests<CLUSTER extends MiniRaftCluster>
  extends BaseTest
  implements MiniRaftCluster.Factory.Get<CLUSTER> {

  {
    Slf4jUtils.setLogLevel(RaftServer.Division.LOG, Level.DEBUG);
  }

  static final int NUM_SERVERS = 3;

  static final String INCREMENT_STRING = "INCREMENT";
  static final String WAIT_AND_INCREMENT_STRING = "WAIT_AND_INCREMENT";
  static final String QUERY_STRING = "QUERY";

  public static final Message INCREMENT = new RaftTestUtil.SimpleMessage(INCREMENT_STRING);
  public static final Message WAIT_AND_INCREMENT = new RaftTestUtil.SimpleMessage(WAIT_AND_INCREMENT_STRING);
  public static final Message QUERY = new RaftTestUtil.SimpleMessage(QUERY_STRING);

  @BeforeEach
  public void setup() {
    final RaftProperties p = getProperties();
    CounterStateMachine.setProperties(p);
  }

  public static void assertOption(RaftServerConfigKeys.Read.Option expected, RaftProperties properties) {
    final RaftServerConfigKeys.Read.Option computed = RaftServerConfigKeys.Read.option(properties);
    Assertions.assertEquals(expected, computed);
  }

  @Test
  public void testReadOnly() throws Exception {
    assertOption(RaftServerConfigKeys.Read.Option.DEFAULT,  getProperties());
    runWithNewCluster(NUM_SERVERS, ReadOnlyRequestTests::runTestReadOnly);
  }

  @Test
  public void testLocalReadOnlyExecutor() throws Exception {
    runWithNewCluster(NUM_SERVERS, ReadOnlyRequestTests::runTestLocalReadOnlyExecutor);
  }

  static <C extends MiniRaftCluster> void runTestLocalReadOnlyExecutor(C cluster) throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final boolean linearizable = RaftServerConfigKeys.Read.option(cluster.getProperties())
        == RaftServerConfigKeys.Read.Option.LINEARIZABLE;
    try (RaftClient client = cluster.createClient(leader.getId())) {
      assertReplyExact(1, client.io().send(INCREMENT));
      for (RaftServer.Division server : cluster.iterateDivisions()) {
        if (!linearizable && !server.getId().equals(leader.getId())) {
          continue;
        }
        final LinkedBlockingQueue<Runnable> queries = new LinkedBlockingQueue<>();
        final CompletableFuture<Message> read = readOnlyAsync(server, client.getId(),
            RaftClientRequest.readRequestType().getRead(), QUERY, queries::add);
        final Runnable query = queries.poll(5, TimeUnit.SECONDS);
        Assertions.assertNotNull(query);
        Assertions.assertFalse(read.isDone());
        query.run();
        Assertions.assertEquals(1, retrieve(read.get(5, TimeUnit.SECONDS)));
        Assertions.assertEquals(1, retrieve(readOnlyAsync(server, client.getId(),
            RaftClientRequest.readAfterWriteConsistentRequestType().getRead(), QUERY, null).get(5, TimeUnit.SECONDS)));
      }
    }
  }

  static <C extends MiniRaftCluster> void runTestReadOnly(C cluster) throws Exception {
    try {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      final RaftPeerId leaderId = leader.getId();

      try (final RaftClient client = cluster.createClient(leaderId)) {
        for (int i = 1; i <= 10; i++) {
          assertReplyExact(i, client.io().send(INCREMENT));
          assertReplyExact(i, client.io().sendReadOnly(QUERY));
          readIndexAsync(leader).get();
          Assertions.assertEquals(i, retrieve(leader.getStateMachine().query(QUERY).get()));
        }
      }
      // Local ReadIndex also works on followers with the default read option.
      final RaftServer.Division follower = cluster.getFollowers().get(0);
      final long readIndex = readIndexAsync(follower).get();
      Assertions.assertTrue(follower.getInfo().getLastAppliedIndex() >= readIndex);
      Assertions.assertEquals(10, retrieve(follower.getStateMachine().query(QUERY).get()));
    } finally {
      cluster.shutdown();
    }
  }
  @Test
  public void testReadTimeout() throws Exception {
    runWithNewCluster(NUM_SERVERS, cluster -> runTestReadTimeout(RaftRetryFailureException.class, cluster));
  }

  static <C extends MiniRaftCluster> void runTestReadTimeout(Class<? extends Throwable> exceptionClass, C cluster)
      throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    try (final RaftClient client = cluster.createClient(leaderId);
         final RaftClient noRetry = cluster.createClient(leaderId, RetryPolicies.noRetry())) {

      assertReplyExact(1, client.io().send(INCREMENT));
      client.admin().transferLeadership(null, 200);

      Assertions.assertThrows(exceptionClass, () -> {
        final RaftClientReply timeoutReply = noRetry.io().sendReadOnly(QUERY);
        Assertions.assertFalse(timeoutReply.isSuccess());
        Assertions.assertNotNull(timeoutReply.getException());
        Assertions.assertInstanceOf(ReadException.class, timeoutReply.getException());
      });
    }
  }

  @Test
  public void testFailFastLinearizableReads() throws Exception {
    final RaftProperties p = getProperties();
    final RaftServerConfigKeys.Read.Option option = RaftServerConfigKeys.Read.option(p);
    final long gap = RaftServerConfigKeys.Read.ReadIndex.gap(p);
    RaftServerConfigKeys.Read.setOption(p, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    RaftServerConfigKeys.Read.ReadIndex.setGap(p, 1);
    p.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, BlockingCounterStateMachine.class, StateMachine.class);
    try {
      runWithNewCluster(NUM_SERVERS, ReadOnlyRequestTests::runTestFailFastLinearizableReads);
    } finally {
      // The properties are shared across the tests.
      RaftServerConfigKeys.Read.setOption(p, option);
      RaftServerConfigKeys.Read.ReadIndex.setGap(p, gap);
    }
  }

  static <C extends MiniRaftCluster> void runTestFailFastLinearizableReads(C cluster) throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final BlockingCounterStateMachine stateMachine = (BlockingCounterStateMachine) leader.getStateMachine();

    try (RaftClient client = cluster.createClient(leader.getId(), RetryPolicies.noRetry())) {
      assertReplyExact(1, client.io().send(INCREMENT));

      final CompletableFuture<RaftClientReply> writeReply = client.async().send(WAIT_AND_INCREMENT);
      try {
        // The write is committed but not yet applied, so the read index is ahead of the applied index.
        Assertions.assertTrue(stateMachine.writeStarted.await(10, TimeUnit.SECONDS), "Write did not start");
        final ReadException e = Assertions.assertThrows(ReadException.class,
            () -> client.io().sendReadOnly(QUERY));
        Assertions.assertTrue(e.getMessage().contains("Failed fast"), () -> "Unexpected exception: " + e);
        final CompletionException localException = Assertions.assertThrows(CompletionException.class,
            () -> readIndexAsync(leader).join());
        Assertions.assertInstanceOf(ReadException.class, localException.getCause());
        Assertions.assertTrue(localException.getCause().getMessage().contains("Failed fast"));
      } finally {
        // Unblock all the servers so that the cluster can make progress and shut down.
        for (RaftServer.Division server : cluster.iterateDivisions()) {
          ((BlockingCounterStateMachine) server.getStateMachine()).allowWrite.countDown();
        }
      }

      // Once the write is applied, the read no longer needs to wait.
      assertReplyExact(2, writeReply.get(10, TimeUnit.SECONDS));
      assertReplyExact(2, client.io().sendReadOnly(QUERY));
    }
  }

  @Test
  public void testReadOnlyRetryWhenLeaderDown() throws Exception {
    runWithNewCluster(NUM_SERVERS, cluster -> runTestReadOnlyRetryWhenLeaderDown(null, cluster));
  }

  static <C extends MiniRaftCluster> void runTestReadOnlyRetryWhenLeaderDown(RetryPolicy retryPolicy, C cluster)
      throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    try (RaftClient client = cluster.createClient(leaderId, retryPolicy)) {
      assertReplyExact(1, client.io().send(INCREMENT));
      assertReplyExact(1, client.io().sendReadOnly(QUERY));

      // kill the leader
      client.admin().transferLeadership(null, 200);

      // readOnly will success after re-election
      assertReplyExact(1, client.io().sendReadOnly(QUERY));
    }
  }

  private static void setInProgressInstallSnapshotIndex(RaftServer.Division server, long index) throws Exception {
    final Field snapshotInstallationHandler = server.getClass().getDeclaredField("snapshotInstallationHandler");
    snapshotInstallationHandler.setAccessible(true);
    final Object handler = snapshotInstallationHandler.get(server);
    final Field inProgressInstallSnapshotIndex = handler.getClass()
        .getDeclaredField("inProgressInstallSnapshotIndex");
    inProgressInstallSnapshotIndex.setAccessible(true);
    ((AtomicLong) inProgressInstallSnapshotIndex.get(handler)).set(index);
  }

  private static void startSnapshotInstallation(RaftServer.Division server, long index) throws Exception {
    setInProgressInstallSnapshotIndex(server, index);
    final Method getState = server.getClass().getDeclaredMethod("getState");
    getState.setAccessible(true);
    final Object state = getState.invoke(server);
    final Method getReadRequests = state.getClass().getDeclaredMethod("getReadRequests");
    getReadRequests.setAccessible(true);
    final Object readRequests = getReadRequests.invoke(state);
    final Method fail = readRequests.getClass().getDeclaredMethod("fail", Throwable.class);
    fail.setAccessible(true);
    fail.invoke(readRequests, new ReadException(server.getMemberId()
        + ": Failed to wait for readIndex as snapshot (" + index + ") installation is started"));
  }

  static void assertSnapshotInstallationReadException(Throwable exception) {
    final Throwable cause = exception instanceof CompletionException && exception.getCause() != null
        ? exception.getCause() : exception;
    Assertions.assertInstanceOf(ReadException.class, cause);
    Assertions.assertTrue(cause.getMessage().contains("snapshot (1) installation is"),
        () -> "Unexpected exception: " + exception);
  }

  static <C extends MiniRaftCluster> void runTestFollowerLinearizableReadFailsWhenInstallingSnapshot(C cluster)
      throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final RaftPeerId leaderId = leader.getId();

    final List<RaftServer.Division> followers = cluster.getFollowers();
    Assertions.assertEquals(2, followers.size());

    final RaftServer.Division follower = followers.get(0);
    final RaftPeerId followerId = follower.getId();

    try (RaftClient leaderClient = cluster.createClient(leaderId);
         RaftClient followerClient = cluster.createClient(followerId, RetryPolicies.noRetry())) {
      assertReplyExact(1, leaderClient.io().send(INCREMENT));
      assertReplyExact(1, followerClient.io().sendReadOnly(QUERY, followerId));

      final CompletableFuture<RaftClientReply> writeReply = leaderClient.async().send(WAIT_AND_INCREMENT);
      try {
        // Hold the leader write until the reads are issued and snapshot installation starts.
        final BlockingCounterStateMachine stateMachine = (BlockingCounterStateMachine) leader.getStateMachine();
        Assertions.assertTrue(stateMachine.writeStarted.await(10, TimeUnit.SECONDS), "Write did not start");
        // This reader is a different client, so global consistency must include the pending write.
        Assertions.assertEquals(followerId, followerClient.getLeaderId());
        final CompletableFuture<RaftClientReply> pendingRead = followerClient.async().sendReadAfterWrite(QUERY, true);
        final CompletableFuture<Long> pendingReadIndex = readIndexAsync(follower, leaderClient.getId(),
            RaftClientRequest.readAfterWriteConsistentRequestType().getRead());
        Assertions.assertFalse(pendingRead.isDone(), () -> "pendingRead=" + pendingRead);
        Assertions.assertFalse(pendingReadIndex.isDone(), () -> "pendingReadIndex=" + pendingReadIndex);

        startSnapshotInstallation(follower, 1);
        try {
          // Let the leader advance its applied/replied index so pending ReadIndex heartbeats can complete.
          stateMachine.allowWrite.countDown();
          final CompletableFuture<Long> readIndex = readIndexAsync(follower);
          final CompletionException localException = Assertions.assertThrows(CompletionException.class, readIndex::join);
          assertSnapshotInstallationReadException(localException);
          assertSnapshotInstallationReadException(Assertions.assertThrows(CompletionException.class,
              pendingReadIndex::join));

          final CompletionException pendingException = Assertions.assertThrows(CompletionException.class,
              pendingRead::join);
          assertSnapshotInstallationReadException(pendingException);

          final ReadException readException = Assertions.assertThrows(ReadException.class,
              () -> followerClient.io().sendReadOnly(QUERY, followerId));
          assertSnapshotInstallationReadException(readException);
        } finally {
          setInProgressInstallSnapshotIndex(follower, -1);
        }
      } finally {
        for (RaftServer.Division server : cluster.iterateDivisions()) {
          ((BlockingCounterStateMachine) server.getStateMachine()).allowWrite.countDown();
        }
      }

      assertReplyExact(2, writeReply.join());
      assertReplyExact(2, followerClient.io().sendReadOnly(QUERY, followerId));
    }
  }

  @Test
  public void testReadIndexAsyncFailsWhenServerNotRunning() throws Exception {
    runWithNewCluster(NUM_SERVERS, cluster -> {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      cluster.killServer(leader.getId());

      Assertions.assertThrows(ServerNotReadyException.class, () -> readIndexAsync(leader));
    });
  }

  static int retrieve(RaftClientReply reply) {
    Assertions.assertTrue(reply.isSuccess());
    return retrieve(reply.getMessage());
  }

  static int retrieve(Message message) {
    return Integer.parseInt(message.getContent().toString(StandardCharsets.UTF_8));
  }

  public static void assertReplyExact(int expectedCount, RaftClientReply reply) {
    Assertions.assertTrue(reply.isSuccess());
    final int retrieved = retrieve(reply);
    Assertions.assertEquals(expectedCount, retrieved, () -> "reply=" + reply);
  }

  static void assertReplyAtLeast(int minCount, RaftClientReply reply) {
    Assertions.assertTrue(reply.isSuccess());
    final int retrieved = retrieve(reply);
    Assertions.assertTrue(retrieved >= minCount,
        () -> "retrieved = " + retrieved + " < minCount = " + minCount + ", reply=" + reply);
  }

  public static void assertLongAtLeast(int minCount, long retrieved) {
    Assertions.assertTrue(retrieved >= minCount,
        () -> "retrieved = " + retrieved + " < minCount = " + minCount);
  }

  /**
   * CounterStateMachine support 3 operations
   * 1. increment
   * 2. get
   * 3. waitAndIncrement
   */
  public static class CounterStateMachine extends BaseStateMachine {
    static void setProperties(RaftProperties properties) {
      properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, CounterStateMachine.class, StateMachine.class);
    }

    private final AtomicLong counter = new AtomicLong(0L);

    @Override
    public CompletableFuture<Message> query(Message request) {
      return toMessageFuture(counter.get());
    }

    static CompletableFuture<Message> toMessageFuture(long count) {
      return CompletableFuture.completedFuture(Message.valueOf(String.valueOf(count)));
    }

    @Override
    public CompletableFuture<Message> queryStale(Message request, long minIndex) {
      return query(request);
    }

    private void sleepQuietly(int millis) {
      try {
        Thread.sleep(millis);
      } catch (InterruptedException e) {
        LOG.debug("{} be interrupted", Thread.currentThread());
        Thread.currentThread().interrupt();
      }
    }

    public long getCount() {
      return counter.get();
    }

    private long increment() {
      return counter.incrementAndGet();
    }

    private long waitAndIncrement() {
      sleepQuietly(500);
      return increment();
    }

    private long timeoutIncrement() {
      sleepQuietly(5000);
      return increment();
    }


    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      final LogEntryProto logEntry = trx.getLogEntry();
      final TermIndex ti = TermIndex.valueOf(logEntry);
      updateLastAppliedTermIndex(ti);
      LOG.info("{}: updateLastAppliedTermIndex {}", getId(), ti);

      final String command = logEntry.getStateMachineLogEntry().getLogData().toString(StandardCharsets.UTF_8);

      final long updatedCount;
      if (command.equals(INCREMENT_STRING)) {
        updatedCount = increment();
      } else if (command.equals(WAIT_AND_INCREMENT_STRING)) {
        updatedCount = waitAndIncrement();
      } else {
        updatedCount = timeoutIncrement();
      }
      LOG.info("{}: Applied {} command {}, updatedCount={}", getId(), ti, command, updatedCount);

      return toMessageFuture(updatedCount);
    }
  }
}
