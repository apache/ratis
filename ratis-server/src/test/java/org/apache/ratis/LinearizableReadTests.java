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
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.retry.ExceptionDependentRetry;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.Slf4jUtils;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.function.CheckedConsumer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static org.apache.ratis.ReadOnlyRequestTests.CounterStateMachine;
import static org.apache.ratis.ReadOnlyRequestTests.INCREMENT;
import static org.apache.ratis.ReadOnlyRequestTests.QUERY;
import static org.apache.ratis.ReadOnlyRequestTests.WAIT_AND_INCREMENT;
import static org.apache.ratis.ReadOnlyRequestTests.assertLongAtLeast;
import static org.apache.ratis.ReadOnlyRequestTests.assertOption;
import static org.apache.ratis.ReadOnlyRequestTests.assertReplyAtLeast;
import static org.apache.ratis.ReadOnlyRequestTests.assertReplyExact;
import static org.apache.ratis.ReadOnlyRequestTests.retrieve;
import static org.apache.ratis.server.RaftServerConfigKeys.Read.Option.LINEARIZABLE;
import static org.apache.ratis.server.impl.RaftServerTestUtil.readIndexAsync;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** Test for the {@link RaftServerConfigKeys.Read.Option#LINEARIZABLE} feature. */
public abstract class LinearizableReadTests<CLUSTER extends MiniRaftCluster>
  extends BaseTest
  implements MiniRaftCluster.Factory.Get<CLUSTER> {

  {
    Slf4jUtils.setLogLevel(RaftServer.Division.LOG, Level.DEBUG);
    Slf4jUtils.setLogLevel(RaftClient.LOG, Level.DEBUG);
  }

  public abstract boolean isLeaderLeaseEnabled();

  public abstract Type readIndexType();

  public boolean readIndexBatchEnabled() {
    return false;
  }

  public int readIndexBatchMaxInFlight() {
    return RaftServerConfigKeys.Read.ReadIndex.Batch.MAX_IN_FLIGHT_DEFAULT;
  }

  public final void assertRaftProperties(RaftProperties p) {
    assertOption(LINEARIZABLE, p);
    assertEquals(isLeaderLeaseEnabled(), RaftServerConfigKeys.Read.leaderLeaseEnabled(p));
    assertSame(readIndexType(), RaftServerConfigKeys.Read.ReadIndex.type(p));
    assertEquals(readIndexBatchEnabled(), RaftServerConfigKeys.Read.ReadIndex.Batch.enabled(p));
    assertEquals(readIndexBatchMaxInFlight(), RaftServerConfigKeys.Read.ReadIndex.Batch.maxInFlight(p));
  }

  protected void runWithNewCluster(CheckedConsumer<CLUSTER, Exception> testCase) throws Exception {
    runWithNewCluster(3, 0, true, cluster -> {
      assertRaftProperties(cluster.getProperties());
      testCase.accept(cluster);
    });
  }

  @BeforeEach
  public void setup() {
    final RaftProperties p = getProperties();
    CounterStateMachine.setProperties(p);
    RaftServerConfigKeys.Read.setOption(p, LINEARIZABLE);
    RaftServerConfigKeys.Read.setLeaderLeaseEnabled(p, isLeaderLeaseEnabled());
    RaftServerConfigKeys.Read.ReadIndex.setType(p, readIndexType());
    RaftServerConfigKeys.Read.ReadIndex.Batch.setEnabled(p, readIndexBatchEnabled());
    RaftServerConfigKeys.Read.ReadIndex.Batch.setMaxInFlight(p, readIndexBatchMaxInFlight());

    // Enable dummy request so linearizable-read tests exercise the default ordered-async bootstrap path.
    RaftClientConfigKeys.Async.Experimental.setSendDummyRequest(p, true);
  }

  @Test
  public void testLinearizableRead() throws Exception {
    runWithNewCluster(ReadOnlyRequestTests::runTestReadOnly);
  }

  @Test
  public void testLocalReadOnlyExecutor() throws Exception {
    runWithNewCluster(ReadOnlyRequestTests::runTestLocalReadOnlyExecutor);
  }

  @Test
  public void testOrderedReadToExplicitLeader() throws Exception {
    runWithNewCluster(1, cluster -> {
      final RaftPeerId leader = RaftTestUtil.waitForLeader(cluster).getId();
      try (RaftClient client = cluster.createClient(RetryPolicies.noRetry())) {
        for (int i = 1; i <= 5; i++) {
          assertReplyExact(i, client.async().send(INCREMENT).get(5, TimeUnit.SECONDS));
          assertReplyExact(i, client.async().sendReadOnly(QUERY, leader).get(5, TimeUnit.SECONDS));
          assertReplyExact(i, client.async().sendReadOnly(QUERY).get(5, TimeUnit.SECONDS));
        }
      }
    });
  }

  @Test
  public void testLinearizableReadTimeout() throws Exception {
    runWithNewCluster(cluster -> ReadOnlyRequestTests.runTestReadTimeout(ReadIndexException.class, cluster));
  }

  @Test
  public void testFollowerLinearizableRead() throws Exception {
    runWithNewCluster(LinearizableReadTests::runTestFollowerLinearizableRead);
  }

  @Test
  public void testFollowerLinearizableReadFailsWhenLeaderUnknown() throws Exception {
    runWithNewCluster(LinearizableReadTests::runTestFollowerLinearizableReadFailsWhenLeaderUnknown);
  }

  public static class Reply {
    private final int count;
    private final CompletableFuture<RaftClientReply> future;

    public Reply(int count, CompletableFuture<RaftClientReply> future) {
      this.count = count;
      this.future = future;
    }

    public boolean isDone() {
      return future.isDone();
    }

    public void assertExact() {
      assertReplyExact(count, future.join());
    }

    public void assertAtLeast() {
      assertReplyAtLeast(count, future.join());
    }

    @Override
    public String toString() {
      return "Reply{" +
          "count=" + count +
          ", reply=" + (isDone() ? future.join() : "pending") +
          '}';
    }
  }

  static <C extends MiniRaftCluster> void runTestFollowerLinearizableRead(C cluster) throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    final List<RaftServer.Division> followers = cluster.getFollowers();
    Assertions.assertEquals(2, followers.size());

    final RaftPeerId f0 = followers.get(0).getId();
    final RaftPeerId f1 = followers.get(1).getId();

    final int n = 100;
    final List<Reply> f0Replies = new ArrayList<>(n);
    final List<Reply> f1Replies = new ArrayList<>(n);
    final List<CompletableFuture<Long>> f0ReadIndexes = new ArrayList<>(n);
    try (RaftClient client = cluster.createClient(leaderId);
         RaftClient c0 = cluster.createClient(f0);
         RaftClient c1 = cluster.createClient(f1);
         ) {
      for (int i = 0; i < n; i++) {
        final int count = i + 1;
        assertReplyExact(count, client.io().send(INCREMENT));

        f0Replies.add(new Reply(count, c0.async().sendReadOnly(QUERY, f0)));
        f1Replies.add(new Reply(count, c1.async().sendReadOnly(QUERY, f1)));
        f0ReadIndexes.add(readIndexAsync(followers.get(0)));
      }

      for (int i = 0; i < n; i++) {
        f0Replies.get(i).assertAtLeast();
        f1Replies.get(i).assertAtLeast();
        final RaftServer.Division follower = followers.get(0);
        final long readIndex = f0ReadIndexes.get(i).join();
        Assertions.assertTrue(follower.getInfo().getLastAppliedIndex() >= readIndex);
        assertLongAtLeast(i + 1, retrieve(follower.getStateMachine().query(QUERY).get()));
      }
    }
  }

  static <C extends MiniRaftCluster> void runTestFollowerLinearizableReadFailsWhenLeaderUnknown(C cluster)
      throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final List<RaftServer.Division> followers = cluster.getFollowers();
    Assertions.assertEquals(2, followers.size());

    final RaftServer.Division follower = followers.get(0);
    cluster.killServer(leader.getId());
    cluster.killServer(followers.get(1).getId());
    JavaUtils.attemptRepeatedly(() -> {
      Assertions.assertNull(follower.getInfo().getLeaderId());
      return null;
    }, 10, ONE_SECOND, follower.getId() + " leader unknown", null);

    final CompletableFuture<Long> read = readIndexAsync(follower);
    final CompletionException exception = Assertions.assertThrows(CompletionException.class, read::join);
    Assertions.assertInstanceOf(ReadIndexException.class, exception.getCause());
  }

  @Test
  public void testFollowerLinearizableReadFailsWhenInstallingSnapshot() throws Exception {
    getProperties().setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, BlockingCounterStateMachine.class, StateMachine.class);
    runWithNewCluster(ReadOnlyRequestTests::runTestFollowerLinearizableReadFailsWhenInstallingSnapshot);
  }

  @Test
  public void testFollowerLinearizableReadParallel() throws Exception {
    runWithNewCluster(LinearizableReadTests::runTestFollowerReadOnlyParallel);
  }

  private static long getLogEntryIndex(RaftServer.Division leader, Message message, long startIndex) throws Exception {
    final long nextIndex = leader.getRaftLog().getNextIndex();
    for (long index = startIndex; index < nextIndex; index++) {
      final LogEntryProto entry = leader.getRaftLog().get(index);
      if (entry != null && entry.hasStateMachineLogEntry()
          && message.getContent().equals(entry.getStateMachineLogEntry().getLogData())) {
        return index;
      }
    }
    throw new AssertionError("Failed to find " + message + " from index " + startIndex + " to " + nextIndex);
  }

  private static void waitForCommitIndex(RaftServer.Division leader, long index) throws Exception {
    JavaUtils.attempt(() -> {
      final long commitIndex = leader.getRaftLog().getLastCommittedIndex();
      Assertions.assertTrue(commitIndex >= index, () -> "commitIndex=" + commitIndex + " < index=" + index);
    }, 10, HUNDRED_MILLIS, "commitIndex >= " + index, null);
  }

  static <C extends MiniRaftCluster> void runTestFollowerReadOnlyParallel(C cluster) throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final RaftPeerId leaderId = leader.getId();

    final List<RaftServer.Division> followers = cluster.getFollowers();
    Assertions.assertEquals(2, followers.size());
    final RaftPeerId f0 = followers.get(0).getId();
    final RaftPeerId f1 = followers.get(1).getId();

    try (RaftClient leaderClient = cluster.createClient(leaderId);
         RaftClient f0Client = cluster.createClient(f0);
         RaftClient f1Client = cluster.createClient(f1)) {

      final int n = 10;
      final List<Reply> writeReplies = new ArrayList<>(n);
      final List<Reply> f1Replies = new ArrayList<>(n);
      for (int i = 0; i < n; i++) {
        int count = 2*i + 1;
        assertReplyExact(count, leaderClient.io().send(INCREMENT));

        count++;
        final long nextIndex = leader.getRaftLog().getNextIndex();
        writeReplies.add(new Reply(count, leaderClient.async().send(WAIT_AND_INCREMENT)));
        final long waitAndIncrementIndex = JavaUtils.attemptRepeatedly(
            () -> getLogEntryIndex(leader, WAIT_AND_INCREMENT, nextIndex),
            10, HUNDRED_MILLIS, "WAIT_AND_INCREMENT entry", null);
        waitForCommitIndex(leader, waitAndIncrementIndex);
        // WAIT_AND_INCREMENT will delay 500ms to update the count, the read must wait for it.
        assertReplyExact(count, f0Client.io().sendReadOnly(QUERY, f0));
        f1Replies.add(new Reply(count, f1Client.async().sendReadOnly(QUERY, f1)));
      }

      for (int i = 0; i < n; i++) {
        writeReplies.get(i).assertExact();
        f1Replies.get(i).assertAtLeast();
      }
    }
  }

  @Test
  public void testLinearizableReadFailWhenLeaderDown() throws Exception {
    runWithNewCluster(LinearizableReadTests::runTestLinearizableReadFailWhenLeaderDown);
  }

  static <C extends MiniRaftCluster> void runTestLinearizableReadFailWhenLeaderDown(C cluster) throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    final List<RaftServer.Division> followers = cluster.getFollowers();
    assertEquals(2, followers.size());
    final RaftPeerId f0 = followers.get(0).getId();

    try (RaftClient leaderClient = cluster.createClient(leaderId);
         RaftClient f0Client = cluster.createClient(f0, RetryPolicies.noRetry())) {
      assertReplyExact(1, leaderClient.io().send(INCREMENT));
      assertReplyExact(1, f0Client.io().sendReadOnly(QUERY));

      // kill the leader
      // read timeout quicker than election timeout
      final RaftClientReply reply = leaderClient.admin().transferLeadership(null, 200);
      Assertions.assertTrue(reply.isSuccess());

      // client should fail and won't retry
      Assertions.assertThrows(ReadIndexException.class, () -> f0Client.io().sendReadOnly(QUERY, f0));
    }
  }

  @Test
  public void testFollowerReadOnlyRetryWhenLeaderDown() throws Exception {
    // only retry on ReadIndexException
    final RetryPolicy retryPolicy = ExceptionDependentRetry
        .newBuilder()
        .setDefaultPolicy(RetryPolicies.noRetry())
        .setExceptionToPolicy(ReadIndexException.class,
            RetryPolicies.retryForeverWithSleep(TimeDuration.valueOf(500, TimeUnit.MILLISECONDS)))
        .build();

    runWithNewCluster(cluster -> ReadOnlyRequestTests.runTestReadOnlyRetryWhenLeaderDown(retryPolicy, cluster));
  }


  @Test
  public void testReadAfterWrite() throws Exception {
    runWithNewCluster(LinearizableReadTests::runTestReadAfterWrite);
  }

  static <C extends MiniRaftCluster> void runTestReadAfterWrite(C cluster) throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    try (RaftClient client = cluster.createClient(leaderId)) {
      // test blocking read-after-write
      assertReplyExact(1, client.io().send(INCREMENT));
      assertReplyExact(1, client.io().sendReadAfterWrite(QUERY));

      // test asynchronous read-after-write
      final CompletableFuture<RaftClientReply> writeReply = client.async().send(INCREMENT);
      final CompletableFuture<RaftClientReply> asyncReply = client.async().sendReadAfterWrite(QUERY);

      final int n = 100;
      final List<Reply> writeReplies = new ArrayList<>(n);
      final List<Reply> readAfterWriteReplies = new ArrayList<>(n);
      for (int i = 0; i < n; i++) {
        final int count = i + 3;
        writeReplies.add(new Reply(count, client.async().send(INCREMENT)));
        readAfterWriteReplies.add(new Reply(count, client.async().sendReadAfterWrite(QUERY)));
      }

      for (int i = 0; i < n; i++) {
        writeReplies.get(i).assertExact();
        readAfterWriteReplies.get(i).assertAtLeast();
      }

      assertReplyAtLeast(2, writeReply.join());
      assertReplyAtLeast(2, asyncReply.join());
    }
  }

  @Test
  public void testGlobalReadAfterWrite() throws Exception {
    final boolean isRepliedIndex = readIndexType() == Type.REPLIED_INDEX;
    runWithNewCluster(cluster -> runTestGlobalReadAfterWrite(cluster, isRepliedIndex));
  }

  static <C extends MiniRaftCluster> void runTestGlobalReadAfterWrite(C cluster, boolean isRepliedIndex)
      throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final RaftPeerId leaderId = leader.getId();

    // Use two different clients: the global read-after-write must also see the writes of the other client.
    try (RaftClient writer = cluster.createClient(leaderId);
         RaftClient reader = cluster.createClient(leaderId)) {
      assertReplyExact(0, reader.io().sendReadAfterWrite(QUERY, true));

      assertReplyExact(1, writer.io().send(INCREMENT));
      assertReplyExact(1, reader.io().sendReadAfterWrite(QUERY, true));

      // test global read-after-write with a pending write from the other client
      final int n = 5;
      for (int i = 0; i < n; i++) {
        final int count = i + 2;
        final long nextIndex = leader.getRaftLog().getNextIndex();
        final Reply writeReply = new Reply(count, writer.async().send(WAIT_AND_INCREMENT));
        // wait until the write is appended to the leader log
        JavaUtils.attemptRepeatedly(() -> getLogEntryIndex(leader, WAIT_AND_INCREMENT, nextIndex),
            10, HUNDRED_MILLIS, "WAIT_AND_INCREMENT entry", null);

        if (isRepliedIndex) {
          // The pending write is not yet replied, so a read-after-write from the other client does not see it.
          assertReplyExact(count - 1, reader.io().sendReadAfterWrite(QUERY));
        }
        assertReplyExact(count, reader.io().sendReadAfterWrite(QUERY, true));
        writeReply.assertExact();
      }
    }
  }
}
