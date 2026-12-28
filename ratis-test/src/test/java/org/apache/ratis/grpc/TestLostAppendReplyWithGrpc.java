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
package org.apache.ratis.grpc;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.server.GrpcServicesImpl;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerRpc;
import org.apache.ratis.server.impl.BlockRequestHandlingInjection;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.server.impl.RaftServerTestUtil;
import org.apache.ratis.server.leader.FollowerInfo;
import org.apache.ratis.server.leader.LogAppender;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.raftlog.RaftLogIOException;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * RATIS-2903: when a follower writes an entry but the reply to the leader is lost,
 * the leader must eventually learn about the entry from a heartbeat reply carrying
 * the durable previous index. Otherwise the leader never commits the first entry
 * of its term and never becomes ready.
 */
public class TestLostAppendReplyWithGrpc extends BaseTest
    implements MiniRaftClusterWithGrpc.FactoryGet {
  /** Same value as {@code RaftServerImpl.APPEND_ENTRIES_BEFORE_APPEND_LOG} (package-private). */
  private static final String APPEND_ENTRIES_BEFORE_APPEND_LOG =
      "RaftServerImpl.appendEntries.beforeAppendLog";

  {
    final RaftProperties p = getProperties();
    GrpcConfigKeys.Server.setHeartbeatChannel(p, false);
    GrpcConfigKeys.Server.setChannelShutdownGracefulTimeout(p, TimeDuration.ZERO);
    GrpcConfigKeys.Server.setChannelShutdownForcefulTimeout(p, TimeDuration.valueOf(1, TimeUnit.SECONDS));
    RaftServerConfigKeys.Rpc.setTimeoutMin(p, TimeDuration.valueOf(150, TimeUnit.MILLISECONDS));
    RaftServerConfigKeys.Rpc.setTimeoutMax(p, TimeDuration.valueOf(300, TimeUnit.MILLISECONDS));
    RaftServerConfigKeys.Rpc.setRequestTimeout(p, TimeDuration.valueOf(10, TimeUnit.SECONDS));
    RaftServerConfigKeys.LeaderElection.setLeaderStepDownWaitTime(p,
        TimeDuration.valueOf(60, TimeUnit.SECONDS));
  }

  @Test
  @Timeout(120)
  public void lostAppendReplyCommitsAfterHeartbeat() throws Exception {
    runWithNewCluster(3, false, this::runLostAppendReplyCommits);
  }

  private void runLostAppendReplyCommits(MiniRaftClusterWithGrpc cluster) throws Exception {
    final List<RaftPeerId> peerIds = cluster.getGroup().getPeers().stream()
        .map(RaftPeer::getId)
        .sorted(java.util.Comparator.comparing(RaftPeerId::toString))
        .collect(Collectors.toList());
    Assertions.assertEquals(3, peerIds.size());
    // Cut off the third server so that it can neither receive entries nor vote.
    final RaftPeerId isolatedId = peerIds.get(2);

    final BeforeAppendBlocker appendBlocker = new BeforeAppendBlocker(1);
    final HeartbeatBlocker heartbeatBlocker = new HeartbeatBlocker();
    final BlockRequestHandlingInjection injection = BlockRequestHandlingInjection.getInstance();
    CodeInjectionForTesting.put(APPEND_ENTRIES_BEFORE_APPEND_LOG, appendBlocker);
    CodeInjectionForTesting.put(GrpcServicesImpl.GRPC_SEND_SERVER_REQUEST, heartbeatBlocker);
    try {
      injection.blockRequestor(isolatedId.toString());
      injection.blockReplier(isolatedId.toString());
      cluster.start();

      // The single connected follower accepts the startup entry but is held before writing it.
      Assertions.assertTrue(appendBlocker.awaitBlocked(30, TimeUnit.SECONDS),
          "expected the connected follower to be blocked before appending the startup entry");
      final RaftServer.Division leader = waitForLeaderWithoutReadiness(cluster);
      Assertions.assertEquals(1, appendBlocker.getBlockedIds().size(),
          () -> "Unexpected blocked followers: " + appendBlocker.getBlockedIds());
      final RaftPeerId targetId = appendBlocker.getBlockedIds().iterator().next();
      Assertions.assertNotEquals(isolatedId, targetId);
      Assertions.assertNotEquals(isolatedId, leader.getId());

      final TermIndex entry = leader.getRaftLog().getLastEntryTermIndex();
      Assertions.assertNotNull(entry, "the leader should have appended the startup entry");
      LOG.info("leader={}, target follower={}, isolated={}, startupEntry={}",
          leader.getId(), targetId, isolatedId, entry);

      // Block the heartbeat sends first so that no heartbeat can reach the target follower
      // before it has written the entry.
      heartbeatBlocker.arm();

      // Close only the channel from the leader to the target follower while it is blocked.
      final RaftServerRpc rpc = RaftServerTestUtil.getServerRpc(leader);
      rpc.handleException(targetId, new Exception("close the channel to " + targetId), true);

      // Let the target follower write the entry. Its reply is lost since the channel is closed.
      appendBlocker.release();
      final RaftServer.Division targetFollower = cluster.getDivision(targetId);
      waitFor(() -> hasEntry(targetFollower, entry), 10, TimeUnit.SECONDS,
          () -> "follower " + targetId + " did not write entry " + entry
              + ": " + targetFollower.getRaftLog().getLastEntryTermIndex());
      LOG.info("target follower {} wrote entry {}", targetId, entry);

      // Allow heartbeats to reach the target follower. The heartbeat reply acknowledges
      // the durable previous entry, so the leader can commit the entry and become ready.
      heartbeatBlocker.release();

      final long n = entry.getIndex();
      final FollowerInfo target = findFollowerInfo(leader, targetId);
      waitFor(() -> target.getMatchIndex() >= n, 10, TimeUnit.SECONDS,
          () -> "follower " + targetId + " matchIndex did not reach " + n
              + ": " + target.getMatchIndex());
      waitFor(() -> leader.getRaftLog().getLastCommittedIndex() >= n, 10, TimeUnit.SECONDS,
          () -> "entry " + entry + " was not committed; committedIndex="
              + leader.getRaftLog().getLastCommittedIndex());
      waitFor(() -> leader.getInfo().isLeaderReady(), 10, TimeUnit.SECONDS,
          () -> "leader " + leader.getId() + " is not ready after committing " + entry);

      LOG.info("target follower {}: nextIndex={}, matchIndex={}, leader committedIndex={}",
          targetId, target.getNextIndex(), target.getMatchIndex(),
          leader.getRaftLog().getLastCommittedIndex());
      Assertions.assertEquals(n + 1, target.getNextIndex(),
          () -> "Unexpected nextIndex for follower " + targetId);
      Assertions.assertEquals(n, target.getMatchIndex(),
          () -> "Unexpected matchIndex for follower " + targetId);
      Assertions.assertTrue(leader.getInfo().isLeader(),
          "the leader should remain leader after committing " + entry);
      Assertions.assertTrue(hasEntry(targetFollower, entry),
          () -> "follower " + targetId + " should keep entry " + entry);
      final RaftServer.Division isolated = cluster.getDivision(isolatedId);
      Assertions.assertFalse(hasEntry(isolated, entry),
          () -> "isolated server " + isolatedId + " should not have entry " + entry);

      // The client request succeeds since the leader is ready.
      try (RaftClient client = cluster.createClient(leader.getId(), RetryPolicies.noRetry())) {
        final RaftClientRequest request = cluster.newRaftClientRequest(client.getId(), leader.getId(),
            new RaftTestUtil.SimpleMessage("after-lost-reply"));
        final RaftClientReply reply = client.getClientRpc().sendRequest(request);
        LOG.info("client reply: {}", reply);
        Assertions.assertTrue(reply.isSuccess(), () -> "Unexpected failed reply: " + reply);
      }
    } finally {
      appendBlocker.release();
      heartbeatBlocker.release();
      injection.unblockAll();
      CodeInjectionForTesting.remove(APPEND_ENTRIES_BEFORE_APPEND_LOG);
      CodeInjectionForTesting.remove(GrpcServicesImpl.GRPC_SEND_SERVER_REQUEST);
    }
  }

  private static RaftServer.Division waitForLeaderWithoutReadiness(MiniRaftCluster cluster)
      throws Exception {
    for (int i = 0; i < 300; i++) {
      final RaftServer.Division leader = cluster.getLeader();
      if (leader != null && leader.getInfo().isLeader()) {
        return leader;
      }
      Thread.sleep(100);
    }
    Assertions.fail("No leader elected: " + cluster.printServers());
    return null;
  }

  private boolean hasEntry(RaftServer.Division server, TermIndex termIndex) {
    final RaftLog log = server.getRaftLog();
    final TermIndex last = log.getLastEntryTermIndex();
    if (last == null || last.getIndex() < termIndex.getIndex()) {
      return false;
    }
    try {
      final LogEntryProto entry = log.get(termIndex.getIndex());
      return entry != null && entry.getTerm() == termIndex.getTerm();
    } catch (RaftLogIOException e) {
      LOG.warn("Failed to read log entry {}", termIndex, e);
      return false;
    }
  }

  private static FollowerInfo findFollowerInfo(RaftServer.Division leader, RaftPeerId followerId) {
    return RaftServerTestUtil.getLogAppenders(leader)
        .filter(appender -> followerId.equals(appender.getFollowerId()))
        .map(LogAppender::getFollower)
        .findFirst()
        .orElseThrow(() -> new AssertionError("LogAppender not found for follower " + followerId));
  }

  private static void waitFor(BooleanSupplier condition, long timeout, TimeUnit unit,
      java.util.function.Supplier<String> message) throws InterruptedException {
    final long deadline = System.nanoTime() + unit.toNanos(timeout);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(50);
    }
    Assertions.fail(message.get());
  }

  /** Blocks the followers before their log append until released. */
  private static final class BeforeAppendBlocker implements CodeInjectionForTesting.Code {
    private final int expected;
    private final CountDownLatch blocked = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final Set<RaftPeerId> blockedIds = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean released = new AtomicBoolean();

    BeforeAppendBlocker(int expected) {
      this.expected = expected;
    }

    @Override
    public boolean execute(Object localId, Object remoteId, Object... args) {
      if (released.get() || args.length < 1 || !(args[0] instanceof List)) {
        return false;
      }
      final List<?> entries = (List<?>) args[0];
      if (entries.isEmpty() || !(entries.get(0) instanceof LogEntryProto)) {
        return false;
      }
      final RaftPeerId id = RaftPeerId.valueOf(String.valueOf(localId));
      if (!blockedIds.add(id)) {
        return false;
      }
      LOG.info("Blocking follower {} before appending {}", id, entries);
      if (blockedIds.size() >= expected) {
        blocked.countDown();
      }
      try {
        if (!release.await(60, TimeUnit.SECONDS)) {
          throw new AssertionError("Timed out waiting to release follower " + id);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("Interrupted while blocking follower " + id, e);
      }
      return true;
    }

    boolean awaitBlocked(long timeout, TimeUnit unit) throws InterruptedException {
      return blocked.await(timeout, unit);
    }

    Set<RaftPeerId> getBlockedIds() {
      return blockedIds;
    }

    void release() {
      released.set(true);
      release.countDown();
    }
  }

  /** Blocks heartbeat sends from the leader until released. */
  private static final class HeartbeatBlocker implements CodeInjectionForTesting.Code {
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicBoolean blockedOnce = new AtomicBoolean();
    private final CountDownLatch release = new CountDownLatch(1);

    void arm() {
      armed.set(true);
    }

    void release() {
      armed.set(false);
      release.countDown();
    }

    @Override
    public boolean execute(Object localId, Object remoteId, Object... args) {
      if (!armed.get() || args.length < 1 || !(args[0] instanceof AppendEntriesRequestProto)) {
        return false;
      }
      final AppendEntriesRequestProto proto = (AppendEntriesRequestProto) args[0];
      if (proto.getEntriesCount() > 0) {
        return false;
      }
      if (blockedOnce.compareAndSet(false, true)) {
        LOG.info("Blocking heartbeat from {}", localId);
      }
      try {
        if (!release.await(60, TimeUnit.SECONDS)) {
          throw new AssertionError("Timed out waiting to release heartbeat from " + localId);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("Interrupted while blocking heartbeat from " + localId, e);
      }
      return true;
    }
  }
}
