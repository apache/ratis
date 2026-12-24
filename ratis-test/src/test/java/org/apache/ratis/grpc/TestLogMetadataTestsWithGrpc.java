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

package org.apache.ratis.grpc;

import org.apache.ratis.ReadOnlyRequestTests.CounterStateMachine;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.LogMetadataTests;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.util.JavaUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.ratis.ReadOnlyRequestTests.INCREMENT;
import static org.apache.ratis.ReadOnlyRequestTests.QUERY;
import static org.apache.ratis.ReadOnlyRequestTests.assertReplyExact;
import static org.apache.ratis.server.RaftServerConfigKeys.Read.Option.LINEARIZABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestLogMetadataTestsWithGrpc extends LogMetadataTests<MiniRaftClusterWithGrpc>
    implements MiniRaftClusterWithGrpc.FactoryGet {
  private final RaftProperties properties = new RaftProperties();

  @Override
  public RaftProperties getProperties() {
    return properties;
  }

  @ParameterizedTest(name = "{0}, sameClient={1}")
  @CsvSource({"COMMIT_INDEX, false", "COMMIT_INDEX, true", "APPLIED_INDEX, false", "APPLIED_INDEX, true",
      "REPLIED_INDEX, false", "REPLIED_INDEX, true"})
  public void testFollowerReadAfterMetadataRecovery(Type type, boolean sameClient) throws Exception {
    setStateMachine(BlockingStateMachine.class);
    RaftServerConfigKeys.Read.setOption(properties, LINEARIZABLE);
    RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, false);
    RaftServerConfigKeys.Read.ReadIndex.setType(properties, type);
    RaftServerConfigKeys.Log.setLogMetadataEnabled(properties, true);
    RaftClientConfigKeys.Async.Experimental.setSendDummyRequest(properties, true);
    runWithNewCluster(3, cluster -> {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      final BlockingStateMachine leaderState = (BlockingStateMachine)leader.getStateMachine();
      final RaftServer.Division follower = cluster.getFollowers().get(0);
      final RaftPeerId followerId = follower.getId();
      final CompletableFuture<Void> gate = new CompletableFuture<>();
      try (RaftClient writer = cluster.createClient(leader.getId());
           RaftClient leaderReader = cluster.createClient(leader.getId());
           RaftClient followerReader = cluster.createClient(followerId)) {
        assertReplyExact(0, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
        assertReplyExact(0, followerReader.async().sendReadOnly(QUERY, followerId).get(10, TimeUnit.SECONDS));
        leaderState.applyGate = gate;
        try {
          final CompletableFuture<RaftClientReply> write = writer.async().send(INCREMENT);
          final long writeIndex = leaderState.applyEntered.get(10, TimeUnit.SECONDS);
          JavaUtils.attempt(() -> assertTrue(follower.getRaftLog().getFlushIndex() > writeIndex),
              100, HUNDRED_MILLIS, "follower persisted metadata", LOG);
          assertTrue(follower.getRaftLog().get(writeIndex + 1).hasMetadataEntry());
          assertTrue(follower.getRaftLog().get(writeIndex + 1).getMetadataEntry().getCommitIndex() >= writeIndex);

          final RaftServer.Division restarted = cluster.restartServer(followerId, false);
          JavaUtils.attempt(() -> assertEquals(leader.getId(), restarted.getInfo().getLeaderId()),
              100, HUNDRED_MILLIS, "restarted follower learned the leader", LOG);
          assertEquals(leader.getId(), RaftTestUtil.waitForLeader(cluster).getId());
          final RaftClient reader = sameClient ? leaderReader : followerReader;
          // APPLIED_INDEX already covers the write submitted to the blocked leader state machine.
          final int expected = type == Type.REPLIED_INDEX ? 0 : 1;
          assertReplyExact(expected, reader.async().sendReadOnly(QUERY, followerId).get(10, TimeUnit.SECONDS));
          assertEquals(0, leaderState.getCount());
          assertFalse(write.isDone());
          if (type == Type.APPLIED_INDEX) {
            assertEquals(writeIndex, restarted.getRaftLog().getLastCommittedIndex());
          } else if (type == Type.REPLIED_INDEX) {
            assertTrue(restarted.getRaftLog().getLastCommittedIndex() < writeIndex);
            assertEquals(0, ((CounterStateMachine)restarted.getStateMachine()).getCount());
            assertReplyExact(0, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
          }

          gate.complete(null);
          assertReplyExact(1, write.get(10, TimeUnit.SECONDS));
          assertReplyExact(1, reader.async().sendReadOnly(QUERY, followerId).get(10, TimeUnit.SECONDS));
          assertReplyExact(1, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
        } finally {
          gate.complete(null);
        }
      }
    });
  }

  public static class BlockingStateMachine extends CounterStateMachine {
    private final CompletableFuture<Long> applyEntered = new CompletableFuture<>();
    private volatile CompletableFuture<Void> applyGate;

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      final CompletableFuture<Void> gate = applyGate;
      if (gate != null) {
        applyEntered.complete(trx.getLogEntry().getIndex());
        gate.join();
      }
      return super.applyTransaction(trx);
    }
  }
}
