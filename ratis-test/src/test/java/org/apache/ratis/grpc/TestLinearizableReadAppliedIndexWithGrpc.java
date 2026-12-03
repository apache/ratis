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

import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.ReadOnlyRequestTests.CounterStateMachine;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.ratis.ReadOnlyRequestTests.INCREMENT;
import static org.apache.ratis.ReadOnlyRequestTests.QUERY;
import static org.apache.ratis.ReadOnlyRequestTests.assertReplyExact;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestLinearizableReadAppliedIndexWithGrpc
  extends TestLinearizableReadWithGrpc {

  @Override
  public Type readIndexType() {
    return Type.APPLIED_INDEX;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testLeaderReadBeforeAppliedIndexUpdate(boolean local) throws Exception {
    getProperties().setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY,
        BlockingAppliedIndexStateMachine.class, StateMachine.class);
    try {
      runWithNewCluster(cluster -> {
        final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
        final BlockingAppliedIndexStateMachine stateMachine =
            (BlockingAppliedIndexStateMachine)leader.getStateMachine();
        final RaftPeerId follower = cluster.getFollowers().get(0).getId();
        final CompletableFuture<Void> applyGate = new CompletableFuture<>();
        try (RaftClient writer = cluster.createClient(leader.getId());
             RaftClient leaderReader = cluster.createClient(leader.getId());
             RaftClient followerReader = cluster.createClient(follower)) {
          assertReplyExact(0, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
          assertReplyExact(0, followerReader.async().sendReadOnly(QUERY, follower).get(10, TimeUnit.SECONDS));
          stateMachine.applyGate = applyGate;
          try {
            final CompletableFuture<RaftClientReply> write = writer.async().send(INCREMENT);
            final TermIndex writeIndex = stateMachine.valueUpdated.get(10, TimeUnit.SECONDS);
            assertTrue(stateMachine.getLastAppliedTermIndex().getIndex() < writeIndex.getIndex());
            assertFalse(write.isDone(), "Application must remain pending before publishing its applied index");

            if (local) {
              assertEquals("1", leader.readOnlyAsync(QUERY).get(10, TimeUnit.SECONDS).getContent().toStringUtf8());
            } else {
              assertReplyExact(1, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
            }
            assertReplyExact(1, followerReader.async().sendReadOnly(QUERY, follower).get(10, TimeUnit.SECONDS));
            assertTrue(stateMachine.getLastAppliedTermIndex().getIndex() < writeIndex.getIndex());
            assertFalse(write.isDone(), "Read ordering must not require finishing the leader's application");
          } finally {
            applyGate.complete(null);
          }
        }
      });
    } finally {
      getProperties().setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, CounterStateMachine.class, StateMachine.class);
    }
  }

  public static class BlockingAppliedIndexStateMachine extends BaseStateMachine {
    private final AtomicInteger counter = new AtomicInteger();
    private final CompletableFuture<TermIndex> valueUpdated = new CompletableFuture<>();
    private volatile CompletableFuture<Void> applyGate;

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      final TermIndex termIndex = TermIndex.valueOf(trx.getLogEntry());
      final int count = counter.incrementAndGet();
      final CompletableFuture<Void> gate = applyGate;
      if (gate != null) {
        // Queries may observe the updated value while application has not yet published its index.
        valueUpdated.complete(termIndex);
        gate.join();
      }
      updateLastAppliedTermIndex(termIndex);
      return CompletableFuture.completedFuture(Message.valueOf(Integer.toString(count)));
    }

    @Override
    public CompletableFuture<Message> query(Message request) {
      return CompletableFuture.completedFuture(Message.valueOf(Integer.toString(counter.get())));
    }
  }
}
