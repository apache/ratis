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

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.simulation.MiniRaftClusterWithSimulatedRpc;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class TestStaleReadDuringApply extends BaseTest {
  public static class DelayedStateMachine extends BaseStateMachine {
    private final CompletableFuture<Long> writeIndex = new CompletableFuture<>();
    private final CompletableFuture<Void> allowApply = new CompletableFuture<>();
    private volatile Message value = Message.valueOf("old");

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      // Publish the index before updating the state.
      updateLastAppliedTermIndex(trx.getLogEntry().getTerm(), trx.getLogEntry().getIndex());
      writeIndex.complete(trx.getLogEntry().getIndex());
      final Message next = Message.valueOf(trx.getLogEntry().getStateMachineLogEntry().getLogData());
      return allowApply.thenApply(ignored -> {
        value = next;
        return next;
      });
    }

    @Override
    public CompletableFuture<Message> query(Message request) {
      return CompletableFuture.completedFuture(value);
    }
  }

  @Test
  public void testStaleReadWaitsForApplyTransaction() throws Exception {
    final RaftProperties properties = new RaftProperties();
    properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, DelayedStateMachine.class, StateMachine.class);
    RaftServerConfigKeys.Log.setLogMetadataEnabled(properties, false);
    RaftServerConfigKeys.Read.StaleRead.setWaitForApplyEnabled(properties, true);
    // The fail-fast gap applies only to linearizable reads.
    RaftServerConfigKeys.Read.ReadIndex.setGap(properties, 1);
    try (MiniRaftCluster cluster = MiniRaftClusterWithSimulatedRpc.FACTORY.newCluster(1, properties)) {
      cluster.start();
      final RaftServer.Division server = RaftTestUtil.waitForLeader(cluster);
      final DelayedStateMachine sm = (DelayedStateMachine) server.getStateMachine();
      final RaftClientRequest.Builder request = RaftClientRequest.newBuilder()
          .setClientId(ClientId.randomId()).setGroupId(cluster.getGroupId());
      final CompletableFuture<RaftClientReply> write = server.getRaftServer().submitClientRequestAsync(request
          .setLeaderId(server.getId()).setType(RaftClientRequest.writeRequestType()).setMessage(Message.valueOf("new"))
          .build());
      final CompletableFuture<RaftClientReply> read;
      try {
        final long index = sm.writeIndex.get(10, TimeUnit.SECONDS);
        final RaftClientReply earlier = server.getRaftServer().submitClientRequestAsync(request
            .setServerId(server.getId()).setType(RaftClientRequest.staleReadRequestType(index - 1)).setCallId(1)
            .setMessage(Message.EMPTY).build()).get(10, TimeUnit.SECONDS);
        Assertions.assertTrue(earlier.isSuccess(), earlier::toString);
        Assertions.assertEquals("old", earlier.getMessage().getContent().toStringUtf8());
        read = server.getRaftServer().submitClientRequestAsync(request
            .setType(RaftClientRequest.staleReadRequestType(index)).setCallId(2).build());
        Assertions.assertFalse(read.isDone(), "Stale read completed before applyTransaction's future");
      } finally {
        sm.allowApply.complete(null);
      }
      Assertions.assertTrue(write.get(10, TimeUnit.SECONDS).isSuccess());
      final RaftClientReply reply = read.get(10, TimeUnit.SECONDS);
      Assertions.assertTrue(reply.isSuccess(), reply::toString);
      Assertions.assertEquals("new", reply.getMessage().getContent().toStringUtf8());
    }
  }
}
