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
import org.apache.ratis.proto.RaftProtos.ReadRequestTypeProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.TimeUnit;

import static org.apache.ratis.ReadOnlyRequestTests.INCREMENT;
import static org.apache.ratis.ReadOnlyRequestTests.QUERY;
import static org.apache.ratis.ReadOnlyRequestTests.assertReplyExact;
import static org.apache.ratis.server.impl.RaftServerTestUtil.readOnlyAsync;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestLinearizableReadAppliedIndexWithGrpc
  extends TestLinearizableReadWithGrpc {

  @Override
  public Type readIndexType() {
    return Type.APPLIED_INDEX;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testLeaderReadAfterAppliedIndexUpdate(boolean local) throws Exception {
    runWithNewCluster(cluster -> {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      final CounterStateMachine stateMachine = (CounterStateMachine)leader.getStateMachine();
      final RaftPeerId follower = cluster.getFollowers().get(0).getId();
      try (RaftClient writer = cluster.createClient(leader.getId());
           RaftClient leaderReader = cluster.createClient(leader.getId());
           RaftClient followerReader = cluster.createClient(follower)) {
        assertReplyExact(0, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
        assertReplyExact(0, followerReader.async().sendReadOnly(QUERY, follower).get(10, TimeUnit.SECONDS));
        final RaftClientReply write = writer.async().send(INCREMENT).get(10, TimeUnit.SECONDS);
        assertReplyExact(1, write);
        assertTrue(stateMachine.getLastAppliedTermIndex().getIndex() >= write.getLogIndex(),
            "Applied index must include the completed write and may advance for later entries");

        if (local) {
          assertEquals("1", readOnlyAsync(leader, ClientId.randomId(),
              ReadRequestTypeProto.getDefaultInstance(), QUERY, null)
              .get(10, TimeUnit.SECONDS).getContent().toStringUtf8());
        } else {
          assertReplyExact(1, leaderReader.async().sendReadOnly(QUERY, leader.getId()).get(10, TimeUnit.SECONDS));
        }
        assertReplyExact(1, followerReader.async().sendReadOnly(QUERY, follower).get(10, TimeUnit.SECONDS));
      }
    });
  }
}
