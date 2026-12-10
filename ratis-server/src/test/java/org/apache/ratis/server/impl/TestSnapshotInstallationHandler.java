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

import org.apache.ratis.client.impl.ClientProtoUtils;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotReplyProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotResult;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.impl.FollowerState.UpdateType;
import org.apache.ratis.server.protocol.RaftServerProtocol.Op;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestSnapshotInstallationHandler {
  @ParameterizedTest
  @CsvSource({
      "true, true, NOT_LEADER",
      "false, false, NOT_LEADER",
      "true, false, CONF_MISMATCH",
      "false, true, CONF_MISMATCH",
      "true, true, ALREADY_INSTALLED",
      "false, false, ALREADY_INSTALLED"
  })
  void testInstallSnapshotReplyCallId(boolean installSnapshotEnabled, boolean snapshotChunk,
      InstallSnapshotResult result) throws Exception {
    final RaftGroupId groupId = RaftGroupId.randomId();
    final RaftGroupMemberId leader = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s0"), groupId);
    final RaftGroupMemberId follower = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s1"), groupId);
    final RaftServerImpl server = mock(RaftServerImpl.class);
    final ServerState state = mock(ServerState.class);
    final RaftProperties properties = new RaftProperties();
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, installSnapshotEnabled);
    when(server.getState()).thenReturn(state);
    when(server.getId()).thenReturn(follower.getPeerId());
    when(server.getStateMachine()).thenReturn(new BaseStateMachine());
    when(state.getMemberId()).thenReturn(follower);

    final long leaderTerm = 1;
    final long callId = 12345;
    final InstallSnapshotRequestProto.Builder request = InstallSnapshotRequestProto.newBuilder()
        .setServerRequest(ClientProtoUtils.toRaftRpcRequestProtoBuilder(leader, follower.getPeerId()).setCallId(callId))
        .setLeaderTerm(leaderTerm);
    if (snapshotChunk) {
      request.setSnapshotChunk(InstallSnapshotRequestProto.SnapshotChunkProto.newBuilder()
          .setRequestId("snapshot").setTermIndex(TermIndex.valueOf(leaderTerm, 10).toProto()));
    } else {
      request.setNotification(InstallSnapshotRequestProto.NotificationProto.newBuilder()
          .setFirstAvailableTermIndex(TermIndex.valueOf(leaderTerm, 11).toProto()));
    }

    if (result == InstallSnapshotResult.ALREADY_INSTALLED) {
      final Object op = snapshotChunk ? Op.INSTALL_SNAPSHOT : UpdateType.INSTALL_SNAPSHOT_NOTIFICATION;
      final RaftLog log = mock(RaftLog.class);
      when(state.recognizeLeader(op, leader.getPeerId(), leaderTerm)).thenReturn(true);
      when(server.changeToFollowerAndPersistMetadata(leaderTerm, true, op))
          .thenReturn(CompletableFuture.completedFuture(null));
      when(state.getLog()).thenReturn(log);
      when(log.getLastCommittedIndex()).thenReturn(10L);
      when(log.getSnapshotIndex()).thenReturn(10L);
    }

    final InstallSnapshotReplyProto reply = new SnapshotInstallationHandler(server, properties)
        .installSnapshot(request.build());
    assertEquals(result, reply.getResult());
    assertEquals(callId, reply.getServerReply().getCallId());
  }
}
