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
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestSnapshotInstallationHandler {
  private final RaftGroupId groupId = RaftGroupId.randomId();
  private final RaftGroupMemberId leader = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s0"), groupId);
  private final RaftGroupMemberId follower = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s1"), groupId);
  private final RaftServerImpl server = mock(RaftServerImpl.class);
  private final ServerState state = mock(ServerState.class);
  private final RaftLog log = mock(RaftLog.class);

  @TempDir
  private File snapshotTmpDir;

  private SnapshotInstallationHandler newHandler(boolean installSnapshotEnabled) {
    final RaftProperties properties = new RaftProperties();
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, installSnapshotEnabled);
    final StateMachine stateMachine = mock(StateMachine.class);
    final StateMachineStorage storage = mock(StateMachineStorage.class);
    when(storage.getTmpDir()).thenReturn(snapshotTmpDir);
    when(stateMachine.getStateMachineStorage()).thenReturn(storage);
    when(server.getState()).thenReturn(state);
    when(server.getId()).thenReturn(follower.getPeerId());
    when(server.getStateMachine()).thenReturn(stateMachine);
    when(state.getMemberId()).thenReturn(follower);
    when(state.getLog()).thenReturn(log);
    return new SnapshotInstallationHandler(server, properties);
  }

  private void recognizeLeader(RaftGroupMemberId member, long term, Object op) throws IOException {
    when(state.getCurrentTerm()).thenReturn(term);
    when(state.recognizeLeader(op, member.getPeerId(), term)).thenReturn(true);
    when(server.changeToFollowerAndPersistMetadata(term, true, op)).thenReturn(CompletableFuture.completedFuture(null));
  }

  private InstallSnapshotRequestProto.Builder newRequest(RaftGroupMemberId member, long term, long callId) {
    return InstallSnapshotRequestProto.newBuilder()
        .setServerRequest(ClientProtoUtils.toRaftRpcRequestProtoBuilder(member, follower.getPeerId()).setCallId(callId))
        .setLeaderTerm(term);
  }

  private InstallSnapshotRequestProto newSnapshotChunk(RaftGroupMemberId member,
      long term, long callId, String requestId, int requestIndex) {
    return newRequest(member, term, callId)
        .setSnapshotChunk(InstallSnapshotRequestProto.SnapshotChunkProto.newBuilder()
            .setRequestId(requestId).setRequestIndex(requestIndex).setTermIndex(TermIndex.valueOf(term, 10).toProto()))
        .build();
  }

  private static void assertReply(SnapshotInstallationHandler handler, InstallSnapshotRequestProto request,
      InstallSnapshotResult result) throws IOException {
    final InstallSnapshotReplyProto reply = handler.installSnapshot(request);
    assertEquals(result, reply.getResult());
    assertEquals(request.getServerRequest().getCallId(), reply.getServerReply().getCallId());
  }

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
    final SnapshotInstallationHandler handler = newHandler(installSnapshotEnabled);
    final long leaderTerm = 1;
    final long callId = 12345;
    final InstallSnapshotRequestProto request = snapshotChunk
        ? newSnapshotChunk(leader, leaderTerm, callId, "snapshot", 0)
        : newRequest(leader, leaderTerm, callId).setNotification(InstallSnapshotRequestProto.NotificationProto
            .newBuilder().setFirstAvailableTermIndex(TermIndex.valueOf(leaderTerm, 11).toProto())).build();
    if (result == InstallSnapshotResult.ALREADY_INSTALLED) {
      final Object op = snapshotChunk ? Op.INSTALL_SNAPSHOT : UpdateType.INSTALL_SNAPSHOT_NOTIFICATION;
      recognizeLeader(leader, leaderTerm, op);
      when(log.getLastCommittedIndex()).thenReturn(10L);
      when(log.getSnapshotIndex()).thenReturn(10L);
    }
    assertReply(handler, request, result);
  }

  @ParameterizedTest
  @ValueSource(strings = {"s2", "s0"})
  void testFirstChunkAfterFollowerTermAdvance(String leaderPeerId) throws Exception {
    final SnapshotInstallationHandler handler = newHandler(true);
    recognizeLeader(leader, 1, Op.INSTALL_SNAPSHOT);
    assertReply(handler, newSnapshotChunk(leader, 1, 1000, "old", 0), InstallSnapshotResult.SUCCESS);

    // The follower has already advanced its term before receiving the new leader's first chunk.
    final RaftGroupMemberId newLeader = RaftGroupMemberId.valueOf(RaftPeerId.valueOf(leaderPeerId), groupId);
    recognizeLeader(newLeader, 2, Op.INSTALL_SNAPSHOT);
    assertReply(handler, newSnapshotChunk(newLeader, 2, 5, "new", 0), InstallSnapshotResult.SUCCESS);
    assertReply(handler, newSnapshotChunk(newLeader, 2, 6, "new", 1), InstallSnapshotResult.SUCCESS);
  }

  @ParameterizedTest
  @CsvSource({
      "10, 9, SNAPSHOT_EXPIRED",
      Long.MAX_VALUE + ", 0, SUCCESS",
      "0, " + Long.MAX_VALUE + ", SNAPSHOT_EXPIRED"
  })
  void testSnapshotChunkCallIdOrdering(long firstCallId, long nextCallId, InstallSnapshotResult expected)
      throws Exception {
    final SnapshotInstallationHandler handler = newHandler(true);
    recognizeLeader(leader, 1, Op.INSTALL_SNAPSHOT);
    assertReply(handler, newSnapshotChunk(leader, 1, firstCallId, "current", 0), InstallSnapshotResult.SUCCESS);

    final String requestId = expected == InstallSnapshotResult.SUCCESS ? "current" : "previous";
    assertReply(handler, newSnapshotChunk(leader, 1, nextCallId, requestId, 1), expected);
  }

  @Test
  void testInstallSnapshotInProgressReplyCallId() throws Exception {
    final SnapshotInstallationHandler handler = newHandler(false);
    recognizeLeader(leader, 1, UpdateType.INSTALL_SNAPSHOT_NOTIFICATION);
    handler.setInProgressInstallSnapshotIndex(11);
    final InstallSnapshotRequestProto request = newRequest(leader, 1, 12345)
        .setNotification(InstallSnapshotRequestProto.NotificationProto.newBuilder()
            .setFirstAvailableTermIndex(TermIndex.valueOf(1, 11).toProto())).build();
    assertReply(handler, request, InstallSnapshotResult.IN_PROGRESS);
  }
}
