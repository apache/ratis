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
package org.apache.ratis.server.leader;

import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto.SnapshotChunkProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftConfiguration;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.Test;

import java.util.Comparator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestLeaderProtoUtils {
  @Test
  void testInstallSnapshotRequestCallIds() {
    final RaftServer.Division leader = mock(RaftServer.Division.class);
    final RaftGroupMemberId leaderId = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s0"), RaftGroupId.randomId());
    final RaftPeerId followerId = RaftPeerId.valueOf("s1");
    final TermIndex lastIncluded = TermIndex.valueOf(1, 10);
    when(leader.getMemberId()).thenReturn(leaderId);
    when(leader.getRaftConf()).thenReturn(mock(RaftConfiguration.class));
    when(leader.getInfo()).thenReturn(mock(DivisionInfo.class));

    final SnapshotChunkProto.Builder chunk = SnapshotChunkProto.newBuilder()
        .setRequestId("snapshot").setTermIndex(lastIncluded.toProto());
    final InstallSnapshotRequestProto first = LeaderProtoUtils.toInstallSnapshotRequestProto(leader, followerId, chunk);
    final InstallSnapshotRequestProto second = LeaderProtoUtils.toInstallSnapshotRequestProto(leader, followerId,
        chunk.setRequestIndex(1));
    final InstallSnapshotRequestProto notification = LeaderProtoUtils.toInstallSnapshotRequestProto(leader, followerId,
        TermIndex.valueOf(1, 11));

    final Comparator<Long> comparator = CallId.getComparator();
    assertEquals(first.getSnapshotChunk().getRequestId(), second.getSnapshotChunk().getRequestId());
    assertTrue(comparator.compare(first.getServerRequest().getCallId(), second.getServerRequest().getCallId()) < 0);
    assertTrue(comparator.compare(second.getServerRequest().getCallId(), notification.getServerRequest().getCallId()) < 0);
  }
}
