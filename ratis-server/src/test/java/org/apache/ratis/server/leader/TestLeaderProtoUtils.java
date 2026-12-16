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

import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftConfiguration;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Iterator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestLeaderProtoUtils {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testInstallSnapshotRequestCallIds(boolean callIdEnabled, @TempDir Path snapshotDir) throws Exception {
    final RaftServer.Division leader = mock(RaftServer.Division.class);
    final RaftGroupMemberId leaderId = RaftGroupMemberId.valueOf(RaftPeerId.valueOf("s0"), RaftGroupId.randomId());
    final RaftPeerId followerId = RaftPeerId.valueOf("s1");
    final TermIndex lastIncluded = TermIndex.valueOf(1, 10);
    final RaftProperties properties = new RaftProperties();
    RaftServerConfigKeys.Log.Appender.setSnapshotChunkSizeMax(properties, SizeInBytes.valueOf(1));
    if (callIdEnabled) {
      RaftServerConfigKeys.Log.Appender.setInstallSnapshotCallIdEnabled(properties, true);
    }

    final RaftServer server = mock(RaftServer.class);
    when(server.getProperties()).thenReturn(properties);
    when(leader.getRaftServer()).thenReturn(server);
    when(leader.getThreadGroup()).thenReturn(Thread.currentThread().getThreadGroup());
    when(leader.getMemberId()).thenReturn(leaderId);
    when(leader.getRaftConf()).thenReturn(mock(RaftConfiguration.class));
    when(leader.getInfo()).thenReturn(mock(DivisionInfo.class));
    final StateMachine stateMachine = mock(StateMachine.class);
    final StateMachineStorage storage = mock(StateMachineStorage.class);
    when(storage.getSnapshotDir()).thenReturn(snapshotDir.toFile());
    when(stateMachine.getStateMachineStorage()).thenReturn(storage);
    when(leader.getStateMachine()).thenReturn(stateMachine);

    final FollowerInfo follower = mock(FollowerInfo.class);
    when(follower.getId()).thenReturn(followerId);
    final LogAppender appender = new LogAppenderDefault(leader, mock(LeaderState.class), follower);
    final FileInfo file = new FileInfo(Files.write(snapshotDir.resolve("snapshot"), new byte[] {1, 2}), null);
    final SingleFileSnapshotInfo snapshot = new SingleFileSnapshotInfo(file, lastIncluded);
    final Iterator<InstallSnapshotRequestProto> chunks = appender.newInstallSnapshotRequests("snapshot", snapshot)
        .iterator();
    final InstallSnapshotRequestProto first = chunks.next();
    final InstallSnapshotRequestProto second = chunks.next();
    assertFalse(chunks.hasNext());
    final InstallSnapshotRequestProto notification = appender.newInstallSnapshotNotificationRequest(
        TermIndex.valueOf(1, 11));

    assertEquals(first.getSnapshotChunk().getRequestId(), second.getSnapshotChunk().getRequestId());
    final long firstCallId = first.getServerRequest().getCallId();
    final long secondCallId = second.getServerRequest().getCallId();
    final long notificationCallId = notification.getServerRequest().getCallId();
    if (callIdEnabled) {
      final Comparator<Long> comparator = CallId.getComparator();
      assertTrue(comparator.compare(firstCallId, secondCallId) < 0);
      assertTrue(comparator.compare(secondCallId, notificationCallId) < 0);
    } else {
      assertEquals(CallId.getDefault(), firstCallId);
      assertEquals(CallId.getDefault(), secondCallId);
      assertEquals(CallId.getDefault(), notificationCallId);
    }
  }
}
