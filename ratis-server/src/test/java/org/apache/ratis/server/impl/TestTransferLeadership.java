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

import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.TransferLeadershipRequest;
import org.apache.ratis.protocol.exceptions.TransferLeadershipException;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.leader.FollowerInfo;
import org.apache.ratis.server.leader.LogAppender;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.TimeoutExecutor;
import org.apache.ratis.util.function.CheckedRunnable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestTransferLeadership {
  private final RaftPeerId serverId = RaftPeerId.valueOf("s0");
  private final RaftPeerId target = RaftPeerId.valueOf("s1");
  private final RaftGroupId groupId = RaftGroupId.randomId();
  private final ClientId clientId = ClientId.randomId();
  private final ServerState state = mock(ServerState.class);
  private final LeaderStateImpl leader = mock(LeaderStateImpl.class);
  private final Queue<CheckedRunnable<?>> timeouts = new ArrayDeque<>();
  private TransferLeadership transfer;

  @BeforeEach
  void setup() {
    final RaftServerImpl server = mock(RaftServerImpl.class);
    when(server.getState()).thenReturn(state);
    when(server.getRole()).thenReturn(new RoleInfo(serverId));
    when(server.newReplyBuilder(any())).thenCallRealMethod();
    when(server.newSuccessReply(any())).thenCallRealMethod();
    when(server.newExceptionReply(any(), any())).thenCallRealMethod();

    // Leave the last entry null so the transfer waits for the follower to catch up.
    final LogAppender appender = mock(LogAppender.class);
    when(appender.getFollower()).thenReturn(mock(FollowerInfo.class));
    when(leader.getLogAppender(target)).thenReturn(Optional.of(appender));

    final TimeoutExecutor scheduler = mock(TimeoutExecutor.class);
    doAnswer(invocation -> timeouts.add(invocation.getArgument(1)))
        .when(scheduler).onTimeout(any(), any(), any(), any());
    transfer = new TransferLeadership(server, new RaftProperties(), scheduler);
  }

  private CompletableFuture<RaftClientReply> start(long callId, long timeoutMs) {
    return transfer.start(leader,
        new TransferLeadershipRequest(clientId, serverId, groupId, callId, target, timeoutMs));
  }

  @Test
  void testCompletedTransferTimeoutDoesNotAffectNextTransfer() throws Throwable {
    final CompletableFuture<RaftClientReply> first = start(1, 2000);
    final CheckedRunnable<?> firstTimeout = timeouts.remove();
    when(state.getLeaderId()).thenReturn(target);
    transfer.onLeaderElected();
    assertTrue(first.get(1, TimeUnit.SECONDS).isSuccess());

    when(state.getLeaderId()).thenReturn(null);
    final CompletableFuture<RaftClientReply> second = start(2, 60000);
    firstTimeout.run();
    assertFalse(second.isDone());
    assertTrue(transfer.isSteppingDown());

    when(state.getLeaderId()).thenReturn(target);
    transfer.onLeaderElected();
    assertTrue(second.get(1, TimeUnit.SECONDS).isSuccess());
    assertFalse(transfer.isSteppingDown());
  }

  @Test
  void testStaleFollowerReplyDoesNotAbortNextTransfer() throws Exception {
    final CompletableFuture<RaftClientReply> first = start(1, 2000);
    final CheckedRunnable<?> firstTimeout = timeouts.remove();
    final CompletableFuture<RaftClientReply> second = first.thenCompose(reply -> start(2, 60000));

    final long index = RaftServerConfigKeys.LeaderElection.LEADER_TRANSFER_APPLIED_INDEX_GAP_DEFAULT + 1;
    when(state.getLastEntry()).thenReturn(TermIndex.valueOf(1, index));
    final FollowerInfo follower = mock(FollowerInfo.class);
    when(follower.getId()).thenReturn(target);
    when(follower.getMatchIndex()).thenReturn(index);
    when(follower.getAppliedIndex()).thenAnswer(invocation -> {
      // Expire the first transfer and start the second while checking the first follower reply.
      firstTimeout.run();
      return 0L;
    });

    transfer.onFollowerAppendEntriesReply(follower);
    assertTrue(first.isDone());
    assertFalse(second.isDone());

    when(state.getLeaderId()).thenReturn(target);
    transfer.onLeaderElected();
    assertTrue(second.get(1, TimeUnit.SECONDS).isSuccess());
  }

  @Test
  void testPendingTransferTimesOut() throws Throwable {
    final CompletableFuture<RaftClientReply> reply = start(1, 2000);
    timeouts.remove().run();
    final TransferLeadershipException exception = assertInstanceOf(TransferLeadershipException.class,
        reply.get(1, TimeUnit.SECONDS).getException());
    assertTrue(exception.getMessage().contains("TIMED_OUT"));
    assertFalse(transfer.isSteppingDown());
  }
}
