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
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.ReadIndexReplyProto;
import org.apache.ratis.proto.RaftProtos.ReadIndexRequestProto;
import org.apache.ratis.proto.RaftProtos.ReadRequestTypeProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcReplyProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftServerRpc;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.protocol.RaftServerAsynchronousProtocol;
import org.apache.ratis.statemachine.StateMachine;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestReadIndexRouting {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testAdmissionDoesNotCoverDownstreamReadStages(boolean waitingForAppliedIndex) throws Exception {
    final Routing routing = new Routing(RaftClientRequest.readRequestType().getRead(), 1);
    when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.FOLLOWER);
    final Message query = Message.valueOf("query");
    final Message answer = Message.valueOf("answer");
    routing.reads.getAppliedIndexConsumer().accept(waitingForAppliedIndex ? 9 : 10);
    final StateMachine stateMachine = routing.stateMachine;
    final CompletableFuture<Message> queryFuture = new CompletableFuture<>();
    when(stateMachine.query(query)).thenReturn(queryFuture);
    routing.setField("readOption", RaftServerConfigKeys.Read.Option.LINEARIZABLE);

    final CompletableFuture<Message> first =
        routing.handler.readOnlyAsync(routing.clientId, routing.readRequestType, query, Runnable::run);
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertFalse(first.isDone());
    final CompletableFuture<Message> second =
        routing.handler.readOnlyAsync(routing.clientId, routing.readRequestType, query, Runnable::run);
    Assertions.assertFalse(second.isCompletedExceptionally(), "The earlier read must not retain ReadIndex capacity.");
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertFalse(first.isDone());
    Assertions.assertFalse(second.isDone());
    if (waitingForAppliedIndex) {
      verify(stateMachine, times(0)).query(any());
      routing.reads.getAppliedIndexConsumer().accept(10);
    }
    queryFuture.complete(answer);
    Assertions.assertSame(answer, first.get(5, TimeUnit.SECONDS));
    Assertions.assertSame(answer, second.get(5, TimeUnit.SECONDS));
    verify(stateMachine, times(2)).query(query);
  }

  @Test
  void testOverloadPropagatesThroughLocalAndRpcReads() throws Exception {
    final Routing routing = new Routing(RaftClientRequest.readRequestType().getRead(), 1);
    when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.FOLLOWER);
    final Message query = Message.valueOf("query");
    final Message answer = Message.valueOf("answer");
    routing.reads.getAppliedIndexConsumer().accept(10);
    final StateMachine stateMachine = routing.stateMachine;
    when(stateMachine.query(query)).thenReturn(CompletableFuture.completedFuture(answer));
    routing.setField("readOption", RaftServerConfigKeys.Read.Option.LINEARIZABLE);

    final CompletableFuture<Message> first =
        routing.handler.readOnlyAsync(routing.clientId, routing.readRequestType, query, Runnable::run);
    final CompletableFuture<Message> localRejected =
        routing.handler.readOnlyAsync(routing.clientId, routing.readRequestType, query, Runnable::run);
    Assertions.assertTrue(localRejected.isCompletedExceptionally());
    final ExecutionException localFailure = Assertions.assertThrows(ExecutionException.class,
        () -> localRejected.get(5, TimeUnit.SECONDS));
    Assertions.assertInstanceOf(ResourceUnavailableException.class, localFailure.getCause());

    final RaftClientRequest request = RaftClientRequest.newBuilder().setClientId(routing.clientId)
        .setServerId(routing.id).setGroupId(routing.server.getMemberId().getGroupId()).setCallId(1)
        .setType(RaftClientRequest.readRequestType()).setMessage(query).build();
    final CompletableFuture<RaftClientReply> rpcRejected = routing.handler.readAsync(request);
    Assertions.assertTrue(rpcRejected.isCompletedExceptionally());
    final ExecutionException rpcFailure = Assertions.assertThrows(ExecutionException.class,
        () -> rpcRejected.get(5, TimeUnit.SECONDS));
    Assertions.assertInstanceOf(ResourceUnavailableException.class, rpcFailure.getCause());
    Assertions.assertFalse(first.isDone());
    verify(routing.rpc, times(0)).readIndexAsync(any());

    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertSame(answer, first.get(5, TimeUnit.SECONDS));
    final CompletableFuture<Message> next =
        routing.handler.readOnlyAsync(routing.clientId, routing.readRequestType, query, Runnable::run);
    Assertions.assertFalse(next.isDone());
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertSame(answer, next.get(5, TimeUnit.SECONDS));
  }

  @ParameterizedTest
  @CsvSource({"FOLLOWER, 1", "LISTENER, 1", "CANDIDATE, 2"})
  void testBatchingByRole(RaftPeerRole currentRole, int expectedRpcs) throws Exception {
    final Routing routing = new Routing();
    when(routing.role.getCurrentRole()).thenReturn(currentRole);
    routing.reads.getAppliedIndexConsumer().accept(10);
    final CompletableFuture<Long> first = routing.handler.readIndexAsync(routing.clientId, routing.readRequestType);
    final CompletableFuture<Long> second = routing.handler.readIndexAsync(ClientId.randomId(), routing.readRequestType);

    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    verify(routing.rpc, times(expectedRpcs)).readIndexAsync(any());
    Assertions.assertEquals(10L, first.get(5, TimeUnit.SECONDS));
    Assertions.assertEquals(10L, second.get(5, TimeUnit.SECONDS));
  }

  @ParameterizedTest
  @CsvSource({"FOLLOWER, false", "FOLLOWER, true", "LISTENER, false", "LISTENER, true"})
  void testReadAfterWriteBypassesFullBatch(RaftPeerRole currentRole, boolean global) throws Exception {
    final ReadRequestTypeProto readRequestType = RaftClientRequest.readAfterWriteConsistentRequestType().getRead()
        .toBuilder().setGlobal(global).build();
    final Routing routing = new Routing(RaftClientRequest.readRequestType().getRead(), 1);
    when(routing.role.getCurrentRole()).thenReturn(currentRole);
    final CompletableFuture<ReadIndexReplyProto> queued = routing.send("sendReadIndexAsync");

    final CompletableFuture<ReadIndexReplyProto> bypass =
        routing.send("sendReadIndexAsync", routing.clientId, readRequestType);
    Assertions.assertEquals(10, bypass.get(5, TimeUnit.SECONDS).getReadIndex());
    Assertions.assertFalse(queued.isDone());
    final ArgumentCaptor<ReadIndexRequestProto> request = ArgumentCaptor.forClass(ReadIndexRequestProto.class);
    verify(routing.rpc).readIndexAsync(request.capture());
    Assertions.assertEquals(routing.clientId.toByteString(),
        request.getValue().getClientRequest().getRpcRequest().getRequestorId());
    Assertions.assertEquals(readRequestType, request.getValue().getClientRequest().getRead());
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertEquals(10, queued.get(5, TimeUnit.SECONDS).getReadIndex());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testUsesLocalLeaderAfterPromotion(boolean batched) throws Exception {
    final Routing routing = new Routing();
    when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.FOLLOWER);
    final LeaderStateImpl leader = mock(LeaderStateImpl.class);
    when(leader.getReadIndex(null)).thenReturn(CompletableFuture.completedFuture(20L));
    // The read starts on a follower, but this server becomes leader before dispatch.
    when(routing.role.getLeaderState()).thenReturn(Optional.empty()).thenReturn(Optional.of(leader));
    when(routing.info.getLeaderId()).thenReturn(routing.id);
    routing.reads.getAppliedIndexConsumer().accept(20);
    final ReadRequestHandler handler = batched ? routing.handler
        : new ReadRequestHandler(routing.server, new RaftProperties());
    final CompletableFuture<Long> read = handler.readIndexAsync(routing.clientId, routing.readRequestType);
    if (batched) {
      Assertions.assertFalse(read.isDone());
      when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.LEADER);
      while (!routing.tasks.isEmpty()) {
        routing.tasks.remove().run();
      }
    }
    Assertions.assertEquals(20L, read.get(5, TimeUnit.SECONDS));
    verify(leader).getReadIndex(null);
    verify(routing.rpc, times(0)).readIndexAsync(any());
  }

  @Test
  void testSnapshotInstallationStartsBeforeDispatch() throws Exception {
    final Routing routing = new Routing(RaftClientRequest.readRequestType().getRead(), 1);
    when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.FOLLOWER);
    final SnapshotInstallationHandler snapshot = routing.server.getSnapshotInstallationHandler();
    final CompletableFuture<Long> read = routing.handler.readIndexAsync(routing.clientId, routing.readRequestType);
    Assertions.assertFalse(read.isDone());

    when(snapshot.getInProgressInstallSnapshotIndex()).thenReturn(10L);
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
        () -> read.get(5, TimeUnit.SECONDS));
    Assertions.assertInstanceOf(ReadException.class, failure.getCause());
    verify(routing.rpc, times(0)).readIndexAsync(any());

    when(snapshot.getInProgressInstallSnapshotIndex()).thenReturn(RaftLog.INVALID_LOG_INDEX);
    routing.reads.getAppliedIndexConsumer().accept(10);
    final CompletableFuture<Long> next = routing.handler.readIndexAsync(routing.clientId, routing.readRequestType);
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertEquals(10L, next.get(5, TimeUnit.SECONDS));
  }

  @Test
  void testDispatchRechecksLeaderAfterStepDown() throws Exception {
    final Routing routing = new Routing();
    when(routing.role.getCurrentRole()).thenReturn(RaftPeerRole.FOLLOWER);
    final CompletableFuture<ReadIndexReplyProto> read = routing.send("sendReadIndexAsync");
    // We observed our own ID, but stepped down before the role recheck.
    when(routing.info.getLeaderId()).thenReturn(routing.id, routing.remoteId);
    while (!routing.tasks.isEmpty()) {
      routing.tasks.remove().run();
    }
    Assertions.assertEquals(10, read.get(5, TimeUnit.SECONDS).getReadIndex());
    final ArgumentCaptor<ReadIndexRequestProto> request = ArgumentCaptor.forClass(ReadIndexRequestProto.class);
    verify(routing.rpc).readIndexAsync(request.capture());
    Assertions.assertEquals(routing.remoteId.toByteString(), request.getValue().getServerRequest().getReplyId());
  }

  private static class Routing {
    private final RaftPeerId id = RaftPeerId.valueOf("follower");
    private final RaftPeerId remoteId = RaftPeerId.valueOf("leader");
    private final RaftServerImpl server = mock(RaftServerImpl.class);
    private final ReadRequests reads = new ReadRequests(new RaftProperties());
    private final StateMachine stateMachine = mock(StateMachine.class);
    private final RoleInfo role = mock(RoleInfo.class);
    private final DivisionInfo info = mock(DivisionInfo.class);
    private final RaftServerAsynchronousProtocol rpc = mock(RaftServerAsynchronousProtocol.class);
    private final Queue<Runnable> tasks = new ArrayDeque<>();
    private final ClientId clientId = ClientId.randomId();
    private final ReadRequestTypeProto readRequestType;
    private final ReadRequestHandler handler;

    Routing() throws Exception {
      this(RaftClientRequest.readRequestType().getRead(), 4096);
    }

    Routing(ReadRequestTypeProto readRequestType, int elementLimit) throws Exception {
      this.readRequestType = readRequestType;
      final RaftGroupId groupId = RaftGroupId.randomId();
      final RaftGroupMemberId memberId = RaftGroupMemberId.valueOf(id, groupId);
      when(server.getId()).thenReturn(id);
      when(server.getMemberId()).thenReturn(memberId);
      when(server.getInfo()).thenReturn(info);
      when(server.getRole()).thenReturn(role);
      when(info.getLeaderId()).thenReturn(remoteId);
      when(role.getLeaderState()).thenReturn(Optional.empty());
      final RaftServerRpc serverRpc = mock(RaftServerRpc.class);
      when(server.getServerRpc()).thenReturn(serverRpc);
      when(serverRpc.async()).thenReturn(rpc);
      final ReadIndexReplyProto reply = ReadIndexReplyProto.newBuilder().setReadIndex(10)
          .setServerReply(RaftRpcReplyProto.newBuilder().setSuccess(true)).build();
      when(rpc.readIndexAsync(any())).thenReturn(CompletableFuture.completedFuture(reply));

      final SnapshotInstallationHandler snapshot = mock(SnapshotInstallationHandler.class);
      when(snapshot.getInProgressInstallSnapshotIndex()).thenReturn(RaftLog.INVALID_LOG_INDEX);
      final WriteIndexCache writeIndexCache = new WriteIndexCache(new RaftProperties());
      when(server.getSnapshotInstallationHandler()).thenReturn(snapshot);
      when(server.getWriteIndexCache()).thenReturn(writeIndexCache);
      final ServerState state = mock(ServerState.class);
      when(server.getState()).thenReturn(state);
      when(state.getReadRequests()).thenReturn(reads);
      when(state.getMemberId()).thenReturn(memberId);
      when(server.getStateMachine()).thenReturn(stateMachine);
      handler = new ReadRequestHandler(server, new RaftProperties());
      setField("readIndexBatching", new ReadIndexBatching(tasks::add, tasks::add, elementLimit, 1, (clientId, type) -> {
        try {
          return send("sendReadIndexAsyncImpl", clientId, type);
        } catch (ReflectiveOperationException e) {
          throw new IllegalStateException(e);
        }
      }));
    }

    private void setField(String name, Object value) throws Exception {
      final Field field = ReadRequestHandler.class.getDeclaredField(name);
      field.setAccessible(true);
      field.set(handler, value);
    }

    CompletableFuture<ReadIndexReplyProto> send(String name) throws Exception {
      return send(name, clientId, readRequestType);
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<ReadIndexReplyProto> send(String name, ClientId clientId, ReadRequestTypeProto type)
        throws ReflectiveOperationException {
      final Method method = ReadRequestHandler.class.getDeclaredMethod(name, ClientId.class, ReadRequestTypeProto.class);
      method.setAccessible(true);
      return (CompletableFuture<ReadIndexReplyProto>) method.invoke(handler, clientId, type);
    }
  }
}
