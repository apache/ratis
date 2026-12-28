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
package org.apache.ratis.examples.register;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.proto.ExamplesProtos.RegisterRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.apache.ratis.examples.register.RegisterClient.newCasRequest;
import static org.apache.ratis.examples.register.RegisterClient.newGetRequest;
import static org.apache.ratis.examples.register.RegisterClient.newPutRequest;
import static org.apache.ratis.examples.register.RegisterClient.parseReply;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestRegisterStateMachine extends BaseTest {
  private long index;

  private TransactionContext start(RegisterStateMachine state, Message message) throws Exception {
    final RaftClientRequest request = RaftClientRequest.newBuilder().setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0")).setGroupId(RaftGroupId.randomId()).setCallId(1)
        .setType(RaftClientRequest.writeRequestType(ReplicationLevel.MAJORITY)).setMessage(message).build();
    return state.startTransaction(request);
  }

  private TransactionContext committed(RegisterStateMachine state, ByteString data) {
    final LogEntryProto entry = LogEntryProto.newBuilder().setTerm(1).setIndex(++index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(data)).build();
    return state.startTransaction(entry, RaftPeerRole.FOLLOWER);
  }

  private RegisterReplyProto apply(RegisterStateMachine state, RegisterRequestProto request) {
    return parseReply(state.applyTransaction(committed(state, request.toByteString())).join());
  }

  @Test
  public void testLeaderAndFollowerApplyTheSameWrite() throws Exception {
    final RegisterStateMachine leader = new RegisterStateMachine();
    final RegisterStateMachine follower = new RegisterStateMachine();
    final RegisterRequestProto request = newCasRequest("x", "A", 0);
    final TransactionContext transaction = start(leader, Message.valueOf(request));
    assertEquals(request, transaction.getStateMachineContext());
    final LogEntryProto entry = transaction.initLogEntry(1, ++index);
    final RegisterReplyProto reply = parseReply(leader.applyTransaction(transaction).join());
    assertTrue(reply.getSuccess());
    final TransactionContext replay = follower.startTransaction(entry, RaftPeerRole.FOLLOWER);
    assertEquals(reply, parseReply(follower.applyTransaction(replay).join()));
  }

  @Test
  public void testCommittedGetAdvancesIndexWithoutChangingState() {
    final RegisterStateMachine state = new RegisterStateMachine();
    final RegisterReplyProto before = apply(state, newPutRequest("x", "A"));
    final RegisterRequestProto get = newGetRequest("x");
    final TransactionContext transaction = committed(state, get.toByteString());
    final CompletionException error = assertThrows(CompletionException.class,
        () -> state.applyTransaction(transaction).join());
    assertTrue(error.getCause() instanceof IllegalArgumentException);
    assertEquals(TermIndex.valueOf(transaction.getLogEntry()), state.getLastAppliedTermIndex());
    assertEquals(before, parseReply(state.query(Message.valueOf(get)).join()));
    assertTrue(apply(state, newCasRequest("x", "B", before.getVersion())).getSuccess());
  }

  @Test
  public void testInvalidCommittedWritesFailBeforeAdvancingIndex() {
    final RegisterStateMachine state = new RegisterStateMachine();
    apply(state, newPutRequest("x", "A"));
    final TermIndex applied = state.getLastAppliedTermIndex();
    final RegisterRequestProto.Builder request = RegisterRequestProto.newBuilder().setKey("x");
    // Encode an unknown operation as an empty protobuf message in field 5.
    final ByteString unknown = request.build().toByteString().concat(ByteString.copyFrom(new byte[]{0x2a, 0}));
    for (ByteString data : new ByteString[]{ByteString.copyFromUtf8("invalid"), unknown,
        request.setPut(RegisterRequestProto.Put.getDefaultInstance()).build().toByteString()}) {
      final TransactionContext transaction = committed(state, data);
      assertThrows(IllegalArgumentException.class, () -> state.applyTransaction(transaction));
      assertEquals(applied, state.getLastAppliedTermIndex());
    }
  }

  @Test
  public void testCasWithZeroVersionAndEmptyValue() {
    final RegisterStateMachine state = new RegisterStateMachine();
    final RegisterReplyProto reply = apply(state, newCasRequest("x", "", 0));
    assertTrue(reply.getSuccess());
    assertEquals("", reply.getValue());
    assertEquals(1, reply.getVersion());
  }

  @Test
  public void testGetMissingKeyWithByteBuffer() throws Exception {
    final RegisterRequestProto request = RegisterRequestProto.newBuilder().setKey("x")
        .setGet(RegisterRequestProto.Get.getDefaultInstance()).build();
    final Message message = new Message() {
      @Override
      public boolean isByteBufferSupported() {
        return true;
      }

      @Override
      public ByteBuffer asReadOnlyByteBuffer() {
        return request.toByteString().asReadOnlyByteBuffer();
      }

      @Override
      public ByteString getContent() {
        throw new UnsupportedOperationException();
      }
    };
    final Message reply = new RegisterStateMachine().query(message).join();
    assertEquals(RegisterReplyProto.newBuilder().setValue("").setVersion(0).setSuccess(true).build(),
        RegisterReplyProto.parseFrom(Message.toByteString(reply)));
  }

  @ParameterizedTest(name = "stale={0}")
  @ValueSource(booleans = {false, true})
  @Timeout(30)
  public void testReadsWaitForStateUpdate(boolean stale) throws Exception {
    final CountDownLatch published = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    final RegisterStateMachine state = new RegisterStateMachine() {
      @Override
      protected boolean updateLastAppliedTermIndex(TermIndex termIndex) {
        final boolean updated = super.updateLastAppliedTermIndex(termIndex);
        published.countDown();
        try {
          assertTrue(resume.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
        return updated;
      }
    };
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final Future<RegisterReplyProto> applied = executor.submit(
        () -> apply(state, newPutRequest("x", "A")));
    try {
      assertTrue(published.await(10, TimeUnit.SECONDS));
      final AtomicReference<Thread> reader = new AtomicReference<>();
      final Future<Message> read = executor.submit(() -> {
        reader.set(Thread.currentThread());
        final Message request = Message.valueOf(newGetRequest("x"));
        return (stale? state.queryStale(request, 1) : state.query(request)).join();
      });
      RaftTestUtil.waitFor(() -> read.isDone() || reader.get() != null && reader.get().getState() == Thread.State.BLOCKED,
          10, 5000);
      assertFalse(read.isDone(), "Reads must wait until the register and applied index are updated together");
      resume.countDown();
      final RegisterReplyProto reply = parseReply(read.get(10, TimeUnit.SECONDS));
      assertEquals("A", reply.getValue());
      assertEquals(1, reply.getVersion());
      assertTrue(reply.getSuccess());
    } finally {
      resume.countDown();
      try {
        applied.get(10, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testABARejectsStaleVersionAndReturnsObservedState() {
    final RegisterStateMachine state = new RegisterStateMachine();
    assertEquals(1, apply(state, newPutRequest("x", "A")).getVersion());
    apply(state, newPutRequest("x", "B"));
    apply(state, newPutRequest("x", "A"));
    final RegisterReplyProto rejected = apply(state, newCasRequest("x", "C", 1));
    assertFalse(rejected.getSuccess());
    assertEquals("A", rejected.getValue());
    assertEquals(3, rejected.getVersion());
    final RegisterReplyProto accepted = apply(state, newCasRequest("x", "C", 3));
    assertTrue(accepted.getSuccess());
    assertEquals("C", accepted.getValue());
    assertEquals(4, accepted.getVersion());
    final RegisterReplyProto other = parseReply(state.query(Message.valueOf(newGetRequest("y"))).join());
    assertEquals("", other.getValue());
    assertEquals(0, other.getVersion());
  }

  @ParameterizedTest(name = "existing={0}")
  @ValueSource(booleans = {false, true})
  public void testRejectedCasLeavesRegisterUnchanged(boolean existing) {
    final RegisterStateMachine state = new RegisterStateMachine();
    if (existing) {
      apply(state, newPutRequest("x", "A"));
    }
    final Message get = Message.valueOf(newGetRequest("x"));
    final RegisterReplyProto before = parseReply(state.query(get).join());
    final RegisterReplyProto rejected = apply(state, newCasRequest("x", "rejected", before.getVersion() + 1));
    assertEquals(before.toBuilder().setSuccess(false).build(), rejected);
    assertEquals(before, parseReply(state.query(get).join()));
  }

  static Stream<RegisterRequestProto> invalidWrites() {
    final RegisterRequestProto.Builder request = RegisterRequestProto.newBuilder().setKey("x");
    return Stream.of(request.build(), newGetRequest("x"),
        newPutRequest("x", "A").toBuilder().clearKey().build(),
        request.setPut(RegisterRequestProto.Put.getDefaultInstance()).build(),
        request.setCas(RegisterRequestProto.Cas.newBuilder().setValue("A")).build(),
        request.setCas(RegisterRequestProto.Cas.newBuilder().setVersion(0)).build(),
        request.setCas(RegisterRequestProto.Cas.newBuilder().setValue("A").setVersion(-1)).build());
  }

  @ParameterizedTest
  @MethodSource("invalidWrites")
  public void testMalformedWritesAreRejectedBeforeAppend(RegisterRequestProto request) throws Exception {
    assertNotNull(start(new RegisterStateMachine(), Message.valueOf(request)).getException());
  }

  @Test
  public void testInvalidUtf8IsRejected() throws Exception {
    // Replace the last byte of the string value with an invalid UTF-8 continuation byte.
    final byte[] bytes = newPutRequest("x", "A").toByteArray();
    bytes[bytes.length - 1] = (byte)0x80;
    assertNotNull(start(new RegisterStateMachine(), Message.valueOf(ByteString.copyFrom(bytes))).getException());
  }

  @Test
  public void testValidWritesAreAdmittedWithoutEvaluatingCas() throws Exception {
    final RegisterStateMachine state = new RegisterStateMachine();
    for (RegisterRequestProto request : new RegisterRequestProto[]{
        newPutRequest("x", "A"), newCasRequest("x", "B", 0),
        newCasRequest("x", "B", Long.MAX_VALUE)}) {
      assertNull(start(state, Message.valueOf(request)).getException());
    }
  }

  @Test
  public void testMalformedQueriesCompleteExceptionally() {
    final RegisterStateMachine state = new RegisterStateMachine();
    for (Message message : new Message[]{Message.EMPTY, Message.valueOf("invalid"),
        Message.valueOf(newGetRequest("x").toBuilder().clearKey().build()), Message.valueOf(newPutRequest("x", "A"))}) {
      assertThrows(CompletionException.class, () -> state.query(message).join());
    }
  }

  @Test
  @Timeout(30)
  public void testInvalidClientWriteDoesNotStopLaterTransactions() throws Exception {
    final RaftProperties properties = new RaftProperties();
    properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, RegisterStateMachine.class, StateMachine.class);
    RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    try (MiniRaftClusterWithGrpc cluster = MiniRaftClusterWithGrpc.FACTORY.newCluster(1, properties)) {
      cluster.start();
      final RaftPeerId leader = RaftTestUtil.waitForLeader(cluster).getId();
      final RaftClient raftClient = cluster.createClient(leader);
      try (RegisterClient client = new RegisterClient(raftClient)) {
        final RegisterReplyProto first = client.put("x", "A");
        assertEquals(1, first.getVersion());
        final RegisterRequestProto missingVersion = RegisterRequestProto.newBuilder().setKey("x")
            .setCas(RegisterRequestProto.Cas.newBuilder().setValue("B")).build();
        for (Message message : new Message[]{Message.valueOf("invalid"), Message.valueOf(newGetRequest("x")),
            Message.valueOf(missingVersion)}) {
          assertThrows(StateMachineException.class, () -> raftClient.io().send(message));
        }
        final RegisterReplyProto next = client.cas("x", "B", first.getVersion());
        assertTrue(next.getSuccess());
        assertEquals(2, next.getVersion());
        assertFalse(client.cas("x", "C", first.getVersion()).getSuccess());
        final RegisterReplyProto read = client.get("x");
        assertEquals("B", read.getValue());
        assertEquals(next.getVersion(), read.getVersion());
      }
    }
  }
}
