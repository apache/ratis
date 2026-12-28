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
import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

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

  private RegisterStateMachine.Reply apply(RegisterStateMachine state, RegisterStateMachine.Request request) {
    final LogEntryProto entry = LogEntryProto.newBuilder().setTerm(1).setIndex(++index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
            .setLogData(request.toMessage().getContent())).build();
    return RegisterStateMachine.Reply.parse(state.applyTransaction(TransactionContext.newBuilder()
        .setStateMachine(state).setServerRole(RaftPeerRole.FOLLOWER).setLogEntry(entry).build()).join());
  }

  @ParameterizedTest
  @EnumSource(RegisterCommand.class)
  public void testRequestCodecRoundTrip(RegisterCommand command) {
    final String json;
    switch (command) {
    case GET:
      json = "{\"key\":\"x\",\"function\":\"get\"}";
      break;
    case PUT:
      json = "{\"function\":\"put\",\"key\":\"x\",\"value\":\"\"}";
      break;
    case CAS:
      json = "{\"key\":\"x\",\"value\":\"A\\n\\uD83D\\uDE80\",\"version\":9223372036854775807,\"function\":\"cas\"}";
      break;
    default:
      throw new AssertionError(command);
    }
    final RegisterStateMachine.Request request = RegisterStateMachine.Request.parse(Message.valueOf(json));
    assertEquals(command, request.getCommand());
    assertEquals("x", request.getKey());
    assertEquals(JsonParser.parseString(json), JsonParser.parseString(request.toMessage().getContent().toStringUtf8()));
    final RegisterStateMachine.Request decoded = RegisterStateMachine.Request.parse(request.toMessage());
    assertEquals(request.getCommand(), decoded.getCommand());
    assertEquals(request.getKey(), decoded.getKey());
    assertEquals(request.getValue(), decoded.getValue());
    assertEquals(request.getVersion(), decoded.getVersion());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testReplyCodecRoundTrip(boolean success) {
    final String json = "{\"success\":" + success + ",\"version\":0,\"value\":\"\"}";
    final RegisterStateMachine.Reply reply = RegisterStateMachine.Reply.parse(Message.valueOf(json));
    assertEquals(success, reply.isSuccess());
    assertEquals(0, reply.getVersion());
    assertEquals("", reply.getValue());
    assertEquals(JsonParser.parseString(json), JsonParser.parseString(reply.toMessage().getContent().toStringUtf8()));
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
    final Future<RegisterStateMachine.Reply> applied = executor.submit(
        () -> apply(state, RegisterStateMachine.Request.put("x", "A")));
    try {
      assertTrue(published.await(10, TimeUnit.SECONDS));
      final AtomicReference<Thread> reader = new AtomicReference<>();
      final Future<Message> read = executor.submit(() -> {
        reader.set(Thread.currentThread());
        final Message request = RegisterStateMachine.Request.get("x").toMessage();
        return (stale? state.queryStale(request, 1) : state.query(request)).join();
      });
      RaftTestUtil.waitFor(() -> read.isDone() || reader.get() != null && reader.get().getState() == Thread.State.BLOCKED,
          10, 5000);
      assertFalse(read.isDone(), "Reads must wait until the register and applied index are updated together");
      resume.countDown();
      final RegisterStateMachine.Reply reply = RegisterStateMachine.Reply.parse(read.get(10, TimeUnit.SECONDS));
      assertEquals("A", reply.getValue());
      assertEquals(1, reply.getVersion());
      assertTrue(reply.isSuccess());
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
    assertEquals(1, apply(state, RegisterStateMachine.Request.put("x", "A")).getVersion());
    apply(state, RegisterStateMachine.Request.put("x", "B"));
    apply(state, RegisterStateMachine.Request.put("x", "A"));
    final RegisterStateMachine.Reply rejected = apply(state, RegisterStateMachine.Request.cas("x", "C", 1));
    assertFalse(rejected.isSuccess());
    assertEquals("A", rejected.getValue());
    assertEquals(3, rejected.getVersion());
    final RegisterStateMachine.Reply accepted = apply(state, RegisterStateMachine.Request.cas("x", "C", 3));
    assertTrue(accepted.isSuccess());
    assertEquals("C", accepted.getValue());
    assertEquals(4, accepted.getVersion());
    final RegisterStateMachine.Reply other = RegisterStateMachine.Reply.parse(
        state.query(RegisterStateMachine.Request.get("y").toMessage()).join());
    assertEquals("", other.getValue());
    assertEquals(0, other.getVersion());
  }

  @ParameterizedTest(name = "existing={0}")
  @ValueSource(booleans = {false, true})
  public void testQuerySucceedsAfterRejectedCas(boolean existing) {
    final RegisterStateMachine state = new RegisterStateMachine();
    final String value = existing? "A" : "";
    final long version = existing? 1 : 0;
    if (existing) {
      apply(state, RegisterStateMachine.Request.put("x", value));
    }

    final RegisterStateMachine.Reply rejected = apply(state,
        RegisterStateMachine.Request.cas("x", "rejected", version + 1));
    assertFalse(rejected.isSuccess());
    assertEquals(value, rejected.getValue());
    assertEquals(version, rejected.getVersion());

    final RegisterStateMachine.Reply read = RegisterStateMachine.Reply.parse(
        state.query(RegisterStateMachine.Request.get("x").toMessage()).join());
    assertTrue(read.isSuccess());
    assertEquals(value, read.getValue());
    assertEquals(version, read.getVersion());

    final RegisterStateMachine.Reply accepted = apply(state,
        RegisterStateMachine.Request.cas("x", "accepted", version));
    assertTrue(accepted.isSuccess());
    assertEquals("accepted", accepted.getValue());
    assertEquals(version + 1, accepted.getVersion());
    assertFalse(rejected.isSuccess());
    assertEquals(value, rejected.getValue());
    assertEquals(version, rejected.getVersion());
  }

  @Test
  public void testMalformedSuccessfulPayloadIsRejected() {
    for (String payload : new String[]{"{}", "{\"value\":\"A\",\"version\":1}",
        "{\"value\":\"A\",\"value\":\"B\",\"version\":1,\"success\":true}",
        "{'value':'A','version':1,'success':true}",
        "{\"value\":\"\\ud800\",\"version\":1,\"success\":true}",
        "{\"value\":\"A\",\"version\":0.5,\"success\":true}",
        "{\"value\":\"A\",\"version\":\"1\",\"success\":true}",
        "{\"value\":\"A\",\"version\":9223372036854775808,\"success\":true}",
        "{\"value\":\"A\",\"version\":1,\"success\":null}",
        "{\"value\":\"A\",\"version\":1,\"success\":true,\"extra\":0}",
        "{\"value\":\"A\",\"version\":1,\"success\":true} true",
        "{\"value\":\"A\",\"version\":1,\"success\":\"true\"}",
        "{\"value\":\"A\",\"version\":-1,\"success\":true}"}) {
      assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Reply.parse(Message.valueOf(payload)));
    }
    final ByteString invalidUtf8 = ByteString.copyFromUtf8("{\"value\":\"")
        .concat(ByteString.copyFrom(new byte[]{(byte)0x80}))
        .concat(ByteString.copyFromUtf8("\",\"version\":1,\"success\":true}"));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Reply.parse(Message.valueOf(invalidUtf8)));
  }

  @Test
  public void testMalformedWritesAreRejectedBeforeAppend() throws Exception {
    final RegisterStateMachine state = new RegisterStateMachine();
    for (String payload : new String[]{"null", "[]", "{}", "not JSON",
        "{\"function\":\"delete\",\"key\":\"x\",\"value\":\"A\"}",
        "{\"function\":\"PUT\",\"key\":\"x\",\"value\":\"A\"}",
        "{\"function\":\"get\",\"function\":\"put\",\"key\":\"x\",\"value\":\"A\"}",
        "{\"function\":\"put\",\"key\":\"first\",\"key\":\"x\",\"value\":\"A\"}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\",\"version\":0,\"version\":1}",
        "{'function':'put','key':'x','value':'A'}",
        "{\"function\":\"put\",\"key\":\"x\",\"value\":\"A\"} {}",
        "{\"function\":\"put\",\"key\":\"x\"}",
        "{\"function\":\"put\",\"key\":\"\",\"value\":\"A\"}",
        "{\"function\":\"put\",\"key\":1,\"value\":\"A\"}",
        "{\"function\":\"put\",\"key\":\"x\",\"value\":1}",
        "{\"function\":\"put\",\"key\":\"x\",\"value\":null}",
        "{\"function\":\"put\",\"key\":\"x\",\"value\":\"A\",\"extra\":true}",
        "{\"function\":\"get\",\"key\":\"x\"}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\"}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\",\"version\":-1}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\",\"version\":0.5}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\",\"version\":\"0\"}",
        "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"A\",\"version\":9223372036854775808}"}) {
      assertNotNull(start(state, Message.valueOf(payload)).getException(), payload);
    }
    final ByteString invalidUtf8 = ByteString.copyFromUtf8("{\"function\":\"put\",\"key\":\"x\",\"value\":\"")
        .concat(ByteString.copyFrom(new byte[]{(byte)0x80})).concat(ByteString.copyFromUtf8("\"}"));
    assertNotNull(start(state, Message.valueOf(invalidUtf8)).getException());
    assertEquals(0, RegisterStateMachine.Reply.parse(
        state.query(RegisterStateMachine.Request.get("x").toMessage()).join()).getVersion());
  }

  @Test
  public void testValidWritesAreAdmittedWithoutEvaluatingCas() throws Exception {
    final RegisterStateMachine state = new RegisterStateMachine();
    for (RegisterStateMachine.Request request : new RegisterStateMachine.Request[]{
        RegisterStateMachine.Request.put("x", "A"), RegisterStateMachine.Request.cas("x", "B", 0),
        RegisterStateMachine.Request.cas("x", "B", Long.MAX_VALUE)}) {
      assertNull(start(state, request.toMessage()).getException());
    }
  }

  @Test
  public void testMalformedQueriesCompleteExceptionally() {
    final RegisterStateMachine state = new RegisterStateMachine();
    for (String payload : new String[]{"{}", "null", "{\"function\":\"get\",\"key\":1}",
        "{\"function\":\"get\",\"key\":\"x\",\"value\":null}",
        "{\"function\":\"get\",\"key\":\"x\",\"extra\":true}",
        RegisterStateMachine.Request.put("x", "A").toMessage().getContent().toStringUtf8()}) {
      assertThrows(CompletionException.class, () -> state.query(Message.valueOf(payload)).join(), payload);
    }
  }

  @Test
  public void testRequestFactoriesRejectInvalidArguments() {
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.get(""));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.put("", "A"));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.cas("", "A", 0));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.cas("x", "A", -1));
    assertThrows(NullPointerException.class, () -> RegisterStateMachine.Request.get(null));
    assertThrows(NullPointerException.class, () -> RegisterStateMachine.Request.put(null, "A"));
    assertThrows(NullPointerException.class, () -> RegisterStateMachine.Request.cas(null, "A", 0));
    assertThrows(NullPointerException.class, () -> RegisterStateMachine.Request.put("x", null));
    assertThrows(NullPointerException.class, () -> RegisterStateMachine.Request.cas("x", null, 0));
  }

  @Test
  public void testRequestsRejectUnpairedSurrogates() {
    final String high = String.valueOf((char)0xd800);
    final String low = String.valueOf((char)0xdc00);
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.get(high));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.put("x", low));
    assertThrows(IllegalArgumentException.class, () -> RegisterStateMachine.Request.cas(low, "A", 0));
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
      try (RaftClient client = cluster.createClient(leader)) {
        final RegisterStateMachine.Reply first = RegisterStateMachine.Reply.parse(
            client.io().send(RegisterStateMachine.Request.put("x", "A").toMessage()).getMessage());
        assertEquals(1, first.getVersion());
        for (String payload : new String[]{"{}", "{\"function\":\"put\",\"key\":\"x\",\"value\":1}",
            "{\"function\":\"cas\",\"key\":\"x\",\"value\":\"B\",\"version\":0.5}"}) {
          assertThrows(StateMachineException.class, () -> client.io().send(Message.valueOf(payload)));
        }
        final RegisterStateMachine.Reply next = RegisterStateMachine.Reply.parse(
            client.io().send(RegisterStateMachine.Request.cas("x", "B", first.getVersion()).toMessage()).getMessage());
        assertTrue(next.isSuccess());
        assertEquals(2, next.getVersion());
        final RegisterStateMachine.Reply read = RegisterStateMachine.Reply.parse(
            client.io().sendReadOnly(RegisterStateMachine.Request.get("x").toMessage()).getMessage());
        assertEquals("B", read.getValue());
        assertEquals(next.getVersion(), read.getVersion());
      }
    }
  }
}
