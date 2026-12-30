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
package org.apache.ratis.robustness;

import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter.Operation;
import org.apache.ratis.thirdparty.com.google.gson.JsonArray;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;
import org.apache.ratis.thirdparty.com.google.gson.JsonObject;
import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestClientHistory {
  @TempDir
  private Path directory;

  private static RaftClientReply reply(String value) {
    return reply(Message.valueOf(value));
  }

  private static RaftClientReply reply(int value) {
    final ByteBuffer bytes = ByteBuffer.allocate(Integer.BYTES).putInt(value);
    bytes.flip();
    return reply(Message.valueOf(bytes));
  }

  private static RaftClientReply reply(Message value) {
    return RaftClientReply.newBuilder().setClientId(ClientId.randomId()).setServerId(RaftPeerId.valueOf("s0"))
        .setGroupId(RaftGroupId.randomId()).setCallId(42).setSuccess().setMessage(value).build();
  }

  private String save(ClientHistory<?, ?> history) throws IOException {
    history.write(directory);
    return new String(Files.readAllBytes(directory.resolve("history.json")), StandardCharsets.UTF_8);
  }


  @Test
  public void testRecordsCompletionBeforeDependentInvocation() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final CompletableFuture<Long> observed = history.record(0, "client", Operation.INCREMENT, "s0", () -> request);
    request.complete(reply(1));
    assertEquals(1L, observed.join().longValue());
    history.record(1, "other", Operation.QUERY, "s1", () -> CompletableFuture.completedFuture(reply(1))).join();
    final String json = save(history);
    assertTrue(json.contains("\"call\":1,\"return\":2"), json);
    assertTrue(json.contains("\"call\":3,\"return\":4"), json);
    assertTrue(json.contains("\"callId\":42"), json);
    assertEquals(1, history.countSuccessful("increment"));
    assertEquals(1, history.countSuccessful("query"));
    assertEquals(0, history.countSuccessful("query", worker -> worker == 0));
    assertEquals(1, history.countSuccessful("query", worker -> worker == 1));
  }

  @Test
  public void testPendingAndFailedRequestsRemainUnknown() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    history.record(0, "client", Operation.INCREMENT, "s0", CompletableFuture::new);
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final CompletableFuture<Long> failed = history.record(1, "client", Operation.INCREMENT, "s0", () -> request);
    request.completeExceptionally(new IOException("connection lost"));
    assertThrows(CompletionException.class, failed::join);
    final String json = save(history);
    assertTrue(json.contains("\"call\":1,\"return\":0,\"outcome\":\"unknown\""), json);
    assertTrue(json.contains("\"call\":2,\"return\":3,\"outcome\":\"unknown\""), json);
    assertTrue(json.contains("connection lost"), json);
    assertEquals(0, history.countSuccessful("increment"));
  }

  @Test
  public void testInvalidInvocationsFailTheWorkload() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    assertThrows(NullPointerException.class, () -> history.record(0, "client", Operation.INCREMENT, "s0", () -> null));
    assertThrows(IllegalArgumentException.class, () -> history.record(0, "client", Operation.INCREMENT, "s0", () -> {
      throw new IllegalArgumentException("bad request");
    }));
    final JsonArray operations = JsonParser.parseString(save(history)).getAsJsonObject().getAsJsonArray("operations");
    assertEquals(2, operations.size());
    for (JsonElement op : operations) {
      assertEquals("error", op.getAsJsonObject().get("outcome").getAsString());
    }
  }

  @Test
  public void testFailedReadIndexHasNoEffect() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    history.record(0, "client", Operation.QUERY, "s0", () -> request);
    request.completeExceptionally(new CompletionException(new ReadIndexException("no leader")));
    assertTrue(save(history).contains("\"outcome\":\"fail\""));
  }

  @Test
  public void testUncertainWriteExcludesReadAndApplicationErrors() {
    assertTrue(ClientHistory.isUncertain(new CompletionException(new TimeoutException())));
    assertTrue(ClientHistory.isUncertain(new IOException("lost reply")));
    assertFalse(ClientHistory.isUncertain(new ReadException("read rejected")));
    assertFalse(ClientHistory.isUncertain(new StateMachineException("invalid operation")));
    assertFalse(ClientHistory.isUncertain(new IllegalArgumentException("bad reply")));
    assertFalse(ClientHistory.isUncertain(null));
  }

  @Test
  public void testStateMachineFailureIsNotAnUncertainWrite() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final RaftClientReply failed = RaftClientReply.newBuilder().setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0")).setGroupId(RaftGroupId.randomId())
        .setException(new StateMachineException("invalid operation")).build();
    history.record(0, "client", Operation.INCREMENT, "s0", () -> CompletableFuture.completedFuture(failed));
    assertTrue(save(history).contains("\"outcome\":\"error\""));
  }

  @Test
  public void testOutOfOrderAsyncCompletionIsPreserved() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<RaftClientReply> first = new CompletableFuture<>();
    final CompletableFuture<RaftClientReply> second = new CompletableFuture<>();
    final CompletableFuture<Long> firstObserved = history.record(0, "client", Operation.INCREMENT, "s0", () -> first);
    final CompletableFuture<Long> secondObserved = history.record(0, "client", Operation.INCREMENT, "s0", () -> second);
    second.complete(reply(2));
    first.complete(reply(1));
    assertEquals(2L, secondObserved.join().longValue());
    assertEquals(1L, firstObserved.join().longValue());
    final String json = save(history);
    assertTrue(json.contains("\"call\":1,\"return\":4"), json);
    assertTrue(json.contains("\"call\":2,\"return\":3"), json);
  }

  @Test
  public void testMalformedSuccessfulReplyCannotBecomeUnknown() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<Long> observed = history.record(0, "client", Operation.QUERY, "s0",
        () -> CompletableFuture.completedFuture(reply("malformed")));
    assertThrows(CompletionException.class, observed::join);
    final String json = save(history);
    assertTrue(json.contains("\"outcome\":\"error\""), json);
  }

  @Test
  public void testMissingReplyFailsRecording() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<Long> observed = history.record(0, "client", Operation.INCREMENT, "s0",
        () -> CompletableFuture.completedFuture(null));
    assertThrows(CompletionException.class, observed::join);
    assertTrue(save(history).contains("\"outcome\":\"error\""));
  }

  @Test
  public void testCancellationRemainsUnknownAfterLateReply() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final CompletableFuture<Long> observed = history.record(0, "client", Operation.INCREMENT, "s0", () -> request);
    assertTrue(observed.cancel(false));
    request.complete(reply(1));
    final String json = save(history);
    assertTrue(json.contains("\"call\":1,\"return\":2,\"outcome\":\"unknown\""), json);
    assertEquals(0, history.countSuccessful("increment"));
  }

  @Test
  public void testMetadataFaultsAndEscaping() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    history.putMetadata("seed", "123");
    history.putMetadata("message", "quote\"\n\t\\");
    history.fault("isolate", "s0");
    history.record(0, "client", Operation.QUERY, "s0", () -> CompletableFuture.completedFuture(reply(0))).join();
    final String json = save(history);
    assertTrue(json.contains("\"seed\":\"123\""), json);
    assertTrue(json.contains("quote\\\"\\n\\t\\\\"), json);
    assertTrue(json.contains("\"index\":1,\"action\":\"isolate\""), json);
    assertTrue(json.contains("\"call\":2,\"return\":3"), json);
  }


  @Test
  public void testUniformHistoryFormat() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    history.record(0, "client", Operation.INCREMENT, "s0", () -> CompletableFuture.completedFuture(reply(1))).join();
    final String json = save(history);
    assertTrue(json.contains("\"version\":1"), json);
    assertTrue(json.contains("\"input\":null"), json);
    assertTrue(json.contains("\"output\":1"), json);
  }

  private static class ArrayHistoryAdapter implements HistoryAdapter<JsonObject, String> {
    private final JsonArray initial = new JsonArray();
    private final JsonArray output = new JsonArray();

    @Override
    public String getModel() {
      return "array";
    }

    @Override
    public JsonElement getInitialState() {
      return initial;
    }

    @Override
    public String getFunction(JsonObject request) {
      return "replace";
    }

    @Override
    public JsonElement encodeInput(JsonObject request) {
      return request;
    }

    @Override
    public String decodeReply(Message message) {
      return message.getContent().toStringUtf8();
    }

    @Override
    public JsonElement encodeOutput(String reply) {
      return output;
    }
  }

  @Test
  public void testOtherAdapterAndMutablePayloadSnapshots() throws Exception {
    final ArrayHistoryAdapter adapter = new ArrayHistoryAdapter();
    adapter.initial.add("initial");
    adapter.output.add("reply");
    final ClientHistory<JsonObject, String> history = new ClientHistory<>(adapter);
    adapter.initial.add("later");
    final JsonObject input = new JsonObject();
    input.addProperty("key", "original");
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final CompletableFuture<String> observed = history.record(0, "client", input, "s0", () -> request);
    input.addProperty("key", "later");
    request.complete(reply("reply"));
    assertEquals("reply", observed.join());
    adapter.output.add("later");
    final JsonObject json = JsonParser.parseString(save(history)).getAsJsonObject();
    assertEquals("array", json.get("model").getAsString());
    assertEquals("[\"initial\"]", json.get("initial").toString());
    final JsonObject operation = json.getAsJsonArray("operations").get(0).getAsJsonObject();
    assertEquals("original", operation.getAsJsonObject("input").get("key").getAsString());
    assertEquals("[\"reply\"]", operation.get("output").toString());
  }

  @Test
  public void testOutputEncodingFailureCannotBecomeUnknown() throws Exception {
    final ArrayHistoryAdapter adapter = new ArrayHistoryAdapter() {
      @Override
      public JsonElement encodeOutput(String reply) {
        throw new IllegalArgumentException("Cannot encode reply");
      }
    };
    final ClientHistory<JsonObject, String> history = new ClientHistory<>(adapter);
    final CompletableFuture<String> observed = history.record(0, "client", new JsonObject(), "s0",
        () -> CompletableFuture.completedFuture(reply("reply")));
    assertThrows(CompletionException.class, observed::join);
    final JsonObject json = JsonParser.parseString(save(history)).getAsJsonObject();
    assertEquals("error", json.getAsJsonArray("operations").get(0).getAsJsonObject().get("outcome").getAsString());
  }

  @Test
  public void testInvocationIsRecordedBeforeRequestStarts() throws Exception {
    final ClientHistory<Operation, Long> history = new ClientHistory<>(CounterHistoryAdapter.INSTANCE);
    history.record(0, "client", Operation.INCREMENT, "s0", () -> {
      try {
        final String json = save(history);
        assertTrue(json.contains("\"call\":1,\"return\":0,\"outcome\":\"unknown\""), json);
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return CompletableFuture.completedFuture(reply(1));
    }).join();
  }

}
