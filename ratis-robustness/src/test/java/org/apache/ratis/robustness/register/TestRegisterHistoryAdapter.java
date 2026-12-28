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
package org.apache.ratis.robustness.register;

import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.proto.ExamplesProtos.RegisterRequestProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.robustness.ClientHistory;
import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import static org.apache.ratis.examples.register.RegisterStateMachine.newCasRequest;
import static org.apache.ratis.examples.register.RegisterStateMachine.newGetRequest;
import static org.apache.ratis.examples.register.RegisterStateMachine.newPutRequest;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestRegisterHistoryAdapter {
  @TempDir
  private Path directory;

  private static RaftClientReply reply(RegisterReplyProto value) {
    return RaftClientReply.newBuilder().setClientId(ClientId.randomId()).setServerId(RaftPeerId.valueOf("s0"))
        .setGroupId(RaftGroupId.randomId()).setCallId(42).setSuccess().setMessage(Message.valueOf(value)).build();
  }

  private String save(ClientHistory<?, ?> history) throws IOException {
    history.write(directory);
    return new String(Files.readAllBytes(directory.resolve("history.json")), StandardCharsets.UTF_8);
  }

  @Test
  public void testRegisterAdapterProjectsTypedCommands() {
    final RegisterRequestProto[] requests = {
        newGetRequest("x"), newPutRequest("x", "A"),
        newCasRequest("x", "B", 0)
    };
    final String[] functions = {"get", "put", "cas"};
    final String[] inputs = {"{\"key\":\"x\"}", "{\"key\":\"x\",\"value\":\"A\"}",
        "{\"key\":\"x\",\"value\":\"B\",\"version\":0}"};
    for (int i = 0; i < requests.length; i++) {
      assertEquals(functions[i], RegisterHistoryAdapter.INSTANCE.getFunction(requests[i]));
      assertEquals(JsonParser.parseString(inputs[i]), RegisterHistoryAdapter.INSTANCE.encodeInput(requests[i]));
    }
  }

  @Test
  public void testRegisterHistoryPreservesFullResponsesAndElapsedTimes() throws Exception {
    final ClientHistory<RegisterRequestProto, RegisterReplyProto> history =
        new ClientHistory<>(RegisterHistoryAdapter.INSTANCE);
    final RegisterReplyProto rejected = RegisterReplyProto.newBuilder()
        .setValue("A").setVersion(1).setSuccess(false).build();
    final RegisterReplyProto result = history.record(0, "client",
        newCasRequest("x", "B", 0), "s0",
        () -> CompletableFuture.completedFuture(reply(rejected))).join();
    assertEquals(rejected, result);
    history.fault("heal", "s0");
    final String json = save(history);
    assertTrue(json.contains("\"model\":\"register\""), json);
    assertTrue(json.contains("\"input\":{\"key\":\"x\",\"value\":\"B\",\"version\":0}"), json);
    assertTrue(json.contains("\"output\":{\"value\":\"A\",\"version\":1,\"success\":false}"), json);
    assertTrue(json.contains("\"callNanos\":"), json);
    assertTrue(json.contains("\"returnNanos\":"), json);
    assertTrue(json.contains("\"elapsedNanos\":"), json);
  }

}
