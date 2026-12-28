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

import org.apache.ratis.examples.register.RegisterStateMachine;
import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.proto.ExamplesProtos.RegisterRequestProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.robustness.HistoryAdapter;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;
import org.apache.ratis.thirdparty.com.google.gson.JsonObject;

/** History payloads for independent versioned registers. */
public final class RegisterHistoryAdapter
    implements HistoryAdapter<RegisterRequestProto, RegisterReplyProto> {
  public static final RegisterHistoryAdapter INSTANCE = new RegisterHistoryAdapter();

  private RegisterHistoryAdapter() {
  }

  @Override
  public String getModel() {
    return "register";
  }

  @Override
  public JsonElement getInitialState() {
    final JsonObject initial = new JsonObject();
    initial.addProperty("value", "");
    initial.addProperty("version", 0);
    return initial;
  }

  @Override
  public String getFunction(RegisterRequestProto request) {
    switch (request.getRequestCase()) {
    case GET:
      return "get";
    case PUT:
      return "put";
    case CAS:
      return "cas";
    default:
      throw new IllegalArgumentException("Missing register command");
    }
  }

  @Override
  public JsonElement encodeInput(RegisterRequestProto request) {
    final JsonObject input = new JsonObject();
    input.addProperty("key", request.getKey());
    if (request.hasPut()) {
      input.addProperty("value", request.getPut().getValue());
    } else if (request.hasCas()) {
      input.addProperty("value", request.getCas().getValue());
      input.addProperty("version", request.getCas().getVersion());
    }
    return input;
  }

  @Override
  public RegisterReplyProto decodeReply(Message message) {
    return RegisterStateMachine.parseReply(message);
  }

  @Override
  public JsonElement encodeOutput(RegisterReplyProto reply) {
    final JsonObject output = new JsonObject();
    output.addProperty("value", reply.getValue());
    output.addProperty("version", reply.getVersion());
    output.addProperty("success", reply.getSuccess());
    return output;
  }
}
