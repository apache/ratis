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
package org.apache.ratis.robustness.keyvalue;

import org.apache.ratis.examples.keyvalue.KeyValueClient;
import org.apache.ratis.proto.ExamplesProtos.KeyValueReplyProto;
import org.apache.ratis.proto.ExamplesProtos.KeyValueRequestProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.robustness.HistoryAdapter;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;
import org.apache.ratis.thirdparty.com.google.gson.JsonObject;

/** Each key in the key-value store is checked as an independent versioned register. */
public final class KeyValueHistoryAdapter
    implements HistoryAdapter<KeyValueRequestProto, KeyValueReplyProto> {
  public static final KeyValueHistoryAdapter INSTANCE = new KeyValueHistoryAdapter();

  private KeyValueHistoryAdapter() {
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
  public String getFunction(KeyValueRequestProto request) {
    switch (request.getRequestCase()) {
    case GET:
      return "get";
    case PUT:
      return "put";
    case CAS:
      return "cas";
    default:
      throw new IllegalArgumentException("Missing key-value command");
    }
  }

  @Override
  public JsonElement encodeInput(KeyValueRequestProto request) {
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
  public KeyValueReplyProto decodeReply(Message message) {
    return KeyValueClient.parseReply(message);
  }

  @Override
  public JsonElement encodeOutput(KeyValueReplyProto reply) {
    final JsonObject output = new JsonObject();
    output.addProperty("value", reply.getValue());
    output.addProperty("version", reply.getVersion());
    output.addProperty("success", reply.getSuccess());
    return output;
  }
}
