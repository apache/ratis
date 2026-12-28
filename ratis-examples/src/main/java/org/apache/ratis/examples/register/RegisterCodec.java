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

import org.apache.ratis.examples.register.RegisterStateMachine.Reply;
import org.apache.ratis.examples.register.RegisterStateMachine.Request;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.gson.Gson;
import org.apache.ratis.thirdparty.com.google.gson.GsonBuilder;
import org.apache.ratis.thirdparty.com.google.gson.JsonParseException;
import org.apache.ratis.thirdparty.com.google.gson.Strictness;
import org.apache.ratis.thirdparty.com.google.gson.ToNumberPolicy;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

import java.util.LinkedHashMap;
import java.util.Map;

/** Encode register messages as JSON and decode them through the validated request and reply constructors. */
final class RegisterCodec {
  private static final String FUNCTION = "function";
  private static final String KEY = "key";
  private static final String VALUE = "value";
  private static final String VERSION = "version";
  private static final String SUCCESS = "success";

  // Preserve integer versions beyond the precision of a double.
  private static final Gson GSON = new GsonBuilder().setStrictness(Strictness.STRICT)
      .setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

  private RegisterCodec() {
  }

  static Message toMessage(Request request) {
    final Map<String, Object> fields = new LinkedHashMap<>();
    fields.put(FUNCTION, request.getCommand().getName());
    fields.put(KEY, request.getKey());
    fields.put(VALUE, request.getValue());
    fields.put(VERSION, request.getVersion());
    return Message.valueOf(GSON.toJson(fields));
  }

  static Message toMessage(Reply reply) {
    return Message.valueOf(GSON.toJson(reply));
  }

  static Request parseRequest(Message message) {
    final Map<?, ?> fields = parse(message);
    final RegisterCommand command = RegisterCommand.parse(take(fields, FUNCTION, String.class));
    final String key = take(fields, KEY, String.class);
    final Request request;
    switch (command) {
    case GET:
      request = Request.get(key);
      break;
    case PUT:
      request = Request.put(key, take(fields, VALUE, String.class));
      break;
    case CAS:
      request = Request.cas(key, take(fields, VALUE, String.class), take(fields, VERSION, Long.class));
      break;
    default:
      throw new IllegalArgumentException("Unsupported register command: " + command);
    }
    checkNoExtraFields(fields);
    return request;
  }

  static Reply parseReply(Message message) {
    final Map<?, ?> fields = parse(message);
    final Reply reply = new Reply(take(fields, VALUE, String.class), take(fields, VERSION, Long.class),
        take(fields, SUCCESS, Boolean.class));
    checkNoExtraFields(fields);
    return reply;
  }

  private static Map<?, ?> parse(Message message) {
    final ByteString content = Message.toByteString(message);
    if (content == null || !content.isValidUtf8()) {
      throw new IllegalArgumentException("Expected a UTF-8 register message");
    }
    final String json = content.toStringUtf8();
    // Gson also accepts an array of key-value pairs when decoding a map.
    if (!json.trim().startsWith("{")) {
      throw new IllegalArgumentException("Expected a JSON object");
    }
    try {
      return GSON.fromJson(json, Map.class);
    } catch (JsonParseException e) {
      throw new IllegalArgumentException("Malformed register message", e);
    }
  }

  private static <T> T take(Map<?, ?> fields, String name, Class<T> type) {
    final Object value = fields.remove(name);
    if (!type.isInstance(value)) {
      throw new IllegalArgumentException("Expected " + type.getSimpleName() + " for register field " + name);
    }
    return type.cast(value);
  }

  private static void checkNoExtraFields(Map<?, ?> fields) {
    if (!fields.isEmpty()) {
      throw new IllegalArgumentException("Unexpected register fields: " + fields.keySet());
    }
  }
}
