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
import org.apache.ratis.thirdparty.com.google.gson.Strictness;
import org.apache.ratis.thirdparty.com.google.gson.TypeAdapter;
import org.apache.ratis.thirdparty.com.google.gson.stream.JsonReader;
import org.apache.ratis.thirdparty.com.google.gson.stream.JsonToken;
import org.apache.ratis.thirdparty.com.google.gson.stream.JsonWriter;

import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.util.HashSet;
import java.util.Set;

/** JSON messages for the register example, decoded through validated application constructors. */
final class RegisterCodec {
  private static final String FUNCTION = "function";
  private static final String KEY = "key";
  private static final String VALUE = "value";
  private static final String VERSION = "version";
  private static final String SUCCESS = "success";

  private static final Gson GSON = new GsonBuilder().setStrictness(Strictness.STRICT)
      .registerTypeAdapter(Request.class, new RequestAdapter())
      .registerTypeAdapter(Reply.class, new ReplyAdapter()).create();

  private RegisterCodec() {
  }

  static Message toMessage(Request request) {
    return Message.valueOf(GSON.toJson(request, Request.class));
  }

  static Message toMessage(Reply reply) {
    return Message.valueOf(GSON.toJson(reply, Reply.class));
  }

  static Request parseRequest(Message message) {
    return parse(message, Request.class);
  }

  static Reply parseReply(Message message) {
    return parse(message, Reply.class);
  }

  private static <T> T parse(Message message, Class<T> type) {
    try {
      if (!message.getContent().isValidUtf8()) {
        throw new IllegalArgumentException("Register message is not UTF-8");
      }
      try (JsonReader in = new JsonReader(new StringReader(message.getContent().toStringUtf8()))) {
        in.setStrictness(Strictness.STRICT);
        final T result = GSON.getAdapter(type).read(in);
        requireToken(in, JsonToken.END_DOCUMENT);
        return result;
      }
    } catch (IOException | RuntimeException e) {
      throw new IllegalArgumentException("Malformed register " + type.getSimpleName(), e);
    }
  }

  private static void requireToken(JsonReader in, JsonToken token) throws IOException {
    if (in.peek() != token) {
      throw new IllegalArgumentException("Expected " + token + " in register message at " + in.getPath());
    }
  }

  private static String readField(JsonReader in, Set<String> fields) throws IOException {
    final String field = in.nextName();
    if (!fields.add(field)) {
      throw new IllegalArgumentException("Duplicate register field: " + field);
    }
    return field;
  }

  private static String readString(JsonReader in) throws IOException {
    requireToken(in, JsonToken.STRING);
    return in.nextString();
  }

  private static long readVersion(JsonReader in) throws IOException {
    requireToken(in, JsonToken.NUMBER);
    return new BigDecimal(in.nextString()).longValueExact();
  }

  private static final class RequestAdapter extends TypeAdapter<Request> {
    @Override
    public Request read(JsonReader in) throws IOException {
      RegisterCommand command = null;
      String key = null;
      String value = null;
      Long version = null;
      final Set<String> fields = new HashSet<>();
      in.beginObject();
      while (in.hasNext()) {
        final String field = readField(in, fields);
        switch (field) {
        case FUNCTION:
          command = RegisterCommand.parse(readString(in));
          break;
        case KEY:
          key = readString(in);
          break;
        case VALUE:
          value = readString(in);
          break;
        case VERSION:
          version = readVersion(in);
          break;
        default:
          throw new IllegalArgumentException("Unknown register request field: " + field);
        }
      }
      in.endObject();
      if (command == null || key == null) {
        throw new IllegalArgumentException("Register request requires function and key");
      }
      switch (command) {
      case GET:
        if (value == null && version == null) {
          return Request.get(key);
        }
        break;
      case PUT:
        if (value != null && version == null) {
          return Request.put(key, value);
        }
        break;
      case CAS:
        if (value != null && version != null) {
          return Request.cas(key, value, version);
        }
        break;
      default:
        break;
      }
      throw new IllegalArgumentException("Invalid fields for register command " + command);
    }

    @Override
    public void write(JsonWriter out, Request request) throws IOException {
      out.beginObject();
      out.name(FUNCTION).value(request.getCommand().getName());
      out.name(KEY).value(request.getKey());
      if (request.getCommand() != RegisterCommand.GET) {
        out.name(VALUE).value(request.getValue());
      }
      if (request.getCommand() == RegisterCommand.CAS) {
        out.name(VERSION).value(request.getVersion());
      }
      out.endObject();
    }
  }

  private static final class ReplyAdapter extends TypeAdapter<Reply> {
    @Override
    public Reply read(JsonReader in) throws IOException {
      String value = null;
      Long version = null;
      Boolean success = null;
      final Set<String> fields = new HashSet<>();
      in.beginObject();
      while (in.hasNext()) {
        final String field = readField(in, fields);
        switch (field) {
        case VALUE:
          value = readString(in);
          break;
        case VERSION:
          version = readVersion(in);
          break;
        case SUCCESS:
          requireToken(in, JsonToken.BOOLEAN);
          success = in.nextBoolean();
          break;
        default:
          throw new IllegalArgumentException("Unknown register reply field: " + field);
        }
      }
      in.endObject();
      if (value == null || version == null || success == null) {
        throw new IllegalArgumentException("Incomplete register reply");
      }
      return new Reply(value, version, success);
    }

    @Override
    public void write(JsonWriter out, Reply reply) throws IOException {
      out.beginObject();
      out.name(VALUE).value(reply.getValue());
      out.name(VERSION).value(reply.getVersion());
      out.name(SUCCESS).value(reply.isSuccess());
      out.endObject();
    }
  }
}
