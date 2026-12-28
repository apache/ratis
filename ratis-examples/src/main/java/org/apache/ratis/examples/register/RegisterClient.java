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

import org.apache.ratis.client.RaftClient;
import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.proto.ExamplesProtos.RegisterRequestProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Client for versioned registers. Closing this client also closes the supplied Raft client. */
public final class RegisterClient implements Closeable {
  private final RaftClient client;

  public RegisterClient(RaftClient client) {
    this.client = Objects.requireNonNull(client, "client");
  }

  @Override
  public void close() throws IOException {
    client.close();
  }

  public RegisterReplyProto get(String key) throws IOException {
    return parseReply(client.io().sendReadOnly(Message.valueOf(newGetRequest(key))).getMessage());
  }

  public RegisterReplyProto put(String key, String value) throws IOException {
    return parseReply(client.io().send(Message.valueOf(newPutRequest(key, value))).getMessage());
  }

  /** A version mismatch returns the current value and version with success set to false. */
  public RegisterReplyProto cas(String key, String value, long version) throws IOException {
    return parseReply(client.io().send(Message.valueOf(newCasRequest(key, value, version))).getMessage());
  }

  public static RegisterRequestProto newGetRequest(String key) {
    return newRequest(key).setGet(RegisterRequestProto.Get.getDefaultInstance()).build();
  }

  public static RegisterRequestProto newPutRequest(String key, String value) {
    final RegisterRequestProto.Put.Builder put = RegisterRequestProto.Put.newBuilder()
        .setValue(validateString(value, "value"));
    return newRequest(key).setPut(put).build();
  }

  public static RegisterRequestProto newCasRequest(String key, String value, long version) {
    if (version < 0) {
      throw new IllegalArgumentException("Register version must be nonnegative");
    }
    return newRequest(key).setCas(RegisterRequestProto.Cas.newBuilder()
        .setValue(validateString(value, "value")).setVersion(version)).build();
  }

  private static RegisterRequestProto.Builder newRequest(String key) {
    if (key.isEmpty()) {
      throw new IllegalArgumentException("Register key must not be empty");
    }
    return RegisterRequestProto.newBuilder().setKey(validateString(key, "key"));
  }

  public static RegisterReplyProto parseReply(Message message) {
    final RegisterReplyProto reply;
    try {
      reply = RegisterReplyProto.parseFrom(Message.toByteString(message));
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("Malformed register reply", e);
    }
    if (!reply.hasValue() || !reply.hasVersion() || reply.getVersion() < 0 || !reply.hasSuccess()) {
      throw new IllegalArgumentException("Invalid register reply");
    }
    return reply;
  }

  private static String validateString(String value, String field) {
    Objects.requireNonNull(value, field);
    // Protobuf replaces unpaired surrogates during serialization, which can change a key or value.
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw new IllegalArgumentException("Register " + field + " must contain well-formed Unicode");
    }
    return value;
  }
}
