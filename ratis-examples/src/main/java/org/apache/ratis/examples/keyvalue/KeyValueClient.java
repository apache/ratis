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
package org.apache.ratis.examples.keyvalue;

import org.apache.ratis.client.RaftClient;
import org.apache.ratis.proto.ExamplesProtos.KeyValueReplyProto;
import org.apache.ratis.proto.ExamplesProtos.KeyValueRequestProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Client for the versioned key-value store. Closing this client also closes the supplied Raft client. */
public final class KeyValueClient implements Closeable {
  private final RaftClient client;

  public KeyValueClient(RaftClient client) {
    this.client = Objects.requireNonNull(client, "client");
  }

  @Override
  public void close() throws IOException {
    client.close();
  }

  public KeyValueReplyProto get(String key) throws IOException {
    return parseReply(client.io().sendReadOnly(Message.valueOf(newGetRequest(key))).getMessage());
  }

  public KeyValueReplyProto put(String key, String value) throws IOException {
    return parseReply(client.io().send(Message.valueOf(newPutRequest(key, value))).getMessage());
  }

  /** A version mismatch returns the current value and version with success set to false. */
  public KeyValueReplyProto cas(String key, String value, long version) throws IOException {
    return parseReply(client.io().send(Message.valueOf(newCasRequest(key, value, version))).getMessage());
  }

  public static KeyValueRequestProto newGetRequest(String key) {
    return newRequest(key).setGet(KeyValueRequestProto.Get.getDefaultInstance()).build();
  }

  public static KeyValueRequestProto newPutRequest(String key, String value) {
    final KeyValueRequestProto.Put.Builder put = KeyValueRequestProto.Put.newBuilder()
        .setValue(validateString(value, "value"));
    return newRequest(key).setPut(put).build();
  }

  public static KeyValueRequestProto newCasRequest(String key, String value, long version) {
    if (version < 0) {
      throw new IllegalArgumentException("Version must be nonnegative");
    }
    return newRequest(key).setCas(KeyValueRequestProto.Cas.newBuilder()
        .setValue(validateString(value, "value")).setVersion(version)).build();
  }

  private static KeyValueRequestProto.Builder newRequest(String key) {
    if (key.isEmpty()) {
      throw new IllegalArgumentException("Key must not be empty");
    }
    return KeyValueRequestProto.newBuilder().setKey(validateString(key, "key"));
  }

  public static KeyValueReplyProto parseReply(Message message) {
    final KeyValueReplyProto reply;
    try {
      reply = KeyValueReplyProto.parseFrom(Message.toByteString(message));
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("Malformed key-value reply", e);
    }
    if (!reply.hasValue() || !reply.hasVersion() || reply.getVersion() < 0 || !reply.hasSuccess()) {
      throw new IllegalArgumentException("Invalid key-value reply");
    }
    return reply;
  }

  private static String validateString(String value, String field) {
    Objects.requireNonNull(value, field);
    // Protobuf replaces unpaired surrogates during serialization, which can change a key or value.
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw new IllegalArgumentException(field + " must contain well-formed Unicode");
    }
    return value;
  }
}
