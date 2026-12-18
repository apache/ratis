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
package org.apache.ratis.robustness.counter;

import org.apache.ratis.protocol.Message;
import org.apache.ratis.robustness.HistoryAdapter;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;
import org.apache.ratis.thirdparty.com.google.gson.JsonNull;
import org.apache.ratis.thirdparty.com.google.gson.JsonPrimitive;

import java.nio.ByteBuffer;
import java.util.Objects;

/** History payloads for the counter workload. */
public final class CounterHistoryAdapter implements HistoryAdapter<CounterHistoryAdapter.Operation, Long> {
  public static final CounterHistoryAdapter INSTANCE = new CounterHistoryAdapter();

  public enum Operation {
    INCREMENT("increment"), QUERY("query");

    private final String function;

    Operation(String function) {
      this.function = function;
    }
  }

  private CounterHistoryAdapter() {
  }

  @Override
  public String getModel() {
    return "counter";
  }

  @Override
  public JsonElement getInitialState() {
    return new JsonPrimitive(0);
  }

  @Override
  public String getFunction(Operation request) {
    return Objects.requireNonNull(request, "request").function;
  }

  @Override
  public JsonElement encodeInput(Operation request) {
    Objects.requireNonNull(request, "request");
    return JsonNull.INSTANCE;
  }

  @Override
  public Long decodeReply(Message message) {
    final ByteBuffer bytes = message.getContent().asReadOnlyByteBuffer();
    if (bytes.remaining() != Integer.BYTES) {
      throw new IllegalArgumentException("Counter reply requires a four-byte integer");
    }
    final long value = bytes.getInt();
    if (value < 0) {
      throw new IllegalArgumentException("Negative counter reply");
    }
    return value;
  }

  @Override
  public JsonElement encodeOutput(Long reply) {
    return new JsonPrimitive(Objects.requireNonNull(reply, "reply"));
  }
}
