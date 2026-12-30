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
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TestCounterHistoryAdapter {
  private static Message message(int value) {
    final ByteBuffer bytes = ByteBuffer.allocate(Integer.BYTES).putInt(value);
    bytes.flip();
    return Message.valueOf(bytes);
  }

  @Test
  public void testCounterAdapterValidatesBinaryReplies() {
    final CounterHistoryAdapter adapter = CounterHistoryAdapter.INSTANCE;
    assertEquals(Long.valueOf(0), adapter.decodeReply(message(0)));
    assertEquals(Long.valueOf(Integer.MAX_VALUE), adapter.decodeReply(message(Integer.MAX_VALUE)));
    assertThrows(IllegalArgumentException.class, () -> adapter.decodeReply(message(-1)));
    assertThrows(IllegalArgumentException.class, () -> adapter.decodeReply(Message.EMPTY));
    assertThrows(IllegalArgumentException.class, () -> adapter.decodeReply(Message.valueOf("123")));
    assertThrows(IllegalArgumentException.class, () -> adapter.decodeReply(Message.valueOf("12345")));
  }

}
