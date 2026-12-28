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

import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.protocol.Message;
import org.junit.jupiter.api.Test;

import static org.apache.ratis.examples.register.RegisterClient.newCasRequest;
import static org.apache.ratis.examples.register.RegisterClient.newGetRequest;
import static org.apache.ratis.examples.register.RegisterClient.newPutRequest;
import static org.apache.ratis.examples.register.RegisterClient.parseReply;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TestRegisterClient {
  @Test
  public void testRequestFactoriesRejectInvalidArguments() {
    assertThrows(IllegalArgumentException.class, () -> newGetRequest(""));
    assertThrows(IllegalArgumentException.class, () -> newCasRequest("x", "A", -1));
    assertThrows(NullPointerException.class, () -> newGetRequest(null));
    assertThrows(NullPointerException.class, () -> newPutRequest("x", null));
    assertThrows(NullPointerException.class, () -> newCasRequest("x", null, 0));
  }

  @Test
  public void testRequestsRejectUnpairedSurrogates() {
    final String high = String.valueOf((char)0xd800);
    final String low = String.valueOf((char)0xdc00);
    assertThrows(IllegalArgumentException.class, () -> newGetRequest(high));
    assertThrows(IllegalArgumentException.class, () -> newPutRequest("x", low));
    assertThrows(IllegalArgumentException.class, () -> newCasRequest(low, "A", 0));
  }

  @Test
  public void testMalformedReplyIsRejected() {
    final RegisterReplyProto reply = RegisterReplyProto.newBuilder()
        .setValue("").setVersion(0).setSuccess(false).build();
    for (RegisterReplyProto.Builder invalid : new RegisterReplyProto.Builder[]{
        reply.toBuilder().clearValue(), reply.toBuilder().clearVersion(),
        reply.toBuilder().clearSuccess(), reply.toBuilder().setVersion(-1)}) {
      assertThrows(IllegalArgumentException.class, () -> parseReply(Message.valueOf(invalid.build())));
    }
    assertThrows(IllegalArgumentException.class, () -> parseReply(Message.valueOf("invalid")));
  }
}
