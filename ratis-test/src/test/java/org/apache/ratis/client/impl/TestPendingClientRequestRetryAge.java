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
package org.apache.ratis.client.impl;

import org.apache.ratis.BaseTest;
import org.apache.ratis.client.impl.RaftClientImpl.PendingClientRequest;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

/** Test {@link PendingClientRequest#getRetryAgeTimeout(RaftClientRequest, TimeDuration)}. */
@Timeout(value = 1)
public class TestPendingClientRequestRetryAge extends BaseTest {
  /** Any request is at least as old as zero. */
  private static final TimeDuration EXPIRED = TimeDuration.ZERO;
  private static final TimeDuration NOT_EXPIRED = TimeDuration.valueOf(1, TimeUnit.HOURS);

  private static RaftClientRequest newRaftClientRequest(RaftClientRequest.Type type) {
    return RaftClientRequest.newBuilder()
        .setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0"))
        .setGroupId(RaftGroupId.randomId())
        .setCallId(1L)
        .setType(type)
        .build();
  }

  private static PendingClientRequest newPendingClientRequest(RaftClientRequest request) {
    return new PendingClientRequest() {
      @Override
      public RaftClientRequest newRequestImpl() {
        return request;
      }
    };
  }

  /** Call {@link PendingClientRequest#newRequest()} the given number of times and then check the age. */
  private static Exception getRetryAgeTimeout(RaftClientRequest.Type type, int attempts, TimeDuration maxRetryAge) {
    final PendingClientRequest pending = newPendingClientRequest(newRaftClientRequest(type));
    RaftClientRequest request = null;
    for (int i = 0; i < attempts; i++) {
      request = pending.newRequest();
    }
    return pending.getRetryAgeTimeout(request, maxRetryAge);
  }

  @Test
  public void testFirstAttemptIsAlwaysSent() {
    Assertions.assertNull(getRetryAgeTimeout(RaftClientRequest.writeRequestType(), 1, EXPIRED));
  }

  @Test
  public void testExpiredWriteRetryIsNotSent() {
    for (int attempts = 2; attempts < 5; attempts++) {
      Assertions.assertNotNull(getRetryAgeTimeout(RaftClientRequest.writeRequestType(), attempts, EXPIRED));
    }
  }

  @Test
  public void testWriteRetryWithinMaxAgeIsSent() {
    Assertions.assertNull(getRetryAgeTimeout(RaftClientRequest.writeRequestType(), 2, NOT_EXPIRED));
  }

  @Test
  public void testNonWriteRetryIsSent() {
    final RaftClientRequest.Type[] types = {
        RaftClientRequest.readRequestType(),
        RaftClientRequest.staleReadRequestType(1),
        RaftClientRequest.watchRequestType(1, ReplicationLevel.MAJORITY),
    };
    for (RaftClientRequest.Type type : types) {
      Assertions.assertNull(getRetryAgeTimeout(type, 2, EXPIRED), () -> "type=" + type);
    }
  }
}
