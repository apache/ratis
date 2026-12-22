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
package org.apache.ratis.retry;

import org.apache.ratis.BaseTest;
import org.apache.ratis.client.retry.ClientRetryEvent;
import org.apache.ratis.client.retry.ExpiryRetryPolicy;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.Timestamp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

/** Test {@link ExpiryRetryPolicy}. */
@Timeout(value = 1)
public class TestExpiryRetryPolicy extends BaseTest {
  private static final TimeDuration EXPIRY_TIME = TimeDuration.valueOf(60, TimeUnit.SECONDS);
  private static final TimeDuration DELEGATE_SLEEP = HUNDRED_MILLIS;

  private static final RaftClientRequest WRITE = newRaftClientRequest(RaftClientRequest.writeRequestType());
  private static final RaftClientRequest READ = newRaftClientRequest(RaftClientRequest.readRequestType());
  private static final RaftClientRequest STALE_READ
      = newRaftClientRequest(RaftClientRequest.staleReadRequestType(1));
  private static final RaftClientRequest WATCH
      = newRaftClientRequest(RaftClientRequest.watchRequestType(1, ReplicationLevel.MAJORITY));

  private static RaftClientRequest newRaftClientRequest(RaftClientRequest.Type type) {
    return RaftClientRequest.newBuilder()
        .setClientId(ClientId.randomId())
        .setServerId(RaftPeerId.valueOf("s0"))
        .setGroupId(RaftGroupId.randomId())
        .setCallId(1L)
        .setType(type)
        .build();
  }

  /** @return an event for a pending request created the given time ago. */
  private static ClientRetryEvent newEvent(RaftClientRequest request, TimeDuration age) {
    final Timestamp creationTime = Timestamp.currentTime().addTime(age.negate());
    return new ClientRetryEvent(1, request, 1, null, creationTime);
  }

  private static void assertRetryWithDelegateSleep(RetryPolicy.Action action) {
    Assertions.assertTrue(action.shouldRetry());
    Assertions.assertEquals(DELEGATE_SLEEP, action.getSleepTime());
  }

  @Test
  public void testFreshWriteIsDelegated() {
    final RetryPolicy policy = new ExpiryRetryPolicy(EXPIRY_TIME,
        RetryPolicies.retryForeverWithSleep(DELEGATE_SLEEP));
    assertRetryWithDelegateSleep(policy.handleAttemptFailure(newEvent(WRITE, TimeDuration.ZERO)));
    assertRetryWithDelegateSleep(policy.handleAttemptFailure(newEvent(WRITE, ONE_SECOND)));
  }

  @Test
  public void testExpiredWriteIsNotRetried() {
    final RetryPolicy policy = new ExpiryRetryPolicy(EXPIRY_TIME,
        RetryPolicies.retryForeverWithSleep(DELEGATE_SLEEP));
    final TimeDuration expired = EXPIRY_TIME.add(ONE_SECOND);
    Assertions.assertFalse(policy.handleAttemptFailure(newEvent(WRITE, expired)).shouldRetry());
  }

  @Test
  public void testExpiredNonWriteIsDelegated() {
    final RetryPolicy policy = new ExpiryRetryPolicy(EXPIRY_TIME,
        RetryPolicies.retryForeverWithSleep(DELEGATE_SLEEP));
    final TimeDuration expired = EXPIRY_TIME.add(ONE_SECOND);
    for (RaftClientRequest request : new RaftClientRequest[]{READ, STALE_READ, WATCH}) {
      assertRetryWithDelegateSleep(policy.handleAttemptFailure(newEvent(request, expired)));
    }
  }

  @Test
  public void testNonClientEventIsDelegated() {
    final RetryPolicy policy = new ExpiryRetryPolicy(EXPIRY_TIME,
        RetryPolicies.retryForeverWithSleep(DELEGATE_SLEEP));
    final RetryPolicy.Event event = () -> 1;
    assertRetryWithDelegateSleep(policy.handleAttemptFailure(event));
  }

  @Test
  public void testDelegateNoRetryIsRespected() {
    final RetryPolicy policy = new ExpiryRetryPolicy(EXPIRY_TIME, RetryPolicies.noRetry());
    Assertions.assertFalse(policy.handleAttemptFailure(newEvent(WRITE, TimeDuration.ZERO)).shouldRetry());
  }
}
