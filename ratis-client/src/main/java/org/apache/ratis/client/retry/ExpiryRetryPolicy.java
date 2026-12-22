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
package org.apache.ratis.client.retry;

import org.apache.ratis.proto.RaftProtos.RaftClientRequestProto.TypeCase;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.TimeDuration;

import java.util.Objects;

/**
 * A {@link RetryPolicy} wrapping another {@link RetryPolicy}
 * such that a write request is not retried once it is older than the server retry cache expiry time.
 * Retrying such a request could cause it to be applied more than once,
 * since the server may no longer have it in its retry cache.
 * For all the other cases, the decision is delegated to the wrapped policy.
 */
public final class ExpiryRetryPolicy implements RetryPolicy {
  private final TimeDuration expiryTime;
  private final RetryPolicy nextPolicy;

  public ExpiryRetryPolicy(TimeDuration expiryTime, RetryPolicy nextPolicy) {
    this.expiryTime = Objects.requireNonNull(expiryTime, "expiryTime == null");
    this.nextPolicy = Objects.requireNonNull(nextPolicy, "delegate == null");
  }

  @Override
  public Action handleAttemptFailure(Event event) {
    if (event instanceof ClientRetryEvent) {
      final ClientRetryEvent clientEvent = (ClientRetryEvent) event;
      if (clientEvent.getRequest().is(TypeCase.WRITE) && clientEvent.isRequestTimeout(expiryTime)) {
        return NO_RETRY_ACTION;
      }
    }

    return nextPolicy.handleAttemptFailure(event);
  }

  @Override
  public String toString() {
    return JavaUtils.getClassSimpleName(getClass()) + "(expiryTime=" + expiryTime + ", delegate=" + nextPolicy + ")";
  }
}
