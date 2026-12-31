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
package org.apache.ratis.grpc;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil.SimpleMessage;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.exceptions.AlreadyClosedException;
import org.apache.ratis.protocol.exceptions.RaftRetryFailureException;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.Timestamp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Test {@link RaftClientConfigKeys.Rpc#MAX_RETRY_AGE_KEY}:
 * the cluster is never started, so every attempt fails,
 * and the retry policy retries forever, so only the max retry age can stop the retries.
 */
@Timeout(100)
public class TestMaxRetryAgeWithGrpc extends BaseTest implements MiniRaftClusterWithGrpc.FactoryGet {
  private static final TimeDuration MAX_RETRY_AGE = TimeDuration.valueOf(1, TimeUnit.SECONDS);
  private static final RetryPolicy RETRY_FOREVER = RetryPolicies.retryForeverWithSleep(HUNDRED_MILLIS);

  /** Not using the shared properties, so that the small max retry age does not affect other tests. */
  private final RaftProperties properties = new RaftProperties();

  {
    RaftClientConfigKeys.Rpc.setMaxRetryAge(properties, MAX_RETRY_AGE);
    RaftClientConfigKeys.Async.Experimental.setSendDummyRequest(properties, false);
  }

  @Override
  public RaftProperties getProperties() {
    return properties;
  }

  /** Assert that the request failed by the max retry age, and not before it. */
  static void assertMaxRetryAgeFailure(Throwable t, Timestamp start) {
    final Throwable e = JavaUtils.unwrapCompletionException(t);
    Assertions.assertInstanceOf(RaftRetryFailureException.class, e);
    Assertions.assertInstanceOf(TimeoutIOException.class, e.getCause());
    final TimeDuration elapsed = start.elapsedTime();
    Assertions.assertTrue(elapsed.compareTo(MAX_RETRY_AGE) >= 0, () -> "elapsed=" + elapsed);
  }

  @Test
  public void testBlocking() throws Exception {
    runWithNewCluster(1, false, cluster -> {
      cluster.initServers(); // create but do not start the servers
      try (RaftClient client = cluster.createClient(null, RETRY_FOREVER)) {
        final Timestamp start = Timestamp.currentTime();
        final RaftRetryFailureException e = Assertions.assertThrows(RaftRetryFailureException.class,
            () -> client.io().send(new SimpleMessage("blocking")));
        assertMaxRetryAgeFailure(e, start);
      }
    });
  }

  @Test
  public void testOrderedAsync() throws Exception {
    runWithNewCluster(1, false, cluster -> {
      cluster.initServers(); // create but do not start the servers
      try (RaftClient client = cluster.createClient(null, RETRY_FOREVER)) {
        final Timestamp start = Timestamp.currentTime();
        final List<CompletableFuture<RaftClientReply>> replies = new ArrayList<>();
        for (SimpleMessage m : SimpleMessage.create(5, "async")) {
          replies.add(client.async().send(m));
        }
        // The first request fails by the max retry age.
        final ExecutionException first = Assertions.assertThrows(ExecutionException.class, replies.get(0)::get);
        assertMaxRetryAgeFailure(first.getCause(), start);

        // The following requests must also fail, to keep the sliding window order,
        // the same as when the retry policy gives up: AlreadyClosedException caused by the first failure.
        for (int i = 1; i < replies.size(); i++) {
          final ExecutionException e = Assertions.assertThrows(ExecutionException.class, replies.get(i)::get);
          final Throwable closed = JavaUtils.unwrapCompletionException(e.getCause());
          Assertions.assertInstanceOf(AlreadyClosedException.class, closed);
          assertMaxRetryAgeFailure(closed.getCause(), start);
        }
      }
    });
  }
}
