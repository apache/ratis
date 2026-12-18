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
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.RaftTestUtil.SimpleMessage;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.statemachine.impl.SimpleStateMachine4Testing;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * Test that a client recovers after its ordered stream is closed by the server
 * due to {@link GrpcConfigKeys.Server#SLIDING_WINDOW_ELEMENT_LIMIT_KEY}.
 */
@Timeout(100)
public class TestSlidingWindowElementLimitWithGrpc extends BaseTest
    implements MiniRaftClusterWithGrpc.FactoryGet {
  private static final int ELEMENT_LIMIT = 5;
  private static final int NUM_REQUESTS = 3 * ELEMENT_LIMIT;
  private static final String PREFIX = "m";

  {
    final RaftProperties p = setStateMachine(SimpleStateMachine4Testing.class);
    GrpcConfigKeys.Server.setSlidingWindowElementLimit(p, ELEMENT_LIMIT);
  }

  @Test
  public void testClientRecovery() throws Exception {
    runWithNewCluster(3, this::runTestClientRecovery);
  }

  private void runTestClientRecovery(MiniRaftClusterWithGrpc cluster) throws Exception {
    final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
    final SimpleStateMachine4Testing stateMachine = SimpleStateMachine4Testing.get(leader);

    // retry forever and record the failures
    final Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
    final RetryPolicy retryPolicy = event -> {
      failures.add(event.getCause());
      return () -> TimeDuration.valueOf(100, TimeUnit.MILLISECONDS);
    };

    try (RaftClient client = cluster.createClient(leader.getId(), retryPolicy)) {
      // The client sends only the first request until it is replied.
      Assertions.assertTrue(client.async().send(new SimpleMessage("first")).get().isSuccess());

      // Hold the replies so that the requests stay pending in the server.
      final BlockingQueue<Runnable> heldReplies = stateMachine.collecting().enable(
          SimpleStateMachine4Testing.Collecting.Type.APPLY_TRANSACTION);
      final List<CompletableFuture<RaftClientReply>> futures = new ArrayList<>();
      for (int i = 0; i < NUM_REQUESTS; i++) {
        futures.add(client.async().send(new SimpleMessage(PREFIX + i)));
      }

      // The limit is exceeded.
      JavaUtils.attemptRepeatedly(() -> {
        Assertions.assertTrue(failures.stream().anyMatch(ResourceUnavailableException.class::isInstance),
            () -> "failures=" + failures);
        return null;
      }, 50, HUNDRED_MILLIS, "ResourceUnavailableException", LOG);
      Assertions.assertTrue(futures.stream().noneMatch(CompletableFuture::isDone));

      // Release the replies, then all the requests must succeed.
      final CompletableFuture<Void> all = JavaUtils.allOf(futures);
      while (!all.isDone()) {
        final Runnable reply = heldReplies.poll(100, TimeUnit.MILLISECONDS);
        if (reply != null) {
          reply.run();
        }
      }
      for (CompletableFuture<RaftClientReply> f : futures) {
        Assertions.assertTrue(f.get().isSuccess());
      }
    }

    // Each request must be applied exactly once and in order, although it may be sent multiple times.
    final List<String> expected = new ArrayList<>();
    for (int i = 0; i < NUM_REQUESTS; i++) {
      expected.add(PREFIX + i);
    }
    final List<String> applied = new ArrayList<>();
    for (LogEntryProto entry : stateMachine.getContent()) {
      final String message = entry.getStateMachineLogEntry().getLogData().toStringUtf8();
      if (message.startsWith(PREFIX)) {
        applied.add(message);
      }
    }
    Assertions.assertEquals(expected, applied);
  }
}
