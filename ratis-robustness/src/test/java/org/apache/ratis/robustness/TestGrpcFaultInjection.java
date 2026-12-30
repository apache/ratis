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
package org.apache.ratis.robustness;

import org.apache.ratis.examples.counter.CounterCommand;
import org.apache.ratis.examples.counter.server.CounterStateMachine;
import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter.Operation;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.statemachine.StateMachine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfSystemProperty(named = "ratis.robustness.enabled", matches = "true")
public class TestGrpcFaultInjection extends BaseTest {
  @Test
  public void testLostWriteReplyAndDelayedStreamDoNotDuplicateOrReorderWrites() throws Exception {
    final LinearizabilityTestRun<Operation, Long> run = LinearizabilityTestRun.create(CounterHistoryAdapter.INSTANCE,
        "GRPC-FAULT-INJECTION", Long.getLong("ratis.robustness.seed", 1));
    final ClientHistory<Operation, Long> history = run.getHistory();
    final GrpcFaultInjection faults = new GrpcFaultInjection(history);
    final Parameters parameters = new Parameters();
    GrpcConfigKeys.Server.setServicesCustomizer(parameters, faults);
    final RaftProperties properties = new RaftProperties();
    properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, CounterStateMachine.class, StateMachine.class);
    RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    RaftClientConfigKeys.Rpc.setRequestTimeout(properties, ONE_SECOND);
    run.execute(() -> {
      try (MiniRaftClusterWithGrpc cluster = new MiniRaftClusterWithGrpc(
          new String[]{"s0", "s1", "s2"}, properties, parameters)) {
        cluster.start();
        RaftTestUtil.waitForLeader(cluster);
        try (RaftClient client = cluster.createClient(
            RetryPolicies.retryUpToMaximumCountWithFixedSleep(10, HUNDRED_MILLIS))) {
          final CompletableFuture<ClientId> lost = faults.loseNextWriteReply();
          assertEquals(1L, history.record(0, client.getId().toString(), Operation.INCREMENT, "leader",
              () -> client.async().send(CounterCommand.INCREMENT.getMessage())).get(10, TimeUnit.SECONDS).longValue());
          assertEquals(client.getId(), lost.get(1, TimeUnit.SECONDS));
          final CompletableFuture<ClientId> delayedReply = faults.delayNextReply(200);
          final CompletableFuture<Long> first = history.record(0, client.getId().toString(), Operation.INCREMENT, "leader",
              () -> client.async().send(CounterCommand.INCREMENT.getMessage()));
          final CompletableFuture<Long> second = history.record(1, client.getId().toString(), Operation.INCREMENT, "leader",
              () -> client.async().send(CounterCommand.INCREMENT.getMessage()));
          assertEquals(2L, first.get(10, TimeUnit.SECONDS).longValue());
          assertEquals(3L, second.get(10, TimeUnit.SECONDS).longValue());
          assertEquals(client.getId(), delayedReply.get(1, TimeUnit.SECONDS));
          final CompletableFuture<ClientId> delayedRequest = faults.delayNextRequest(200);
          assertEquals(4L, history.record(0, client.getId().toString(), Operation.INCREMENT, "leader",
              () -> client.async().send(CounterCommand.INCREMENT.getMessage())).get(10, TimeUnit.SECONDS).longValue());
          assertEquals(client.getId(), delayedRequest.get(1, TimeUnit.SECONDS));
          history.record(0, client.getId().toString(), Operation.QUERY, "leader",
              () -> client.async().sendReadOnly(CounterCommand.GET.getMessage())).get(10, TimeUnit.SECONDS);
        }
      }
      assertEquals(4, history.countSuccessful("increment"));
    }, faults::clear);
  }
}
