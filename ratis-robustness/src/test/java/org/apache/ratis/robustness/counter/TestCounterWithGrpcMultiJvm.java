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

import org.apache.ratis.examples.counter.CounterCommand;
import org.apache.ratis.examples.counter.server.CounterStateMachine;
import org.apache.ratis.BaseTest;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.robustness.ClientHistory;
import org.apache.ratis.robustness.Cleanup;
import org.apache.ratis.robustness.LinearizabilityTestRun;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter.Operation;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.util.JavaUtils;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Counter histories with a JVM per gRPC server; the recorder survives server termination and suspension. */
@Timeout(180)
@EnabledIfSystemProperty(named = "ratis.robustness.enabled", matches = "true")
public class TestCounterWithGrpcMultiJvm extends BaseTest {
  private static final int WORKER_COUNT = 3;

  static Stream<Arguments> crashModes() {
    return Stream.of(Type.values()).flatMap(type -> Stream.of(false, true).flatMap(lease ->
        Stream.of(false, true).map(snapshot -> Arguments.of(type, lease, snapshot))));
  }

  static Stream<Arguments> pauseModes() {
    return Stream.of(Type.values()).flatMap(type -> Stream.of(false, true).map(lease -> Arguments.of(type, lease)));
  }

  @ParameterizedTest(name = "crash, {0}, lease={1}, snapshot={2}")
  @MethodSource("crashModes")
  public void testCrashAndRecover(Type type, boolean lease, boolean snapshot) throws Exception {
    run(false, type, lease, snapshot);
  }

  @ParameterizedTest(name = "pause, {0}, lease={1}")
  @MethodSource("pauseModes")
  @EnabledOnOs({OS.LINUX, OS.MAC})
  public void testPausedLeaderLease(Type type, boolean lease) throws Exception {
    run(true, type, lease, false);
  }

  private static CompletableFuture<Long> send(ClientHistory<Operation, Long> history, int worker, RaftClient client, boolean write,
      RaftPeerId peer) {
    return history.record(worker, client.getId().toString(), write? Operation.INCREMENT : Operation.QUERY,
        peer == null? "leader" : peer.toString(), () -> write? client.async().send(CounterCommand.INCREMENT.getMessage())
            : client.async().sendReadOnly(CounterCommand.GET.getMessage(), peer));
  }

  private void run(boolean pause, Type type, boolean lease, boolean snapshot) throws Exception {
    final long seed = Long.getLong("ratis.robustness.seed", 1);
    final int count = Integer.getInteger("ratis.robustness.operations", 30);
    assertTrue(count >= 10 && count <= 1000, "operations per worker must be between 10 and 1000");
    final LinearizabilityTestRun<Operation, Long> run = LinearizabilityTestRun.create(CounterHistoryAdapter.INSTANCE,
        "PROCESS-" + (pause? "PAUSE" : "CRASH") + "-" + type + "-snapshot" + snapshot + "-lease" + lease, seed);
    final Path report = run.getReportDirectory();
    final ClientHistory<Operation, Long> history = run.getHistory();
    history.putMetadata("scenario", pause? "process-pause" : "process-crash");
    history.putMetadata("leaderLease", Boolean.toString(lease));
    history.putMetadata("readIndex", type.toString());
    history.putMetadata("snapshot", Boolean.toString(snapshot));
    history.putMetadata("operationsPerWorker", Integer.toString(count));
    run.execute(() -> {
      try (ProcessCluster cluster = new ProcessCluster(report, lease, type)) {
        history.putMetadata("group", cluster.group.toString());
        cluster.start(true);
        final RaftPeerId leader = writeUntilReady(cluster, history, null);
        exercise(cluster, history, leader, seed, count, pause);
        if (!pause) {
          final Map<RaftPeerId, Long> snapshots = new LinkedHashMap<>();
          if (snapshot) {
            try (RaftClient client = cluster.client(null)) {
              for (RaftPeer peer : cluster.group.getPeers()) {
                history.fault("snapshot", peer.getId().toString());
                final org.apache.ratis.protocol.RaftClientReply reply = client.getSnapshotManagementApi(peer.getId())
                    .create(true, 10000);
                assertTrue(reply.isSuccess());
                snapshots.put(peer.getId(), reply.getLogIndex());
              }
            }
          }
          history.fault("crash-all", cluster.group.toString());
          for (RaftPeer peer : cluster.group.getPeers()) {
            cluster.crash(peer.getId());
          }
          history.fault("recover-all", cluster.group.toString());
          cluster.start(false);
          for (RaftPeer peer : cluster.group.getPeers()) {
            final long loaded = cluster.snapshotIndex(peer.getId());
            assertTrue(loaded >= snapshots.getOrDefault(peer.getId(), -1L));
            history.putMetadata("loadedSnapshot." + peer.getId(), Long.toString(loaded));
          }
          writeUntilReady(cluster, history, null);
          finalReads(cluster, history);
        }
      }
      assertTrue(history.countSuccessful("increment", id -> id < WORKER_COUNT) >= 5,
          "Concurrent workers completed fewer than five writes; " + report);
      assertTrue(history.countSuccessful("query", id -> id < WORKER_COUNT) > 0,
          "Concurrent workers completed no reads; " + report);
    });
  }

  private RaftPeerId writeUntilReady(ProcessCluster cluster, ClientHistory<Operation, Long> history, RaftPeerId preferred) throws Exception {
    return JavaUtils.attempt(() -> {
      try (RaftClient client = cluster.client(preferred)) {
        send(history, 10, client, true, null).get(5, TimeUnit.SECONDS);
        return client.getLeaderId();
      }
    }, 20, HUNDRED_MILLIS, () -> "successful write to process cluster", LOG);
  }

  private void finalReads(ProcessCluster cluster, ClientHistory<Operation, Long> history) throws Exception {
    for (RaftPeer peer : cluster.group.getPeers()) {
      JavaUtils.attempt(() -> {
        try (RaftClient client = cluster.client(null)) {
          send(history, 11, client, false, peer.getId()).get(5, TimeUnit.SECONDS);
        }
      }, 100, HUNDRED_MILLIS, "final read " + peer.getId(), LOG);
    }
  }

  private void exercise(ProcessCluster cluster, ClientHistory<Operation, Long> history, RaftPeerId leader, long seed, int count, boolean pause)
      throws Exception {
    final ExecutorService workers = Executors.newFixedThreadPool(WORKER_COUNT);
    final CountDownLatch issued = new CountDownLatch(WORKER_COUNT);
    final CountDownLatch disrupted = new CountDownLatch(1);
    final List<Future<?>> tasks = new ArrayList<>();
    final List<RaftPeer> peers = new ArrayList<>(cluster.group.getPeers());
    try (AutoCloseable ignored = () -> Cleanup.close(disrupted::countDown, () -> {
      if (pause) {
        cluster.signal(leader, "-CONT");
      }
    }, workers::shutdownNow,
        () -> assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS), "Workload threads did not stop"))) {
      for (int worker = 0; worker < WORKER_COUNT; worker++) {
        final int id = worker;
        tasks.add(workers.submit(() -> {
          RaftClient client = cluster.client(leader);
          final Random random = new Random(seed + id);
          Throwable failure = null;
          try {
            for (int n = 0; n < count; n++) {
              final boolean write = n % 2 == 0;
              final CompletableFuture<Long> request = send(history, id, client, write,
                  write? null : peers.get(random.nextInt(peers.size())).getId());
              if (n == 0) {
                if (pause) {
                  request.get(10, TimeUnit.SECONDS);
                }
                issued.countDown();
                disrupted.await();
              }
              try {
                request.get(10, TimeUnit.SECONDS);
              } catch (ExecutionException | TimeoutException e) {
                request.cancel(false);
                client.close();
                client = cluster.client(null);
              }
            }
          } catch (Exception | Error error) {
            failure = error;
            throw error;
          } finally {
            Cleanup.close(failure, client);
          }
          return null;
        }));
      }
      assertTrue(issued.await(10, TimeUnit.SECONDS), "Workers did not issue operations");
      if (pause) {
        try (RaftClient reader = cluster.client(leader)) {
          send(history, 13, reader, false, leader).get(5, TimeUnit.SECONDS);
        }
      }
      history.fault(pause? "pause" : "crash", leader.toString());
      if (pause) {
        cluster.signal(leader, "-STOP");
      } else {
        cluster.crash(leader);
      }
      disrupted.countDown();
      final RaftPeerId candidate = JavaUtils.attempt(() -> {
        try (RaftClient admin = cluster.client(null)) {
          for (RaftPeer peer : peers) {
            if (!peer.getId().equals(leader)
                && admin.getGroupManagementApi(peer.getId()).info(cluster.group.getGroupId())
                    .getRoleInfoProto().getRole() == RaftPeerRole.LEADER) {
              return peer.getId();
            }
          }
        }
        throw new IllegalStateException("No replacement leader yet");
      }, 100, HUNDRED_MILLIS, () -> "replacement process leader", LOG);
      final RaftPeerId next = writeUntilReady(cluster, history, candidate);
      assertNotEquals(leader, next, "Disrupted leader still acknowledged a newly invoked write");
      if (pause) {
        try (RaftClient reader = cluster.client(next)) {
          final CompletableFuture<Long> read = send(history, 12, reader, false, leader);
          history.fault("resume", leader.toString());
          cluster.signal(leader, "-CONT");
          try {
            read.get(10, TimeUnit.SECONDS);
          } catch (ExecutionException e) {
            LOG.info("Read to resumed leader failed: {}", e.getCause().toString());
          }
        }
      } else {
        history.fault("restart", leader.toString());
        cluster.start(leader, false);
      }
      for (Future<?> task : tasks) {
        task.get(40, TimeUnit.SECONDS);
      }
      writeUntilReady(cluster, history, next);
      finalReads(cluster, history);
    }
  }
}
