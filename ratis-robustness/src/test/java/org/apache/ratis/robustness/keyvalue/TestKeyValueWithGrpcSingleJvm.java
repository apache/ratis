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
package org.apache.ratis.robustness.keyvalue;

import org.apache.ratis.examples.keyvalue.KeyValueStateMachine;
import org.apache.ratis.proto.ExamplesProtos.KeyValueReplyProto;
import org.apache.ratis.proto.ExamplesProtos.KeyValueRequestProto;
import org.apache.ratis.proto.ExamplesProtos.KeyValueRequestProto.RequestCase;
import org.apache.ratis.protocol.Message;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.robustness.ClientHistory;
import org.apache.ratis.robustness.Cleanup;
import org.apache.ratis.robustness.GrpcFaultInjection;
import org.apache.ratis.robustness.LinearizabilityTestRun;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.BlockRequestHandlingInjection;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.JavaUtils;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.ratis.examples.keyvalue.KeyValueClient.newCasRequest;
import static org.apache.ratis.examples.keyvalue.KeyValueClient.newGetRequest;
import static org.apache.ratis.examples.keyvalue.KeyValueClient.newPutRequest;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Key-value histories with gRPC servers in the test JVM, across contention and repeated, overlapping faults. */
@EnabledIfSystemProperty(named = "ratis.robustness.enabled", matches = "true")
public class TestKeyValueWithGrpcSingleJvm extends BaseTest {
  private enum FaultScenario {
    /** Concurrent traffic without fault injection. */
    NONE,
    /** Lose a write reply while one follower is isolated. */
    FOLLOWER_ISOLATION,
    /** Delay a request while quorum is unavailable. */
    QUORUM_LOSS,
    /** Delay a reply while the leader recovers from a snapshot. */
    SNAPSHOT_RESTART
  }

  private static final FaultScenario[] CAMPAIGN_SCENARIOS = {
      FaultScenario.FOLLOWER_ISOLATION, FaultScenario.QUORUM_LOSS, FaultScenario.SNAPSHOT_RESTART
  };
  private static final RequestCase[] WORKER_COMMANDS = {
      RequestCase.GET, RequestCase.PUT, RequestCase.CAS
  };

  private static final class Phase {
    private final CountDownLatch start = new CountDownLatch(1);
    private final CountDownLatch issued;
    private final CountDownLatch done;
    private final CountDownLatch failedWrite = new CountDownLatch(1);
    private final CountDownLatch healed = new CountDownLatch(1);

    Phase(int workers) {
      issued = new CountDownLatch(workers);
      done = new CountDownLatch(workers);
    }
  }

  static Stream<Arguments> concurrentModes() {
    return Stream.of(Type.values()).flatMap(type -> Stream.of(false, true).flatMap(lease ->
        Stream.of(1, 8).map(keys -> Arguments.of(type, lease, keys))));
  }

  static Stream<Arguments> campaignModes() {
    final int rounds = Integer.getInteger("ratis.robustness.rounds",
        Boolean.getBoolean("ratis.robustness.stress")? 3 : 1);
    assertTrue(rounds >= 1 && rounds <= 5, "campaign rounds must be between 1 and 5");
    return IntStream.range(0, rounds).boxed().flatMap(round -> Stream.of(Type.values()).flatMap(type ->
        Stream.of(false, true).map(lease -> Arguments.of(round, type, lease))));
  }

  @ParameterizedTest(name = "{0}, lease={1}, keys={2}")
  @MethodSource("concurrentModes")
  public void testConcurrentOperations(Type type, boolean lease, int keys) throws Exception {
    run(type, lease, keys, false, 0);
  }

  @ParameterizedTest(name = "round={0}, {1}, lease={2}")
  @MethodSource("campaignModes")
  public void testCampaign(int round, Type type, boolean lease) throws Exception {
    run(type, lease, Boolean.getBoolean("ratis.robustness.stress")? 8 : 1, true, round);
  }

  private static CompletableFuture<KeyValueReplyProto> send(
      ClientHistory<KeyValueRequestProto, KeyValueReplyProto> history, int worker, RaftClient client,
      KeyValueRequestProto request, RaftPeerId peer) {
    final Message message = Message.valueOf(request);
    return history.record(worker, client.getId().toString(), request, peer == null? "leader" : peer.toString(),
        () -> request.hasGet()? client.async().sendReadOnly(message, peer) : client.async().send(message));
  }

  private static RaftClient client(MiniRaftCluster cluster) {
    return cluster.createClient(RetryPolicies.retryUpToMaximumCountWithFixedSleep(4, HUNDRED_MILLIS));
  }

  private void run(Type type, boolean lease, int keyCount, boolean campaign, int round) throws Exception {
    final boolean stress = Boolean.getBoolean("ratis.robustness.stress");
    final long baseSeed = Long.getLong("ratis.robustness.seed", 1);
    final long seed = baseSeed + round;
    final int workerCount = Integer.getInteger("ratis.robustness.workers", stress? 10 : 3);
    final int operations = Integer.getInteger("ratis.robustness.operations", stress? 60 : 30);
    final int cycles = campaign? Integer.getInteger("ratis.robustness.cycles", stress? 6 : 3) : 1;
    assertTrue(workerCount >= 2 && workerCount <= 20, "workers must be between 2 and 20");
    assertTrue(operations >= 10 && operations <= 300, "operations must be between 10 and 300");
    assertTrue(cycles >= (campaign? 3 : 1) && cycles <= 12, "campaign cycles must be between 3 and 12");
    assertTrue(operations >= cycles * 4, "Provide at least four operations per cycle");
    final LinearizabilityTestRun<KeyValueRequestProto, KeyValueReplyProto> run =
        LinearizabilityTestRun.create(KeyValueHistoryAdapter.INSTANCE,
            "KEYVALUE-" + (campaign? "CAMPAIGN" : "CONCURRENT") + "-" + type + "-lease" + lease
                + "-keys" + keyCount, seed);
    final Path report = run.getReportDirectory();
    final ClientHistory<KeyValueRequestProto, KeyValueReplyProto> history = run.getHistory();
    history.putMetadata("baseSeed", Long.toString(baseSeed));
    history.putMetadata("round", Integer.toString(round));
    history.putMetadata("readIndex", type.name());
    history.putMetadata("leaderLease", Boolean.toString(lease));
    history.putMetadata("keys", Integer.toString(keyCount));
    history.putMetadata("workers", Integer.toString(workerCount));
    history.putMetadata("operationsPerWorker", Integer.toString(operations));
    history.putMetadata("cycles", Integer.toString(cycles));
    final GrpcFaultInjection faults = new GrpcFaultInjection(history);
    final Parameters parameters = new Parameters();
    GrpcConfigKeys.Server.setServicesCustomizer(parameters, faults);
    final RaftProperties properties = new RaftProperties();
    properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, KeyValueStateMachine.class, StateMachine.class);
    RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    RaftServerConfigKeys.Read.ReadIndex.setType(properties, type);
    RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, lease);
    RaftClientConfigKeys.Async.Experimental.setSendDummyRequest(properties, true);
    RaftClientConfigKeys.Rpc.setRequestTimeout(properties, ONE_SECOND);
    RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, false);
    RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, false);
    RaftServerConfigKeys.Snapshot.setCreationGap(properties, 1);
    run.execute(() -> {
      try (MiniRaftClusterWithGrpc cluster = new MiniRaftClusterWithGrpc(
          new String[]{"s0", "s1", "s2"}, properties, parameters)) {
        cluster.start();
        history.putMetadata("group", cluster.getGroup().toString());
        RaftTestUtil.waitForLeader(cluster);
        exerciseABA(cluster, history);
        new TestRun(cluster, history, faults, workerCount, operations, keyCount, cycles, campaign, seed)
            .execute();
      }
      assertTrue(history.countSuccessful("get") > 3, "Insufficient successful reads; " + report);
      assertTrue(history.countSuccessful("cas") > 1, "Insufficient CAS coverage; " + report);
    }, () -> {
      faults.clear();
      BlockRequestHandlingInjection.getInstance().unblockAll();
    });
  }

  private void exerciseABA(MiniRaftCluster cluster, ClientHistory<KeyValueRequestProto, KeyValueReplyProto> history)
      throws Exception {
    try (RaftClient client = client(cluster)) {
      final long first = send(history, 100, client, newPutRequest("key0", "A"), null)
          .get(10, TimeUnit.SECONDS).getVersion();
      send(history, 100, client, newGetRequest("key0"), null).get(10, TimeUnit.SECONDS);
      send(history, 100, client, newPutRequest("key0", "B"), null).get(10, TimeUnit.SECONDS);
      send(history, 100, client, newPutRequest("key0", "A"), null).get(10, TimeUnit.SECONDS);
      final KeyValueReplyProto rejected = send(history, 100, client,
          newCasRequest("key0", "stale", first), null).get(10, TimeUnit.SECONDS);
      assertFalse(rejected.getSuccess(), "ABA must invalidate the original version");
      assertEquals("A", rejected.getValue());
      assertEquals(first + 2, rejected.getVersion());
      assertTrue(send(history, 100, client, newCasRequest("key0", "accepted", first + 2), null)
          .get(10, TimeUnit.SECONDS).getSuccess());
    }
  }

  /** State and steps for one concurrent key-value workload. */
  private final class TestRun {
    private final MiniRaftClusterWithGrpc cluster;
    private final ClientHistory<KeyValueRequestProto, KeyValueReplyProto> history;
    private final GrpcFaultInjection faults;
    private final int workerCount;
    private final int operations;
    private final int keyCount;
    private final long seed;
    private final Random seeds;
    private final Random faultRandom;
    private final List<Cycle> cycles = new ArrayList<>();
    private final List<RaftPeerId> peers = new ArrayList<>();
    private final List<Worker> workers = new ArrayList<>();
    private final List<Future<?>> tasks = new ArrayList<>();
    private final ExecutorService executor;
    private final AtomicInteger successfulReads = new AtomicInteger();
    private final AtomicInteger acceptedCas = new AtomicInteger();
    private final AtomicInteger rejectedCas = new AtomicInteger();

    private TestRun(MiniRaftClusterWithGrpc cluster,
        ClientHistory<KeyValueRequestProto, KeyValueReplyProto> history, GrpcFaultInjection faults,
        int workerCount, int operations, int keyCount, int cycleCount, boolean campaign, long seed) {
      this.cluster = cluster;
      this.history = history;
      this.faults = faults;
      this.workerCount = workerCount;
      this.operations = operations;
      this.keyCount = keyCount;
      this.seed = seed;
      seeds = new Random(seed);
      final long faultSeed = seeds.nextLong();
      faultRandom = new Random(faultSeed);
      history.putMetadata("faultSeed", Long.toString(faultSeed));
      final List<FaultScenario> scenarios = new ArrayList<>();
      for (int i = 0; i < cycleCount; i++) {
        scenarios.add(campaign? CAMPAIGN_SCENARIOS[i % CAMPAIGN_SCENARIOS.length] : FaultScenario.NONE);
      }
      Collections.shuffle(scenarios, faultRandom);
      history.putMetadata("faultSchedule", campaign? scenarios.toString() : "[]");
      for (int i = 0; i < cycleCount; i++) {
        cycles.add(new Cycle(i, scenarios.get(i)));
      }
      for (RaftPeer peer : cluster.getGroup().getPeers()) {
        peers.add(peer.getId());
      }
      executor = Executors.newFixedThreadPool(workerCount);
    }

    private void execute() throws Exception {
      try (AutoCloseable ignored = this::stopWorkers) {
        startWorkers();
        for (Cycle cycle : cycles) {
          cycle.execute();
        }
        for (Future<?> task : tasks) {
          task.get(10, TimeUnit.SECONDS);
        }
        assertTrue(successfulReads.get() > 0, "Concurrent workers completed no reads");
        assertTrue(acceptedCas.get() > 0, "Concurrent workers completed no accepted CAS");
        assertTrue(rejectedCas.get() > 0, "Concurrent workers completed no rejected CAS");
      }
    }

    private void startWorkers() throws Exception {
      for (int id = 0; id < workerCount; id++) {
        final long workerSeed = seeds.nextLong();
        history.putMetadata("workerSeed." + id, Long.toString(workerSeed));
        final Worker worker = new Worker(id, workerSeed);
        workers.add(worker);
        send(history, id, worker.current, newGetRequest("key0"), null).get(10, TimeUnit.SECONDS);
        tasks.add(executor.submit(() -> {
          worker.execute();
          return null;
        }));
      }
    }

    private void stopWorkers() throws Exception {
      Cleanup.close(() -> {
        history.putMetadata("workloadSuccessfulReads", successfulReads.toString());
        history.putMetadata("workloadAcceptedCas", acceptedCas.toString());
        history.putMetadata("workloadRejectedCas", rejectedCas.toString());
      }, faults::clear, () -> BlockRequestHandlingInjection.getInstance().unblockAll(), () -> {
        for (Cycle cycle : cycles) {
          cycle.phase.start.countDown();
          cycle.phase.healed.countDown();
        }
      }, executor::shutdownNow, () -> Cleanup.close(workers.toArray(new AutoCloseable[0])),
          () -> assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "Workload workers did not stop"));
    }

    private void requireProgress(String value) throws Exception {
      JavaUtils.attempt(() -> {
        try (RaftClient recovery = client(cluster)) {
          send(history, 101, recovery, newPutRequest("recovery", value), null)
              .get(5, TimeUnit.SECONDS);
        }
      }, 20, HUNDRED_MILLIS, "write after recovery", LOG);
      for (RaftPeerId peer : peers) {
        JavaUtils.attempt(() -> {
          try (RaftClient reader = client(cluster)) {
            for (int key = 0; key < keyCount; key++) {
              send(history, 102, reader, newGetRequest("key" + key), peer).get(5, TimeUnit.SECONDS);
            }
          }
        }, 20, HUNDRED_MILLIS, "read after recovery through " + peer, LOG);
      }
    }

    private final class Worker implements AutoCloseable {
      private final int id;
      private final Random random;
      private final Map<String, Long> versions = new HashMap<>();
      private volatile RaftClient current;

      private Worker(int id, long workerSeed) {
        this.id = id;
        random = new Random(workerSeed);
        current = client(cluster);
      }

      private void execute() throws Exception {
        try (Worker ignored = this) {
          for (Cycle cycle : cycles) {
            runPhase(cycle);
          }
        }
      }

      private void runPhase(Cycle cycle) throws Exception {
        final Phase phase = cycle.phase;
        phase.start.await();
        try {
          final int phaseOperations = operations / cycles.size() + (cycle.index < operations % cycles.size()? 1 : 0);
          for (int n = 0; n < phaseOperations; n++) {
            final KeyValueRequestProto input = newRequest(n, cycle.index);
            final RequestCase command = input.getRequestCase();
            final CompletableFuture<KeyValueReplyProto> request = send(history, id, current, input,
                command == RequestCase.GET? peers.get(random.nextInt(peers.size())) : null);
            if (command != RequestCase.GET) {
              request.whenComplete((reply, failure) -> {
                if (failure != null) {
                  phase.failedWrite.countDown();
                }
              });
            }
            if (n == 0) {
              phase.issued.countDown();
            }
            try {
              final KeyValueReplyProto reply = request.get(6, TimeUnit.SECONDS);
              versions.put(input.getKey(), reply.getVersion());
              if (command == RequestCase.GET) {
                successfulReads.incrementAndGet();
              } else if (command == RequestCase.CAS) {
                (reply.getSuccess()? acceptedCas : rejectedCas).incrementAndGet();
              }
            } catch (ExecutionException | TimeoutException e) {
              request.cancel(false);
              current.close();
              // Keep at most one unresolved call per worker during an outage.
              phase.healed.await();
              current = client(cluster);
            }
          }
        } finally {
          phase.done.countDown();
        }
      }

      private KeyValueRequestProto newRequest(int n, int phaseIndex) {
        // Spread the first write across keys; the required CAS operations contend on key0.
        final int keyIndex = n == 0? (int)Math.floorMod(seed + id + phaseIndex, (long)keyCount)
            : n < 4? 0 : random.nextInt(keyCount);
        final String key = "key" + keyIndex;
        final String value = "worker" + id + "-cycle" + phaseIndex + "-op" + n;
        // Begin with put/get/CAS/stale CAS before random traffic to require each result kind.
        final RequestCase command = n == 0? RequestCase.PUT : n == 1? RequestCase.GET
            : n < 4? RequestCase.CAS : WORKER_COMMANDS[random.nextInt(WORKER_COMMANDS.length)];
        switch (command) {
        case GET:
          return newGetRequest(key);
        case PUT:
          return newPutRequest(key, value);
        case CAS:
          return newCasRequest(key, value, n == 3? 0 : versions.getOrDefault(key, 0L));
        default:
          throw new IllegalArgumentException("Unsupported key-value command: " + command);
        }
      }

      @Override
      public void close() throws IOException {
        current.close();
      }
    }

    private final class Cycle {
      private final int index;
      private final FaultScenario scenario;
      private final Phase phase = new Phase(workerCount);
      private final List<RaftPeerId> blocked = new ArrayList<>();
      private RaftPeerId stopped;
      private long snapshotIndex = -1;

      private Cycle(int index, FaultScenario scenario) {
        this.index = index;
        this.scenario = scenario;
      }

      private void execute() throws Exception {
        final int before = faults.getInjectedCount();
        injectFault();
        phase.start.countDown();
        assertTrue(phase.issued.await(10, TimeUnit.SECONDS), "Workers did not issue phase requests");
        awaitFaultProgress(before);
        recover();
        if (scenario != FaultScenario.NONE) {
          // Establish readiness before releasing workers, bounding ambiguous calls after healing.
          requireProgress("cycle" + index + "-healed");
        }
        phase.healed.countDown();
        if (scenario != FaultScenario.NONE) {
          JavaUtils.attempt(() -> assertTrue(faults.getInjectedCount() > before),
              100, HUNDRED_MILLIS, "RPC fault actually injected", LOG);
        }
        assertTrue(phase.done.await(40, TimeUnit.SECONDS), "Workers did not finish after healing");
        requireProgress("cycle" + index + "-complete");
      }

      private void injectFault() throws Exception {
        if (scenario == FaultScenario.NONE) {
          return;
        }
        history.fault("cycle-start", "cycle=" + index + ", scenario=" + scenario);
        final int delayMillis = 50 + faultRandom.nextInt(201);
        switch (scenario) {
        case FOLLOWER_ISOLATION:
          faults.loseNextWriteReply();
          break;
        case QUORUM_LOSS:
          faults.delayNextRequest(delayMillis);
          break;
        case SNAPSHOT_RESTART:
          faults.delayNextReply(delayMillis);
          break;
        default:
          throw new IllegalArgumentException("Unsupported fault scenario: " + scenario);
        }
        final RaftPeerId leader = RaftTestUtil.waitForLeader(cluster).getId();
        if (scenario == FaultScenario.SNAPSHOT_RESTART) {
          snapshotIndex = cluster.getDivision(leader).getStateMachine().takeSnapshot();
          history.fault("snapshot", leader + ", index=" + snapshotIndex);
          history.fault("stop", leader.toString());
          cluster.killServer(leader);
          stopped = leader;
        } else {
          final List<RaftPeerId> partitionPeers = new ArrayList<>(peers);
          Collections.shuffle(partitionPeers, faultRandom);
          for (RaftPeerId peer : partitionPeers) {
            if (!peer.equals(leader) && (scenario == FaultScenario.QUORUM_LOSS || blocked.isEmpty())) {
              blocked.add(peer);
              BlockRequestHandlingInjection.getInstance().blockRequestor(peer.toString());
              BlockRequestHandlingInjection.getInstance().blockReplier(peer.toString());
            }
          }
          history.fault(scenario == FaultScenario.QUORUM_LOSS? "lose-quorum" : "isolate", blocked.toString());
        }
      }

      private void awaitFaultProgress(int before) throws Exception {
        if (scenario == FaultScenario.QUORUM_LOSS) {
          assertTrue(phase.failedWrite.await(10, TimeUnit.SECONDS), "No uncertain write during quorum loss");
        } else if (scenario == FaultScenario.FOLLOWER_ISOLATION) {
          JavaUtils.attempt(() -> assertTrue(faults.getInjectedCount() > before || phase.failedWrite.getCount() == 0),
              100, HUNDRED_MILLIS, "write during isolation", LOG);
        }
      }

      private void recover() throws Exception {
        if (scenario == FaultScenario.NONE) {
          return;
        }
        BlockRequestHandlingInjection.getInstance().unblockAll();
        history.fault("heal", blocked.toString());
        if (stopped != null) {
          final RaftPeerId previousLeader = stopped;
          JavaUtils.attempt(() -> assertTrue(cluster.getLeader() != null
              && cluster.getLeader().getInfo().isLeaderReady() && !previousLeader.equals(cluster.getLeader().getId())),
              100, HUNDRED_MILLIS, "replacement leader during key-value campaign", LOG);
          history.fault("leader-elected", cluster.getLeader().getId().toString());
          history.fault("restart", stopped.toString());
          cluster.restartServer(stopped, false);
          assertTrue(cluster.getDivision(stopped).getStateMachine().getLatestSnapshot() != null);
          assertTrue(cluster.getDivision(stopped).getStateMachine().getLatestSnapshot().getIndex() >= snapshotIndex,
              "Restart did not load the required key-value snapshot");
        }
      }
    }
  }
}
