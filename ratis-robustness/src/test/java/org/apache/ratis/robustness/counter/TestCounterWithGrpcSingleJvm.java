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

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.robustness.ClientHistory;
import org.apache.ratis.robustness.Cleanup;
import org.apache.ratis.robustness.counter.CounterHistoryAdapter.Operation;
import org.apache.ratis.examples.counter.CounterCommand;
import org.apache.ratis.examples.counter.server.CounterStateMachine;
import org.apache.ratis.robustness.LinearizabilityTestRun;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.BlockRequestHandlingInjection;
import org.apache.ratis.server.impl.MiniRaftCluster;
import org.apache.ratis.server.impl.PeerChanges;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Counter histories with gRPC servers in the test JVM, under concurrent traffic and controlled disruptions. */
@EnabledIfSystemProperty(named = "ratis.robustness.enabled", matches = "true")
public class TestCounterWithGrpcSingleJvm extends BaseTest {
  private static final int WORKER_COUNT = 3;

  /** The disruption to exercise */
  enum FaultScenario {
    /** Run concurrent reads and writes without injecting a fault. */
    NONE,

    /** Isolate the leader until a replacement is elected, then reconnect it. */
    LEADER_ISOLATION,

    /** Isolate one follower while the remaining servers process traffic, then reconnect it. */
    FOLLOWER_ISOLATION,

    /** Block both followers until a write reports failure, then restore quorum. */
    QUORUM_LOSS,

    /** Stop the leader, wait for a new leader, then restart the stopped server. */
    LEADER_RESTART,

    /** Snapshot the leader before stopping it, then restart it and verify snapshot recovery. */
    SNAPSHOT_RESTART,

    /** Stop a follower, snapshot and purge the leader's log, then restart it to verify snapshot installation. */
    SNAPSHOT_INSTALLATION,

    /** Add two peers, verify traffic while catch-up is blocked, then finish the configuration change. */
    MEMBERSHIP_CHANGE
  }

  /** Every read-index type with leader leases disabled and enabled; all reads are linearizable. */
  static Stream<Arguments> linearizableReadConfigurations() {
    return Stream.of(Type.values()).flatMap(readIndexType -> Stream.of(false, true)
        .map(leaderLeaseEnabled -> Arguments.of(readIndexType, leaderLeaseEnabled)));
  }

  /** Each injected fault runs with every linearizable read configuration. */
  static Stream<Arguments> faultConfigurations() {
    return Stream.of(FaultScenario.values()).filter(scenario -> scenario != FaultScenario.NONE)
        .flatMap(scenario -> Stream.of(Type.values()).flatMap(readIndexType -> Stream.of(false, true)
            .map(leaderLeaseEnabled -> Arguments.of(scenario, readIndexType, leaderLeaseEnabled))));
  }

  @ParameterizedTest(name = "readIndex={0}, leaderLeaseEnabled={1}")
  @MethodSource("linearizableReadConfigurations")
  public void testLinearizableReads(Type readIndexType, boolean leaderLeaseEnabled) throws Exception {
    runScenario(FaultScenario.NONE, readIndexType, leaderLeaseEnabled);
  }

  @ParameterizedTest(name = "{0}, readIndex={1}, leaderLeaseEnabled={2}")
  @MethodSource("faultConfigurations")
  public void testLinearizableReadsWithFaults(FaultScenario scenario, Type readIndexType, boolean leaderLeaseEnabled)
      throws Exception {
    runScenario(scenario, readIndexType, leaderLeaseEnabled);
  }

  private static RaftClient client(MiniRaftCluster cluster) {
    return cluster.createClient(RetryPolicies.retryUpToMaximumCountWithFixedSleep(4, HUNDRED_MILLIS));
  }

  private static CompletableFuture<Long> send(ClientHistory<Operation, Long> history, int worker, RaftClient client,
      Operation operation, RaftPeerId peer) {
    return history.record(worker, client.getId().toString(), operation,
        peer == null? "leader" : peer.toString(), () -> {
          switch (operation) {
          case INCREMENT:
            return client.async().send(CounterCommand.INCREMENT.getMessage());
          case QUERY:
            return client.async().sendReadOnly(CounterCommand.GET.getMessage(), peer);
          default:
            throw new IllegalArgumentException("Unsupported counter operation: " + operation);
          }
        });
  }

  private static RaftProperties createProperties(Type readIndexType, boolean leaderLeaseEnabled) {
    final RaftProperties properties = new RaftProperties();
    properties.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, CounterStateMachine.class, StateMachine.class);
    RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    RaftServerConfigKeys.Read.ReadIndex.setType(properties, readIndexType);
    RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, leaderLeaseEnabled);
    RaftClientConfigKeys.Async.Experimental.setSendDummyRequest(properties, true);
    RaftClientConfigKeys.Rpc.setRequestTimeout(properties, ONE_SECOND);
    RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, false);
    RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, false);
    RaftServerConfigKeys.Snapshot.setCreationGap(properties, 1);
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, 0);
    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("1KB"));
    RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("1KB"));
    return properties;
  }

  private void runScenario(FaultScenario scenario, Type readIndexType, boolean leaderLeaseEnabled) throws Exception {
    final long seed = Long.getLong("ratis.robustness.seed", 1);
    final int operationsPerWorker = Integer.getInteger("ratis.robustness.operations", 30);
    assertTrue(operationsPerWorker >= 10 && operationsPerWorker <= 1000,
        "operations per worker must be between 10 and 1000");
    final LinearizabilityTestRun<Operation, Long> run = LinearizabilityTestRun.create(CounterHistoryAdapter.INSTANCE,
        scenario + "-" + readIndexType + "-lease" + leaderLeaseEnabled, seed);
    final Path report = run.getReportDirectory();
    final ClientHistory<Operation, Long> history = run.getHistory();
    history.putMetadata("scenario", scenario.toString());
    history.putMetadata("readIndex", readIndexType.toString());
    history.putMetadata("leaderLease", Boolean.toString(leaderLeaseEnabled));
    history.putMetadata("operationsPerWorker", Integer.toString(operationsPerWorker));
    history.putMetadata("workers", Integer.toString(WORKER_COUNT));
    history.putMetadata("retryPolicy", "4 attempts, 100ms sleep, 1s request timeout");
    final RaftProperties properties = createProperties(readIndexType, leaderLeaseEnabled);
    LOG.info("Robustness seed={}, scenario={}, report={}", seed, scenario, report);
    run.execute(() -> {
      try (MiniRaftClusterWithGrpc cluster = MiniRaftClusterWithGrpc.FACTORY.newCluster(3, properties)) {
        history.putMetadata("group", cluster.getGroup().toString());
        cluster.start();
        new TestRun(cluster, scenario, operationsPerWorker, seed, history).execute();
      }
      assertTrue(history.countSuccessful("increment") > 3, "Insufficient successful write coverage; " + report);
      assertTrue(history.countSuccessful("query") > 3, "Insufficient successful read coverage; " + report);
    }, () -> BlockRequestHandlingInjection.getInstance().unblockAll());
  }

  /** State belonging to one invocation, shared by the workload and fault-handling steps. */
  private final class TestRun {
    private final MiniRaftClusterWithGrpc cluster;
    private final FaultScenario scenario;
    private final int operationsPerWorker;
    private final long seed;
    private final ClientHistory<Operation, Long> history;
    private final RaftPeerId leader;
    private final RaftPeerId follower;
    private final List<RaftPeerId> peers;
    private final ExecutorService executor;
    private final CountDownLatch start = new CountDownLatch(1);
    private final CountDownLatch failedWrite = new CountDownLatch(1);
    private final List<Future<?>> tasks = new ArrayList<>();
    private final List<RaftClient> clients = new ArrayList<>();
    private final List<RaftPeerId> blocked = new ArrayList<>();
    private RaftPeerId stopped;
    private RaftPeerId isolated;
    private long stoppedIndex = -1;
    private long requiredSnapshotIndex = -1;

    private TestRun(MiniRaftClusterWithGrpc cluster, FaultScenario scenario, int operationsPerWorker, long seed,
        ClientHistory<Operation, Long> history) throws Exception {
      this.cluster = cluster;
      this.scenario = scenario;
      this.operationsPerWorker = operationsPerWorker;
      this.seed = seed;
      this.history = history;
      leader = RaftTestUtil.waitForLeader(cluster).getId();
      follower = cluster.getFollowers().get(0).getId();
      peers = cluster.getGroup().getPeers().stream().map(RaftPeer::getId).collect(Collectors.toList());
      // The extra thread runs membership changes while all workload workers may still be active.
      executor = Executors.newFixedThreadPool(WORKER_COUNT + 1);
    }

    private void execute() throws Exception {
      try (AutoCloseable ignored = this::stopWorkers) {
        warmUp();
        final int writesBeforeFault = history.countSuccessful("increment");
        startWorkers();
        injectFault();
        start.countDown();
        restoreQuorum();
        awaitNewLeader();
        JavaUtils.attempt(() -> {
          assertTrue(history.countSuccessful("increment") >= writesBeforeFault + 5);
        }, 100, HUNDRED_MILLIS, "writes during disruption", LOG);
        if (scenario != FaultScenario.NONE) {
          readPeers(isolated != null? isolated : stopped);
        }
        recoverFault();
        if (scenario == FaultScenario.MEMBERSHIP_CHANGE) {
          changeConfiguration();
        }
        for (Future<?> task : tasks) {
          task.get(40, TimeUnit.SECONDS);
        }
        verifyRecovery();
      }
    }

    private void warmUp() throws Exception {
      try (RaftClient warmup = client(cluster)) {
        final int writes = scenario == FaultScenario.SNAPSHOT_INSTALLATION? 20 : 1;
        for (int i = 0; i < writes; i++) {
          send(history, 0, warmup, Operation.INCREMENT, null).get(10, TimeUnit.SECONDS);
        }
        send(history, 0, warmup, Operation.QUERY, follower).get(10, TimeUnit.SECONDS);
      }
    }

    private void startWorkers() {
      for (int i = 0; i < WORKER_COUNT; i++) {
        final int worker = i;
        final RaftClient initial = client(cluster);
        clients.add(initial);
        tasks.add(executor.submit(() -> {
          runWorker(worker, initial);
          return null;
        }));
      }
    }

    private void runWorker(int worker, RaftClient initial) throws Exception {
      RaftClient current = initial;
      final Random random = new Random(seed + worker);
      Throwable failure = null;
      try {
        start.await();
        for (int n = 0; n < operationsPerWorker; n++) {
          final Operation operation = n % 3 == 0 || random.nextBoolean()? Operation.INCREMENT : Operation.QUERY;
          final RaftPeerId peer = operation == Operation.INCREMENT? null : peers.get(random.nextInt(peers.size()));
          final CompletableFuture<Long> request = send(history, worker + 1, current, operation, peer);
          if (operation == Operation.INCREMENT) {
            request.whenComplete((value, error) -> {
              if (error != null) {
                failedWrite.countDown();
              }
            });
          }
          try {
            request.get(10, TimeUnit.SECONDS);
          } catch (ExecutionException | TimeoutException e) {
            // Exhausting the retry policy closes an ordered window. Continue with a new client and operation ID.
            request.cancel(false);
            LOG.info("Worker {} request failed: {}", worker, e.toString());
            current.close();
            current = client(cluster);
          }
        }
      } catch (Exception | Error error) {
        failure = error;
        throw error;
      } finally {
        Cleanup.close(failure, current);
      }
    }

    private void injectFault() throws Exception {
      switch (scenario) {
      case QUORUM_LOSS:
        for (RaftPeerId peer : peers) {
          if (!peer.equals(leader)) {
            blocked.add(peer);
            BlockRequestHandlingInjection.getInstance().blockRequestor(peer.toString());
            BlockRequestHandlingInjection.getInstance().blockReplier(peer.toString());
          }
        }
        history.fault("lose-quorum", blocked.toString());
        break;
      case LEADER_ISOLATION:
      case FOLLOWER_ISOLATION:
        isolated = scenario == FaultScenario.LEADER_ISOLATION? leader : follower;
        history.fault("isolate", isolated.toString());
        BlockRequestHandlingInjection.getInstance().blockRequestor(isolated.toString());
        BlockRequestHandlingInjection.getInstance().blockReplier(isolated.toString());
        break;
      case LEADER_RESTART:
      case SNAPSHOT_RESTART:
      case SNAPSHOT_INSTALLATION:
        stopped = scenario == FaultScenario.SNAPSHOT_INSTALLATION? follower : leader;
        if (scenario == FaultScenario.SNAPSHOT_RESTART) {
          requiredSnapshotIndex = snapshot(cluster, history, leader);
        }
        history.fault("stop", stopped.toString());
        stoppedIndex = cluster.getDivision(stopped).getRaftLog().getLastCommittedIndex();
        cluster.killServer(stopped);
        break;
      case MEMBERSHIP_CHANGE:
        // Membership changes start later, after the workers have demonstrated write progress.
        break;
      case NONE:
        break;
      default:
        throw new IllegalArgumentException("Unsupported fault scenario: " + scenario);
      }
    }

    private void restoreQuorum() throws Exception {
      if (scenario != FaultScenario.QUORUM_LOSS) {
        return;
      }
      assertTrue(failedWrite.await(15, TimeUnit.SECONDS), "No failed/uncertain write was observed without quorum");
      for (RaftPeerId peer : blocked) {
        BlockRequestHandlingInjection.getInstance().unblockRequestor(peer.toString());
        BlockRequestHandlingInjection.getInstance().unblockReplier(peer.toString());
      }
      history.fault("restore-quorum", blocked.toString());
    }

    private void awaitNewLeader() throws Exception {
      if (scenario == FaultScenario.LEADER_ISOLATION || scenario == FaultScenario.LEADER_RESTART
          || scenario == FaultScenario.SNAPSHOT_RESTART) {
        JavaUtils.attempt(() -> {
          final RaftServer.Division next = cluster.getLeader();
          assertNotNull(next);
          assertTrue(!leader.equals(next.getId()) && next.getInfo().isLeaderReady());
        }, 100, HUNDRED_MILLIS, "new ready leader", LOG);
        history.fault("leader-elected", cluster.getLeader().getId().toString());
      }
    }

    private void recoverFault() throws Exception {
      if (isolated != null) {
        BlockRequestHandlingInjection.getInstance().unblockRequestor(isolated.toString());
        BlockRequestHandlingInjection.getInstance().unblockReplier(isolated.toString());
        history.fault("heal", isolated.toString());
        isolated = null;
      }
      if (scenario == FaultScenario.SNAPSHOT_INSTALLATION) {
        prepareSnapshotInstallation();
      }
      if (stopped != null) {
        restartStoppedServer();
      }
    }

    private void prepareSnapshotInstallation() throws Exception {
      final RaftServer.Division current = RaftTestUtil.waitForLeader(cluster);
      try (RaftClient writer = client(cluster)) {
        for (int i = 0; i < 20; i++) {
          send(history, 5, writer, Operation.INCREMENT, null).get(10, TimeUnit.SECONDS);
        }
      }
      final long snapshotIndex = snapshot(cluster, history, current.getId());
      requiredSnapshotIndex = snapshotIndex;
      current.getRaftLog().purge(snapshotIndex).get(10, TimeUnit.SECONDS);
      final long previousIndex = stoppedIndex;
      JavaUtils.attempt(() -> {
        assertTrue(current.getRaftLog().getStartIndex() > previousIndex + 1);
      }, 100, HUNDRED_MILLIS, "snapshot log purge", LOG);
    }

    private void restartStoppedServer() throws Exception {
      history.fault("restart", stopped + ", format=false");
      cluster.restartServer(stopped, false);
      final RaftPeerId restarted = stopped;
      JavaUtils.attempt(() -> {
        assertNotNull(cluster.getDivision(restarted).getInfo().getLeaderId());
      }, 100, HUNDRED_MILLIS, "restarted server knows leader", LOG);
      if (scenario == FaultScenario.SNAPSHOT_RESTART || scenario == FaultScenario.SNAPSHOT_INSTALLATION) {
        final long expectedSnapshotIndex = requiredSnapshotIndex;
        JavaUtils.attempt(() -> {
          assertNotNull(cluster.getDivision(restarted).getStateMachine().getLatestSnapshot());
          assertTrue(cluster.getDivision(restarted).getStateMachine().getLatestSnapshot().getIndex()
              >= expectedSnapshotIndex);
        }, 100, HUNDRED_MILLIS, "snapshot recovered/installed", LOG);
      }
      stopped = null;
    }

    private void verifyRecovery() throws Exception {
      JavaUtils.attempt(() -> {
        try (RaftClient recovered = client(cluster)) {
          send(history, 8, recovered, Operation.INCREMENT, null).get(5, TimeUnit.SECONDS);
        }
      }, 20, HUNDRED_MILLIS, "write after recovery", LOG);
      readPeers(null);
    }

    private void stopWorkers() throws Exception {
      Cleanup.close(start::countDown, () -> BlockRequestHandlingInjection.getInstance().unblockAll(),
          executor::shutdownNow, () -> Cleanup.close(clients.toArray(new AutoCloseable[0])),
          () -> assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "Workload threads did not stop"));
    }

    private void readPeers(RaftPeerId excluded) throws Exception {
      for (RaftPeer peer : cluster.getGroup().getPeers()) {
        if (peer.getId().equals(excluded)) {
          continue;
        }
        JavaUtils.attempt(() -> {
          try (RaftClient reader = client(cluster)) {
            send(history, 4, reader, Operation.QUERY, peer.getId()).get(5, TimeUnit.SECONDS);
          }
        }, 20, HUNDRED_MILLIS, "read from " + peer.getId(), LOG);
      }
    }

    private void changeConfiguration() throws Exception {
      try (RaftClient writer = client(cluster)) {
        final PeerChanges changes = cluster.addNewPeers(2, true);
        for (RaftPeer peer : changes.getAddedPeers()) {
          BlockRequestHandlingInjection.getInstance().blockReplier(peer.getId().toString());
        }
        final CountDownLatch started = new CountDownLatch(1);
        final Future<?> configuration = executor.submit(() -> {
          history.fault("set-configuration", changes.getPeersInNewConf().toString());
          started.countDown();
          cluster.setConfiguration(changes.getPeersInNewConf());
          return null;
        });
        try {
          assertTrue(started.await(5, TimeUnit.SECONDS));
          for (int i = 0; i < 5; i++) {
            send(history, 6, writer, Operation.INCREMENT, null).get(10, TimeUnit.SECONDS);
          }
          send(history, 6, writer, Operation.QUERY, null).get(10, TimeUnit.SECONDS);
          assertFalse(configuration.isDone(), "New peer catch-up must still be blocked while traffic progresses");
        } finally {
          for (RaftPeer peer : changes.getAddedPeers()) {
            BlockRequestHandlingInjection.getInstance().unblockReplier(peer.getId().toString());
          }
        }
        configuration.get(10, TimeUnit.SECONDS);
        history.fault("configuration-committed", cluster.getGroup().toString());
        for (int i = 0; i < 5; i++) {
          send(history, 6, writer, Operation.INCREMENT, null).get(10, TimeUnit.SECONDS);
        }
      }
    }
  }

  private static long snapshot(MiniRaftCluster cluster, ClientHistory<Operation, Long> history, RaftPeerId peer)
      throws Exception {
    history.fault("snapshot", peer.toString());
    try (RaftClient client = client(cluster)) {
      final RaftClientReply reply = client.getSnapshotManagementApi(peer).create(true, 10000);
      assertTrue(reply.isSuccess());
      return reply.getLogIndex();
    }
  }
}
