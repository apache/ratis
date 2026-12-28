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
package org.apache.ratis.server.impl;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotResult;
import org.apache.ratis.proto.RaftProtos.ReadRequestTypeProto;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.leader.LogAppender;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.MD5FileUtil;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.ratis.server.impl.RaftServerTestUtil.readOnlyAsync;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestReadIndexSnapshotWithGrpc extends BaseTest implements MiniRaftClusterWithGrpc.FactoryGet {
  private static final Message GET = Message.valueOf("GET");
  private static final Message WAIT = Message.valueOf("WAIT");
  private static final AtomicReference<SingleFileSnapshotInfo> SNAPSHOT = new AtomicReference<>();
  private final RaftProperties properties = new RaftProperties();

  @Override
  public RaftProperties getProperties() {
    return properties;
  }

  private void configure(Type type, boolean installSnapshotEnabled) {
    setStateMachine(SnapshotStateMachine.class);
    RaftServerConfigKeys.Log.setLogMetadataEnabled(properties, false);
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, installSnapshotEnabled);
    RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
    RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, false);
    RaftServerConfigKeys.Read.ReadIndex.setType(properties, type);
  }

  @ParameterizedTest
  @CsvSource({"COMMIT_INDEX, true", "COMMIT_INDEX, false", "APPLIED_INDEX, true", "APPLIED_INDEX, false",
      "REPLIED_INDEX, true", "REPLIED_INDEX, false"})
  public void testFollowerThenFollower(Type type, boolean installSnapshotEnabled) throws Exception {
    configure(type, installSnapshotEnabled);
    RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(1024));
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, 0);
    runWithNewCluster(3, cluster -> {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      final SnapshotStateMachine sm = (SnapshotStateMachine)leader.getStateMachine();
      final RaftPeerId f1 = cluster.getFollowers().get(0).getId();
      final RaftServer.Division f2 = cluster.getFollowers().get(1);
      final CompletableFuture<Void> gate = new CompletableFuture<>();
      final CompletableFuture<Void> entered = new CompletableFuture<>();
      final int n = 16;
      try (RaftClient writer = cluster.createClient(leader.getId());
           RaftClient reader = cluster.createClient(f2.getId())) {
        assertEquals("0", reader.async().sendReadOnly(GET, f2.getId())
            .get(10, TimeUnit.SECONDS).getMessage().getContent().toStringUtf8());
        cluster.killServer(f1);
        if (type == Type.REPLIED_INDEX) {
          CodeInjectionForTesting.put(ReplyFlusher.FLUSH, (local, remote, args) -> {
            entered.complete(null);
            gate.join();
            return true;
          });
        }
        try {
          if (type == Type.REPLIED_INDEX) {
            entered.get(10, TimeUnit.SECONDS);
          }
          final List<CompletableFuture<RaftClientReply>> writes = new ArrayList<>();
          for (int i = 0; i < n; i++) {
            writes.add(writer.async().send(Message.valueOf(i + "-" + new String(new char[512]).replace('\0', 'x'))));
          }
          JavaUtils.attempt(() -> assertEquals(n, sm.getCount()),
              100, HUNDRED_MILLIS, "leader applied all entries", LOG);
          final long snapshotIndex = sm.takeSnapshot();
          SNAPSHOT.set(sm.getStateMachineStorage().getLatestSnapshot());
          assertTrue(snapshotIndex >= n);
          leader.getRaftLog().purge(snapshotIndex).get(10, TimeUnit.SECONDS);
          assertTrue(leader.getRaftLog().getStartIndex() > 1, "logs must require snapshot installation");
          if (type == Type.REPLIED_INDEX) {
            assertEquals(0, ((SnapshotStateMachine)f2.getStateMachine()).getCount());
            assertTrue(writes.stream().noneMatch(CompletableFuture::isDone));
          }
          final RaftServer.Division restarted = cluster.restartServer(f1, false);
          JavaUtils.attempt(() -> assertEquals(n,
              ((SnapshotStateMachine)restarted.getStateMachine()).getCount()),
              150, HUNDRED_MILLIS, "follower installed snapshot", LOG);
          assertNotNull(restarted.getStateMachine().getLatestSnapshot());
          assertEquals(snapshotIndex, restarted.getStateMachine().getLatestSnapshot().getIndex());
          JavaUtils.attempt(() -> assertEquals(leader.getId(), restarted.getInfo().getLeaderId()),
              100, HUNDRED_MILLIS, "follower learned leader", LOG);
          final CompletableFuture<RaftClientReply> first = reader.async().sendReadOnly(GET, f1);
          if (type == Type.REPLIED_INDEX) {
            final ExecutionException failure = assertThrows(ExecutionException.class,
                () -> first.get(5, TimeUnit.SECONDS));
            assertInstanceOf(ReadException.class, failure.getCause());
            assertTrue(writes.stream().noneMatch(CompletableFuture::isDone));
            gate.complete(null);
            CompletableFuture.allOf(writes.toArray(new CompletableFuture<?>[0])).get(10, TimeUnit.SECONDS);
            JavaUtils.attempt(() -> assertEquals(Integer.toString(n), reader.async()
                .sendReadOnly(GET, f1).get(5, TimeUnit.SECONDS).getMessage().getContent().toStringUtf8()),
                100, HUNDRED_MILLIS, "retry after the leader advertises the snapshot index", LOG);
          } else {
            assertEquals(Integer.toString(n), first.get(10, TimeUnit.SECONDS).getMessage().getContent().toStringUtf8());
          }
          final RaftClientReply second = reader.async().sendReadOnly(GET, f2.getId()).get(10, TimeUnit.SECONDS);
          assertEquals(Integer.toString(n), second.getMessage().getContent().toStringUtf8());
        } finally {
          gate.complete(null);
          CodeInjectionForTesting.remove(ReplyFlusher.FLUSH);
          SNAPSHOT.set(null);
        }
      }
    });
  }

  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  public void testSnapshotInstalledDuringQuery(boolean installSnapshotEnabled, boolean completeDuringReload)
      throws Exception {
    configure(Type.REPLIED_INDEX, installSnapshotEnabled);
    RaftServerConfigKeys.Log.Appender.setSnapshotChunkSizeMax(properties, SizeInBytes.valueOf(1));
    runWithNewCluster(3, cluster -> {
      final RaftServerImpl leader = (RaftServerImpl)RaftTestUtil.waitForLeader(cluster);
      final SnapshotStateMachine leaderState = (SnapshotStateMachine)leader.getStateMachine();
      final RaftServerImpl first = (RaftServerImpl)cluster.getFollowers().get(0);
      final SnapshotStateMachine firstState = (SnapshotStateMachine)first.getStateMachine();
      final RaftServer.Division second = cluster.getFollowers().get(1);
      final CompletableFuture<Void> flushGate = new CompletableFuture<>();
      final CompletableFuture<Void> flushEntered = new CompletableFuture<>();
      try (RaftClient writer = cluster.createClient(leader.getId())) {
        assertEquals("0", read(first, GET).get(10, TimeUnit.SECONDS).getContent().toStringUtf8());
        assertEquals("0", read(second, GET).get(10, TimeUnit.SECONDS).getContent().toStringUtf8());
        final CompletableFuture<Message> read = read(first, WAIT);
        firstState.queryEntered.get(10, TimeUnit.SECONDS);
        CodeInjectionForTesting.put(ReplyFlusher.FLUSH, (local, remote, args) -> {
          flushEntered.complete(null);
          flushGate.join();
          return true;
        });
        try {
          flushEntered.get(10, TimeUnit.SECONDS);
          final CompletableFuture<RaftClientReply> write = writer.async().send(Message.valueOf("INCREMENT"));
          JavaUtils.attempt(() -> assertEquals("1", leaderState.query(GET).join().getContent().toStringUtf8()),
              100, HUNDRED_MILLIS, "leader applied increment", LOG);
          assertEquals("0", firstState.query(GET).join().getContent().toStringUtf8());
          assertEquals(0, first.getRaftLog().getLastCommittedIndex());
          assertFalse(read.isDone());
          assertFalse(write.isDone());

          final long snapshotIndex = leaderState.takeSnapshot();
          final SingleFileSnapshotInfo snapshot = leaderState.getStateMachineStorage().getLatestSnapshot();
          assertNotNull(snapshot);
          assertTrue(snapshotIndex > first.getRaftLog().getLastCommittedIndex());
          if (completeDuringReload) {
            firstState.reloadGate = new CompletableFuture<>();
          }
          SNAPSHOT.set(snapshot);
          final LogAppender appender = leader.getRole().getLeaderState().orElseThrow(AssertionError::new)
              .getLogAppender(first.getId()).orElseThrow(AssertionError::new);
          if (installSnapshotEnabled) {
            for (InstallSnapshotRequestProto request : appender.newInstallSnapshotRequests(
                UUID.randomUUID().toString(), snapshot)) {
              assertEquals(InstallSnapshotResult.SUCCESS, first.installSnapshot(request).getResult());
            }
          } else {
            final InstallSnapshotRequestProto request = appender.newInstallSnapshotNotificationRequest(
                TermIndex.valueOf(snapshot.getTermIndex().getTerm(), snapshotIndex + 1));
            JavaUtils.attempt(() -> assertEquals(InstallSnapshotResult.SNAPSHOT_INSTALLED,
                first.installSnapshot(request).getResult()),
                100, HUNDRED_MILLIS, "state machine installed snapshot", LOG);
          }
          firstState.snapshotRestored.get(10, TimeUnit.SECONDS);
          assertEquals("1", firstState.query(GET).join().getContent().toStringUtf8());
          if (completeDuringReload) {
            assertTrue(first.getState().getLastAppliedIndex() < snapshotIndex);
          } else {
            JavaUtils.attempt(() -> assertEquals(snapshotIndex, first.getState().getLastAppliedIndex()),
                100, HUNDRED_MILLIS, "follower completed snapshot reload", LOG);
          }
          assertEquals(snapshotIndex, firstState.getLatestSnapshot().getIndex());
          assertFalse(read.isDone(), "The original query must still be waiting after snapshot installation");

          firstState.queryGate.complete(null);
          final ExecutionException failure = assertThrows(ExecutionException.class,
              () -> read.get(5, TimeUnit.SECONDS));
          assertInstanceOf(ReadException.class, failure.getCause());
          assertFalse(write.isDone());
          firstState.reloadGate.complete(null);
          flushGate.complete(null);
          assertTrue(write.get(10, TimeUnit.SECONDS).isSuccess());
          assertEquals("1", read(second, GET).get(10, TimeUnit.SECONDS).getContent().toStringUtf8());
        } finally {
          firstState.queryGate.complete(null);
          firstState.reloadGate.complete(null);
          flushGate.complete(null);
          CodeInjectionForTesting.remove(ReplyFlusher.FLUSH);
          SNAPSHOT.set(null);
        }
      }
    });
  }

  private static CompletableFuture<Message> read(RaftServer.Division server, Message query) throws IOException {
    return readOnlyAsync(server, ClientId.randomId(), ReadRequestTypeProto.getDefaultInstance(), query, null);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIdleConfigurationAdvancesReadIndex(boolean metadata) throws Exception {
    configure(Type.REPLIED_INDEX, true);
    RaftServerConfigKeys.Log.setLogMetadataEnabled(properties, metadata);
    runWithNewCluster(3, cluster -> {
      final RaftServerImpl leader = (RaftServerImpl)RaftTestUtil.waitForLeader(cluster);
      final LeaderStateImpl leaderState = leader.getRole().getLeaderState().orElseThrow(AssertionError::new);
      final SnapshotStateMachine sm = (SnapshotStateMachine)leader.getStateMachine();
      try (RaftClient client = cluster.createClient(leader.getId())) {
        final RaftClientReply write = client.io().send(Message.valueOf("INC"));
        assertTrue(write.isSuccess());
        final long original = leaderState.getReadIndex(null).get(10, TimeUnit.SECONDS);
        assertTrue(original >= write.getLogIndex());
        final RaftPeer[] peers = cluster.getPeers().stream()
            .filter(p -> !p.getId().equals(cluster.getFollowers().get(1).getId())).toArray(RaftPeer[]::new);
        assertTrue(client.admin().setConfiguration(peers).isSuccess());
        JavaUtils.attempt(() -> assertTrue(leader.getState().getLastAppliedIndex() > original),
            100, HUNDRED_MILLIS, "configuration applied", LOG);
        final long snapshot = sm.takeSnapshot();
        assertTrue(snapshot > original);

        JavaUtils.attempt(() -> assertTrue(leaderState.getReadIndex(null).get(10, TimeUnit.SECONDS) >= snapshot),
            30, HUNDRED_MILLIS, "read index reached the completed configuration without another write", LOG);
        assertEquals(leader.getId(), RaftTestUtil.waitForLeader(cluster).getId());
      }
    });
  }

  public static class SnapshotStateMachine extends BaseStateMachine {
    private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();
    private final CompletableFuture<Void> queryEntered = new CompletableFuture<>();
    private final CompletableFuture<Void> queryGate = new CompletableFuture<>();
    private final CompletableFuture<Void> snapshotRestored = new CompletableFuture<>();
    private volatile CompletableFuture<Void> reloadGate = CompletableFuture.completedFuture(null);
    private int count;

    synchronized int getCount() {
      return count;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
      getLifeCycle().startAndTransition(() -> {
        super.initialize(server, groupId, raftStorage);
        storage.init(raftStorage);
        loadSnapshot();
      });
    }

    private synchronized void loadSnapshot() throws IOException {
      final SingleFileSnapshotInfo snapshot = storage.loadLatestSnapshot();
      if (snapshot != null) {
        updateLastAppliedTermIndex(snapshot.getTermIndex());
        count = Integer.parseInt(new String(Files.readAllBytes(snapshot.getFile().getPath()), StandardCharsets.UTF_8));
      }
    }

    @Override
    public void reinitialize() throws IOException {
      synchronized (this) {
        loadSnapshot();
        super.reinitialize();
      }
      snapshotRestored.complete(null);
      reloadGate.join();
    }

    @Override
    public SimpleStateMachineStorage getStateMachineStorage() {
      return storage;
    }

    @Override
    public synchronized CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      updateLastAppliedTermIndex(TermIndex.valueOf(trx.getLogEntry()));
      return CompletableFuture.completedFuture(Message.valueOf(Integer.toString(++count)));
    }

    @Override
    public synchronized CompletableFuture<Message> query(Message request) {
      if (WAIT.getContent().equals(request.getContent())) {
        queryEntered.complete(null);
        return queryGate.thenCompose(ignored -> query(GET));
      }
      return CompletableFuture.completedFuture(Message.valueOf(Integer.toString(count)));
    }

    @Override
    public synchronized long takeSnapshot() throws IOException {
      final TermIndex index = getLastAppliedTermIndex();
      if (getLatestSnapshot() != null && getLatestSnapshot().getIndex() == index.getIndex()) {
        return index.getIndex();
      }
      final Path path = storage.getSnapshotFile(index.getTerm(), index.getIndex()).toPath();
      Files.write(path, Integer.toString(count).getBytes(StandardCharsets.UTF_8));
      final FileInfo file = new FileInfo(path, MD5FileUtil.computeAndSaveMd5ForFile(path.toFile()));
      storage.updateLatestSnapshot(new SingleFileSnapshotInfo(file, index));
      return index.getIndex();
    }

    @Override
    public CompletableFuture<TermIndex> notifyInstallSnapshotFromLeader(RoleInfoProto roleInfo, TermIndex first) {
      final SingleFileSnapshotInfo source = SNAPSHOT.get();
      if (source == null) {
        return CompletableFuture.completedFuture(null);
      }
      return CompletableFuture.supplyAsync(() -> {
        try {
          final Path path = storage.getSnapshotFile(source.getTermIndex().getTerm(), source.getIndex()).toPath();
          Files.copy(source.getFile().getPath(), path, StandardCopyOption.REPLACE_EXISTING);
          final FileInfo file = new FileInfo(path, MD5FileUtil.computeAndSaveMd5ForFile(path.toFile()));
          storage.updateLatestSnapshot(new SingleFileSnapshotInfo(file, source.getTermIndex()));
          return source.getTermIndex();
        } catch (IOException e) {
          throw new CompletionException(e);
        }
      });
    }
  }
}
