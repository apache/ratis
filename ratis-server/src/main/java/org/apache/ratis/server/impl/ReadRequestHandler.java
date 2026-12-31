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

import org.apache.ratis.client.impl.ClientProtoUtils;
import org.apache.ratis.client.impl.OrderedAsync;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.ReadIndexReplyProto;
import org.apache.ratis.proto.RaftProtos.ReadIndexRequestProto;
import org.apache.ratis.proto.RaftProtos.ReadRequestTypeProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.LeaderNotReadyException;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.protocol.exceptions.StaleReadException;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.leader.LogAppender;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.ConcurrentUtils;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.TimeDuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

import static org.apache.ratis.server.impl.ServerProtoUtils.toReadIndexReplyProto;
import static org.apache.ratis.server.impl.ServerProtoUtils.toReadIndexRequestProto;

/** Handle read requests, including stale reads, linearizable reads and readIndex, for a {@link RaftServerImpl}. */
class ReadRequestHandler {
  static final Logger LOG = LoggerFactory.getLogger(ReadRequestHandler.class);

  private final RaftServerImpl server;
  private final ServerState state;
  private final StateMachine stateMachine;
  private final RaftServerConfigKeys.Read.Option readOption;
  private final boolean waitForApplyOnStaleRead;
  private final ExecutorService readIndexExecutor;
  private final ReadIndexBatching readIndexBatching;
  private final boolean useRepliedIndex;
  // Updates and resets hold the server lock. Queries read this value without taking the lock.
  private volatile long leaderCommit = RaftLog.INVALID_LOG_INDEX;

  private final CompletableFuture<RaftClientReply> dummySuccessReply;

  ReadRequestHandler(RaftServerImpl server, RaftProperties properties) {
    this.server = server;
    this.state = server.getState();
    this.stateMachine = server.getStateMachine();
    this.readOption = RaftServerConfigKeys.Read.option(properties);
    this.waitForApplyOnStaleRead = RaftServerConfigKeys.Read.StaleRead.waitForApplyEnabled(properties);
    if (RaftServerConfigKeys.Read.ReadIndex.Batch.enabled(properties)) {
      this.readIndexExecutor = ConcurrentUtils.newCachedThreadPool(1,
          ConcurrentUtils.newThreadFactory(server.getId() + "-read-index"));
      this.readIndexBatching = new ReadIndexBatching(readIndexExecutor, server.getClientExecutor(),
          RaftServerConfigKeys.Read.ReadIndex.Batch.elementLimit(properties),
          RaftServerConfigKeys.Read.ReadIndex.Batch.maxInFlight(properties), this::sendReadIndexAsyncImpl);
    } else {
      this.readIndexExecutor = null;
      this.readIndexBatching = null;
    }
    this.useRepliedIndex = readOption == RaftServerConfigKeys.Read.Option.LINEARIZABLE
        && RaftServerConfigKeys.Read.ReadIndex.type(properties) == Type.REPLIED_INDEX;

    this.dummySuccessReply = CompletableFuture.completedFuture(RaftClientReply.newBuilder()
        .setClientId(ClientId.emptyClientId())
        .setServerId(server.getId())
        .setGroupId(getMemberId().getGroupId())
        .setSuccess()
        .build());
  }

  RaftGroupMemberId getMemberId() {
    return state.getMemberId();
  }

  void closeReadIndexBatching() {
    if (readIndexBatching != null) {
      readIndexBatching.close();
    }
  }

  void shutdownReadIndexExecutor(TimeDuration waitTime) {
    if (readIndexExecutor != null) {
      ConcurrentUtils.shutdownAndWait(waitTime, readIndexExecutor);
    }
  }

  void resetLeaderCommit() {
    assert Thread.holdsLock(server);
    leaderCommit = RaftLog.INVALID_LOG_INDEX;
  }

  void updateLeaderCommit(long index) {
    assert Thread.holdsLock(server);
    if (useRepliedIndex && index > leaderCommit) {
      leaderCommit = index;
    }
  }

  private void onReadCompleted() {
    final LeaderStateImpl leader = server.getRole().getLeaderState().orElse(null);
    if (leader != null) {
      leader.onReadCompleted();
      return;
    }
    // notifyInstallSnapshotFromLeader may expose the snapshot while a query is in flight.
    final ReadException installing = getReadExceptionIfInstallingSnapshot("to complete read");
    if (installing != null) {
      throw new CompletionException(installing);
    }
    // Installation can advance the follower's commit index beyond the leader's advertised commit index.
    // Check the installed snapshot index since the updater may not have started reloading it yet.
    final long submitted = state.getSubmittedApplyIndex();
    final long installed = state.getLatestInstalledSnapshotIndex();
    final long advertised = leaderCommit;
    if (Math.max(submitted, installed) > advertised) {
      throw new CompletionException(new ReadException(getMemberId() + ": follower is ahead of the leader's advertised"
          + " commit index " + advertised + " (submitted apply index " + submitted
          + ", installed snapshot index " + installed + ")"));
    }
  }

  CompletableFuture<RaftClientReply> staleReadAsync(RaftClientRequest request) {
    final ReadException ex = getReadExceptionIfInstallingSnapshot("stale read");
    if (ex != null) {
      return CompletableFuture.completedFuture(server.newExceptionReply(request, ex));
    }
    final long minIndex = request.getType().getStaleRead().getMinIndex();
    final long commitIndex = state.getLog().getLastCommittedIndex();
    LOG.debug("{}: minIndex={}, commitIndex={} from {}", getMemberId(), minIndex, commitIndex, request.getClientId());
    if (commitIndex < minIndex) {
      final StaleReadException e = new StaleReadException(
          "Unable to serve stale-read due to server commit index = " + commitIndex + " < min = " + minIndex);
      return CompletableFuture.completedFuture(
          server.newExceptionReply(request, new StateMachineException(getMemberId(), e)));
    }
    if (!waitForApplyOnStaleRead) {
      return processQueryFuture(stateMachine.queryStale(request.getMessage(), minIndex), request);
    }
    return state.getReadRequests().waitForStaleRead(minIndex, () -> getReadExceptionIfInstallingSnapshot("stale read"))
        .thenComposeAsync(applied -> processQueryFuture(stateMachine.query(request.getMessage()), request),
            server.getServerExecutor())
        .exceptionally(e -> readException2Reply(request, e));
  }

  ReadException getReadException(String op, long installSnapshot, boolean started) {
    return installSnapshot == RaftLog.INVALID_LOG_INDEX ? null : new ReadException(getMemberId() + ": Failed " + op
        + " as snapshot (" + installSnapshot + ") installation is " + (started ? "started" : "in progress"));
  }

  private ReadException getReadExceptionIfInstallingSnapshot(String op) {
    final long installSnapshotIndex = server.getSnapshotInstallationHandler().getInProgressInstallSnapshotIndex();
    return getReadException(op, installSnapshotIndex, false);
  }

  private CompletableFuture<ReadIndexReplyProto> sendReadIndexAsync(
      ClientId clientId, ReadRequestTypeProto readRequestType) {
    // A batched ReadIndex carries only one client ID. Read-after-write requests retain
    // their own write-index checks and bypass batching, including global read-after-write.
    if (readIndexBatching == null || readRequestType.getReadAfterWriteConsistent()) {
      return sendReadIndexAsyncImpl(clientId, readRequestType);
    }
    final RaftPeerRole role = server.getRole().getCurrentRole();
    if (role == RaftPeerRole.FOLLOWER || role == RaftPeerRole.LISTENER) {
      // Reject before admission. Snapshot installation can also start while the batch is queued.
      final ReadException ex = getReadExceptionIfInstallingSnapshot("to send readIndex request");
      return ex != null ? JavaUtils.completeExceptionally(ex) : readIndexBatching.submit(clientId, readRequestType);
    }
    return sendReadIndexAsyncImpl(clientId, readRequestType);
  }

  private CompletableFuture<ReadIndexReplyProto> sendReadIndexAsyncImpl(
      ClientId clientId, ReadRequestTypeProto readRequestType) {
    final ReadException ex = getReadExceptionIfInstallingSnapshot("to send readIndex request");
    if (ex != null) {
      return JavaUtils.completeExceptionally(ex);
    }
    RaftPeerId leaderId = server.getInfo().getLeaderId();
    if (server.getId().equals(leaderId)) {
      // Promotion may race with routing or a queued batch. Recheck under the role transition monitor.
      final LeaderStateImpl leader;
      synchronized (server) {
        leader = server.getRole().getLeaderState().orElse(null);
        leaderId = leader == null ? server.getInfo().getLeaderId() : null;
      }
      if (leader != null) {
        return getReadIndex(clientId, readRequestType, leader)
            .thenApply(index -> toReadIndexReplyProto(server.getId(), getMemberId(), true, index));
      }
    }
    if (leaderId == null || server.getId().equals(leaderId)) {
      return JavaUtils.completeExceptionally(new ReadIndexException(getMemberId() + ": Leader is unknown."));
    }
    final ReadIndexRequestProto request = toReadIndexRequestProto(clientId, readRequestType, getMemberId(), leaderId);
    try {
      return server.getServerRpc().async().readIndexAsync(request);
    } catch (IOException e) {
      return JavaUtils.completeExceptionally(e);
    }
  }

  private CompletableFuture<Long> getReadIndex(
      ClientId clientId, ReadRequestTypeProto readRequestType, LeaderStateImpl leader) {
    if (leader != null) {
      return server.getWriteIndexCache().getWriteIndexFuture(clientId, readRequestType)
          .thenCompose(leader::getReadIndex);
    }
    return sendReadIndexAsync(clientId, readRequestType).thenApply(reply -> {
      if (reply.getServerReply().getSuccess()) {
        return reply.getReadIndex();
      } else {
        throw new CompletionException(new ReadIndexException(server.getId()
                + ": Failed to get read index from the leader: " + reply));
      }
    });
  }

  CompletableFuture<Message> readOnlyAsync(ClientId clientId, ReadRequestTypeProto readRequestType,
      Message queryMessage, Executor executor) throws IOException {
    Objects.requireNonNull(clientId, "clientId == null");
    Objects.requireNonNull(readRequestType, "readRequestType == null");
    Objects.requireNonNull(queryMessage, "queryMessage == null");
    server.assertLifeCycleState(LifeCycle.States.RUNNING);
    final CompletableFuture<?> read;
    if (readRequestType.getPreferNonLinearizable() || readOption == RaftServerConfigKeys.Read.Option.DEFAULT) {
      if (!server.getInfo().isLeader()) {
        return JavaUtils.completeExceptionally(server.newNotLeaderException());
      }
      if (!server.getInfo().isLeaderReady()) {
        return JavaUtils.completeExceptionally(new LeaderNotReadyException(getMemberId()));
      }
      read = CompletableFuture.completedFuture(null);
    } else if (readOption == RaftServerConfigKeys.Read.Option.LINEARIZABLE) {
      read = readIndexAsync(clientId, readRequestType);
    } else {
      throw new IllegalStateException("Unexpected read option: " + readOption);
    }
    return read.thenComposeAsync(ignored -> queryStateMachine(queryMessage, readRequestType),
        executor != null ? executor : server.getServerExecutor());
  }

  CompletableFuture<Long> readIndexAsync(ClientId clientId, ReadRequestTypeProto readRequestType) throws IOException {
    Objects.requireNonNull(clientId, "clientId == null");
    Objects.requireNonNull(readRequestType, "readRequestType == null");
    if (readRequestType.getPreferNonLinearizable()) {
      throw new IllegalArgumentException("readIndexAsync does not support preferNonLinearizable");
    }
    server.assertLifeCycleState(LifeCycle.States.RUNNING);
    final LeaderStateImpl leader = server.getRole().getLeaderState().orElse(null);
    return getReadIndex(clientId, readRequestType, leader)
        .thenCompose(readIndex -> state.getReadRequests().waitToAdvance(readIndex,
            () -> getReadExceptionIfInstallingSnapshot("local read"))
            .thenApply(appliedIndex -> readIndex));
  }

  CompletableFuture<RaftClientReply> readAsync(RaftClientRequest request) {
    if (request.getType().getRead().getPreferNonLinearizable()
        || readOption == RaftServerConfigKeys.Read.Option.DEFAULT) {
      final CompletableFuture<RaftClientReply> reply = server.checkLeaderState(request);
      if (reply != null) {
        return reply;
      }
      return isDummyRead(request) ? CompletableFuture.completedFuture(server.newSuccessReply(request))
          : queryStateMachine(request);
    } else if (readOption == RaftServerConfigKeys.Read.Option.LINEARIZABLE) {
      final LeaderStateImpl leader = server.getRole().getLeaderState().orElse(null);
      final CompletableFuture<Long> replyFuture;
      replyFuture = getReadIndex(request.getClientId(), request.getType().getRead(), leader);

      return replyFuture
          .thenCompose(readIndex -> state.getReadRequests().waitToAdvance(readIndex,
              () -> getReadExceptionIfInstallingSnapshot("read")))
          .thenCompose(readIndex -> isDummyRead(request)
              ? CompletableFuture.completedFuture(server.newSuccessReply(request)) : queryStateMachine(request))
          .exceptionally(e -> readException2Reply(request, e));
    } else {
      throw new IllegalStateException("Unexpected read option: " + readOption);
    }
  }

  static boolean isDummyRead(RaftClientRequest request) {
    return request.getMessage() != null && OrderedAsync.DUMMY.getContent().equals(request.getMessage().getContent());
  }

  private RaftClientReply readException2Reply(RaftClientRequest request, Throwable e) {
    e = JavaUtils.unwrapCompletionException(e);
    if (e instanceof StateMachineException ) {
      return server.newExceptionReply(request, (StateMachineException) e);
    } else if (e instanceof ReadException) {
      return server.newExceptionReply(request, (ReadException) e);
    } else if (e instanceof ReadIndexException) {
      return server.newExceptionReply(request, (ReadIndexException) e);
    } else {
      throw new CompletionException(e);
    }
  }

  private CompletableFuture<RaftClientReply> queryStateMachine(RaftClientRequest request) {
    if (request.getType().getRead().getDummy()) {
      return dummySuccessReply;
    }
    return processQueryFuture(queryStateMachine(request.getMessage(), request.getType().getRead()), request);
  }

  private CompletableFuture<Message> queryStateMachine(Message message, ReadRequestTypeProto type) {
    final CompletableFuture<Message> query = stateMachine.query(message);
    if (!useRepliedIndex || type.getPreferNonLinearizable()) {
      return query;
    }
    return query.thenApply(result -> {
      onReadCompleted();
      return result;
    });
  }

  private CompletableFuture<RaftClientReply> processQueryFuture(
      CompletableFuture<Message> queryFuture, RaftClientRequest request) {
    return queryFuture.thenApply(r -> server.newReplyBuilder(request).setSuccess().setMessage(r).build())
        .exceptionally(e -> {
          e = JavaUtils.unwrapCompletionException(e);
          if (e instanceof StateMachineException) {
            return server.newExceptionReply(request, (StateMachineException)e);
          }
          throw new CompletionException(e);
        });
  }

  CompletableFuture<ReadIndexReplyProto> readIndexAsync(ReadIndexRequestProto request) throws IOException {
    server.assertLifeCycleState(LifeCycle.States.RUNNING);

    final RaftPeerId peerId = RaftPeerId.valueOf(request.getServerRequest().getRequestorId());
    CodeInjectionForTesting.execute(RaftServerImpl.READ_INDEX, server.getId(), peerId, request);

    final LeaderStateImpl leader = server.getRole().getLeaderState().orElse(null);
    if (leader == null) {
      return CompletableFuture.completedFuture(toReadIndexReplyProto(peerId, getMemberId()));
    }

    final RaftClientRequest clientRequest = ClientProtoUtils.toRaftClientRequest(request.getClientRequest());
    return getReadIndex(clientRequest.getClientId(), clientRequest.getType().getRead(), leader)
        .thenApply(index -> toReadIndexReplyProto(peerId, getMemberId(), true, index))
        .whenComplete((reply, exception) -> {
          if (exception == null) {
            // Leader should try to trigger heartbeat immediately after leader replies the ReadIndex to the follower
            // so that the follower's commitIndex can be updated to the leader's commitIndex and the follower
            // can start applying the logs up until the leader's commitIndex (instead of waiting for the next
            // AppendEntries to happen through heartbeat or new transactions (which might increase the latency
            // considerably)).
            // Note that if the follower commitIndex is already equal to the leader's commitIndex, no heartbeat
            // will be triggered, see GrpcLogAppender#isFollowerCommitBehindLastCommitIndex.
            RaftPeerId requestorId = RaftPeerId.valueOf(reply.getServerReply().getRequestorId());
            leader.getLogAppender(requestorId).ifPresent(LogAppender::triggerHeartbeat);
          }
        })
        .exceptionally(throwable -> toReadIndexReplyProto(peerId, getMemberId()));
  }
}
