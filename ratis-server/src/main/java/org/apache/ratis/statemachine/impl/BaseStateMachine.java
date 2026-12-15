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

package org.apache.ratis.statemachine.impl;

import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.SnapshotRetentionPolicy;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.Preconditions;

import java.io.IOException;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Base implementation for StateMachines.
 */
public class BaseStateMachine implements StateMachine, StateMachine.DataApi,
    StateMachine.EventApi, StateMachine.LeaderEventApi, StateMachine.FollowerEventApi {
  private static final AtomicInteger ID_GENERATOR = new AtomicInteger();

  private final int id = ID_GENERATOR.incrementAndGet();
  private final CompletableFuture<RaftServer> server = new CompletableFuture<>();
  @SuppressWarnings({"squid:S3077"}) // Suppress volatile for generic type
  private volatile RaftGroupId groupId;
  private final LifeCycle lifeCycle = new LifeCycle(JavaUtils.getClassSimpleName(getClass()));

  private final LastAppliedTermIndex lastAppliedTermIndex = new LastAppliedTermIndex();
  private final SortedMap<Long, CompletableFuture<Void>> transactionFutures = new TreeMap<>();

  /** Transactions report an applied prefix. Metadata and configuration entries only cover their own index. */
  private static final class LastAppliedTermIndex {
    private final AtomicReference<TermIndex> current = new AtomicReference<>(TermIndex.INITIAL_VALUE);
    private final SortedMap<Long, TermIndex> pending = new TreeMap<>();

    TermIndex get() {
      return current.get();
    }

    synchronized void set(TermIndex value) {
      pending.clear();
      current.set(value);
    }

    synchronized TermIndex completeEntry(TermIndex entry) {
      final TermIndex applied = get();
      if (applied != null && entry.getIndex() <= applied.getIndex()) {
        return null;
      }
      if (applied != null && entry.getIndex() > applied.getIndex() + 1) {
        pending.put(entry.getIndex(), entry);
        return null;
      }
      return advanceTo(entry);
    }

    /** @return the new applied prefix, or null if unchanged. */
    synchronized TermIndex advanceTo(TermIndex applied) {
      final TermIndex previous = get();
      if (Objects.requireNonNull(applied, "applied == null").equals(previous)) {
        return null;
      }
      if (previous != null) {
        Preconditions.assertTrue(applied.compareTo(previous) >= 0,
            () -> "Failed updateLastAppliedTermIndex: newTI = " + applied + " < oldTI = " + previous);
      }

      // A batch may cover pending entries. Only consume further notifications up to the next gap.
      TermIndex last = applied;
      while (!pending.isEmpty() && pending.firstKey() <= last.getIndex() + 1) {
        final TermIndex entry = pending.remove(pending.firstKey());
        if (entry.getIndex() > last.getIndex()) {
          last = entry;
        }
      }
      current.set(last);
      return last;
    }
  }

  public RaftPeerId getId() {
    return server.isDone()? server.join().getId(): null;
  }

  public LifeCycle getLifeCycle() {
    return lifeCycle;
  }

  public CompletableFuture<RaftServer> getServer() {
    return server;
  }

  public RaftGroupId getGroupId() {
    return groupId;
  }

  @Override
  public LifeCycle.State getLifeCycleState() {
    return lifeCycle.getCurrentState();
  }

  @Override
  public void initialize(RaftServer raftServer, RaftGroupId raftGroupId, RaftStorage storage) throws IOException {
    this.groupId = raftGroupId;
    this.server.complete(raftServer);
    lifeCycle.setName("" + this);
  }

  @Override
  public SnapshotInfo getLatestSnapshot() {
    return getStateMachineStorage().getLatestSnapshot();
  }

  @Override
  public void pause() {
    lifeCycle.transitionIfValid(LifeCycle.State.PAUSING);
    lifeCycle.transitionIfValid(LifeCycle.State.PAUSED);
  }

  @Override
  public void reinitialize() throws IOException {
    lifeCycle.transitionIfValid(LifeCycle.State.STARTING);
    lifeCycle.transitionIfValid(LifeCycle.State.RUNNING);
  }

  @Override
  public TransactionContext applyTransactionSerial(TransactionContext trx) throws InvalidProtocolBufferException {
    return trx;
  }

  @Override
  public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
    // return the same message contained in the entry
    RaftProtos.LogEntryProto entry = Objects.requireNonNull(trx.getLogEntry());
    updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
    return CompletableFuture.completedFuture(
        Message.valueOf(trx.getLogEntry().getStateMachineLogEntry().getLogData()));
  }

  @Override
  public TermIndex getLastAppliedTermIndex() {
    return lastAppliedTermIndex.get();
  }

  protected void setLastAppliedTermIndex(TermIndex newTI) {
    lastAppliedTermIndex.set(newTI);
    completeTransactionFutures(newTI);
  }

  @Override
  public void notifyTermIndexUpdated(long term, long index) {
    completeTransactionFutures(lastAppliedTermIndex.completeEntry(TermIndex.valueOf(term, index)));
  }

  protected boolean updateLastAppliedTermIndex(long term, long index) {
    return updateLastAppliedTermIndex(TermIndex.valueOf(term, index));
  }

  protected boolean updateLastAppliedTermIndex(TermIndex newTI) {
    final TermIndex applied = lastAppliedTermIndex.advanceTo(newTI);
    completeTransactionFutures(applied);
    return applied != null;
  }

  private void completeTransactionFutures(TermIndex applied) {
    if (applied == null) {
      return;
    }
    LOG.trace("{}: updated lastAppliedTermIndex to {}", getId(), applied);
    for(;;) {
      final CompletableFuture<Void> pending;
      synchronized (transactionFutures) {
        final Long first = transactionFutures.isEmpty() ? null : transactionFutures.firstKey();
        if (first == null || first > applied.getIndex()) {
          return;
        }
        pending = transactionFutures.remove(first);
      }
      // Completing the future can invoke query() inline.
      pending.complete(null);
    }
  }

  @Override
  public long takeSnapshot() throws IOException {
    return RaftLog.INVALID_LOG_INDEX;
  }

  @Override
  public StateMachineStorage getStateMachineStorage() {
    return new StateMachineStorage() {
      @Override
      public void init(RaftStorage raftStorage) throws IOException {
      }

      @Override
      public SnapshotInfo getLatestSnapshot() {
        return null;
      }

      @Override
      public void format() throws IOException {
      }

      @Override
      public void cleanupOldSnapshots(SnapshotRetentionPolicy snapshotRetentionPolicy) {
      }
    };
  }

  @Override
  public CompletableFuture<Message> queryStale(Message request, long minIndex) {
    if (getLastAppliedTermIndex().getIndex() < minIndex) {
      synchronized (transactionFutures) {
        if (getLastAppliedTermIndex().getIndex() < minIndex) {
          return transactionFutures.computeIfAbsent(minIndex, key -> new CompletableFuture<>())
              .thenCompose(v -> query(request));
        }
      }
    }
    return query(request);
  }

  @Override
  public CompletableFuture<Message> query(Message request) {
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public TransactionContext startTransaction(RaftClientRequest request) throws IOException {
    return TransactionContext.newBuilder()
        .setStateMachine(this)
        .setClientRequest(request)
        .build();
  }

  @Override
  public TransactionContext cancelTransaction(TransactionContext trx) throws IOException {
    return trx;
  }

  @Override
  public TransactionContext preAppendTransaction(TransactionContext trx) throws IOException {
    return trx;
  }

  @Override
  public void close() throws IOException {
    // do nothing
  }

  @Override
  public String toString() {
    return JavaUtils.getClassSimpleName(getClass()) + "-" + id + ":"
        + (!server.isDone()? "uninitialized": getId() + ":" + groupId);
  }
}
