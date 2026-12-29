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
import org.apache.ratis.RaftTestUtil.SimpleMessage;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientRpc;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.*;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RetryCache;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.statemachine.impl.SimpleStateMachine4Testing;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.Slf4jUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.fail;

public abstract class RaftStateMachineExceptionTests<CLUSTER extends MiniRaftCluster>
    extends BaseTest implements MiniRaftCluster.Factory.Get<CLUSTER> {
  {
    Slf4jUtils.setLogLevel(RaftServer.Division.LOG, Level.DEBUG);
    Slf4jUtils.setLogLevel(RaftLog.LOG, Level.DEBUG);
    Slf4jUtils.setLogLevel(RaftClient.LOG, Level.DEBUG);
  }

  private static volatile boolean failPreAppend = false;
  private static final AtomicInteger numCancelTransaction = new AtomicInteger();

  protected static class StateMachineWithException extends
      SimpleStateMachine4Testing {

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
      CompletableFuture<Message> future = new CompletableFuture<>();
      future.completeExceptionally(new StateMachineException("Fake Exception"));
      return future;
    }

    @Override
    public TransactionContext preAppendTransaction(TransactionContext trx)
        throws IOException {
      if (failPreAppend) {
        throw new IOException("Fake Exception in preAppend");
      } else {
        return trx;
      }
    }

    @Override
    public TransactionContext cancelTransaction(TransactionContext trx) throws IOException {
      numCancelTransaction.incrementAndGet();
      return super.cancelTransaction(trx);
    }
  }

  {
    final RaftProperties prop = getProperties();
    prop.setClass(MiniRaftCluster.STATEMACHINE_CLASS_KEY, StateMachineWithException.class, StateMachine.class);
  }

  @Test
  public void testHandleStateMachineException() throws Exception {
    runWithNewCluster(3, this::runTestHandleStateMachineException);
  }

  private void runTestHandleStateMachineException(CLUSTER cluster) throws Exception {
    RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    try(final RaftClient client = cluster.createClient(leaderId)) {
      client.io().send(new RaftTestUtil.SimpleMessage("m"));
      fail("Exception expected");
    } catch (StateMachineException e) {
      e.printStackTrace();
      Assertions.assertTrue(e.getCause().getMessage().contains("Fake Exception"));
    }
    cluster.shutdown();
  }

  @Test
  public void testPendingReadReleasedOnExceptionalCompletion() throws Exception {
    runWithNewCluster(1, cluster -> {
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      final ReadRequests reads = RaftServerTestUtil.getState(leader).getReadRequests();
      try (final RaftClient client = cluster.createClient(leader.getId())) {
        final long index = leader.getRaftLog().getNextIndex();
        final CompletableFuture<Long> applied = reads.waitToAdvance(index, () -> null);
        Assertions.assertFalse(applied.isDone());

        final RaftClientRequest request = cluster.newRaftClientRequest(
            client.getId(), leader.getId(), new SimpleMessage("write"));
        final RaftClientReply reply = client.getClientRpc().sendRequest(request);
        Assertions.assertFalse(reply.isSuccess());
        Assertions.assertNotNull(reply.getStateMachineException());
        Assertions.assertEquals(index, reply.getLogIndex());
        // A transaction that completes exceptionally must still release reads waiting for its log index.
        Assertions.assertEquals(index, applied.get(5, TimeUnit.SECONDS).longValue());
      }
    });
  }

  @Test
  public void testRetryOnStateMachineException() throws Exception {
    runWithNewCluster(3, this::runTestRetryOnStateMachineException);
  }

  private void runTestRetryOnStateMachineException(CLUSTER cluster) throws Exception {
    RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();

    cluster.getLeaderAndSendFirstMessage(true);
    final long oldLastApplied = cluster.getLeader().getInfo().getLastAppliedIndex();

    try (final RaftClient client = cluster.createClient(leaderId)) {
      final RaftClientRpc rpc = client.getClientRpc();
      final long callId = 999;
      final SimpleMessage message = new SimpleMessage("message");
      final RaftClientRequest r = cluster.newRaftClientRequest(client.getId(), leaderId, callId, message);
      RaftClientReply reply = rpc.sendRequest(r);
      Assertions.assertFalse(reply.isSuccess());
      Assertions.assertNotNull(reply.getStateMachineException());

      // retry with the same callId
      for (int i = 0; i < 5; i++) {
        reply = rpc.sendRequest(r);
        Assertions.assertEquals(client.getId(), reply.getClientId());
        Assertions.assertEquals(callId, reply.getCallId());
        Assertions.assertFalse(reply.isSuccess());
        Assertions.assertNotNull(reply.getStateMachineException());
      }

      for (RaftServer.Division server : cluster.iterateDivisions()) {
        LOG.info("check server " + server.getId());

        JavaUtils.attemptRepeatedly(() -> {
          Assertions.assertNotNull(RetryCacheTestUtil.get(server, client.getId(), callId));
          return null;
        }, 5, BaseTest.ONE_SECOND, "GetRetryEntry", LOG);

        final RaftLog log = server.getRaftLog();
        RaftTestUtil.logEntriesContains(log, oldLastApplied + 1, log.getNextIndex(), message);
      }

      cluster.shutdown();
    }
  }

  @Test
  public void testRetryOnExceptionDuringReplication() throws Exception {
    runWithNewCluster(3, this::runTestRetryOnExceptionDuringReplication);
  }

  private void runTestRetryOnExceptionDuringReplication(CLUSTER cluster) throws Exception {
    final RaftServer.Division oldLeader = RaftTestUtil.waitForLeader(cluster);
    cluster.getLeaderAndSendFirstMessage(true);
    // turn on the preAppend failure switch
    failPreAppend = true;
    try (final RaftClient client = cluster.createClient(oldLeader.getId())) {
      final RaftClientRpc rpc = client.getClientRpc();
      final long callId = 999;
      final SimpleMessage message = new SimpleMessage("message");
      RaftClientRequest r = cluster.newRaftClientRequest(client.getId(), oldLeader.getId(), callId, message);
      RaftClientReply reply = rpc.sendRequest(r);
      Objects.requireNonNull(reply.getStateMachineException());

      final RetryCache.Entry oldEntry = RetryCacheTestUtil.get(oldLeader, client.getId(), callId);
      Assertions.assertNotNull(oldEntry);
      Assertions.assertTrue(RetryCacheTestUtil.isFailed(oldEntry));

      Thread.sleep(100);
      // At this point of time the old leader would have stepped down. wait for leader election to complete
      final RaftServer.Division leader = RaftTestUtil.waitForLeader(cluster);
      // retry
      r = cluster.newRaftClientRequest(client.getId(), leader.getId(), callId, message);
      reply = rpc.sendRequest(r);
      Objects.requireNonNull(reply.getStateMachineException());

      final RetryCache.Entry currentEntry = RetryCacheTestUtil.get(leader, client.getId(), callId);
      Assertions.assertNotNull(currentEntry);
      Assertions.assertTrue(RetryCacheTestUtil.isFailed(currentEntry));
      Assertions.assertNotEquals(oldEntry, currentEntry);
      failPreAppend = false;
    }
  }

  @Test
  public void testNoCancelTransactionOnPreAppendFailure() throws Exception {
    runWithNewCluster(3, this::runTestNoCancelTransactionOnPreAppendFailure);
  }

  private void runTestNoCancelTransactionOnPreAppendFailure(CLUSTER cluster) throws Exception {
    final RaftPeerId leaderId = RaftTestUtil.waitForLeader(cluster).getId();
    failPreAppend = true;
    numCancelTransaction.set(0);
    try (final RaftClient client = cluster.createClient(leaderId)) {
      try {
        client.io().send(new SimpleMessage("cancel-transaction"));
        fail("Exception expected");
      } catch (StateMachineException e) {
        Assertions.assertTrue(e.getCause().getMessage().contains("Fake Exception in preAppend"));
      }

      JavaUtils.attemptRepeatedly(() -> {
        Assertions.assertEquals(0, numCancelTransaction.get(),
            () -> "Expected cancelTransaction() not to be called but got " + numCancelTransaction.get());
        return null;
      }, 10, ONE_SECOND, "wait for cancelTransaction", LOG);
    } finally {
      failPreAppend = false;
    }
  }
}
