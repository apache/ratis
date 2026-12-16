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

import org.apache.ratis.protocol.Message;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.LifeCycle;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

public class TestBaseStateMachine {
  @Test
  public void testAppliedIndexWakesStaleReads() {
    final BaseStateMachine sm = new BaseStateMachine();
    final CompletableFuture<Message> write = sm.queryStale(Message.EMPTY, 100);
    final CompletableFuture<Message> metadata = sm.queryStale(Message.EMPTY, 101);
    sm.updateLastAppliedTermIndex(1, 100);
    Assertions.assertTrue(write.isDone());
    Assertions.assertFalse(metadata.isDone());

    sm.notifyTermIndexUpdated(1, 101);
    Assertions.assertTrue(metadata.isDone());
  }

  @Test
  public void testLateNotificationDoesNotRegressAppliedIndex() {
    final BaseStateMachine sm = new BaseStateMachine();
    sm.updateLastAppliedTermIndex(2, 102);
    sm.notifyTermIndexUpdated(1, 101);
    Assertions.assertEquals(TermIndex.valueOf(2, 102), sm.getLastAppliedTermIndex());
  }

  @Test
  public void testSnapshotWakesStaleRead() {
    final BaseStateMachine sm = new BaseStateMachine();
    final CompletableFuture<Message> read = sm.queryStale(Message.EMPTY, 6);
    sm.setLastAppliedTermIndex(TermIndex.valueOf(2, 6));
    Assertions.assertTrue(read.isDone());
  }

  @Test
  public void testPauseAndReinitializeUpdateLifecycle() throws Exception {
    final BaseStateMachine stateMachine = new BaseStateMachine();
    stateMachine.getLifeCycle().transition(LifeCycle.State.STARTING);
    stateMachine.getLifeCycle().transition(LifeCycle.State.RUNNING);

    stateMachine.pause();
    Assertions.assertEquals(LifeCycle.State.PAUSED, stateMachine.getLifeCycleState());

    stateMachine.reinitialize();
    Assertions.assertEquals(LifeCycle.State.RUNNING, stateMachine.getLifeCycleState());
  }
}
