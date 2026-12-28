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
package org.apache.ratis.examples.register;

import org.apache.ratis.proto.ExamplesProtos.RegisterReplyProto;
import org.apache.ratis.proto.ExamplesProtos.RegisterRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.RaftStorageTestUtils;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.util.LifeCycle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.ratis.examples.register.RegisterStateMachine.newCasRequest;
import static org.apache.ratis.examples.register.RegisterStateMachine.newGetRequest;
import static org.apache.ratis.examples.register.RegisterStateMachine.newPutRequest;
import static org.apache.ratis.examples.register.RegisterStateMachine.parseReply;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Snapshot recovery must preserve every acknowledged register value and version. */
public class TestRegisterSnapshots {
  @TempDir
  private Path directory;

  private long index;

  private static RegisterStateMachine initialize(RaftStorage storage) throws IOException {
    final RegisterStateMachine state = new RegisterStateMachine();
    state.getStateMachineStorage().init(storage);
    state.reinitialize();
    return state;
  }

  private RegisterReplyProto apply(RegisterStateMachine state, RegisterRequestProto request) {
    final LogEntryProto entry = LogEntryProto.newBuilder().setTerm(1).setIndex(++index)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
            .setLogData(request.toByteString())).build();
    return parseReply(state.applyTransaction(TransactionContext.newBuilder()
        .setStateMachine(state).setServerRole(RaftPeerRole.FOLLOWER).setLogEntry(entry).build()).join());
  }

  private static void assertReply(RegisterReplyProto reply, String value, long version, boolean success) {
    assertEquals(success, reply.getSuccess());
    assertEquals(value, reply.getValue());
    assertEquals(version, reply.getVersion());
  }

  private static void assertRegister(RegisterStateMachine state, String key, String value, long version) {
    assertReply(parseReply(state.query(Message.valueOf(newGetRequest(key))).join()),
        value, version, true);
  }

  @Test
  @Timeout(30)
  public void testQueriesAndWritesProceedDuringSnapshot() throws Exception {
    final CountDownLatch captured = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine state = new RegisterStateMachine() {
           @Override
           public TermIndex getLastAppliedTermIndex() {
             final TermIndex applied = super.getLastAppliedTermIndex();
             return new TermIndex() {
               @Override
               public long getTerm() {
                 // Pause after state capture, when the term is used to name the snapshot file.
                 captured.countDown();
                 try {
                   assertTrue(resume.await(10, TimeUnit.SECONDS));
                 } catch (InterruptedException e) {
                   Thread.currentThread().interrupt();
                   throw new IllegalStateException(e);
                 }
                 return applied.getTerm();
               }

               @Override
               public long getIndex() {
                 return applied.getIndex();
               }
             };
           }
         }) {
      state.getStateMachineStorage().init(storage);
      state.reinitialize();
      apply(state, newPutRequest("x", "A"));
      final ExecutorService executor = Executors.newFixedThreadPool(2);
      final Future<Long> snapshot = executor.submit(state::takeSnapshot);
      try {
        assertTrue(captured.await(10, TimeUnit.SECONDS));
        final Future<?> traffic = executor.submit(() -> {
          assertRegister(state, "x", "A", 1);
          assertReply(apply(state, newCasRequest("x", "B", 1)), "B", 2, true);
          apply(state, newPutRequest("new", "C"));
          assertRegister(state, "x", "B", 2);
        });
        traffic.get(5, TimeUnit.SECONDS);
        resume.countDown();
        assertEquals(1, snapshot.get(10, TimeUnit.SECONDS).longValue());
      } finally {
        resume.countDown();
        try {
          snapshot.get(10, TimeUnit.SECONDS);
        } finally {
          executor.shutdownNow();
          assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
      }
    }

    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine recovered = initialize(storage)) {
      assertEquals(TermIndex.valueOf(1, 1), recovered.getLastAppliedTermIndex());
      assertRegister(recovered, "x", "A", 1);
      assertRegister(recovered, "new", "", 0);
    }
  }

  @Test
  public void testMoreThanTenThousandKeysSurviveSnapshot() throws Exception {
    final int count = 10_001;
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine state = initialize(storage)) {
      for (int i = 0; i < count; i++) {
        assertReply(apply(state, newPutRequest("key-" + i, "value-" + i)), "value-" + i, 1, true);
      }
      assertReply(apply(state, newPutRequest("key-10000", "updated")), "updated", 2, true);
      assertEquals(index, state.takeSnapshot());
    }

    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine recovered = initialize(storage)) {
      assertEquals(TermIndex.valueOf(1, index), recovered.getLastAppliedTermIndex());
      for (int i = 0; i < count; i++) {
        assertRegister(recovered, "key-" + i, i == count - 1? "updated" : "value-" + i, i == count - 1? 2 : 1);
      }
    }
  }

  @ParameterizedTest(name = "longKey={0}")
  @ValueSource(booleans = {true, false})
  public void testLongUnicodeStringsSurviveSnapshot(boolean longKey) throws Exception {
    final StringBuilder text = new StringBuilder();
    for (int i = 0; i < 12_000; i++) {
      text.append("a\u0000\u00e9\u6f22\uD83D\uDE80");
    }
    final String key = longKey? text.toString() : "key-\u00e9\u6f22\uD83D\uDE80";
    final String value = longKey? "value-\u0000\u00e9\u6f22\uD83D\uDE80" : text.toString();
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine state = initialize(storage)) {
      assertReply(apply(state, newPutRequest(key, "first")), "first", 1, true);
      assertReply(apply(state, newCasRequest(key, value, 1)), value, 2, true);
      assertRegister(state, key, value, 2);
      assertEquals(index, state.takeSnapshot());
    }

    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine recovered = initialize(storage)) {
      assertEquals(TermIndex.valueOf(1, index), recovered.getLastAppliedTermIndex());
      assertRegister(recovered, key, value, 2);
      assertReply(apply(recovered, newCasRequest(key, "stale", 1)), value, 2, false);
      assertRegister(recovered, key, value, 2);
    }
  }

  @Test
  public void testVersionsAndStaleCasSurviveReinitializationAndRestart() throws Exception {
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine state = initialize(storage)) {
      assertReply(apply(state, newPutRequest("x", "A")), "A", 1, true);
      assertReply(apply(state, newPutRequest("x", "B")), "B", 2, true);
      assertReply(apply(state, newPutRequest("x", "A")), "A", 3, true);
      assertReply(apply(state, newPutRequest("empty", "")), "", 1, true);
      assertReply(apply(state, newCasRequest("x", "stale", 1)), "A", 3, false);
      final TermIndex snapshot = TermIndex.valueOf(1, index);
      assertEquals(index, state.takeSnapshot());

      apply(state, newPutRequest("x", "unsnapshotted"));
      apply(state, newPutRequest("transient", "discarded"));
      state.pause();
      assertEquals(LifeCycle.State.PAUSED, state.getLifeCycleState());
      state.reinitialize();

      assertEquals(LifeCycle.State.RUNNING, state.getLifeCycleState());
      assertEquals(snapshot, state.getLastAppliedTermIndex());
      assertRegister(state, "x", "A", 3);
      assertRegister(state, "empty", "", 1);
      assertRegister(state, "transient", "", 0);
      assertReply(apply(state, newCasRequest("x", "stale", 1)), "A", 3, false);
      assertReply(apply(state, newCasRequest("x", "C", 3)), "C", 4, true);
      assertEquals(index, state.takeSnapshot());
    }

    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile());
         RegisterStateMachine recovered = initialize(storage)) {
      assertEquals(TermIndex.valueOf(1, index), recovered.getLastAppliedTermIndex());
      assertEquals(LifeCycle.State.RUNNING, recovered.getLifeCycleState());
      assertRegister(recovered, "x", "C", 4);
      assertRegister(recovered, "empty", "", 1);
      assertReply(apply(recovered, newCasRequest("x", "stale", 3)), "C", 4, false);
      assertReply(apply(recovered, newCasRequest("x", "D", 4)), "D", 5, true);
      assertRegister(recovered, "x", "D", 5);
    }
  }
}
