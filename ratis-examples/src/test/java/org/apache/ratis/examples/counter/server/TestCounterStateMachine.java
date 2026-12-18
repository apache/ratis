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
package org.apache.ratis.examples.counter.server;

import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.examples.counter.CounterCommand;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.RaftStorageTestUtils;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.util.LifeCycle;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Regression tests for applying and recovering the example counter. */
public class TestCounterStateMachine {
  @TempDir
  private Path directory;

  @ParameterizedTest(name = "restore={0}, stale={1}")
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  @Timeout(30)
  public void testReadsWaitForStateUpdate(boolean restore, boolean stale) throws Exception {
    final CountDownLatch published = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    final CounterStateMachine stateMachine = new CounterStateMachine() {
      @Override
      protected boolean updateLastAppliedTermIndex(TermIndex termIndex) {
        final boolean updated = super.updateLastAppliedTermIndex(termIndex);
        published.countDown();
        try {
          Assertions.assertTrue(resume.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
        return updated;
      }
    };
    final LogEntryProto entry = LogEntryProto.newBuilder().setTerm(1).setIndex(1)
        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
            .setLogData(CounterCommand.INCREMENT.getMessage().getContent())).build();
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final Future<?> applied = executor.submit(() -> {
      if (restore) {
        stateMachine.updateState(TermIndex.valueOf(entry), 1);
      } else {
        stateMachine.applyTransaction(stateMachine.startTransaction(entry, RaftPeerRole.FOLLOWER)).join();
      }
    });
    try {
      Assertions.assertTrue(published.await(10, TimeUnit.SECONDS));
      Assertions.assertEquals(TermIndex.valueOf(entry), stateMachine.getLastAppliedTermIndex());
      final AtomicReference<Thread> reader = new AtomicReference<>();
      final Future<Message> read = executor.submit(() -> {
        reader.set(Thread.currentThread());
        return (stale? stateMachine.queryStale(CounterCommand.GET.getMessage(), entry.getIndex())
            : stateMachine.query(CounterCommand.GET.getMessage())).join();
      });
      RaftTestUtil.waitFor(() -> read.isDone() || reader.get() != null && reader.get().getState() == Thread.State.BLOCKED,
          10, 5000);
      Assertions.assertFalse(read.isDone(), "Reads must wait until the counter and applied index are updated together");
      resume.countDown();
      final Message reply = read.get(10, TimeUnit.SECONDS);
      Assertions.assertEquals(1, reply.asReadOnlyByteBuffer().getInt());
    } finally {
      resume.countDown();
      try {
        applied.get(10, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
        Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testReinitializeResumesAfterSnapshotInstallation() throws Exception {
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile())) {
      final CounterStateMachine stateMachine = new CounterStateMachine();
      stateMachine.getStateMachineStorage().init(storage);
      stateMachine.updateState(TermIndex.valueOf(1, 5), 5);
      stateMachine.getLifeCycle().transition(LifeCycle.State.STARTING);
      stateMachine.getLifeCycle().transition(LifeCycle.State.RUNNING);

      final TermIndex installed = TermIndex.valueOf(1, 9);
      stateMachine.saveSnapshot(new CounterStateMachine.CounterState(installed, 9),
          stateMachine.getStateMachineStorage().getSnapshotFile(installed.getTerm(), installed.getIndex()));
      stateMachine.pause();
      Assertions.assertEquals(LifeCycle.State.PAUSED, stateMachine.getLifeCycleState());
      stateMachine.reinitialize();

      Assertions.assertEquals(installed, stateMachine.getState().getApplied());
      Assertions.assertEquals(9, stateMachine.getState().getCounter());
      Assertions.assertEquals(LifeCycle.State.RUNNING, stateMachine.getLifeCycleState());
    }
  }

  @Test
  @Timeout(30)
  public void testCrashWhileSavingSnapshotPreservesCompletedSnapshot() throws Exception {
    try (RaftStorage storage = RaftStorageTestUtils.newRaftStorage(directory.toFile())) {
      final CounterStateMachine stateMachine = new CounterStateMachine();
      stateMachine.getStateMachineStorage().init(storage);
      final TermIndex applied = TermIndex.valueOf(1, 7);
      stateMachine.updateState(applied, 7);
      stateMachine.takeSnapshot();
      final File snapshot = stateMachine.getStateMachineStorage().getSnapshotFile(
          applied.getTerm(), applied.getIndex());
      final String java = new File(new File(System.getProperty("java.home"), "bin"), "java").getPath();
      final Process child = new ProcessBuilder(java, "-cp",
          System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
          TestCounterStateMachine.class.getName(), snapshot.getAbsolutePath()).redirectErrorStream(true).start();
      try {
        Assertions.assertTrue(child.waitFor(10, TimeUnit.SECONDS));
        Assertions.assertEquals(2, child.exitValue());
      } finally {
        child.destroyForcibly();
      }

      final CounterStateMachine restarted = new CounterStateMachine();
      restarted.getStateMachineStorage().init(storage);
      restarted.reinitialize();
      Assertions.assertEquals(applied, restarted.getState().getApplied());
      Assertions.assertEquals(7, restarted.getState().getCounter());
    }
  }

  /** Terminate the snapshot writer after opening its output, before the buffered counter is flushed. */
  public static void main(String[] args) throws IOException {
    final File snapshot = new File(args[0]);
    final TermIndex applied = SimpleStateMachineStorage.getTermIndexFromSnapshotFile(snapshot);
    final CounterStateMachine.CounterState state = new CounterStateMachine.CounterState(applied, 7) {
      @Override
      int getCounter() {
        Runtime.getRuntime().halt(2);
        throw new AssertionError("The snapshot writer must halt");
      }
    };
    new CounterStateMachine().saveSnapshot(state, snapshot);
  }
}
