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
package org.apache.ratis.server.raftlog.segmented;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil.SimpleOperation;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.metrics.RatisMetricRegistry;
import org.apache.ratis.metrics.impl.DefaultTimekeeperImpl;
import org.apache.ratis.metrics.impl.RatisMetricRegistryImpl;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.RaftServerConfigKeys.Read.Option;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.impl.RetryCacheTestUtil;
import org.apache.ratis.server.RetryCache;
import org.apache.ratis.server.metrics.RaftLogMetricsBase;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.raftlog.LogEntryHeader;
import org.apache.ratis.server.raftlog.LogEntryTruncatedException;
import org.apache.ratis.server.raftlog.LogProtoUtils;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.RaftStorageTestUtils;
import org.apache.ratis.thirdparty.com.codahale.metrics.Gauge;
import org.apache.ratis.statemachine.impl.SimpleStateMachine4Testing;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.DataBlockingQueue;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.Slf4jUtils;
import org.apache.ratis.util.FileUtils;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.SizeInBytes;
import org.apache.ratis.util.TimeDuration;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

import static java.lang.Boolean.FALSE;
import static java.lang.Boolean.TRUE;
import static org.apache.ratis.server.metrics.SegmentedRaftLogMetrics.RAFT_LOG_WORKER_QUEUE_SIZE;
import static org.apache.ratis.server.raftlog.segmented.BufferedWriteChannel.FILE_CHANNEL_FORCE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogWorker.RUN_WORKER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

public class TestSegmentedRaftLog extends BaseTest {
  static {
    Slf4jUtils.setLogLevel(SegmentedRaftLogWorker.LOG, Level.INFO);
    Slf4jUtils.setLogLevel(SegmentedRaftLogCache.LOG, Level.INFO);
    Slf4jUtils.setLogLevel(SegmentedRaftLog.LOG, Level.INFO);
  }

  public static Stream<Arguments> data() {
    return Stream.of(
        arguments(FALSE, FALSE),
        arguments(FALSE, TRUE),
        arguments(TRUE, FALSE),
        arguments(TRUE, TRUE));
  }

  public static long getOpenSegmentSize(RaftLog raftLog) {
    return ((SegmentedRaftLog)raftLog).getRaftLogCache().getOpenSegment().getTotalFileSize();
  }

  private static final RaftPeerId PEER_ID = RaftPeerId.valueOf("s0");
  private static final RaftGroupId GROUP_ID = RaftGroupId.randomId();
  private static final RaftGroupMemberId MEMBER_ID = RaftGroupMemberId.valueOf(PEER_ID, GROUP_ID);

  static class SegmentRange {
    final long start;
    final long end;
    final long term;
    final boolean isOpen;

    SegmentRange(long s, long e, long term, boolean isOpen) {
      this.start = s;
      this.end = e;
      this.term = term;
      this.isOpen = isOpen;
    }

    File getFile(RaftStorage storage) {
      return LogSegmentStartEnd.valueOf(start, end, isOpen).getFile(storage);
    }
  }

  private File storageDir;
  private RaftProperties properties;
  private RaftStorage storage;
  private long segmentMaxSize;
  private long preallocatedSize;
  private int bufferSize;

  SegmentedRaftLog newSegmentedRaftLog() {
    return newSegmentedRaftLog(storage, properties);
  }

  SegmentedRaftLog newSegmentedRaftLog(LongSupplier getSnapshotIndexFromStateMachine) {
    return newSegmentedRaftLogWithSnapshotIndex(storage, properties, getSnapshotIndexFromStateMachine);
  }

  static SegmentedRaftLog newSegmentedRaftLog(RaftStorage storage, RaftProperties properties) {
    return SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setStorage(storage)
        .setProperties(properties)
        .build();
  }

  private SegmentedRaftLog newSegmentedRaftLogWithSnapshotIndex(RaftStorage storage, RaftProperties properties,
                                                                LongSupplier getSnapshotIndexFromStateMachine) {
    return SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setStorage(storage)
        .setSnapshotIndexSupplier(getSnapshotIndexFromStateMachine)
        .setProperties(properties)
        .build();
  }

  @BeforeEach
  public void setup() throws Exception {
    storageDir = getTestDir();
    properties = new RaftProperties();
    RaftServerConfigKeys.setStorageDir(properties,  Collections.singletonList(storageDir));
    storage = RaftStorageTestUtils.newRaftStorage(storageDir);
    this.segmentMaxSize =
        RaftServerConfigKeys.Log.segmentSizeMax(properties).getSize();
    this.preallocatedSize =
        RaftServerConfigKeys.Log.preallocatedSize(properties).getSize();
    this.bufferSize =
        RaftServerConfigKeys.Log.writeBufferSize(properties).getSizeInt();
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (storageDir != null) {
      FileUtils.deleteFully(storageDir.getParentFile());
    }
  }

  static Stream<Arguments> metadataRecovery() {
    return Arrays.stream(Option.values()).flatMap(option -> Arrays.stream(Type.values())
        .flatMap(type -> Stream.of(-1L, 2L).map(snapshot -> arguments(option, type, snapshot))));
  }

  @ParameterizedTest
  @MethodSource("metadataRecovery")
  public void testMetadataCommitIndexRecovery(Option option, Type type, long snapshotIndex) throws Exception {
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog(() -> snapshotIndex)) {
      raftLog.open(snapshotIndex, null);
      for (long index = snapshotIndex + 1; index <= 4; index++) {
        raftLog.appendEntry(prepareLogEntry(1, index, null, false)).join();
      }
      assertEquals(5, raftLog.appendMetadata(1, 4));
      JavaUtils.attempt(() -> assertTrue(raftLog.getFlushIndex() >= 5),
          100, HUNDRED_MILLIS, "metadata persisted", LOG);
    }

    RaftServerConfigKeys.Read.setOption(properties, option);
    RaftServerConfigKeys.Read.ReadIndex.setType(properties, type);
    // Existing metadata must follow the recovery policy even when new metadata writes are disabled.
    RaftServerConfigKeys.Log.setLogMetadataEnabled(properties, false);
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog(() -> snapshotIndex)) {
      raftLog.open(snapshotIndex, null);
      final boolean restoreMetadata = option != Option.LINEARIZABLE || type == Type.COMMIT_INDEX;
      assertEquals(restoreMetadata ? 4 : snapshotIndex, raftLog.getLastCommittedIndex());
      assertEquals(snapshotIndex, raftLog.getSnapshotIndex());
      assertEquals(4, raftLog.get(5).getMetadataEntry().getCommitIndex());
      assertEquals(RaftLog.INVALID_LOG_INDEX, raftLog.appendMetadata(1, 4));
    }
  }

  @Test
  public void testCloseWakesUpIdleWorker() throws Exception {
    final AtomicReference<Thread> workerThread = new AtomicReference<>();
    final CountDownLatch workerStarted = new CountDownLatch(1);
    final CountDownLatch runWorker = new CountDownLatch(1);
    final SegmentedRaftLog raftLog = newSegmentedRaftLog();
    CodeInjectionForTesting.put(RUN_WORKER, (localId, remoteId, args) -> {
      workerThread.set(Thread.currentThread());
      workerStarted.countDown();
      try {
        runWorker.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      return true;
    });

    boolean closeInvoked = false;
    try {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      assertTrue(workerStarted.await(FIVE_SECONDS.getDuration(), FIVE_SECONDS.getUnit()));
      runWorker.countDown();

      final long deadline = System.nanoTime() + FIVE_SECONDS.toLong(TimeUnit.NANOSECONDS);
      while (System.nanoTime() < deadline) {
        if (workerThread.get().getState() == Thread.State.TIMED_WAITING) {
          closeInvoked = true;
          Assertions.assertTimeout(Duration.ofMillis(500), raftLog::close);
          return;
        }
        Thread.yield();
      }
      Assertions.fail("The worker did not wait for an I/O task");
    } finally {
      runWorker.countDown();
      CodeInjectionForTesting.remove(RUN_WORKER);
      if (!closeInvoked) {
        raftLog.close();
      }
    }
  }

  private LogEntryProto[] prepareLog(List<SegmentRange> list) throws IOException {
    List<LogEntryProto> entryList = new ArrayList<>();
    for (SegmentRange range : list) {
      final File file = range.getFile(storage);
      final int size = (int) (range.end - range.start + 1);
      LogEntryProto[] entries = new LogEntryProto[size];
      try (SegmentedRaftLogOutputStream out = new SegmentedRaftLogOutputStream(file, false,
          segmentMaxSize, preallocatedSize, ByteBuffer.allocateDirect(bufferSize))) {
        for (int i = 0; i < size; i++) {
          SimpleOperation m = new SimpleOperation("m" + (i + range.start));
          entries[i] = LogProtoUtils.toLogEntryProto(m.getLogEntryContent(), range.term, i + range.start);
          out.write(entries[i]);
        }
      }
      Collections.addAll(entryList, entries);
    }
    return entryList.toArray(new LogEntryProto[entryList.size()]);
  }

  static List<SegmentRange> prepareRanges(int startTerm, int endTerm, int segmentSize,
      long startIndex) {
    List<SegmentRange> list = new ArrayList<>(endTerm - startTerm);
    for (int i = startTerm; i < endTerm; i++) {
      list.add(new SegmentRange(startIndex, startIndex + segmentSize - 1, i,
          i == endTerm - 1));
      startIndex += segmentSize;
    }
    return list;
  }

  private LogEntryProto getLastEntry(SegmentedRaftLog raftLog)
      throws IOException {
    return raftLog.get(raftLog.getLastEntryTermIndex().getIndex());
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testLoadLogSegments(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    // first generate log files
    List<SegmentRange> ranges = prepareRanges(0, 5, 100, 0);
    LogEntryProto[] entries = prepareLog(ranges);

    // create RaftLog object and load log file
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // check if log entries are loaded correctly
      for (LogEntryProto e : entries) {
        LogEntryProto entry = raftLog.get(e.getIndex());
        assertEquals(e, entry);
      }

      final LogEntryHeader[] termIndices = raftLog.getEntries(0, 500);
      LogEntryProto[] entriesFromLog = Arrays.stream(termIndices)
          .map(ti -> {
            try {
              return raftLog.get(ti.getIndex());
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          })
          .toArray(LogEntryProto[]::new);
      Assertions.assertArrayEquals(entries, entriesFromLog);
      assertEquals(entries[entries.length - 1], getLastEntry(raftLog));

      final RatisMetricRegistry metricRegistryForLogWorker = RaftLogMetricsBase.createRegistry(MEMBER_ID);

      final DefaultTimekeeperImpl load = (DefaultTimekeeperImpl) metricRegistryForLogWorker.timer("segmentLoadLatency");
      assertTrue(load.getTimer().getMeanRate() > 0);

      final DefaultTimekeeperImpl read = (DefaultTimekeeperImpl) metricRegistryForLogWorker.timer("readEntryLatency");
      assertTrue(read.getTimer().getMeanRate() > 0);
    }
  }

  static List<LogEntryProto> prepareLogEntries(List<SegmentRange> slist,
      Supplier<String> stringSupplier) {
    List<LogEntryProto> eList = new ArrayList<>();
    for (SegmentRange range : slist) {
      prepareLogEntries(range, stringSupplier, false, eList);
    }
    return eList;
  }

  static List<LogEntryProto> prepareLogEntries(SegmentRange range,
      Supplier<String> stringSupplier, boolean hasStataMachineData, List<LogEntryProto> eList) {
    for(long index = range.start; index <= range.end; index++) {
      eList.add(prepareLogEntry(range.term, index, stringSupplier, hasStataMachineData));
    }
    return eList;
  }

  static LogEntryProto prepareLogEntry(long term, long index, Supplier<String> stringSupplier,
      boolean hasStataMachineData) {
    final SimpleOperation m = stringSupplier == null?
        new SimpleOperation("m" + index, hasStataMachineData):
        new SimpleOperation(stringSupplier.get(), hasStataMachineData);
    return LogProtoUtils.toLogEntryProto(m.getLogEntryContent(), term, index);
  }

  /**
   * Append entry one by one and check if log state is correct.
   */
  @ParameterizedTest
  @MethodSource("data")
  public void testAppendEntry(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    List<SegmentRange> ranges = prepareRanges(0, 5, 200, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // append entries to the raftlog
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // check if the raft log is correct
      checkEntries(raftLog, entries, 0, entries.size());
    }

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      TermIndex lastTermIndex  = raftLog.getLastEntryTermIndex();
      IllegalStateException ex = null;
      try {
        // append entry fails if append entry term is lower than log's last entry term
        raftLog.appendEntry(LogEntryProto.newBuilder(entries.get(0))
            .setTerm(lastTermIndex.getTerm() - 1)
            .setIndex(lastTermIndex.getIndex() + 1).build());
      } catch (IllegalStateException e) {
        ex = e;
      }
      assertTrue(ex.getMessage().contains("term less than RaftLog's last term"));
      try {
        // append entry fails if difference between append entry index and log's last entry index is greater than 1
        raftLog.appendEntry(LogEntryProto.newBuilder(entries.get(0))
            .setTerm(lastTermIndex.getTerm())
            .setIndex(lastTermIndex.getIndex() + 2).build());
      } catch (IllegalStateException e) {
        ex = e;
      }
      assertTrue(ex.getMessage().contains("and RaftLog's last index " + lastTermIndex.getIndex()
          + " (or snapshot index " + raftLog.getSnapshotIndex() + ") is greater than 1"));

      raftLog.onSnapshotInstalled(raftLog.getLastEntryTermIndex().getIndex());
      try {
        // append entry fails if there are no log entries && log's snapshotIndex + 1 < incoming log entry.
        raftLog.appendEntry(LogEntryProto.newBuilder(entries.get(0))
            .setTerm(lastTermIndex.getTerm())
            .setIndex(lastTermIndex.getIndex() + 2).build());
      } catch (IllegalStateException e) {
        ex = e;
      }
      assertTrue(ex.getMessage().contains("Difference between entry index and RaftLog's latest snapshot " +
          "index 999 is greater than 1"));
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testAppendEntryAfterPurge(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    List<SegmentRange> ranges = prepareRanges(0, 5, 200, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    long desiredSnapshotIndex = entries.size() - 2;
    final LongSupplier getSnapshotIndexFromStateMachine = new LongSupplier() {
      private boolean firstCall = true;
      @Override
      public long getAsLong() {
        long index = firstCall ? -1 : desiredSnapshotIndex;
        firstCall = !firstCall;
        return index;
      }
    };

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog(getSnapshotIndexFromStateMachine)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      entries.subList(0, entries.size() - 1).stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);

      raftLog.onSnapshotInstalled(desiredSnapshotIndex);
      // Try appending last entry after snapshot + purge.
      CompletableFuture<Long> appendEntryFuture =
          raftLog.appendEntry(entries.get(entries.size() - 1));
      assertTrue(desiredSnapshotIndex + 1 == appendEntryFuture.get());
    }
  }

  /**
   * Keep appending entries, make sure the rolling is correct.
   */
  @ParameterizedTest
  @MethodSource("data")
  public void testAppendAndRoll(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("16KB"));
    RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("128KB"));

    List<SegmentRange> ranges = prepareRanges(0, 1, 1024, 0);
    final byte[] content = new byte[1024];
    List<LogEntryProto> entries = prepareLogEntries(ranges,
        () -> new String(content));

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // append entries to the raftlog
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // check if the raft log is correct
      checkEntries(raftLog, entries, 0, entries.size());
      assertEquals(9, raftLog.getRaftLogCache().getNumOfSegments());
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testPurgeAfterAppendEntry(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
    RaftServerConfigKeys.Log.setForceSyncNum(properties, 128);

    int startTerm = 0;
    int endTerm = 2;
    int segmentSize = 10;
    long endIndexOfClosedSegment = segmentSize * (endTerm - startTerm - 1);
    long nextStartIndex = segmentSize * (endTerm - startTerm);

    // append entries and roll logSegment for later purge operation
    List<SegmentRange> ranges0 = prepareRanges(startTerm, endTerm, segmentSize, 0);
    List<LogEntryProto> entries0 = prepareLogEntries(ranges0, null);
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      entries0.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    // test the pattern in the task queue of SegmentedRaftLogWorker: (WriteLog, ..., PurgeLog)
    List<SegmentRange> ranges = prepareRanges(endTerm - 1, endTerm, 1, nextStartIndex);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      final CountDownLatch raftLogOpened = new CountDownLatch(1);
      final CountDownLatch tasksAdded = new CountDownLatch(1);

      // inject test code to make the pattern (WriteLog, PurgeLog)
      final ConcurrentLinkedQueue<CompletableFuture<Long>> appendFutures = new ConcurrentLinkedQueue<>();
      final AtomicReference<CompletableFuture<Long>> purgeFuture = new AtomicReference<>();
      final AtomicInteger tasksCount = new AtomicInteger(0);
      CodeInjectionForTesting.put(RUN_WORKER, (localId, remoteId, args) -> {
        // wait for raftLog to be opened
        try {
          if(!raftLogOpened.await(FIVE_SECONDS.getDuration(), FIVE_SECONDS.getUnit())) {
            throw new TimeoutException();
          }
        } catch (InterruptedException | TimeoutException e) {
          LOG.error("an exception occurred", e);
          throw new RuntimeException(e);
        }

        // add WriteLog and PurgeLog tasks
        entries.stream().map(raftLog::appendEntry).forEach(appendFutures::add);
        purgeFuture.set(raftLog.purge(endIndexOfClosedSegment));

        tasksCount.set(((DataBlockingQueue<?>) args[0]).getNumElements());
        tasksAdded.countDown();
        return true;
      });

      // open raftLog
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      raftLogOpened.countDown();

      // wait for all tasks to be added
      if(!tasksAdded.await(FIVE_SECONDS.getDuration(), FIVE_SECONDS.getUnit())) {
        throw new TimeoutException();
      }
      assertEquals(entries.size() + 1, tasksCount.get());

      // check if the purge task is executed
      final Long purged = purgeFuture.get().get();
      LOG.info("purgeIndex = {}, purged = {}", endIndexOfClosedSegment, purged);
      assertEquals(endIndexOfClosedSegment, raftLog.getRaftLogCache().getStartIndex());

      // check if the appendEntry futures are done
      JavaUtils.allOf(appendFutures).get(FIVE_SECONDS.getDuration(), FIVE_SECONDS.getUnit());
    } finally {
      CodeInjectionForTesting.put(RUN_WORKER, (localId, remoteId, args) -> false);
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testTruncate(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    // prepare the log for truncation
    List<SegmentRange> ranges = prepareRanges(0, 5, 200, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // append entries to the raftlog
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    for (long fromIndex = 900; fromIndex >= 0; fromIndex -= 150) {
      testTruncate(entries, fromIndex);
    }
  }

  private void testTruncate(List<LogEntryProto> entries, long fromIndex)
      throws Exception {
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // truncate the log
      raftLog.truncate(fromIndex).join();


      checkEntries(raftLog, entries, 0, (int) fromIndex);
    }

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // check if the raft log is correct
      if (fromIndex > 0) {
        assertEquals(entries.get((int) (fromIndex - 1)),
            getLastEntry(raftLog));
      } else {
        Assertions.assertNull(raftLog.getLastEntryTermIndex());
      }
      checkEntries(raftLog, entries, 0, (int) fromIndex);
    }
  }

  private void checkEntries(RaftLog raftLog, List<LogEntryProto> expected,
      int offset, int size) throws IOException {
    if (size > 0) {
      for (int i = offset; i < size + offset; i++) {
        LogEntryProto entry = raftLog.get(expected.get(i).getIndex());
        assertEquals(expected.get(i), entry);
      }
      final LogEntryHeader[] termIndices = raftLog.getEntries(
          expected.get(offset).getIndex(),
          expected.get(offset + size - 1).getIndex() + 1);
      LogEntryProto[] entriesFromLog = Arrays.stream(termIndices)
          .map(ti -> {
            try {
              return raftLog.get(ti.getIndex());
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          })
          .toArray(LogEntryProto[]::new);
      LogEntryProto[] expectedArray = expected.subList(offset, offset + size)
          .stream().toArray(LogEntryProto[]::new);
      Assertions.assertArrayEquals(expectedArray, entriesFromLog);
    }
  }

  private void checkFailedEntries(List<LogEntryProto> entries, long fromIndex, RetryCache retryCache) {
    for (int i = 0; i < entries.size(); i++) {
      if (i < fromIndex) {
        RetryCacheTestUtil.assertFailure(retryCache, entries.get(i), false);
      } else {
        RetryCacheTestUtil.assertFailure(retryCache, entries.get(i), true);
      }
    }
  }

  @Test
  public void testPurgeOnOpenSegment() throws Exception {
    int startTerm = 0;
    int endTerm = 5;
    int segmentSize = 200;
    long beginIndexOfOpenSegment = segmentSize * (endTerm - startTerm - 1);
    long expectedIndex = segmentSize * (endTerm - startTerm - 1);
    long purgePreservation = 0L;
    purgeAndVerify(startTerm, endTerm, segmentSize, 1, beginIndexOfOpenSegment, expectedIndex);
  }

  @Test
  public void testPurgeOnClosedSegments() throws Exception {
    int startTerm = 0;
    int endTerm = 5;
    int segmentSize = 200;
    long endIndexOfClosedSegment = segmentSize * (endTerm - startTerm - 1) - 1;
    long expectedIndex = segmentSize * (endTerm - startTerm - 1);
    purgeAndVerify(startTerm, endTerm, segmentSize, 1, endIndexOfClosedSegment, expectedIndex);
  }

  @Test
  public void testPurgeLogMetric() throws Exception {
    int startTerm = 0;
    int endTerm = 5;
    int segmentSize = 200;
    long endIndexOfClosedSegment = segmentSize * (endTerm - startTerm - 1) - 1;
    long expectedIndex = segmentSize * (endTerm - startTerm - 1);
    final RatisMetricRegistry metricRegistryForLogWorker = RaftLogMetricsBase.createRegistry(MEMBER_ID);
    purgeAndVerify(startTerm, endTerm, segmentSize, 1, endIndexOfClosedSegment, expectedIndex);
    final DefaultTimekeeperImpl purge = (DefaultTimekeeperImpl) metricRegistryForLogWorker.timer("purgeLog");
    assertTrue(purge.getTimer().getCount() > 0);
  }

  @Test
  public void testPurgeOnClosedSegmentsWithPurgeGap() throws Exception {
    int startTerm = 0;
    int endTerm = 5;
    int segmentSize = 200;
    long endIndexOfClosedSegment = segmentSize * (endTerm - startTerm - 1) - 1;
    long expectedIndex = RaftLog.LEAST_VALID_LOG_INDEX;
    purgeAndVerify(startTerm, endTerm, segmentSize, 1000, endIndexOfClosedSegment, expectedIndex);
  }

  @Test
  public void testPurgeWithLargePurgePreservationAndSmallPurgeGap() throws Exception {
    int startTerm = 0;
    int endTerm = 5;
    int segmentSize = 200;
    long endIndex = segmentSize * (endTerm - startTerm) - 1;
    // start index is set so that the suggested index will not be negative, which will not trigger any purge
    long startIndex = 200;
    // purge preservation is larger than the total size of the log entries
    // which causes suggested index to be lower than the start index
    long purgePreservation = (segmentSize * (endTerm - startTerm )) + 100;
    // if the suggested index is lower than the start index due to the purge preservation, we should not purge anything
    purgeAndVerify(startTerm, endTerm, segmentSize, 1, endIndex, startIndex, startIndex, purgePreservation);
  }

  private void purgeAndVerify(int startTerm, int endTerm, int segmentSize, int purgeGap, long purgeIndex,
                              long expectedIndex) throws Exception {
    purgeAndVerify(startTerm, endTerm, segmentSize, purgeGap, purgeIndex, expectedIndex, 0, 0);
  }

  private void purgeAndVerify(int startTerm, int endTerm, int segmentSize, int purgeGap, long purgeIndex,
      long expectedIndex, long startIndex, long purgePreservation) throws Exception {
    List<SegmentRange> ranges = prepareRanges(startTerm, endTerm, segmentSize, startIndex);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    final RaftProperties p = new RaftProperties();
    RaftServerConfigKeys.Log.setPurgeGap(p, purgeGap);
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(p, purgePreservation);
    try (SegmentedRaftLog raftLog = newSegmentedRaftLogWithSnapshotIndex(storage, p, () -> startIndex - 1)) {
      raftLog.open(startIndex - 1, null);
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
      final CompletableFuture<Long> f = raftLog.purge(purgeIndex);
      final Long purged = f.get();
      LOG.info("purgeIndex = {}, purged = {}", purgeIndex, purged);
      assertEquals(expectedIndex, raftLog.getRaftLogCache().getStartIndex());
    }
  }

  /**
   * Test append with inconsistent entries
   */
  @ParameterizedTest
  @MethodSource("data")
  public void testAppendEntriesWithInconsistency(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    // prepare the log for truncation
    List<SegmentRange> ranges = prepareRanges(0, 5, 200, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    final RetryCache retryCache = RetryCacheTestUtil.createRetryCache();
    try (SegmentedRaftLog raftLog =
             RetryCacheTestUtil.newSegmentedRaftLog(MEMBER_ID, retryCache, storage, properties)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      entries.forEach(entry -> RetryCacheTestUtil.createEntry(retryCache, entry));
      // append entries to the raftlog
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    // append entries whose first 100 entries are the same with existing log,
    // and the next 100 are with different term
    SegmentRange r1 = new SegmentRange(550, 599, 2, false);
    SegmentRange r2 = new SegmentRange(600, 649, 3, false);
    SegmentRange r3 = new SegmentRange(650, 749, 10, false);
    List<LogEntryProto> newEntries = prepareLogEntries(
        Arrays.asList(r1, r2, r3), null);

    try (SegmentedRaftLog raftLog =
             RetryCacheTestUtil.newSegmentedRaftLog(MEMBER_ID, retryCache, storage, properties)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      LOG.info("newEntries[0] = {}", newEntries.get(0));
      final int last = newEntries.size() - 1;
      LOG.info("newEntries[{}] = {}", last, newEntries.get(last));
      raftLog.append(newEntries).forEach(CompletableFuture::join);

      checkFailedEntries(entries, 650, retryCache);
      checkEntries(raftLog, entries, 0, 650);
      checkEntries(raftLog, newEntries, 100, 100);
      assertEquals(newEntries.get(newEntries.size() - 1),
          getLastEntry(raftLog));
      assertEquals(newEntries.get(newEntries.size() - 1).getIndex(),
          raftLog.getFlushIndex());
    }

    // load the raftlog again and check
    try (SegmentedRaftLog raftLog =
             RetryCacheTestUtil.newSegmentedRaftLog(MEMBER_ID, retryCache, storage, properties)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      checkEntries(raftLog, entries, 0, 650);
      checkEntries(raftLog, newEntries, 100, 100);
      assertEquals(newEntries.get(newEntries.size() - 1),
          getLastEntry(raftLog));
      assertEquals(newEntries.get(newEntries.size() - 1).getIndex(),
          raftLog.getFlushIndex());

      SegmentedRaftLogCache cache = raftLog.getRaftLogCache();
      assertEquals(5, cache.getNumOfSegments());
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testAppendEntriesWithGap(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    // prepare the log for truncation
    List<SegmentRange> ranges = prepareRanges(0, 5, 200, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    final RetryCache retryCache = RetryCacheTestUtil.createRetryCache();
    try (SegmentedRaftLog raftLog =
             RetryCacheTestUtil.newSegmentedRaftLog(MEMBER_ID, retryCache, storage, properties)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      entries.forEach(entry -> RetryCacheTestUtil.createEntry(retryCache, entry));
      // append entries to the raftlog
      entries.stream().map(raftLog::appendEntry).forEach(CompletableFuture::join);
    }

    long lastIndex = ranges.get(ranges.size() - 1).end;
    long snapshotIndex = lastIndex + 100;
    LogEntryProto entryProto = prepareLogEntry(4, snapshotIndex + 1, null, false);
    final LongSupplier getSnapshotIndexFromStateMachine = new LongSupplier() {
      @Override
      public long getAsLong() {
        return snapshotIndex;
      }
    };
    try (SegmentedRaftLog raftLog = newSegmentedRaftLog(getSnapshotIndexFromStateMachine)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // Assert the wrapped exception
      IllegalStateException exception = assertThrows(IllegalStateException.class,
          () -> raftLog.appendEntry(entryProto));
      // Assert the original cause
      assertTrue(exception.getMessage().contains("gap between entries"));
    }

    // load the raftlog again and check
    try (SegmentedRaftLog raftLog =
             RetryCacheTestUtil.newSegmentedRaftLog(MEMBER_ID, retryCache, storage, properties)) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      Assertions.assertEquals(lastIndex, raftLog.getRaftLogCache().getEndIndex());
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testSegmentedRaftLogStateMachineData(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    final SegmentRange range = new SegmentRange(0, 10, 1, true);
    final List<LogEntryProto> entries = prepareLogEntries(range, null, true, new ArrayList<>());

    final SimpleStateMachine4Testing sm = new SimpleStateMachine4Testing();
    try (SegmentedRaftLog raftLog = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setStateMachine(sm)
        .setStorage(storage)
        .setProperties(properties)
        .build()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);

      int next = 0;
      long flush = -1;
      assertIndices(raftLog, flush, next);
      raftLog.appendEntry(entries.get(next++));
      assertIndices(raftLog, flush, next);
      raftLog.appendEntry(entries.get(next++));
      assertIndices(raftLog, flush, next);
      raftLog.appendEntry(entries.get(next++));
      assertIndicesMultipleAttempts(raftLog, flush += 3, next);

      sm.blockFlushStateMachineData();
      raftLog.appendEntry(entries.get(next++));

      sm.blockWriteStateMachineData();
      final Thread t = startAppendEntryThread(raftLog, entries.get(next++));
      TimeUnit.SECONDS.sleep(1);
      assertTrue(t.isAlive());
      sm.unblockWriteStateMachineData();

      assertIndices(raftLog, flush, next);
      TimeUnit.SECONDS.sleep(1);
      assertIndices(raftLog, flush, next);
      sm.unblockFlushStateMachineData();
      assertIndicesMultipleAttempts(raftLog, flush + 2, next);

      t.join();
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testServerShutdownOnTimeoutIOException(Boolean useAsyncFlush, Boolean smSyncFlush) throws Throwable {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, true);
    final TimeDuration syncTimeout = TimeDuration.valueOf(100, TimeUnit.MILLISECONDS);
    RaftServerConfigKeys.Log.StateMachineData.setSyncTimeout(properties, syncTimeout);
    final int numRetries = 2;
    RaftServerConfigKeys.Log.StateMachineData.setSyncTimeoutRetry(properties, numRetries);

    final LogEntryProto entry = prepareLogEntry(0, 0, null, true);
    final StateMachine sm = new BaseStateMachine() {
      @Override
      public CompletableFuture<Void> write(LogEntryProto entry) {
        getLifeCycle().transition(LifeCycle.State.STARTING);
        getLifeCycle().transition(LifeCycle.State.RUNNING);

        return new CompletableFuture<>(); // the future never completes
      }

      @Override
      public void notifyLogFailed(Throwable cause, LogEntryProto entry) {
        LOG.info("Test StateMachine: Ratis log failed notification received as expected.", cause);

        LOG.info("Test StateMachine: Transition to PAUSED state.");
        Assertions.assertNotNull(entry);

        getLifeCycle().transition(LifeCycle.State.PAUSING);
        getLifeCycle().transition(LifeCycle.State.PAUSED);
      }
    };

    ExecutionException ex;
    try (SegmentedRaftLog raftLog = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setStateMachine(sm)
        .setStorage(storage)
        .setProperties(properties)
        .build()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // SegmentedRaftLogWorker should catch TimeoutIOException
      CompletableFuture<Long> f = raftLog.appendEntry(entry);
      // Wait for async writeStateMachineData to finish
      ex = assertThrows(ExecutionException.class, f::get);
    }
    Assertions.assertSame(LifeCycle.State.PAUSED, sm.getLifeCycleState());
    Assertions.assertInstanceOf(TimeoutIOException.class, ex.getCause());
  }

  @ParameterizedTest
  @CsvSource({"0, false", "0, true", "3, false", "3, true"})
  public void testSnapshotPreservesQueuedWrite(long snapshotIndex, boolean asyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, asyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, true);
    final CountDownLatch flushing = new CountDownLatch(1);
    final CompletableFuture<Void> release = new CompletableFuture<>();
    final StateMachine sm = new BaseStateMachine() {
      @Override
      public CompletableFuture<Void> flush(long index) {
        flushing.countDown();
        return release;
      }
    };
    try (SegmentedRaftLog log = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID).setStorage(storage).setProperties(properties).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      try {
        // Block the worker on entry 0 so entry 1 is still queued when the snapshot arrives.
        final CompletableFuture<Long> first = log.appendEntry(prepareLogEntry(1, 0, null, false));
        assertTrue(flushing.await(5, TimeUnit.SECONDS));
        final CompletableFuture<Long> queued = log.appendEntry(prepareLogEntry(1, 1, null, false));
        final CompletableFuture<Long> installed = log.onSnapshotInstalled(snapshotIndex);
        assertFalse(installed.isDone());
        release.complete(null);
        assertEquals(0L, first.get(5, TimeUnit.SECONDS));
        assertEquals(1L, queued.get(5, TimeUnit.SECONDS));
        installed.get(5, TimeUnit.SECONDS);
      } finally {
        release.complete(null);
      }
      final long next = Math.max(1, snapshotIndex) + 1;
      assertEquals(next, log.appendEntry(prepareLogEntry(1, next, null, false)).get(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testSnapshotCompletesCoveredAsyncWrites() throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, true);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, false);
    RaftServerConfigKeys.Log.setForceSyncNum(properties, 1);
    final CompletableFuture<Void> flush0 = new CompletableFuture<>();
    final CompletableFuture<Void> flush1 = new CompletableFuture<>();
    final StateMachine sm = new BaseStateMachine() {
      @Override
      public CompletableFuture<Void> flush(long index) {
        return index == 0 ? flush0 : flush1;
      }
    };
    try (SegmentedRaftLog log = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID).setStorage(storage).setProperties(properties).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      try {
        final CompletableFuture<Long> first = log.appendEntry(prepareLogEntry(1, 0, null, false));
        final CompletableFuture<Long> second = log.appendEntry(prepareLogEntry(1, 1, null, false));

        // Keep the segment open so only the snapshot can complete the first write.
        log.onSnapshotInstalled(0).get(5, TimeUnit.SECONDS);
        assertEquals(0L, first.get(5, TimeUnit.SECONDS));
        assertFalse(second.isDone());
        assertEquals(0L, log.getFlushIndex());

        flush1.complete(null);
        assertEquals(1L, second.get(5, TimeUnit.SECONDS));
        // The late callback for the covered entry must not move the flush index back.
        flush0.complete(null);
        assertEquals(1L, log.getFlushIndex());
      } finally {
        flush0.complete(null);
        flush1.complete(null);
      }
    }
  }

  @Test
  public void testPurgeFailureDoesNotPreventAppend() throws Exception {
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, 0);
    try (SegmentedRaftLog log = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID).setStorage(storage).setProperties(properties)
        .setStateMachine(new BaseStateMachine()).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      log.appendEntry(prepareLogEntry(1, 0, null, false)).get(5, TimeUnit.SECONDS);
      log.appendEntry(prepareLogEntry(2, 1, null, false)).get(5, TimeUnit.SECONDS);

      // The term change closed the first segment. Remove its file so that the worker's delete fails.
      FileUtils.deleteFile(LogSegmentStartEnd.valueOf(0L, 0L).getFile(storage));
      final CompletableFuture<Long> purge = log.purge(0);
      final ExecutionException ex = assertThrows(ExecutionException.class, () -> purge.get(5, TimeUnit.SECONDS));
      Assertions.assertInstanceOf(IOException.class, ex.getCause());
      assertEquals(2L, log.appendEntry(prepareLogEntry(2, 2, null, false)).get(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testSnapshotAfterFailedWrite() throws Exception {
    final IOException failure = new IOException("Failed to flush entry 1");
    final StateMachine sm = new BaseStateMachine() {
      @Override
      public CompletableFuture<Void> flush(long index) {
        return index == 1 ? JavaUtils.completeExceptionally(failure) : CompletableFuture.completedFuture(null);
      }
    };
    try (SegmentedRaftLog log = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID).setStorage(storage).setProperties(properties).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      log.appendEntry(prepareLogEntry(1, 0, null, false)).get(5, TimeUnit.SECONDS);
      final CompletableFuture<Long> write = log.appendEntry(prepareLogEntry(1, 1, null, false));
      Assertions.assertSame(failure, assertThrows(ExecutionException.class, () -> write.get(5, TimeUnit.SECONDS))
          .getCause());

      // A snapshot below the failed write must not hide the earlier I/O failure.
      final CompletableFuture<Long> install = log.onSnapshotInstalled(0);
      final ExecutionException ex = assertThrows(ExecutionException.class, () -> install.get(5, TimeUnit.SECONDS));
      Assertions.assertSame(failure, ex.getCause().getCause());
    }
  }

  @Test
  public void testFirstLogEntryShouldWaitForFlush() throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, true);
    RaftServerConfigKeys.Log.setForceSyncNum(properties, 1);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, false);

    final StateMachine sm = mock(StateMachine.class);
    final StateMachine.DataApi data = mock(StateMachine.DataApi.class);
    final CompletableFuture<Void> flush0 = new CompletableFuture<>();
    final CompletableFuture<Void> flush1 = new CompletableFuture<>();
    when(sm.data()).thenReturn(data);
    // Each async log flush waits for its corresponding state machine flush.
    when(data.flush(0L)).thenReturn(flush0);
    when(data.flush(1L)).thenReturn(flush1);

    try (SegmentedRaftLog raftLog = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setStateMachine(sm)
        .setStorage(storage)
        .setProperties(properties)
        .build()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);

      try {
        // Neither entry carries state machine data, so the worker skips data.write() but still calls data.flush().
        final CompletableFuture<Long> f0 = raftLog.appendEntry(prepareLogEntry(0, 0, null, false));
        final CompletableFuture<Long> f1 = raftLog.appendEntry(prepareLogEntry(0, 1, null, false));

        // A call to flush(1) confirms that the worker has already called done() for entry 0.
        verify(data, timeout(5000)).flush(1L);
        assertEquals(RaftLog.INVALID_LOG_INDEX, raftLog.getFlushIndex());
        assertFalse(f0.isDone(), "The first log entry should not complete before flush");

        flush0.complete(null);
        assertEquals(0L, f0.get(5, TimeUnit.SECONDS));
        assertEquals(0L, raftLog.getFlushIndex());

        flush1.complete(null);
        assertEquals(1L, f1.get(5, TimeUnit.SECONDS));
        assertEquals(1L, raftLog.getFlushIndex());
      } finally {
        flush0.complete(null);
        flush1.complete(null);
      }
    }
  }

  private SegmentedRaftLog.Builder newAsyncLogBuilder(int forceSyncNum) {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, true);
    RaftServerConfigKeys.Log.setForceSyncNum(properties, forceSyncNum);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, false);
    return SegmentedRaftLog.newBuilder().setMemberId(MEMBER_ID).setStorage(storage).setProperties(properties);
  }

  @ParameterizedTest
  @CsvSource({"false, -1", "true, -1", "false, 0", "true, 0", "false, 1", "true, 1"})
  public void testAsyncFlushCompletionOrder(boolean rollSegment, int failedIndex) throws Exception {
    final RaftServer.Division server = mock(RaftServer.Division.class);
    final CompletableFuture<Void> first = new CompletableFuture<>();
    final IOException failure = new IOException("Failed flush at index " + failedIndex);
    final CompletableFuture<Void> second = failedIndex == 1
        ? JavaUtils.completeExceptionally(failure) : CompletableFuture.completedFuture(null);
    final AtomicReference<Thread> worker = new AtomicReference<>();
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(0L)).thenAnswer(invocation -> {
      worker.set(Thread.currentThread());
      return first;
    });
    when(sm.flush(1L)).thenReturn(second);
    try (SegmentedRaftLog log = newAsyncLogBuilder(1).setServer(server).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      final DefaultTimekeeperImpl sync = (DefaultTimekeeperImpl) log.getRaftLogMetrics().getSyncTimer();
      final long initialCount = sync.getTimer().getCount();
      try {
        final CompletableFuture<Long> f0 = log.appendEntry(prepareLogEntry(0, 0, null, false));
        final CompletableFuture<Long> f1 = log.appendEntry(prepareLogEntry(rollSegment ? 1 : 0, 1, null, false));
        // Only the second flush can finish while the first state machine flush is outstanding.
        JavaUtils.attempt(() -> assertEquals(initialCount + 1, sync.getTimer().getCount()),
            50, HUNDRED_MILLIS, "wait for the second flush", LOG);
        assertEquals(RaftLog.INVALID_LOG_INDEX, log.getFlushIndex());
        assertFalse(f0.isDone());
        assertFalse(f1.isDone());
        if (failedIndex == 0) {
          first.completeExceptionally(failure);
          assertThrows(ExecutionException.class, () -> f0.get(5, TimeUnit.SECONDS));
        } else {
          final CompletableFuture<Thread> thread = f0.thenApply(i -> {
            assertEquals(0L, log.getFlushIndex());
            return Thread.currentThread();
          });
          first.complete(null);
          Assertions.assertSame(worker.get(), thread.get(5, TimeUnit.SECONDS));
        }
        if (failedIndex >= 0) {
          final ExecutionException ex = assertThrows(ExecutionException.class, () -> f1.get(5, TimeUnit.SECONDS));
          Assertions.assertSame(failure, ex.getCause().getCause());
          assertEquals(failedIndex - 1L, log.getFlushIndex());
          verify(server, timeout(5000)).close();
        } else {
          assertEquals(1L, f1.get(5, TimeUnit.SECONDS));
          assertEquals(1L, log.getFlushIndex());
        }
      } finally {
        first.complete(null);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDiscardedFlushFailure(boolean snapshot) throws Exception {
    final CompletableFuture<Void> old = new CompletableFuture<>();
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(0L)).thenReturn(old).thenReturn(CompletableFuture.completedFuture(null));
    try (SegmentedRaftLog log = newAsyncLogBuilder(1).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      final CompletableFuture<Long> write = log.appendEntry(prepareLogEntry(1, 0, null, false));
      if (snapshot) {
        log.onSnapshotInstalled(0).get(5, TimeUnit.SECONDS);
        assertEquals(0L, write.get(5, TimeUnit.SECONDS));
      } else {
        log.truncate(0).get(5, TimeUnit.SECONDS);
        assertTrue(write.isCompletedExceptionally());
      }

      old.completeExceptionally(new IOException("Discarded flush"));
      final long next = snapshot ? 1 : 0;
      assertEquals(next, log.appendEntry(prepareLogEntry(2, next, null, false)).get(5, TimeUnit.SECONDS));
      assertEquals(next, log.getFlushIndex());
    }
  }

  @Test
  public void testAsyncFlushWithFullQueue() throws Exception {
    RaftServerConfigKeys.Log.setQueueElementLimit(properties, 1);
    final CompletableFuture<Void> first = new CompletableFuture<>();
    final CompletableFuture<Void> release = new CompletableFuture<>();
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(0L)).thenReturn(first);
    when(sm.flush(1L)).thenAnswer(invocation -> {
      release.join();
      return release;
    });
    final RaftGroupMemberId memberId = RaftGroupMemberId.valueOf(PEER_ID, RaftGroupId.randomId());
    try (SegmentedRaftLog log = newAsyncLogBuilder(1).setMemberId(memberId).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      final RatisMetricRegistryImpl registry = (RatisMetricRegistryImpl) log.getRaftLogMetrics().getRegistry();
      final Gauge<?> pendingWrites = (Gauge<?>) registry.get(RAFT_LOG_WORKER_QUEUE_SIZE);
      try {
        final CompletableFuture<Long> f0 = log.appendEntry(prepareLogEntry(0, 0, null, false));
        // Rolling closes the first file, so only the state machine flush remains.
        final CompletableFuture<Long> f1 = log.appendEntry(prepareLogEntry(1, 1, null, false));
        verify(sm, timeout(5000)).flush(1L);
        final CompletableFuture<Long> f2 = log.appendEntry(prepareLogEntry(1, 2, null, false));
        // The only queue slot is occupied and the worker cannot consume it yet.
        CompletableFuture.runAsync(() -> first.complete(null)).get(5, TimeUnit.SECONDS);
        assertFalse(f0.isDone());
        assertEquals(1, pendingWrites.getValue());
        release.complete(null);
        CompletableFuture.allOf(f0, f1, f2).get(5, TimeUnit.SECONDS);
        assertEquals(0, pendingWrites.getValue());
        assertEquals(2L, log.getFlushIndex());
      } finally {
        release.complete(null);
        first.complete(null);
      }
    }
  }

  @Test
  public void testAsyncFlushBatchWhilePreviousFlushPending() throws Exception {
    final CompletableFuture<Void> first = new CompletableFuture<>();
    final CompletableFuture<Void> release = new CompletableFuture<>();
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(0L)).thenAnswer(invocation -> {
      release.join();
      return first;
    });
    try (SegmentedRaftLog log = newAsyncLogBuilder(2).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      try {
        log.appendEntry(prepareLogEntry(0, 0, null, false));
        verify(sm, timeout(5000)).flush(0L);
        // Queue two full batches and a single trailing entry before the worker resumes.
        for (int i = 1; i < 5; i++) {
          log.appendEntry(prepareLogEntry(0, i, null, false));
        }
        final CompletableFuture<Long> tail = log.appendEntry(prepareLogEntry(0, 5, null, false));
        release.complete(null);
        verify(sm, timeout(5000)).flush(5L);
        final ArgumentCaptor<Long> batches = ArgumentCaptor.forClass(Long.class);
        verify(sm, times(4)).flush(batches.capture());
        assertEquals(Arrays.asList(0L, 2L, 4L, 5L), batches.getAllValues());
        first.complete(null);
        assertEquals(5L, tail.get(5, TimeUnit.SECONDS));
      } finally {
        release.complete(null);
        first.complete(null);
      }
    }
  }

  @Test
  public void testAsyncFlushAcrossTruncate() throws Exception {
    final CompletableFuture<Void> start = new CompletableFuture<>();
    final CompletableFuture<Void> original = new CompletableFuture<>();
    final CompletableFuture<Void> replacement = new CompletableFuture<>();
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(1L)).thenReturn(original).thenReturn(replacement);
    CodeInjectionForTesting.put(RUN_WORKER, (localId, remoteId, args) -> {
      start.join();
      return false;
    });
    try (SegmentedRaftLog log = newAsyncLogBuilder(2).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      try {
        // Force the retained and truncated entries into the same flush batch.
        final CompletableFuture<Long> retained = log.appendEntry(prepareLogEntry(0, 0, null, false));
        final CompletableFuture<Long> removed = log.appendEntry(prepareLogEntry(0, 1, null, false));
        start.complete(null);
        log.truncate(1).get(5, TimeUnit.SECONDS);
        verify(sm).flush(1L);
        assertFalse(retained.isDone());
        final ExecutionException ex = assertThrows(ExecutionException.class, () -> removed.get(5, TimeUnit.SECONDS));
        Assertions.assertInstanceOf(LogEntryTruncatedException.class, ex.getCause());
        final CompletableFuture<Long> next = log.appendEntry(prepareLogEntry(1, 1, null, false));
        verify(sm, timeout(5000).times(2)).flush(1L);
        original.complete(null);
        assertEquals(0L, retained.get(5, TimeUnit.SECONDS));
        assertEquals(0L, log.getFlushIndex());
        assertFalse(next.isDone());
        replacement.complete(null);
        assertEquals(1L, next.get(5, TimeUnit.SECONDS));
      } finally {
        start.complete(null);
        original.complete(null);
        replacement.complete(null);
      }
    } finally {
      CodeInjectionForTesting.remove(RUN_WORKER);
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testTruncatePendingLeaderWrite(boolean singleSlotQueue, boolean failTruncate) throws Exception {
    if (singleSlotQueue) {
      RaftServerConfigKeys.Log.setQueueElementLimit(properties, 1);
    }

    final CompletableFuture<Void> oldFlush = new CompletableFuture<>();
    final IOException failure = new IOException("Failed to truncate the old leader entry");
    final BaseStateMachine sm = spy(new BaseStateMachine());
    when(sm.flush(1L)).thenReturn(oldFlush).thenReturn(CompletableFuture.completedFuture(null));
    if (failTruncate) {
      when(sm.truncate(1L)).thenReturn(JavaUtils.completeExceptionally(failure));
    }
    try (SegmentedRaftLog log = newAsyncLogBuilder(1).setStateMachine(sm).build()) {
      log.open(RaftLog.INVALID_LOG_INDEX, null);
      try {
        log.appendEntry(prepareLogEntry(1, 0, null, false)).get(5, TimeUnit.SECONDS);
        // Use the leader path so the write has the error callback registered by RaftLogBase.
        final RaftClientRequest request = RaftClientRequest.newBuilder()
            .setClientId(ClientId.randomId()).setServerId(PEER_ID).setGroupId(GROUP_ID)
            .setCallId(1).setType(RaftClientRequest.writeRequestType()).setMessage(Message.valueOf("old")).build();
        assertEquals(1L, log.append(1, sm.startTransaction(request)));
        verify(sm, timeout(5000)).flush(1L);

        // The follower holds the write lock while enqueueing the replacement. With one slot,
        // StartLogSegment fills the queue and the worker must finish truncation without taking that lock.
        final LogEntryProto replacement = prepareLogEntry(2, 1, null, false);
        final List<CompletableFuture<Long>> writes = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5),
            () -> log.append(Collections.singletonList(replacement)));
        if (failTruncate) {
          // The first future reports the truncation failure. The old leader's callback must close the log.
          final ExecutionException ex = assertThrows(ExecutionException.class,
              () -> writes.get(0).get(5, TimeUnit.SECONDS));
          Assertions.assertSame(failure, ex.getCause());
          JavaUtils.attempt(() -> assertFalse(log.isOpened()), 50, HUNDRED_MILLIS, "wait for log close", LOG);
        } else {
          JavaUtils.allOf(writes).get(5, TimeUnit.SECONDS);
          assertTrue(log.isOpened());
          assertEquals(1L, log.getFlushIndex());
          assertEquals(TermIndex.valueOf(2, 1), log.getLastEntryTermIndex());
        }
      } finally {
        oldFlush.complete(null);
      }
    }
  }

  @Test
  public void testAsyncFlushFailure() throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, true);
    RaftServerConfigKeys.Log.setForceSyncNum(properties, 1);
    final AtomicInteger commitUpdates = new AtomicInteger();
    final RaftServer.Division server = mock(RaftServer.Division.class);

    try (SegmentedRaftLog raftLog = SegmentedRaftLog.newBuilder()
        .setMemberId(MEMBER_ID)
        .setServer(server)
        .setSubmitUpdateCommitEvent(commitUpdates::incrementAndGet)
        .setStorage(storage)
        .setProperties(properties)
        .build()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      raftLog.appendEntry(prepareLogEntry(0, 0, null, false));
      JavaUtils.attemptRepeatedly(() -> {
        assertEquals(0, raftLog.getFlushIndex());
        return null;
      }, 10, HUNDRED_MILLIS, "initial async flush", LOG);
      commitUpdates.set(0);

      CodeInjectionForTesting.put(FILE_CHANNEL_FORCE, (localId, remoteId, args) -> true);
      try {
        raftLog.appendEntry(prepareLogEntry(0, 1, null, false));

        JavaUtils.attemptRepeatedly(() -> {
          verify(server).close();
          assertEquals(0, raftLog.getFlushIndex());
          assertEquals(0, commitUpdates.get());
          return null;
        }, 10, HUNDRED_MILLIS, "async flush failure", LOG);
      } finally {
        CodeInjectionForTesting.remove(FILE_CHANNEL_FORCE);
      }
    }
  }

  static Thread startAppendEntryThread(RaftLog raftLog, LogEntryProto entry) {
    final Thread t = new Thread(() -> {
      try {
        raftLog.appendEntry(entry).get();
      } catch (Throwable e) {
        // just ignore
      }
    });
    t.start();
    return t;
  }

  void assertIndices(RaftLog raftLog, long expectedFlushIndex, long expectedNextIndex) {
    LOG.info("assert expectedFlushIndex={}", expectedFlushIndex);
    assertEquals(expectedFlushIndex, raftLog.getFlushIndex());
    LOG.info("assert expectedNextIndex={}", expectedNextIndex);
    assertEquals(expectedNextIndex, raftLog.getNextIndex());
  }

  void assertIndicesMultipleAttempts(RaftLog raftLog, long expectedFlushIndex, long expectedNextIndex)
      throws Exception {
    JavaUtils.attempt(() -> assertIndices(raftLog, expectedFlushIndex, expectedNextIndex),
        10, HUNDRED_MILLIS, "assertIndices", LOG);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testAsyncFlushPerf1(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    List<SegmentRange> ranges = prepareRanges(0, 50, 20000, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // append entries to the raftlog
      List<List<CompletableFuture<Long>>> futures = new ArrayList<>();
      long start = System.nanoTime();
      for (int i = 0; i < entries.size(); i += 5) {
        // call append API
        futures.add(raftLog.append(Arrays.asList(
            entries.get(i), entries.get(i + 1), entries.get(i + 2), entries.get(i + 3), entries.get(i + 4))));
      }
      for (List<CompletableFuture<Long>> futureList: futures) {
        futureList.forEach(CompletableFuture::join);
      }
      System.out.println(entries.size() + " appendEntry finished in " + (System.nanoTime() - start) +
          " ns with asyncFlush " + useAsyncFlush);
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testAsyncFlushPerf2(Boolean useAsyncFlush, Boolean smSyncFlush) throws Exception {
    RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, useAsyncFlush);
    RaftServerConfigKeys.Log.StateMachineData.setSync(properties, smSyncFlush);
    List<SegmentRange> ranges = prepareRanges(0, 50, 20000, 0);
    List<LogEntryProto> entries = prepareLogEntries(ranges, null);

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      // append entries to the raftlog
      List<CompletableFuture<Long>> futures = new ArrayList<>();
      long start = System.nanoTime();
      for (int i = 0; i < entries.size(); i++) {
        // call appendEntry API
        futures.add(raftLog.appendEntry(entries.get(i)));
      }
      for (CompletableFuture<Long> futureList: futures) {
        futureList.join();
      }
      System.out.println(entries.size() + " appendEntry finished in " + (System.nanoTime() - start) +
          " ns with asyncFlush " + useAsyncFlush);
    }
  }

  public static final Logger LOG = LoggerFactory.getLogger(TestSegmentedRaftLog.class);
  @Test
  public void testConcurrentGetDuringAppend() throws Exception {
    RaftServerConfigKeys.Log.setReadLockEnabled(properties, false);
    final CountDownLatch injectionPaused = new CountDownLatch(1);
    final CountDownLatch readerCanProceed = new CountDownLatch(1);
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final AtomicReference<LogEntryProto> readEntry = new AtomicReference<>();

    final CodeInjectionForTesting.Code code = (localId, remoteId, args) -> {
      // in log worker thread, holding write lock
      injectionPaused.countDown();
      try {
        if (!readerCanProceed.await(5, TimeUnit.SECONDS)) {
          error.set(new TimeoutException("The reader thread did not start in time."));
        }
      } catch (InterruptedException e) {
        error.set(e);
      }
      return true;
    };

    try (SegmentedRaftLog raftLog = newSegmentedRaftLog()) {
      CodeInjectionForTesting.put(LogSegment.APPEND_RECORD, code);
      raftLog.open(RaftLog.INVALID_LOG_INDEX, null);
      final LogEntryProto newEntry = prepareLogEntry(1, 0, () -> "newEntry", false);

      // Run appendEntry asynchronously.
      final Thread appender = new Thread(() -> {
        raftLog.appendEntry(newEntry).join();
      });
      appender.start();

      // Wait until the append operation is paused at the injection point.
      Assertions.assertTrue(injectionPaused.await(5, TimeUnit.SECONDS), "Injection point was not hit.");

      // Start a new reader thread to call get().
      // This thread will block until the write lock is released.
      final Thread reader = new Thread(() -> {
        try {
          readEntry.set(raftLog.get(newEntry.getIndex()));
          Assertions.assertNull(readEntry.get());
          // Unblock the writer thread.
          readerCanProceed.countDown();
        } catch (Throwable t) {
          error.set(t);
        }
      });
      reader.start();

      // Wait for both the append and the read to complete.
      reader.join();
      appender.join();

      // Check for errors.
      if (error.get() != null) {
        throw new Exception("Test failed", error.get());
      }

      // When the reader's get() call completed, the append was fully finished,
      // so it should have returned the correct entry.
      assertEquals(newEntry.getIndex(), raftLog.getLastEntryTermIndex().getIndex());
      readEntry.set(raftLog.get(newEntry.getIndex()));
      Assertions.assertNotNull(readEntry.get());
      assertEquals(newEntry, readEntry.get());
    } finally {
      CodeInjectionForTesting.remove(LogSegment.APPEND_RECORD);
    }
  }
}
