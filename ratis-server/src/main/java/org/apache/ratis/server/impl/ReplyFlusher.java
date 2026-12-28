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

import org.apache.ratis.server.raftlog.RaftLogIndex;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.Daemon;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.TimeDuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedList;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Implements the reply flush logic as part of the leader batch write when RepliedIndex is used.
 */
public class ReplyFlusher {
  static final Logger LOG = LoggerFactory.getLogger(ReplyFlusher.class);

  private static final String CLASS_NAME = JavaUtils.getClassSimpleName(RaftServerImpl.class);
  public static final String FLUSH = CLASS_NAME + ".flush";

  private static class HeldReply {
    private final long logIndex;
    private final Runnable replyMethod;

    HeldReply(long logIndex, Runnable replyMethod) {
      this.logIndex = logIndex;
      this.replyMethod = replyMethod;
    }

    long getLogIndex() {
      return logIndex;
    }

    void complete() {
      replyMethod.run();
    }
  }

  static class Replies {
    private LinkedList<HeldReply> list = new LinkedList<>();

    synchronized void add(HeldReply reply) {
      list.add(reply);
    }

    synchronized LinkedList<HeldReply> getAndSetNewList() {
      final LinkedList<HeldReply> old = list;
      list = new LinkedList<>();
      return old;
    }
  }

  private final Object id;
  private final LifeCycle lifeCycle;
  private final Daemon daemon;
  private final Replies replies = new Replies();
  private final RaftLogIndex readIndex;
  /** The interval at which held write replies are flushed. */
  private final TimeDuration batchInterval;
  private final LongSupplier completedApplyIndex;

  ReplyFlusher(Object id, LongSupplier completedApplyIndex, TimeDuration batchInterval) {
    this.id = id;
    final String name = id + "-ReplyFlusher";
    this.lifeCycle = new LifeCycle(name);
    this.daemon = Daemon.newBuilder()
        .setName(name)
        .setRunnable(this::run)
        .build();
    this.readIndex = new RaftLogIndex("readIndex", completedApplyIndex.getAsLong());
    this.batchInterval = batchInterval;
    this.completedApplyIndex = completedApplyIndex;
  }

  long getReadIndex() {
    return readIndex.get();
  }

  /** Advance the read index before returning a write batch or a successful leader query. */
  void updateReadIndex(long index) {
    if (index > readIndex.get()) {
      readIndex.updateToMax(index, s -> LOG.debug("{}: {}", id, s));
    }
  }

  /** Hold a write reply for later batch flushing */
  void hold(long logIndex, Runnable replyMethod) {
    replies.add(new HeldReply(logIndex, replyMethod));
  }

  void start(long startIndex) {
    updateReadIndex(startIndex);
    lifeCycle.transition(LifeCycle.State.STARTING);
    // We need to transition to RUNNING first so that ReplyFlusher#run always
    // see that the lifecycle state is in RUNNING state.
    lifeCycle.transition(LifeCycle.State.RUNNING);
    daemon.start();
  }

  /** The reply flusher daemon loop. */
  private void run() {
    try {
      while (lifeCycle.getCurrentState() == LifeCycle.State.RUNNING) {
        batchInterval.sleep();
        flush();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("{}: Interrupted ", daemon.getName(), e);
    } finally {
      // Flush remaining on exit
      flush();
    }
  }

  /** Flush all held replies and advance {@link #readIndex}. */
  private void flush() {
    CodeInjectionForTesting.execute(FLUSH, id, null);

    long maxIndex = completedApplyIndex.getAsLong();
    final LinkedList<HeldReply> toFlush = replies.getAndSetNewList();
    for (HeldReply held : toFlush) {
      maxIndex = Math.max(maxIndex, held.getLogIndex());
    }
    updateReadIndex(maxIndex);

    if (!toFlush.isEmpty()) {
      toFlush.removeLast().complete();
    }
    for (HeldReply held : toFlush) {
      held.complete();
    }
  }

  /** Stop the reply flusher daemon. */
  void stop() {
    lifeCycle.checkStateAndClose();
    daemon.interrupt();
    try {
      daemon.join(batchInterval.toLong(TimeUnit.MILLISECONDS )* 2);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
