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
package org.apache.ratis.robustness;

import org.apache.ratis.thirdparty.com.google.common.io.Closer;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.ratis.util.function.CheckedRunnable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Owns the worker threads and clients created by the workload before task submission. */
public final class WorkerPool implements Closeable {
  private final ExecutorService executor;
  private final Closer clients = Closer.create();
  private final List<Future<?>> tasks = new ArrayList<>();

  public WorkerPool(int threads) {
    executor = Executors.newFixedThreadPool(threads);
  }

  /** Register before startup so a failed probe or submission cannot leak a client. */
  public <C extends Closeable> C register(C client) {
    return clients.register(client);
  }

  public Future<?> submit(CheckedRunnable<Exception> task) {
    final Future<?> future = executor.submit(() -> {
      task.run();
      return null;
    });
    tasks.add(future);
    return future;
  }

  public void awaitCompletion(int timeoutSeconds) throws Exception {
    for (Future<?> task : tasks) {
      task.get(timeoutSeconds, TimeUnit.SECONDS);
    }
  }

  @Override
  public void close() throws IOException {
    // Close clients before joining workers, even if the workload thread was interrupted.
    try (Closeable join = this::awaitTermination; Closer ignored = clients) {
      executor.shutdownNow();
    }
  }

  private void awaitTermination() {
    assertTrue(Uninterruptibles.awaitTerminationUninterruptibly(executor, 10, TimeUnit.SECONDS), "Workers did not stop");
  }
}
