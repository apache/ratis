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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestWorkerPool {
  @Test
  public void testWorkerFailureIsReportedBeforeClientCloseFailure() {
    final IOException request = new IOException("request failed");
    final IOException closing = new IOException("client close failed");
    final ExecutionException failure = assertThrows(ExecutionException.class, () -> {
      try (WorkerPool pool = new WorkerPool(1)) {
        pool.register(() -> {
          throw closing;
        });
        pool.submit(() -> {
          throw request;
        });
        pool.awaitCompletion(5);
      }
    });
    assertSame(request, failure.getCause());
    assertArrayEquals(new Throwable[]{closing}, failure.getSuppressed());
  }

  @Test
  public void testFailedStartupStopsWorkersAndClosesClients() {
    final IOException startup = new IOException("worker startup failed");
    final IOException closing = new IOException("client close failed");
    final AtomicBoolean stopped = new AtomicBoolean();
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch released = new CountDownLatch(1);

    assertSame(startup, assertThrows(IOException.class, () -> {
      try (WorkerPool pool = new WorkerPool(1)) {
        pool.register(released::countDown);
        pool.submit(() -> {
          started.countDown();
          stopped.set(awaitUninterruptibly(released, 10, TimeUnit.SECONDS));
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        pool.register(() -> {
          throw closing;
        });
        throw startup;
      }
    }));
    assertTrue(stopped.get());
    assertArrayEquals(new Throwable[]{closing}, startup.getSuppressed());
  }
}
