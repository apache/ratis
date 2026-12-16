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
package org.apache.ratis.grpc.client;

import org.apache.ratis.BaseTest;
import org.apache.ratis.RaftTestUtil;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.MiniRaftClusterWithGrpc;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.util.JavaUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Tests that concurrent first requests open only one async stream per {@link GrpcClientProtocolClient}. */
public class TestGrpcClientProtocolClient extends BaseTest {
  private static final int THREADS = 16;

  @Test
  public void testGetOrCreateConstructsOnce() throws Exception {
    final AtomicReference<Object> ref = new AtomicReference<>();
    final Object lock = new Object();
    final AtomicInteger constructed = new AtomicInteger();
    final CyclicBarrier barrier = new CyclicBarrier(THREADS);
    final ExecutorService executor = Executors.newFixedThreadPool(THREADS);
    try {
      final List<CompletableFuture<Object>> futures = new ArrayList<>();
      for (int i = 0; i < THREADS; i++) {
        futures.add(CompletableFuture.supplyAsync(() -> {
          JavaUtils.runAsUnchecked(barrier::await);
          return GrpcClientProtocolClient.getOrCreate(ref, lock, () -> {
            constructed.incrementAndGet();
            // a slow constructor: with AtomicReference.updateAndGet, every thread would construct one
            JavaUtils.runAsUnchecked(() -> TimeUnit.MILLISECONDS.sleep(100));
            return new Object();
          });
        }, executor));
      }
      for (CompletableFuture<Object> f : futures) {
        final Object value = f.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(ref.get(), value);
      }
      Assertions.assertEquals(1, constructed.get());
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Concurrent first unordered requests used to open one stream per racing thread, and close() left the extra streams
   * open, so it waited for the full graceful shutdown timeout of the channel.
   */
  @Test
  public void testCloseAfterConcurrentFirstUnorderedRequests() throws Exception {
    final MiniRaftClusterWithGrpc cluster = MiniRaftClusterWithGrpc.FACTORY.newCluster(3, new RaftProperties());
    try {
      cluster.start();
      RaftTestUtil.waitForLeader(cluster);
      final RaftClient client = cluster.createClient(cluster.getLeader().getId());
      final CyclicBarrier barrier = new CyclicBarrier(THREADS);
      final ExecutorService executor = Executors.newFixedThreadPool(THREADS);
      try {
        final List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int i = 0; i < THREADS; i++) {
          futures.add(CompletableFuture.supplyAsync(() -> {
            JavaUtils.runAsUnchecked(barrier::await);
            return client.async().watch(0, ReplicationLevel.MAJORITY_COMMITTED).join();
          }, executor));
        }
        for (CompletableFuture<?> f : futures) {
          f.get(10, TimeUnit.SECONDS);
        }
      } finally {
        executor.shutdownNow();
      }

      final long startNanos = System.nanoTime();
      client.close();
      final long closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
      // the graceful shutdown timeout is 3 s by default
      Assertions.assertTrue(closeMs < 1500, "close took " + closeMs + " ms");
    } finally {
      cluster.shutdown();
    }
  }
}
