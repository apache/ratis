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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestCleanup {
  @Test
  public void testAllResourcesAreClosedAfterFailure() {
    final IOException first = new IOException("first close failed");
    final AssertionError second = new AssertionError("second close failed");
    final AtomicBoolean lastClosed = new AtomicBoolean();
    assertSame(first, assertThrows(IOException.class, () -> Cleanup.close(() -> {
      throw first;
    }, () -> {
      throw second;
    }, () -> lastClosed.set(true))));
    assertTrue(lastClosed.get());
    assertEquals(1, first.getSuppressed().length);
    assertSame(second, first.getSuppressed()[0]);
  }

  @Test
  public void testWorkloadFailureSurvivesResourceFailures() {
    final AssertionError original = new AssertionError("workload failed");
    final IOException closing = new IOException("client close failed");
    final AtomicBoolean joined = new AtomicBoolean();
    assertSame(original, assertThrows(AssertionError.class, () -> {
      try (AutoCloseable ignored = () -> Cleanup.close(() -> {
        throw closing;
      }, () -> joined.set(true))) {
        throw original;
      }
    }));
    assertTrue(joined.get());
    assertEquals(1, original.getSuppressed().length);
    assertSame(closing, original.getSuppressed()[0]);
  }

  @Test
  public void testCloseDuringFailureAddsSuppressedErrors() throws Exception {
    final IOException original = new IOException("request failed");
    final IOException closing = new IOException("client close failed");
    Cleanup.close(original, () -> {
      throw closing;
    });
    assertEquals(1, original.getSuppressed().length);
    assertSame(closing, original.getSuppressed()[0]);
  }

  @Test
  public void testRepeatedFailureDoesNotSuppressItself() throws Exception {
    final IOException original = new IOException("same failure");
    final AtomicBoolean closed = new AtomicBoolean();
    Cleanup.close(original, () -> {
      throw original;
    }, () -> closed.set(true));
    assertTrue(closed.get());
    assertEquals(0, original.getSuppressed().length);
  }
}
