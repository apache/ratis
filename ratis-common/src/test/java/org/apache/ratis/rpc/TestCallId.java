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
package org.apache.ratis.rpc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Comparator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestCallId {
  private static final long HALF_RANGE = 1L << 62;

  @ParameterizedTest
  @CsvSource({
      "0, 5",
      Long.MAX_VALUE + ", 0",
      Long.MAX_VALUE + ", 5",
      "0, " + (HALF_RANGE - 1),
      (HALF_RANGE + 1) + ", 0"
  })
  void testCompareCallIds(long earlier, long later) {
    final Comparator<Long> comparator = CallId.getComparator();
    assertTrue(comparator.compare(earlier, later) < 0);
    assertTrue(comparator.compare(later, earlier) > 0);
  }

  @Test
  void testCompareEqualCallIds() {
    assertEquals(0, CallId.getComparator().compare(5L, 5L));
  }

  @Test
  void testCompareCallIdsHalfARangeApart() {
    final Comparator<Long> comparator = CallId.getComparator();
    assertTrue(comparator.compare(0L, HALF_RANGE) < 0);
    assertTrue(comparator.compare(HALF_RANGE, 0L) > 0);
  }
}
