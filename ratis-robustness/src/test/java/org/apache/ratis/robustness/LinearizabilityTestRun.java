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

import org.apache.ratis.util.function.CheckedRunnable;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Common setup, evidence retention and checking for one recorded workload. */
public final class LinearizabilityTestRun<I, O> {
  private final ClientHistory<I, O> history;
  private final Path reportDirectory;
  private final LinearizabilityChecker checker;

  public static <I, O> LinearizabilityTestRun<I, O> create(HistoryAdapter<I, O> adapter, String name, long seed)
      throws IOException {
    final Path report = Paths.get(System.getProperty("ratis.robustness.reports", "target/robustness/histories"))
        .resolve(Objects.requireNonNull(name, "name") + "-seed" + seed + "-" + UUID.randomUUID());
    return new LinearizabilityTestRun<>(adapter, report, seed, LinearizabilityChecker.fromSystemProperties());
  }

  public LinearizabilityTestRun(HistoryAdapter<I, O> adapter, Path reportDirectory, long seed,
      LinearizabilityChecker checker) {
    this.history = new ClientHistory<>(adapter);
    this.reportDirectory = Objects.requireNonNull(reportDirectory, "reportDirectory").toAbsolutePath();
    this.checker = Objects.requireNonNull(checker, "checker");
    history.putMetadata("seed", Long.toString(seed));
    history.putMetadata("revision", System.getProperty("ratis.robustness.revision", "unknown"));
    history.putMetadata("workingTreeDirty", System.getProperty("ratis.robustness.dirty", "unknown"));
    history.putMetadata("javaVersion", System.getProperty("java.version"));
  }

  public ClientHistory<I, O> getHistory() {
    return history;
  }

  public Path getReportDirectory() {
    return reportDirectory;
  }

  public void execute(CheckedRunnable<Exception> workload) throws Exception {
    execute(workload, () -> { });
  }

  /**
   * Run application operations and traffic assertions, then cleanup, save the history and require a valid verdict.
   * A workload or cleanup failure skips checking; saving failures are suppressed on the original failure.
   */
  public void execute(CheckedRunnable<Exception> workload, CheckedRunnable<Exception> cleanup) throws Exception {
    Objects.requireNonNull(workload, "workload");
    Objects.requireNonNull(cleanup, "cleanup");
    // Try-with-resources preserves the workload failure when cleanup also fails.
    try {
      try (AutoCloseable ignored = cleanup::run) {
        workload.run();
      }
      history.write(reportDirectory, true);
    } catch (Exception | Error failure) {
      history.putMetadata("harnessFailure", failure.toString());
      try {
        history.write(reportDirectory);
      } catch (Exception | Error savingFailure) {
        failure.addSuppressed(savingFailure);
      }
      throw failure;
    }
    assertEquals(LinearizabilityChecker.Verdict.VALID, checker.check(reportDirectory), "See " + reportDirectory);
  }
}
