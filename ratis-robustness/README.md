<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Ratis robustness testing

The robustness suite records concurrent public `RaftClient` calls and checks their complete history against sequential counter and versioned-register models using [Porcupine](https://github.com/anishathalye/porcupine), pinned in [`go.mod`](src/test/go/go.mod). It combines workload generation, cluster disruptions, offline validation and retained reports. The optional `ratis-robustness` module is included only by the `robustness-tests` Maven profile. All Java helpers are test-only; ordinary Ratis builds do not compile the module or require Go. A typed `HistoryAdapter<I, O>` defines each Java workload's model name, initial state, operation encoding and reply decoding. `ClientHistory<I, O>` owns Ratis reply metadata and observation ordering without referring to any state-machine implementation.

## Layout

- `src/test/java`: workloads, client history recording, fault injection, process orchestration and Java-to-checker bridge.
- `src/test/go`: independently runnable Porcupine checker, sequential models and replay tests.
- `src/test/python`: required-execution result guard and its tests.

Shared Java helpers and their tests live in `org.apache.ratis.robustness`. `LinearizabilityTestRun` owns common run setup, history saving and checker invocation. Application adapters and workloads live in its `counter` and `keyvalue` packages. The counter package also contains the process-cluster helpers, which currently run the counter application.

The counter and versioned key-value store examples, including their focused semantics and recovery tests, live in `ratis-examples`. This module depends on those examples and existing common/server/gRPC test jars. No other module depends on the robustness harness.

## Run

From the repository root, with Java, Maven, Python 3 and Go 1.20 or newer available:

```bash
dev-support/checks/robustness.sh
```

The command runs the Go adapter tests with the race detector, builds the checker, then runs the Java `robustness-tests` Maven profile. It fails if the executable is missing, a history is invalid, checking is inconclusive, required traffic does not complete, or the harness fails. It preserves evidence under `target/robustness`, including on a failed Maven run.

Choose a workload seed or increase operations per worker:

```bash
dev-support/checks/robustness.sh -Dratis.robustness.seed=42 -Dratis.robustness.operations=100
```

Additional arguments are passed to Maven, including `-s FILE` for a custom Maven settings file. `MAVEN` selects an executable instead of the repository Maven wrapper. `OUTPUT_DIR` selects the report root. Seeds reproduce workload choices; operating-system and network scheduling remain nondeterministic.

To run the Java profile directly after building the checker:

```bash
go -C ratis-robustness/src/test/go build -o "$PWD/target/robustness/linearizability-checker" .
mvn -pl ratis-robustness -am -Probustness-tests test
```

`ratis.robustness.checker` overrides the executable, `ratis.robustness.reports` overrides the histories directory, and `ratis.robustness.checker.timeout.ms` selects a checker budget between 1 ms and 10 minutes (default 10 seconds). The Java adapter defaults the Go subprocess's `GOMEMLIMIT` to a 256 MiB garbage-collector memory target; an existing environment setting takes precedence. This is a soft target, alongside the input and time limits. The profile selects only robustness and adapter tests, also when building upstream modules with `-am`. Normal test profiles do not enable cluster robustness tests. The dedicated CI workflow runs the bounded suite on pull-request updates and pushes to every branch, with documentation-only changes skipped. Manual dispatch is also available. It uses the recorded GitHub run ID as the default workload seed.

## Coverage

Counter workloads use the example `org.apache.ratis.examples.counter.server.CounterStateMachine` directly, with `CounterCommand.INCREMENT`/`GET` requests and four-byte integer replies decoded by `CounterHistoryAdapter`. Its existing wire and snapshot formats are preserved. The checker models nonnegative increments; the bounded workload stays within the example counter's integer range.

The 48-case counter mini-cluster suite runs concurrent increments and leader/follower reads across all combinations of `COMMIT_INDEX`, `APPLIED_INDEX`, `REPLIED_INDEX`, and enabled/disabled leader leases. Fault cases cover leader and follower isolation, quorum loss, leader stop/restart, local snapshot recovery, remote snapshot installation after log purge, and membership growth from three to five voters. It requires successful reads and writes while a quorum survives and after recovery. Quorum-loss tests require an uncertain worker write before restoring communication. Mini-cluster `killServer()` is a graceful close.

The 18-case process suite uses the example counter and covers all three read-index types and both lease settings. Crash cases independently select log-only or snapshot recovery. It uses three child JVMs with independent durable storage and keeps the recorder in the parent. It terminates a leader forcibly, recovers it, then terminates and recovers all servers. It covers log recovery and snapshot recovery, verifying the loaded snapshot index in each recovered child. On Linux/macOS it also suspends a leader with `SIGSTOP`, commits a write on a replacement leader, and reads the resumed former leader with leases enabled and disabled. Cleanup always terminates the child JVMs. Parent and child share [`ServerArguments`](src/test/java/org/apache/ratis/robustness/counter/ServerArguments.java) for startup argument encoding and validation. The Java sources remain compatible with the project's Java 8 baseline.

Both counter suites require at least five successful increments and one successful read from concurrent workers. Warmup and recovery probes do not count toward these totals.

The counter starts at zero. `increment` returns the new value and `query` returns the current value. The `KeyValueStateMachine` example stores a value and version per key. The `register` model checks each key independently, starting with an empty string and version zero.

| Operation | Result and state transition |
| --- | --- |
| `get(key)` | Return the current value/version and `success: true`; no change. |
| `put(key, value)` | Replace the value, increment the version, and return the resulting record with `success: true`. |
| `cas(key, value, version)` | On a matching version, replace/increment and return the resulting record with `success: true`; otherwise return the current record with `success: false`. |

The 12 concurrent key-value configurations cover one shared key and eight independent keys across every read-index/lease combination. Every case includes a deterministic `A → B → A` sequence that rejects an earlier version, plus concurrent worker reads, puts and both accepted and rejected CAS operations. All response fields are checked. Independent keys are partitioned by Porcupine; the single counter is never partitioned.

Six bounded key-value campaigns combine repeated follower isolation, quorum loss, client request/reply delays, lost write replies and leader snapshot/restart. The test-only gRPC customizer preserves ordered-stream semantics: a lost reply closes the stream after execution, exercising retry/deduplication. Each injected RPC fault must affect a worker before recovery begins. Quorum loss must also produce an uncertain worker write. Every outage is healed, followed by a required successful write and reads of every workload key through every peer before waiting workers resume. Progress is checked again after the workers finish each cycle. Workers retain uncertain operations and wait for healing after an uncertain result during an outage, bounding ambiguity without discarding calls. Each configuration starts a fresh cluster; one complete history spans all its fault/recovery cycles.

Ratis application messages are opaque, so other application contracts need their own model and workload. This suite checks observed finite executions, not every possible execution or every possible user state machine. It does not assert availability during loss of quorum, simulate disk corruption, or implement etcd's application-specific transaction/watch API checks.

## Reports and offline replay

[`LinearizabilityTestRun<I, O>`](src/test/java/org/apache/ratis/robustness/LinearizabilityTestRun.java) groups one workload's history and report directory. `create(adapter, name, seed)` chooses a unique directory under `ratis.robustness.reports`, checks that the checker executable is available, and records the seed, source revision, working-tree state and Java version. Workloads add application-specific metadata through `getHistory()` and can use `getReportDirectory()` for their own retained files. The constructor also accepts an explicit directory and checker for focused runs.

Workloads call `execute(...)` with their cluster setup, operations and traffic assertions. An optional cleanup action runs on both success and failure, before saving the history. A workload or cleanup failure is recorded as `harnessFailure`, and the original failure is rethrown; cleanup and saving failures are attached as suppressed exceptions when another failure already exists. Such runs skip checking and retain their history for offline replay. After successful execution and cleanup, saving must succeed and the checker must return `VALID`. Cluster recovery, fault schedules and traffic requirements remain in each workload.

Worker resources use try-with-resources and [`Cleanup.close(...)`](src/test/java/org/apache/ratis/robustness/Cleanup.java) so all cleanup actions are attempted and an earlier workload failure is preserved. Cleanup still releases fault blocks and waiting workers, stops executors, closes clients and waits for termination when another cleanup action fails.

Each run has its own directory with source revision, seed, client identities, call IDs when available, requested/actual peers, read configuration and fault events. The checker saves:

- `history.json`: original observations, also the input for replay.
- `normalized.json`: the actual operation intervals supplied to Porcupine.
- `result.json` and `verdict.txt`: verdict and checking statistics.
- `history.html`: interactive history/partial-linearization visualization, with fault/recovery annotations.
- `checker-stdout.json` and `checker-stderr.log`: subprocess output.
- `surefire-reports/` under the run report root: fresh Java test reports collected from the robustness and examples modules.

Process runs also retain server logs and storage directories. A checker process exceeding its checking/reporting allowance is killed and marked inconclusive in `verdict.txt` and `checker-timeout.txt`. A harness failure records `harnessFailure` in history metadata; analysis may not have run, and must not be inferred to have passed.

Recheck a saved history without starting Ratis:

```bash
target/robustness/linearizability-checker \
  -history target/robustness/histories/RUN/history.json \
  -output target/robustness/recheck -timeout 10s
```

Exit codes are `0` valid, `1` invalid, `2` inconclusive, and `3` malformed input/tool/report error. Open the generated `history.html` in a browser. Partial linearizations are diagnostic paths, not a promised smallest counterexample. Java validates the structured result and its agreement with the exit code before accepting it.

The Go command replaces earlier generated reports when an output directory is reused, including when input or arguments are invalid. It preserves the saved input and unrelated files, so `history.json` can be replayed into its existing directory. If the input uses a generated report filename, the command saves it as `history.json` before replacing reports. If that save fails, it reports the error on stdout without changing the other report files. Java also clears earlier reports before launching the subprocess in case it fails before reaching Go's report preparation.

## History contract

Version 1 histories contain `version: 1`, a registered `model` name, model-defined `initial` JSON, a nonempty `operations` array, optional string-valued `metadata`, and optional `faults`. The counter starts with `initial: 0`; registers start with `initial: {"value":"","version":0}`, the default state for each independent key. Each operation contains:

| Field | Meaning |
| --- | --- |
| `id` | Positive unique logical operation ID. |
| `client` | Nonnegative display/worker identity; defaults to zero if omitted. |
| `clientId`, `callId`, `peer`, `server` | Optional diagnostic identities/routing information. |
| `function` | Counter: `increment` or `query`; register: `get`, `put` or `cas`. |
| `call`, `return` | Globally unique observation indices from one recorder; return must follow call. Zero return denotes pending. |
| `outcome` | `ok`, definitely without effect `fail`, or `unknown`. |
| `input` | Required model-defined JSON. Counter: `null`. Register: `key`, `value` for Put/CAS, and nonnegative expected `version` for CAS. |
| `output` | Required only for `ok`, including successful RPCs whose application rejects CAS. Counter: nonnegative integer. Register: string `value`, nonnegative `version`, and boolean `success`. A rejected CAS has `success: false`. |
| `callNanos`, `returnNanos` | Optional elapsed times from the parent recorder, for diagnosis. They do not determine checker precedence. |
| `error` | Optional diagnostic detail. |

A fault has a unique positive `index`, nonempty `action`, `detail`, and optional diagnostic `elapsedNanos`. Observation indices order events across all clients and faults; they need not be contiguous. The file is limited to 16 MiB and 10,000 operations. Unknown fields, impossible intervals and duplicate IDs/indices are rejected.

The Go reader validates the common envelope, identities, outcomes and observation order. The explicit registry in `model.go` selects a model adapter, which strictly decodes its own initial state and operation payloads and provides the Porcupine model. See [Adding a state machine and model](#adding-a-state-machine-and-model) for the contributor steps. `result.json` uses version 1 and reports the same model name as the input history.

The recorder snapshots adapter-supplied JSON so subsequent mutation cannot rewrite observations. Adapter methods must be thread-safe. The recorder logs invocation before calling the public API, and completion before exposing the returned future's result to the workload. Internal RPC retries remain one operation. Each new public call gets its own identity.

The recorder marks a rejected read (`ReadException` or `ReadIndexException`) as `fail`. Other I/O failures, timeouts and cancellations remain `unknown`. A late reply cannot overwrite a cancellation. Invalid invocations, missing replies, state machine exceptions and payload encoding or decoding errors fail the harness. Their diagnostic histories can contain `error` and are never submitted to Porcupine.

A timeout does not establish that a write failed to commit or stopped executing. Normalization extends unknown operations through the observation boundary and the model permits either no effect or one application. An uncertain CAS can update only when its expected version matches; its precondition is never bypassed. The actual timeout event remains in the original history. Do not drop uncertain writes, truncate their execution interval at timeout, or reinterpret checker timeout as success. Do not merge ordinal indices or `System.nanoTime()` values from unrelated recorders/JVMs. Do not partition this single counter by client, peer, term or arbitrary time window.

## CI and longer stress runs

The [robustness workflow](../.github/workflows/robustness.yaml) uses one runner per run. Bounded checks have a 10-minute job timeout and run on PR updates and pushes to every branch; superseded PR runs are canceled. A push to a branch with an open PR can trigger both checks. Normal workflow path filters still skip documentation-only changes.

Stress checks run only when requested manually. In GitHub Actions, select the `robustness` workflow, choose **Run workflow**, and set `mode` to `stress`. There are no scheduled stress runs.

Manual dispatch accepts `mode` (`bounded` or `stress`), an optional branch/tag/commit `ref`, and an optional integer `seed` (at most 18 digits). An empty ref uses the selected workflow revision; an empty seed uses the workflow run ID. The requested revision must contain this test harness: missing, skipped, or unmatched Java suites cannot pass as a successful check.

Robustness report artifacts are retained for seven days. Stress runs have a 30-minute job timeout and share a concurrency group so they cannot overlap. They run a fixed bounded number of fresh histories, rather than attempting to consume the entire time allowance. The default stress selection runs three rounds across all read-index/lease combinations, with ten workers, sixty operations per worker, eight keys and six fault cycles per history. Every history must receive a valid verdict; an invalid or inconclusive result fails immediately as a test failure.

Run that selection locally:

```bash
dev-support/checks/robustness.sh -Dratis.robustness.stress=true
```

Key-value workload controls are `ratis.robustness.workers` (2–20), `ratis.robustness.operations` (10–300), `ratis.robustness.cycles` (campaign fault cycles, 3–12), and `ratis.robustness.rounds` (1–5). Provide at least four operations per cycle. The seed controls workload and fault choices; execution timing remains nondeterministic. The normal counter/process suites keep their existing three workers. The runner verifies nonzero execution of the designated robustness and key-value example Java suites and removes stale JUnit XML before invoking Maven, then validates the collected reports; use Maven directly for focused development selections.

## Development

Required CI suites are selected by the `<test>` property in the root Maven profiles: `robustness-tests` for bounded runs and `robustness-stress` for stress runs. The Python execution check reads that same selection, so adding a required suite only requires updating Maven. Use fully qualified class names, optionally followed by `#method` or `#method+method`; a class without a method filter runs all its test methods. The verifier rejects missing reports, omitted selected methods, and skipped or unsuccessful cases.

```bash
cd ratis-robustness/src/test/go
go test -race ./...
```

Run the Python verifier tests from the repository root:

```bash
python3 -m unittest discover -s ratis-robustness/src/test/python -p 'test_*.py'
```

The adapter corpus includes ABA rejection/acceptance, incorrect register versions and CAS rejection payloads, independent keys, legal overlaps, stale reads, contradictory read ordering, duplicate increment results, pending/uncertain writes, execution after caller timeout, definitely failed writes, malformed inputs, reporting failures and checker cancellation. Java tests cover completion ordering, pending calls, cancellation with late replies, metadata escaping, malformed successful payloads, tool errors, invalid histories and replay. Python verifier tests cover missing suites and methods, skipped or unsuccessful cases, malformed reports, and changes to Maven test selection.

## Adding a state machine and model

Use the counter as the simpler example. The key-value store also shows conditional writes, application-level rejection and checking independent keys separately. Adding another application normally requires its Java history adapter, Go adapter/model, tests and a workload. The shared `ClientHistory`, Go history reader and checker do not need application-specific branches.

### 1. Define the expected behavior

Write down the initial state, each operation's arguments, its returned result and how it changes the state. Include rejected operations and any limits, such as integer overflow. The Go model should express these rules independently of the Java state machine so that the checker can detect implementation mistakes. Reuse the application's existing request/reply types and state machine where available.

Choose a unique model name. The Java adapter's `getModel()` and the Go `modelRegistry` key must match. Agree on the JSON values for `initial`, `input` and `output`, and the names in `function`; the JSON need not match the application's network message format.

### 2. Add the Java history adapter

Implement [`HistoryAdapter<I, O>`](src/test/java/org/apache/ratis/robustness/HistoryAdapter.java), where `I` is the workload request type and `O` is its decoded reply type. `getInitialState()` supplies the starting state, `getFunction()` names the operation, `encodeInput()` and `encodeOutput()` produce history JSON, and `decodeReply()` validates and decodes the application reply. Use typed requests or enums for operations. Adapter methods must be thread-safe and must throw on malformed replies; use `JsonNull.INSTANCE` for an explicit JSON null.

Follow [`CounterHistoryAdapter`](src/test/java/org/apache/ratis/robustness/counter/CounterHistoryAdapter.java) for simple operations or [`KeyValueHistoryAdapter`](src/test/java/org/apache/ratis/robustness/keyvalue/KeyValueHistoryAdapter.java) for structured requests and replies. An application rejection, such as a rejected CAS, is still an `ok` history outcome when the RPC succeeds; preserve the rejection in `output` for the model to check.

### 3. Add and register the Go model

Add a Go file under `src/test/go` with typed commands, state and replies. Its adapter factory accepts the recorded initial JSON and returns a `modelAdapter`. Validate the initial state, decode requests in `DecodeInput`, decode replies in `DecodeOutput`, and reject missing or unexpected fields and unsupported operations. Add the factory to `modelRegistry` in [`model.go`](src/test/go/model.go).

The adapter's `Model` supplies the initial state and checks each operation against the current state, returning the allowed next state. Check every result field that belongs to the application's behavior. Keep previous states unchanged when creating a next state. Follow [`counter.go`](src/test/go/counter.go) or [`register.go`](src/test/go/register.go), including their state comparison, hashing and report descriptions.

Handle `ModelOutput.Outcome` explicitly: `ok` must match the recorded reply, `fail` must leave the state unchanged, and `unknown` must allow no effect or a legal application of the operation. An uncertain conditional write must still satisfy its condition. The existing models use `porcupine.NondeterministicModel` and `ToModel()` to represent those alternatives. A timeout alone does not justify `fail`.

Leave `Partition` unset unless operations can be checked independently. The register model partitions the key-value history by key because each operation affects one independent key. A model with operations spanning keys must account for those dependencies; splitting it by key could hide violations.

### 4. Test the adapter and model

Add Go tests with histories that must pass and histories that must fail, including incorrect replies, illegal state changes, uncertain writes and rejected conditional operations where applicable. Test malformed JSON and invalid initial states as input errors. Use [`register_test.go`](src/test/go/register_test.go) for history examples and [`framework_test.go`](src/test/go/framework_test.go) for complete checker/report tests.

Add Java tests for request encoding, reply decoding and malformed replies alongside the adapter, following [`TestCounterHistoryAdapter`](src/test/java/org/apache/ratis/robustness/counter/TestCounterHistoryAdapter.java) or [`TestKeyValueHistoryAdapter`](src/test/java/org/apache/ratis/robustness/keyvalue/TestKeyValueHistoryAdapter.java). Shared recorder behavior belongs in [`TestClientHistory`](src/test/java/org/apache/ratis/robustness/TestClientHistory.java). Include a history produced by the Java adapter and checked by the Go executable, following [`TestLinearizabilityChecker`](src/test/java/org/apache/ratis/robustness/TestLinearizabilityChecker.java), so differences between the two languages cannot go unnoticed.

### 5. Add a concurrent Java workload

Create a test under `src/test/java` in the application's package alongside its history adapter, following [`TestCounterWithGrpcSingleJvm`](src/test/java/org/apache/ratis/robustness/counter/TestCounterWithGrpcSingleJvm.java) or [`TestKeyValueWithGrpcSingleJvm`](src/test/java/org/apache/ratis/robustness/keyvalue/TestKeyValueWithGrpcSingleJvm.java). Create a `LinearizabilityTestRun` with the new adapter and obtain its `ClientHistory` through `getHistory()`. Inside `execute(...)`, start a cluster with the application's state machine. Pass each public client call as the supplier to `history.record(...)`, so invocation is recorded before the call starts, and use the returned future to observe completion.

Record reads and writes across all workers in that history. Preserve uncertain calls and keep internal RPC retries within one recorded operation. Close cluster resources inside `execute(...)`, and supply any additional fault cleanup as its second action. Assert that meaningful reads and writes succeeded inside the workload action; a valid history alone does not prove the intended workload ran. `LinearizabilityTestRun` saves the history, records failures and requires a valid checker result, so each new workload uses the same failure handling.

Start with concurrent operations without injected faults, then add relevant faults and recovery checks. Cover `COMMIT_INDEX`, `APPLIED_INDEX` and `REPLIED_INDEX`, with leader leases enabled and disabled, when testing linearizable reads. Follow the existing tests for seed and report-directory properties, recording faults, and cleanup.

### 6. Run locally and include the tests in CI

From the repository root, test the Go code and build the checker:

```bash
go -C ratis-robustness/src/test/go test -race ./...
mkdir -p target/robustness
go -C ratis-robustness/src/test/go build -o "$PWD/target/robustness/linearizability-checker" .
```

Run the new Java suite directly with Maven, replacing `TestYourStateMachineWithGrpc` with its class name:

```bash
mvn -pl ratis-robustness -am -Probustness-tests \
  -Dtest=TestYourStateMachineWithGrpc test
```

Add required Java suites or methods to the `robustness-tests` profile's `<test>` property in the [root POM](../pom.xml). If the workload should also run in stress mode, add its selection to `robustness-stress`, which replaces the bounded selection. The Python verifier reads these selections; it needs no application-specific list. Keep CI workloads bounded and document any new settings and coverage here.

Run `dev-support/checks/robustness.sh` to verify the complete required suite. Use the [offline replay command](#reports-and-offline-replay) with a saved `history.json` to investigate a failure without restarting the cluster.
