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

import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.thirdparty.com.google.gson.JsonArray;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;
import org.apache.ratis.thirdparty.com.google.gson.JsonObject;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** Client observations from one JVM, ordered before issuing calls and exposing their completions. */
public final class ClientHistory<I, O> {
  private static final int FORMAT_VERSION = 1;

  private enum Outcome {
    OK("ok"), UNKNOWN("unknown"), ERROR("error");

    private final String value;

    Outcome(String value) {
      this.value = value;
    }
  }

  private static class Operation {
    private final long call;
    private final int client;
    private final String clientId;
    private final String function;
    private final String peer;
    private final long callNanos;
    private final JsonElement input;
    private JsonElement output;
    private long returnNanos;
    private long returned;
    private Outcome outcome = Outcome.UNKNOWN;
    private Long callId;
    private String server;
    private String error;

    Operation(long call, int client, String clientId, String function, String peer, long callNanos,
        JsonElement input) {
      this.call = call;
      this.client = client;
      this.clientId = clientId;
      this.function = function;
      this.peer = peer;
      this.callNanos = callNanos;
      this.input = input;
    }

    JsonObject toJson() {
      final JsonObject json = new JsonObject();
      json.addProperty("id", call);
      json.addProperty("client", client);
      json.addProperty("clientId", clientId);
      json.addProperty("function", function);
      json.addProperty("peer", peer);
      json.addProperty("call", call);
      json.addProperty("return", returned);
      json.addProperty("outcome", outcome.value);
      json.addProperty("callNanos", callNanos);
      if (returned != 0) {
        json.addProperty("returnNanos", returnNanos);
      }
      json.add("input", input);
      if (output != null) {
        json.add("output", output);
      }
      if (callId != null) {
        json.addProperty("callId", callId);
        json.addProperty("server", server);
      }
      if (error != null) {
        json.addProperty("error", error);
      }
      return json;
    }
  }

  private final List<Operation> operations = new ArrayList<>();
  private final List<JsonObject> faults = new ArrayList<>();
  private final Map<String, String> metadata = new TreeMap<>();
  private long index;
  private final String model;
  private final long origin = System.nanoTime();

  private final HistoryAdapter<I, O> adapter;
  private final JsonElement initial;

  public ClientHistory(HistoryAdapter<I, O> adapter) {
    this.adapter = Objects.requireNonNull(adapter, "adapter");
    model = Objects.requireNonNull(adapter.getModel(), "model");
    if (model.isEmpty()) {
      throw new IllegalArgumentException("Model must not be empty");
    }
    initial = Objects.requireNonNull(adapter.getInitialState(), "initial").deepCopy();
  }

  public synchronized void putMetadata(String key, String value) {
    metadata.put(Objects.requireNonNull(key, "key"), Objects.requireNonNull(value, "value"));
  }

  public synchronized void fault(String action, String detail) {
    final JsonObject fault = new JsonObject();
    fault.addProperty("index", ++index);
    fault.addProperty("action", Objects.requireNonNull(action, "action"));
    fault.addProperty("detail", Objects.requireNonNull(detail, "detail"));
    fault.addProperty("elapsedNanos", System.nanoTime() - origin);
    faults.add(fault);
  }

  public CompletableFuture<O> record(int worker, String clientId, I request, String peer,
      Supplier<CompletableFuture<RaftClientReply>> invocation) {
    if (worker < 0) {
      throw new IllegalArgumentException("Negative worker " + worker);
    }
    final String function = Objects.requireNonNull(adapter.getFunction(request), "function");
    if (function.isEmpty()) {
      throw new IllegalArgumentException("Function must not be empty");
    }
    final JsonElement input = Objects.requireNonNull(adapter.encodeInput(request), "input").deepCopy();
    final Operation operation;
    synchronized (this) {
      operation = new Operation(++index, worker, Objects.requireNonNull(clientId, "clientId"), function,
          Objects.requireNonNull(peer, "peer"), System.nanoTime() - origin, input);
      operations.add(operation);
    }
    final CompletableFuture<O> observed = new CompletableFuture<O>() {
      @Override
      public boolean cancel(boolean mayInterruptIfRunning) {
        synchronized (operation) {
          if (operation.returned != 0) {
            return false;
          }
          ClientHistory.this.complete(operation, null, Outcome.UNKNOWN, null,
              new CancellationException("Caller cancelled"));
        }
        return super.cancel(mayInterruptIfRunning);
      }
    };
    final CompletableFuture<RaftClientReply> future;
    try {
      future = Objects.requireNonNull(invocation.get(), "request future");
    } catch (RuntimeException e) {
      complete(operation, null, Outcome.UNKNOWN, null, e);
      observed.completeExceptionally(e);
      return observed;
    }
    future.whenComplete((reply, failure) -> {
      O value = null;
      JsonElement output = null;
      Throwable error = failure;
      Outcome outcome = Outcome.UNKNOWN;
      if (error == null && reply != null && reply.isSuccess()) {
        try {
          value = adapter.decodeReply(reply.getMessage());
          output = Objects.requireNonNull(adapter.encodeOutput(value), "output").deepCopy();
          outcome = Outcome.OK;
        } catch (RuntimeException e) {
          // A malformed successful reply is a harness/model error, never an uncertain write.
          outcome = Outcome.ERROR;
          error = e;
        }
      } else if (error == null) {
        error = new IOException("Unsuccessful reply: " + reply);
      }
      synchronized (operation) {
        if (operation.returned != 0) {
          return;
        }
        complete(operation, reply, outcome, output, error);
      }
      // Workers can observe completion only after its event has been recorded.
      if (error == null) {
        observed.complete(value);
      } else {
        observed.completeExceptionally(error);
      }
    });
    return observed;
  }

  private synchronized void complete(Operation operation, RaftClientReply reply, Outcome outcome, JsonElement output,
      Throwable error) {
    operation.returned = ++index;
    operation.outcome = outcome;
    operation.output = output;
    operation.returnNanos = System.nanoTime() - origin;
    operation.error = error == null? null : error.toString();
    if (reply != null) {
      operation.callId = reply.getCallId();
      operation.server = reply.getReplierId();
    }
  }

  public synchronized int countSuccessful(String function) {
    return (int)operations.stream().filter(op -> op.outcome == Outcome.OK && function.equals(op.function)).count();
  }

  /** Save a consistent prefix, retaining outstanding invocations as unknown with return index zero. */
  public Path write(Path directory) throws IOException {
    final String json;
    synchronized (this) {
      final JsonObject history = new JsonObject();
      history.addProperty("version", FORMAT_VERSION);
      history.addProperty("model", model);
      history.add("initial", initial);
      final JsonObject jsonMetadata = new JsonObject();
      metadata.forEach(jsonMetadata::addProperty);
      history.add("metadata", jsonMetadata);
      final JsonArray jsonOperations = new JsonArray();
      for (Operation operation : operations) {
        jsonOperations.add(operation.toJson());
      }
      history.add("operations", jsonOperations);
      final JsonArray jsonFaults = new JsonArray();
      faults.forEach(jsonFaults::add);
      history.add("faults", jsonFaults);
      json = history + "\n";
    }
    Files.createDirectories(directory);
    return Files.write(directory.resolve("history.json"), json.getBytes(StandardCharsets.UTF_8));
  }

}
