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
package org.apache.ratis.examples.keyvalue;

import org.apache.ratis.io.MD5Hash;
import org.apache.ratis.proto.ExamplesProtos.KeyValueReplyProto;
import org.apache.ratis.proto.ExamplesProtos.KeyValueRequestProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.MD5FileUtil;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/** A versioned key-value store with atomic per-key version checks and durable snapshots. */
public class KeyValueStateMachine extends BaseStateMachine {
  /** The current value and version of one key. */
  private static final class VersionedValue {
    private static final VersionedValue INITIAL_STATE = new VersionedValue("", 0);

    private final String value;
    private final long version;

    private VersionedValue(String value, long version) {
      this.value = value;
      this.version = version;
    }

    Message toReply(boolean success) {
      return Message.valueOf(KeyValueReplyProto.newBuilder()
          .setValue(value).setVersion(version).setSuccess(success).build());
    }
  }

  private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();
  private final Map<String, VersionedValue> values = new TreeMap<>();

  @Override
  public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
    super.initialize(server, groupId, raftStorage);
    storage.init(raftStorage);
    reinitialize();
  }

  @Override
  public synchronized void reinitialize() throws IOException {
    final SingleFileSnapshotInfo snapshot = storage.loadLatestSnapshot();
    values.clear();
    if (snapshot != null) {
      final File file = snapshot.getFile().getPath().toFile();
      final MD5Hash digest = snapshot.getFile().getFileDigest();
      if (digest != null) {
        MD5FileUtil.verifySavedMD5(file, digest);
      }
      final long size = Files.size(file.toPath());
      try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file.toPath())))) {
        final int count = in.readInt();
        if (count < 0) {
          throw new IOException("Invalid snapshot size");
        }
        for (int i = 0; i < count; i++) {
          final String key = readString(in, size);
          final String value = readString(in, size);
          final long version = in.readLong();
          if (key.isEmpty() || version <= 0 || values.put(key, new VersionedValue(value, version)) != null) {
            throw new IOException("Invalid snapshot entry");
          }
        }
        if (in.read() != -1) {
          throw new IOException("Trailing snapshot data");
        }
      }
      setLastAppliedTermIndex(snapshot.getTermIndex());
    }
    super.reinitialize();
  }

  @Override
  public SimpleStateMachineStorage getStateMachineStorage() {
    return storage;
  }

  private static KeyValueRequestProto parseRequest(ByteString data) {
    final KeyValueRequestProto request;
    try {
      request = KeyValueRequestProto.parseFrom(data);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("Malformed key-value request", e);
    }
    if (request.getKey().isEmpty()) {
      throw new IllegalArgumentException("Key must not be empty");
    }
    switch (request.getRequestCase()) {
    case GET:
      break;
    case PUT:
      if (!request.getPut().hasValue()) {
        throw new IllegalArgumentException("Put requires a value");
      }
      break;
    case CAS:
      final KeyValueRequestProto.Cas cas = request.getCas();
      if (!cas.hasValue() || !cas.hasVersion() || cas.getVersion() < 0) {
        throw new IllegalArgumentException("CAS requires a value and a nonnegative version");
      }
      break;
    default:
      throw new IllegalArgumentException("Missing or unknown key-value operation");
    }
    return request;
  }

  @Override
  public TransactionContext startTransaction(RaftClientRequest request) throws IOException {
    final TransactionContext transaction = super.startTransaction(request);
    try {
      final KeyValueRequestProto write = parseRequest(transaction.getStateMachineLogEntry().getLogData());
      if (write.hasGet()) {
        throw new IllegalArgumentException("Expected Put or CAS");
      }
      transaction.setStateMachineContext(write);
    } catch (IllegalArgumentException e) {
      transaction.setException(e);
    }
    return transaction;
  }

  @Override
  public synchronized CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
    final KeyValueRequestProto cached = (KeyValueRequestProto) transaction.getStateMachineContext();
    // Followers and replay must decode the log entry. Never skip an unreadable committed write.
    final KeyValueRequestProto request = cached != null? cached
        : parseRequest(transaction.getStateMachineLogEntry().getLogData());
    final TermIndex applied = TermIndex.valueOf(transaction.getLogEntry());
    if (request.hasGet()) {
      // A Get has no effect on the stored values, so it is safe to advance the index and report the error.
      updateLastAppliedTermIndex(applied);
      return JavaUtils.completeExceptionally(new IllegalArgumentException("Unexpected Get at " + applied));
    }
    final VersionedValue current = values.getOrDefault(request.getKey(), VersionedValue.INITIAL_STATE);
    final boolean success = request.hasPut() || request.getCas().getVersion() == current.version;
    final String value = request.hasPut()? request.getPut().getValue() : request.getCas().getValue();
    final VersionedValue result = success? new VersionedValue(value, Math.addExact(current.version, 1)) : current;
    updateLastAppliedTermIndex(applied);
    if (success) {
      values.put(request.getKey(), result);
    }
    return CompletableFuture.completedFuture(result.toReply(success));
  }

  @Override
  public synchronized CompletableFuture<Message> query(Message message) {
    try {
      final KeyValueRequestProto request = parseRequest(Message.toByteString(message));
      if (!request.hasGet()) {
        throw new IllegalArgumentException("Only Get can use query");
      }
      final VersionedValue current = values.getOrDefault(request.getKey(), VersionedValue.INITIAL_STATE);
      return CompletableFuture.completedFuture(current.toReply(true));
    } catch (IllegalArgumentException e) {
      return JavaUtils.completeExceptionally(e);
    }
  }

  @Override
  public long takeSnapshot() throws IOException {
    final Map<String, VersionedValue> copy;
    final TermIndex applied;
    synchronized (this) {
      // VersionedValue is immutable, so copying the map preserves the state at this index.
      copy = new TreeMap<>(values);
      applied = getLastAppliedTermIndex();
    }
    final File file = storage.getSnapshotFile(applied.getTerm(), applied.getIndex());
    try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new AtomicFileOutputStream(file)))) {
      out.writeInt(copy.size());
      for (Map.Entry<String, VersionedValue> entry : copy.entrySet()) {
        writeString(out, entry.getKey());
        writeString(out, entry.getValue().value);
        out.writeLong(entry.getValue().version);
      }
    }
    final MD5Hash digest = MD5FileUtil.computeAndSaveMd5ForFile(file);
    storage.updateLatestSnapshot(new SingleFileSnapshotInfo(new FileInfo(file.toPath(), digest), applied));
    return applied.getIndex();
  }

  private static void writeString(DataOutputStream out, String value) throws IOException {
    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    out.writeInt(bytes.length);
    out.write(bytes);
  }

  private static String readString(DataInputStream in, long snapshotSize) throws IOException {
    final int length = in.readInt();
    if (length < 0 || length > snapshotSize) {
      throw new IOException("Invalid snapshot string length");
    }
    final byte[] bytes = new byte[length];
    in.readFully(bytes);
    return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
  }
}
