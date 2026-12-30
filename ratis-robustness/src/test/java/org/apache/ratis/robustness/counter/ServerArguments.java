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
package org.apache.ratis.robustness.counter;

import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys.Read.ReadIndex.Type;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** The shared command-line format used to start a counter server JVM. */
final class ServerArguments {
  private static final int PEERS_START = 7;

  final RaftPeerId serverId;
  final RaftGroup group;
  final Path storageDirectory;
  final StartupOption startupOption;
  final boolean leaderLease;
  final Path readyFile;
  final Type readIndexType;

  ServerArguments(RaftPeerId serverId, RaftGroup group, Path storageDirectory, StartupOption startupOption,
      boolean leaderLease, Path readyFile, Type readIndexType) {
    this.serverId = Objects.requireNonNull(serverId, "serverId");
    this.group = Objects.requireNonNull(group, "group");
    this.storageDirectory = Objects.requireNonNull(storageDirectory, "storageDirectory");
    this.startupOption = Objects.requireNonNull(startupOption, "startupOption");
    this.leaderLease = leaderLease;
    this.readyFile = Objects.requireNonNull(readyFile, "readyFile");
    this.readIndexType = Objects.requireNonNull(readIndexType, "readIndexType");
    if (group.getPeer(serverId) == null) {
      throw new IllegalArgumentException("Server is missing from its group: " + serverId);
    }
  }

  String[] toArray() {
    final List<String> args = new ArrayList<>(Arrays.asList(serverId.toString(),
        group.getGroupId().getUuid().toString(), storageDirectory.toString(), startupOption.name(),
        Boolean.toString(leaderLease), readyFile.toString(), readIndexType.name()));
    for (RaftPeer peer : group.getPeers()) {
      args.add(peer.getId() + "=" + peer.getAddress());
    }
    return args.toArray(new String[0]);
  }

  static ServerArguments parse(String[] args) {
    if (args.length <= PEERS_START) {
      throw new IllegalArgumentException(
          "Expected server, group, storage, startup, lease, ready file, read index and peers");
    }
    for (String arg : args) {
      if (arg == null || arg.isEmpty()) {
        throw new IllegalArgumentException("Server arguments must not be empty");
      }
    }
    if (!("true".equals(args[4]) || "false".equals(args[4]))) {
      throw new IllegalArgumentException("Invalid leader lease setting: " + args[4]);
    }
    final List<RaftPeer> peers = new ArrayList<>();
    for (int i = PEERS_START; i < args.length; i++) {
      final String[] peer = args[i].split("=", 2);
      if (peer.length != 2 || peer[0].isEmpty() || peer[1].isEmpty()) {
        throw new IllegalArgumentException("Expected peerId=address: " + args[i]);
      }
      peers.add(RaftPeer.newBuilder().setId(peer[0]).setAddress(peer[1]).build());
    }
    return new ServerArguments(RaftPeerId.valueOf(args[0]),
        RaftGroup.valueOf(RaftGroupId.valueOf(UUID.fromString(args[1])), peers), Paths.get(args[2]),
        StartupOption.valueOf(args[3]), Boolean.parseBoolean(args[4]), Paths.get(args[5]), Type.valueOf(args[6]));
  }
}
