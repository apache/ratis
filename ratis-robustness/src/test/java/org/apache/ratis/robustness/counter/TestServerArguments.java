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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Paths;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TestServerArguments {
  static Stream<Arguments> configurations() {
    return Stream.of(Type.values()).flatMap(type -> Stream.of(false, true).flatMap(lease ->
        Stream.of(StartupOption.FORMAT, StartupOption.RECOVER).map(startup -> Arguments.of(type, lease, startup))));
  }

  private static RaftGroup group() {
    return RaftGroup.valueOf(RaftGroupId.randomId(),
        RaftPeer.newBuilder().setId("s0").setAddress("127.0.0.1:12345").build(),
        RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:12346").build());
  }

  @ParameterizedTest
  @MethodSource("configurations")
  public void testArgumentsRoundTrip(Type type, boolean lease, StartupOption startup) {
    final RaftGroup group = group();
    final ServerArguments original = new ServerArguments(RaftPeerId.valueOf("s0"), group,
        Paths.get("storage with spaces"), startup, lease, Paths.get("report with spaces", "s0.ready"), type);
    final ServerArguments decoded = ServerArguments.parse(original.toArray());
    assertEquals(original.serverId, decoded.serverId);
    assertEquals(original.group.getGroupId(), decoded.group.getGroupId());
    assertEquals(original.group.getPeers().size(), decoded.group.getPeers().size());
    for (RaftPeer peer : original.group.getPeers()) {
      assertEquals(peer.getAddress(), decoded.group.getPeer(peer.getId()).getAddress());
    }
    assertEquals(original.storageDirectory, decoded.storageDirectory);
    assertEquals(startup, decoded.startupOption);
    assertEquals(lease, decoded.leaderLease);
    assertEquals(original.readyFile, decoded.readyFile);
    assertEquals(type, decoded.readIndexType);
  }

  @Test
  public void testMalformedArgumentsAreRejected() {
    final ServerArguments original = new ServerArguments(RaftPeerId.valueOf("s0"), group(), Paths.get("storage"),
        StartupOption.FORMAT, true, Paths.get("s0.ready"), Type.COMMIT_INDEX);
    assertThrows(IllegalArgumentException.class, () -> ServerArguments.parse(new String[0]));
    for (int index : new int[]{0, 1, 2, 3, 4, 5, 6, 7}) {
      final String[] invalid = original.toArray();
      invalid[index] = "";
      assertThrows(IllegalArgumentException.class, () -> ServerArguments.parse(invalid));
    }
    final String[] invalidBoolean = original.toArray();
    invalidBoolean[4] = "yes";
    assertThrows(IllegalArgumentException.class, () -> ServerArguments.parse(invalidBoolean));
    final String[] invalidPeer = original.toArray();
    invalidPeer[7] = "s0";
    assertThrows(IllegalArgumentException.class, () -> ServerArguments.parse(invalidPeer));
    final String[] absentServer = original.toArray();
    absentServer[0] = "absent";
    assertThrows(IllegalArgumentException.class, () -> ServerArguments.parse(absentServer));
  }
}
