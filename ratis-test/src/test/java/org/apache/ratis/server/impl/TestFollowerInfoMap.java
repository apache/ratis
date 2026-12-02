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
package org.apache.ratis.server.impl;

import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.impl.LeaderStateImpl.CurrentOldFollowerInfos;
import org.apache.ratis.server.impl.LeaderStateImpl.FollowerInfoMap;
import org.apache.ratis.server.leader.FollowerInfo;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class TestFollowerInfoMap {
  @Test
  void testCacheReuseAndRefreshAfterFollowerInfoReplacement() {
    final RaftPeer leader = peer("s0");
    final RaftPeer follower1 = peer("s1");
    final RaftPeer follower2 = peer("s2");

    final RaftConfigurationImpl oldConf = RaftConfigurationImpl.newBuilder()
        .setConf(Arrays.asList(leader, follower1, follower2))
        .build();

    final RaftConfigurationImpl jointConf = RaftConfigurationImpl.newBuilder()
        .setConf(Arrays.asList(follower1, follower2))
        .setOldConf(oldConf)
        .build();

    final FollowerInfoMap map = new FollowerInfoMap(leader.getId());
    map.put(follower1.getId(), mock(FollowerInfo.class));
    map.put(follower2.getId(), mock(FollowerInfo.class));

    final CurrentOldFollowerInfos stable = map.getFollowerInfos(oldConf);
    assertSame(stable, map.getFollowerInfos(oldConf), "Stable configuration cache miss");

    final CurrentOldFollowerInfos joint = map.getFollowerInfos(jointConf);
    assertEquals(2, joint.getCurrent().size());
    assertEquals(2, joint.getOld().size());
    assertSame(joint, map.getFollowerInfos(jointConf), "Joint configuration cache miss");

    final FollowerInfo replacement = mock(FollowerInfo.class);
    map.put(follower1.getId(), replacement);

    final CurrentOldFollowerInfos refreshed = map.getFollowerInfos(jointConf);
    assertNotSame(joint, refreshed);
    assertTrue(refreshed.getCurrent().contains(replacement));
    assertTrue(refreshed.getOld().contains(replacement));
  }

  private static RaftPeer peer(String id) {
    return RaftPeer.newBuilder().setId(RaftPeerId.valueOf(id)).build();
  }
}
