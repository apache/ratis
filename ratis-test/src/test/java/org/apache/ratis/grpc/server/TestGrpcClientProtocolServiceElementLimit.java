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
package org.apache.ratis.grpc.server;

import org.apache.ratis.BaseTest;
import org.apache.ratis.client.impl.ClientProtoUtils;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcUtil;
import org.apache.ratis.proto.RaftProtos.RaftClientReplyProto;
import org.apache.ratis.proto.RaftProtos.RaftClientRequestProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.apache.ratis.util.ProtoUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Test {@link GrpcConfigKeys.Server#SLIDING_WINDOW_ELEMENT_LIMIT_KEY} for the ordered streams. */
public class TestGrpcClientProtocolServiceElementLimit extends BaseTest {
  private static final int ELEMENT_LIMIT = 5;

  /** An ordered stream to a server which replies to a request only when {@link #reply(int)} is called. */
  private static class OrderedStream implements StreamObserver<RaftClientReplyProto> {
    private final RaftPeerId serverId = RaftPeerId.valueOf("s0");
    private final ClientId clientId = ClientId.randomId();
    private final RaftGroupId groupId = RaftGroupId.randomId();

    /** The requests submitted to the server, and the corresponding futures. */
    private final List<RaftClientRequest> submitted = new ArrayList<>();
    private final List<CompletableFuture<RaftClientReply>> futures = new ArrayList<>();

    /** The call ids of the replies, and the errors, received by the client. */
    private final List<Long> replied = new ArrayList<>();
    private final List<Throwable> errors = new ArrayList<>();

    private final StreamObserver<RaftClientRequestProto> requests;

    OrderedStream(RaftProperties properties) {
      // Use a direct executor so that everything runs in the test thread.
      final GrpcClientProtocolService service = new GrpcClientProtocolService(() -> serverId, this::submit,
          MoreExecutors.newDirectExecutorService(), GrpcConfigKeys.Server.slidingWindowElementLimit(properties));
      this.requests = service.ordered(this);
    }

    private CompletableFuture<RaftClientReply> submit(RaftClientRequest request) {
      final CompletableFuture<RaftClientReply> future = new CompletableFuture<>();
      submitted.add(request);
      futures.add(future);
      return future;
    }

    /** Send the requests with seqNum in [begin, end); sending a seqNum again is a retry. */
    void send(int begin, int end) {
      for (int seqNum = begin; seqNum < end; seqNum++) {
        requests.onNext(ClientProtoUtils.toRaftClientRequestProto(RaftClientRequest.newBuilder()
            .setClientId(clientId)
            .setServerId(serverId)
            .setGroupId(groupId)
            .setCallId(seqNum)
            .setMessage(Message.valueOf("m" + seqNum))
            .setType(RaftClientRequest.writeRequestType())
            .setSlidingWindowEntry(ProtoUtils.toSlidingWindowEntry(seqNum, seqNum == 0))
            .build()));
      }
    }

    void reply(int seqNum) {
      futures.get(seqNum).complete(RaftClientReply.newBuilder()
          .setRequest(submitted.get(seqNum))
          .setSuccess()
          .build());
    }

    void assertNoErrors() {
      Assertions.assertEquals(Collections.emptyList(), errors);
    }

    void assertRejected() {
      Assertions.assertEquals(1, errors.size());
      Assertions.assertInstanceOf(ResourceUnavailableException.class, GrpcUtil.unwrapIOException(errors.get(0)));
    }

    @Override
    public void onNext(RaftClientReplyProto reply) {
      replied.add(reply.getRpcReply().getCallId());
    }

    @Override
    public void onError(Throwable t) {
      errors.add(t);
    }

    @Override
    public void onCompleted() {
    }
  }

  private static OrderedStream newStream() {
    final RaftProperties properties = new RaftProperties();
    GrpcConfigKeys.Server.setSlidingWindowElementLimit(properties, ELEMENT_LIMIT);
    return new OrderedStream(properties);
  }

  @Test
  public void testRejectNewRequest() {
    final OrderedStream stream = newStream();
    stream.send(0, ELEMENT_LIMIT);
    stream.assertNoErrors();

    // the window is full
    stream.send(ELEMENT_LIMIT, ELEMENT_LIMIT + 1);
    stream.assertRejected();
    Assertions.assertEquals(ELEMENT_LIMIT, stream.submitted.size());
  }

  @Test
  public void testRetryIsNotRejected() {
    final OrderedStream stream = newStream();
    stream.send(0, ELEMENT_LIMIT);

    // the window is full, retry all the requests
    stream.send(0, ELEMENT_LIMIT);
    stream.assertNoErrors();
    Assertions.assertEquals(ELEMENT_LIMIT, stream.submitted.size(), "A retry must not be submitted again");

    // the retries must not have changed the number of pending requests
    stream.send(ELEMENT_LIMIT, ELEMENT_LIMIT + 1);
    stream.assertRejected();
    Assertions.assertEquals(ELEMENT_LIMIT, stream.submitted.size());
  }

  @Test
  public void testReplyFreesSlot() {
    final OrderedStream stream = newStream();
    stream.send(0, ELEMENT_LIMIT);

    // an out-of-order reply is held until the previous requests are replied, so it frees nothing by itself
    stream.reply(1);
    Assertions.assertEquals(Collections.emptyList(), stream.replied);
    stream.reply(0);
    Assertions.assertEquals(Arrays.asList(0L, 1L), stream.replied);

    // exactly two slots are available
    stream.send(ELEMENT_LIMIT, ELEMENT_LIMIT + 2);
    stream.assertNoErrors();
    Assertions.assertEquals(ELEMENT_LIMIT + 2, stream.submitted.size());
    stream.send(ELEMENT_LIMIT + 2, ELEMENT_LIMIT + 3);
    stream.assertRejected();
  }

  @Test
  public void testUnlimitedByDefault() {
    final OrderedStream stream = new OrderedStream(new RaftProperties());
    final int n = 100 * ELEMENT_LIMIT;
    stream.send(0, n);
    stream.assertNoErrors();
    Assertions.assertEquals(n, stream.submitted.size());
  }
}
