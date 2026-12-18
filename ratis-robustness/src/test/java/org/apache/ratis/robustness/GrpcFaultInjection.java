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

import org.apache.ratis.grpc.server.GrpcServices;
import org.apache.ratis.proto.RaftProtos.RaftClientReplyProto;
import org.apache.ratis.proto.RaftProtos.RaftClientRequestProto;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCall;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;

import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** One-shot client RPC faults, installed through the existing gRPC customizer. */
public final class GrpcFaultInjection implements GrpcServices.Customizer, ServerInterceptor {
  private enum Mode {DELAY_REQUEST, DELAY_REPLY, LOSE_REPLY}

  private static final class Fault {
    private final Mode mode;
    private final int delayMillis;

    Fault(Mode mode, int delayMillis) {
      this.mode = mode;
      this.delayMillis = delayMillis;
    }
  }

  private final ClientHistory<?, ?> history;
  private final AtomicReference<Fault> armed = new AtomicReference<>();
  private final AtomicInteger injected = new AtomicInteger();

  public GrpcFaultInjection(ClientHistory<?, ?> history) {
    this.history = history;
  }

  public void loseNextWriteReply() {
    armed.set(new Fault(Mode.LOSE_REPLY, 0));
  }

  public void delayNextRequest(int millis) {
    arm(Mode.DELAY_REQUEST, millis);
  }

  public void delayNextReply(int millis) {
    arm(Mode.DELAY_REPLY, millis);
  }

  private void arm(Mode mode, int millis) {
    if (millis <= 0 || millis > 1000) {
      throw new IllegalArgumentException("Fault delay must be between 1 and 1000 ms");
    }
    armed.set(new Fault(mode, millis));
  }

  public int getInjectedCount() {
    return injected.get();
  }

  public void clear() {
    armed.set(null);
  }

  private Fault take(boolean request) {
    final Fault fault = armed.get();
    return fault != null && (fault.mode == Mode.DELAY_REQUEST) == request
        && armed.compareAndSet(fault, null)? fault : null;
  }

  private void delay(Fault fault, long callId) {
    history.fault(fault.mode.name(), "callId=" + callId + ", delayMillis=" + fault.delayMillis);
    injected.incrementAndGet();
    try {
      Thread.sleep(fault.delayMillis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted fault injection", e);
    }
  }

  @Override
  public NettyServerBuilder customize(NettyServerBuilder builder, EnumSet<GrpcServices.Type> types) {
    return types.contains(GrpcServices.Type.CLIENT)? builder.intercept(this) : builder;
  }

  @Override
  public <R, S> ServerCall.Listener<R> interceptCall(ServerCall<R, S> call, Metadata headers,
      ServerCallHandler<R, S> next) {
    final Set<Long> writes = ConcurrentHashMap.newKeySet();
    final ServerCall<R, S> wrapper = new ForwardingServerCall.SimpleForwardingServerCall<R, S>(call) {
      private boolean closed;

      @Override
      public synchronized void sendMessage(S message) {
        if (closed) {
          return;
        }
        if (message instanceof RaftClientReplyProto) {
          final RaftClientReplyProto reply = (RaftClientReplyProto)message;
          if (writes.remove(reply.getRpcReply().getCallId()) && reply.getRpcReply().getSuccess()) {
            final Fault fault = take(false);
            if (fault != null) {
              delay(fault, reply.getRpcReply().getCallId());
              if (fault.mode == Mode.LOSE_REPLY) {
                // Execution has completed. Break the entire stream so retries see a transport failure.
                closed = true;
                super.close(Status.UNAVAILABLE.withDescription("Injected lost write reply"), new Metadata());
                return;
              }
            }
          }
        }
        super.sendMessage(message);
      }

      @Override
      public synchronized void close(Status status, Metadata trailers) {
        if (!closed) {
          closed = true;
          super.close(status, trailers);
        }
      }
    };
    return new ForwardingServerCallListener.SimpleForwardingServerCallListener<R>(next.startCall(wrapper, headers)) {
      @Override
      public void onMessage(R message) {
        if (message instanceof RaftClientRequestProto) {
          final RaftClientRequestProto request = (RaftClientRequestProto)message;
          if (request.hasWrite()) {
            writes.add(request.getRpcRequest().getCallId());
            final Fault fault = take(true);
            if (fault != null) {
              delay(fault, request.getRpcRequest().getCallId());
            }
          }
        }
        // gRPC serializes inbound callbacks; the reply wrapper serializes outbound callbacks too.
        super.onMessage(message);
      }
    };
  }
}
