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
package org.apache.ratis.grpc;

import org.apache.ratis.protocol.exceptions.ServerNotReadyException;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.security.TlsConf;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.InternalNettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ApplicationProtocolConfig;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ClientAuth;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslProvider;
import org.apache.ratis.util.IOUtils;
import org.apache.ratis.util.JavaUtils;
import org.apache.ratis.util.LogUtils;
import org.apache.ratis.util.ReflectionUtils;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.function.CheckedSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.security.Provider;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.ratis.thirdparty.io.netty.handler.ssl.SslProvider.OPENSSL;
import static org.apache.ratis.util.JavaUtils.acceptEach;
import static org.apache.ratis.util.NettyUtils.getJsseProvider;
import static org.apache.ratis.util.NettyUtils.initSslContextBuilderForServer;
import static org.apache.ratis.util.NettyUtils.setKeyManager;
import static org.apache.ratis.util.NettyUtils.setTrustManager;

public interface GrpcUtil {
  Logger LOG = LoggerFactory.getLogger(GrpcUtil.class);

  Metadata.Key<String> EXCEPTION_TYPE_KEY =
      Metadata.Key.of("exception-type", Metadata.ASCII_STRING_MARSHALLER);
  Metadata.Key<byte[]> EXCEPTION_OBJECT_KEY =
      Metadata.Key.of("exception-object-bin", Metadata.BINARY_BYTE_MARSHALLER);
  Metadata.Key<String> CALL_ID =
      Metadata.Key.of("call-id", Metadata.ASCII_STRING_MARSHALLER);
  Metadata.Key<String> HEARTBEAT =
      Metadata.Key.of("heartbeat", Metadata.ASCII_STRING_MARSHALLER);

  ApplicationProtocolConfig ALPN =
      new ApplicationProtocolConfig(ApplicationProtocolConfig.Protocol.ALPN,
          ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
          ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
          "h2");

  static StatusRuntimeException wrapException(Throwable t) {
    return wrapException(t, -1);
  }

  static StatusRuntimeException wrapException(Throwable t, long callId) {
    t = JavaUtils.unwrapCompletionException(t);
    Metadata trailers = new StatusRuntimeExceptionMetadataBuilder(t)
        .addCallId(callId)
        .build();
    return wrapException(t, trailers);
  }

  static StatusRuntimeException wrapException(Throwable t, long callId, boolean isHeartbeat) {
    t = JavaUtils.unwrapCompletionException(t);
    Metadata trailers = new StatusRuntimeExceptionMetadataBuilder(t)
        .addCallId(callId)
        .addIsHeartbeat(isHeartbeat)
        .build();
    return wrapException(t, trailers);
  }

  static StatusRuntimeException wrapException(Throwable t, Metadata trailers) {
    return new StatusRuntimeException(
        Status.INTERNAL.withCause(t).withDescription(t.getMessage()), trailers);
  }

  static Throwable unwrapThrowable(Throwable t) {
    if (t instanceof StatusRuntimeException) {
      final Throwable unwrapped = tryUnwrapThrowable((StatusRuntimeException)t);
      if (unwrapped != null) {
        return unwrapped;
      }
    }
    return JavaUtils.unwrapCompletionException(t);
  }

  static IOException unwrapException(StatusRuntimeException se) {
    final Throwable t = tryUnwrapThrowable(se);
    return t instanceof IOException? (IOException) t: new IOException(t != null? t: se);
  }

  static Throwable tryUnwrapThrowable(StatusRuntimeException se) {
    final Status status = se.getStatus();
    if (status != null && status.getCode() == Status.Code.DEADLINE_EXCEEDED) {
      return new TimeoutIOException(status.getDescription(), se);
    }

    final Metadata trailers = se.getTrailers();
    if (trailers == null) {
      return null;
    }

    final byte[] bytes = trailers.get(EXCEPTION_OBJECT_KEY);
    if (bytes != null) {
      try {
        return IOUtils.bytes2Object(bytes, Throwable.class);
      } catch (Exception e) {
        se.addSuppressed(e);
      }
    }

    if (status != null) {
      final String className = trailers.get(EXCEPTION_TYPE_KEY);
      if (className != null) {
        try {
          final Class<? extends Throwable> clazz = Class.forName(className).asSubclass(Throwable.class);
          final Throwable unwrapped = ReflectionUtils.instantiateException(clazz, status.getDescription());
          return unwrapped.initCause(se);
        } catch (Throwable e) {
          se.addSuppressed(e);
          return new IOException(se);
        }
      }
    }
    return null;
  }

  static long getCallId(Throwable t) {
    if (t instanceof StatusRuntimeException) {
      final Metadata trailers = ((StatusRuntimeException)t).getTrailers();
      if (trailers != null) {
        final String callId = trailers.get(CALL_ID);
        return callId != null ? Long.parseUnsignedLong(callId) : -1;
      }
    }
    return -1;
  }

  static boolean isHeartbeat(Throwable t) {
    if (t instanceof StatusRuntimeException) {
      final Metadata trailers = ((StatusRuntimeException)t).getTrailers();
      final String isHeartbeat = trailers != null ? trailers.get(HEARTBEAT) : null;
      return Boolean.parseBoolean(isHeartbeat);
    }
    return false;
  }

  static IOException unwrapIOException(Throwable t) {
    final IOException e;
    if (t instanceof StatusRuntimeException) {
      e = unwrapException((StatusRuntimeException) t);
    } else {
      e = IOUtils.asIOException(t);
    }
    return e;
  }

  static <REPLY, REPLY_PROTO> void asyncCall(
          StreamObserver<REPLY_PROTO> responseObserver,
          CheckedSupplier<CompletableFuture<REPLY>, IOException> supplier,
          Function<REPLY, REPLY_PROTO> toProto,
          Consumer<Throwable> warning) {
    try {
      supplier.get().whenComplete((reply, exception) -> {
        if (exception != null) {
          warning.accept(exception);
          responseObserver.onError(wrapException(exception));
        } else {
          responseObserver.onNext(toProto.apply(reply));
          responseObserver.onCompleted();
        }
      });
    } catch (Exception e) {
      warning.accept(e);
      responseObserver.onError(wrapException(e));
    }
  }

  static void warn(Logger log, Supplier<String> message, Throwable t) {
    LogUtils.warn(log, message, unwrapThrowable(t), StatusRuntimeException.class, ServerNotReadyException.class);
  }

  class StatusRuntimeExceptionMetadataBuilder {
    private final Metadata trailers = new Metadata();

    StatusRuntimeExceptionMetadataBuilder(Throwable t) {
      trailers.put(EXCEPTION_TYPE_KEY, t.getClass().getCanonicalName());
      trailers.put(EXCEPTION_OBJECT_KEY, IOUtils.object2Bytes(t));
    }

    StatusRuntimeExceptionMetadataBuilder addCallId(long callId) {
      if (callId > 0) {
        trailers.put(CALL_ID, String.valueOf(callId));
      }
      return this;
    }

    StatusRuntimeExceptionMetadataBuilder addIsHeartbeat(boolean isHeartbeat) {
      trailers.put(HEARTBEAT, String.valueOf(isHeartbeat));
      return this;
    }

    Metadata build() {
      return trailers;
    }
  }

  /**
   * Create a {@link NettyChannelBuilder} such that
   * (1) gRPC census stats/tracing is always disabled, and
   * (2) proxy can be enabled or disabled.
   * <p>
   * Note that grpc-census, which is a deprecated project, is not included in ratis-thirdparty.
   * When census is enabled (the default),
   * {@link NettyChannelBuilder#build()} tries to load the census classes on every call;
   * each attempt fails with an uncached {@link ClassNotFoundException}.
   * <p>
   * When proxy is disabled, the channel ignores any proxy settings and always connects directly;
   * see {@link GrpcConfigKeys#PROXY_ENABLED_KEY}.
   */
  static NettyChannelBuilder newNettyChannelBuilder(String target, boolean proxyEnabled) {
    final NettyChannelBuilder builder = NettyChannelBuilder.forTarget(target);
    InternalNettyChannelBuilder.setStatsEnabled(builder, false);
    InternalNettyChannelBuilder.setTracingEnabled(builder, false);
    if (!proxyEnabled) {
      builder.proxyDetector(uri -> null);
    }
    return builder;
  }

  /** Shut down the given channel using the default timeouts. */
  static void shutdownManagedChannel(ManagedChannel channel) {
    shutdownManagedChannel(channel,
        GrpcConfigKeys.CHANNEL_SHUTDOWN_GRACEFUL_TIMEOUT_DEFAULT,
        GrpcConfigKeys.CHANNEL_SHUTDOWN_FORCEFUL_TIMEOUT_DEFAULT);
  }

  /** The same as shutdownManagedChannels(Collections.singleton(channel), gracefulTimeout, forcefulTimeout). */
  static void shutdownManagedChannel(ManagedChannel channel,
      TimeDuration gracefulTimeout, TimeDuration forcefulTimeout) {
    shutdownManagedChannels(Collections.singleton(channel), gracefulTimeout, forcefulTimeout);
  }

  /** Shut down the given channels using the default timeouts. */
  static void shutdownManagedChannels(Collection<ManagedChannel> channels) {
    shutdownManagedChannels(channels,
        GrpcConfigKeys.CHANNEL_SHUTDOWN_GRACEFUL_TIMEOUT_DEFAULT,
        GrpcConfigKeys.CHANNEL_SHUTDOWN_FORCEFUL_TIMEOUT_DEFAULT);
  }

  /**
   * Shut down the given channels using the given timeouts.
   * It first tries {@link ManagedChannel#shutdown()} and then {@link ManagedChannel#shutdownNow()}.
   *
   * @param gracefulTimeout the wait time after {@link ManagedChannel#shutdown()}; non-positive skips this step.
   * @param forcefulTimeout the wait time after {@link ManagedChannel#shutdownNow()}.
   */
  static void shutdownManagedChannels(Collection<ManagedChannel> channels,
      TimeDuration gracefulTimeout, TimeDuration forcefulTimeout) {
    if (gracefulTimeout.isPositive()) {
      // Graceful shutdown
      acceptEach(channels, ManagedChannel::shutdown, "shutdown", LOG);
      awaitTermination(channels, gracefulTimeout, "shutdown");
    }

    // Forceful shutdown
    acceptEach(channels, ManagedChannel::shutdownNow, "shutdownNow", LOG);
    awaitTermination(channels, forcefulTimeout, "shutdownNow");
  }

  /** Wait for the given channels to terminate, up to the given timeout for all of them together. */
  static void awaitTermination(Collection<ManagedChannel> channels, TimeDuration timeout, String op) {
    if (Thread.currentThread().isInterrupted()) {
      return;
    }
    final long deadline = System.nanoTime() + timeout.toLong(TimeUnit.NANOSECONDS);
    for (ManagedChannel channel : channels) {
      try {
        if (!channel.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
          LOG.warn("Timed out ({}) waiting for {} of channel: {}", timeout, op, channel);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception e) {
        LOG.error("Failed to awaitTermination for channel {}", channel, e);
      }
    }
  }

  static SslContextBuilder configureSslContextBuilder(
      SslContextBuilder b, TlsConf tlsConf, SslProvider defaultSslProvider) {
    final Provider jsseProvider = getJsseProvider(tlsConf);
    if (jsseProvider != null) {
      b = configureJsseProvider(b, jsseProvider);
    } else {
      final SslProvider sslProvider = tlsConf.getSslProvider() != null
          ? tlsConf.getSslProvider() : defaultSslProvider;
      if (sslProvider == SslProvider.OPENSSL_REFCNT) {
        b = GrpcSslContexts.configure(b, OPENSSL).sslProvider(SslProvider.OPENSSL_REFCNT);
      } else {
        b = sslProvider != null ? GrpcSslContexts.configure(b, sslProvider) : GrpcSslContexts.configure(b);
      }
    }
    final List<String> protocols = tlsConf.getProtocols();
    if (protocols != null && !protocols.isEmpty()) {
      b.protocols(protocols.toArray(new String[0]));
    }
    final List<String> cipherSuites = tlsConf.getCipherSuites();
    if (cipherSuites != null && !cipherSuites.isEmpty()) {
      b.ciphers(cipherSuites, tlsConf.getCipherSuiteFilter());
    }
    return b;
  }

  static SslContextBuilder configureJsseProvider(SslContextBuilder b, Provider provider) {
    try {
      return GrpcSslContexts.configure(b, provider);
    } catch (IllegalArgumentException e) {
      if (!String.valueOf(e.getMessage()).contains("Unknown provider")) {
        throw e;
      }
      return b.sslProvider(SslProvider.JDK)
          .applicationProtocolConfig(ALPN)
          .sslContextProvider(provider);
    }
  }

  static SslContext buildSslContextForServer(GrpcTlsConfig tlsConf) {
    if (tlsConf == null) {
      return null;
    }
    SslContextBuilder b = initSslContextBuilderForServer(tlsConf.getKeyManager());
    if (tlsConf.getMtlsEnabled()) {
      b.clientAuth(ClientAuth.REQUIRE);
      setTrustManager(b, tlsConf.getTrustManager());
    }
    b = configureSslContextBuilder(b, tlsConf, OPENSSL);
    try {
      return b.build();
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to buildSslContextForServer from tlsConfig " + tlsConf, e);
    }
  }

  static SslContext buildSslContextForClient(GrpcTlsConfig tlsConf) {
    if (tlsConf == null) {
      return null;
    }

    final SslContextBuilder b = configureSslContextBuilder(SslContextBuilder.forClient(), tlsConf, null);
    setTrustManager(b, tlsConf.getTrustManager());
    if (tlsConf.getMtlsEnabled()) {
      setKeyManager(b, tlsConf.getKeyManager());
    }
    try {
      return b.build();
    } catch (SSLException e) {
      throw new IllegalArgumentException("Failed to buildSslContextForClient from tlsConfig " + tlsConf, e);
    }
  }
}
