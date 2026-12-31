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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.metrics.reporter.prometheus;

import org.apache.iotdb.metrics.i18n.MetricsMessages;

import org.apache.ratis.thirdparty.io.netty.bootstrap.ServerBootstrap;
import org.apache.ratis.thirdparty.io.netty.buffer.ByteBuf;
import org.apache.ratis.thirdparty.io.netty.buffer.ByteBufAllocator;
import org.apache.ratis.thirdparty.io.netty.buffer.ByteBufUtil;
import org.apache.ratis.thirdparty.io.netty.channel.Channel;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelFuture;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelFutureListener;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelHandlerContext;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelInitializer;
import org.apache.ratis.thirdparty.io.netty.channel.EventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.SimpleChannelInboundHandler;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.Epoll;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.group.ChannelGroupFuture;
import org.apache.ratis.thirdparty.io.netty.channel.group.DefaultChannelGroup;
import org.apache.ratis.thirdparty.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.socket.SocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.DefaultFullHttpResponse;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.DefaultHttpResponse;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpChunkedInput;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpHeaderNames;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpMethod;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpObject;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpRequest;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpResponse;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpServerCodec;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpUtil;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.HttpVersion;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.QueryStringDecoder;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.TooLongHttpHeaderException;
import org.apache.ratis.thirdparty.io.netty.handler.codec.http.TooLongHttpLineException;
import org.apache.ratis.thirdparty.io.netty.handler.flush.FlushConsolidationHandler;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.ratis.thirdparty.io.netty.handler.stream.ChunkedInput;
import org.apache.ratis.thirdparty.io.netty.handler.stream.ChunkedWriteHandler;
import org.apache.ratis.thirdparty.io.netty.util.concurrent.DefaultThreadFactory;
import org.apache.ratis.thirdparty.io.netty.util.concurrent.GlobalEventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** HTTP transport for the Prometheus endpoint. Only the shaded classes are shared with Ratis. */
final class PrometheusHttpServer implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(PrometheusHttpServer.class);
  private static final int STOP_TIMEOUT_SECONDS = 10;

  // In Edge, ConfigNode and DataNode share HTTP workers but own separate channels.
  private static EventLoopGroup sharedLoops;
  private static int users;

  private static synchronized EventLoopGroup acquireLoops() {
    if (sharedLoops == null) {
      int workers =
          Integer.getInteger(
              "reactor.netty.ioWorkerCount",
              Math.max(Runtime.getRuntime().availableProcessors(), 4));
      boolean useEpoll =
          Boolean.parseBoolean(System.getProperty("reactor.netty.native", "true"))
              && Epoll.isAvailable();
      DefaultThreadFactory factory =
          new DefaultThreadFactory(
              useEpoll ? "prometheus-http-epoll" : "prometheus-http-nio", true);
      sharedLoops =
          useEpoll
              ? new EpollEventLoopGroup(workers, factory)
              : new NioEventLoopGroup(workers, factory);
    }
    users++;
    return sharedLoops;
  }

  private static synchronized void releaseLoops() {
    if (--users == 0) {
      sharedLoops.shutdownGracefully(0, STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      sharedLoops = null;
    }
  }

  private EventLoopGroup loops;
  private final DefaultChannelGroup channels =
      new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);
  private final Predicate<String> authenticate;
  private final Supplier<String> scrape;
  // Keep one party registered until shutdown. Each scrape stays registered through its final write.
  private final Phaser inFlight = new Phaser(1);
  private volatile boolean stopping;
  private Channel listener;

  PrometheusHttpServer(Predicate<String> authenticate, Supplier<String> scrape) {
    this.authenticate = authenticate;
    this.scrape = scrape;
  }

  void bind(int port, SslContext ssl) throws ExecutionException, TimeoutException {
    loops = acquireLoops();
    ChannelFuture binding =
        new ServerBootstrap()
            .group(loops)
            .channel(
                loops instanceof EpollEventLoopGroup
                    ? EpollServerSocketChannel.class
                    : NioServerSocketChannel.class)
            .childHandler(
                new ChannelInitializer<SocketChannel>() {
                  @Override
                  protected void initChannel(SocketChannel ch) {
                    channels.add(ch);
                    if (ssl != null) {
                      ch.pipeline().addLast(ssl.newHandler(ch.alloc()));
                    }
                    ch.pipeline()
                        .addLast(
                            // ChunkedWriteHandler flushes every chunk. Batch flushes within a read.
                            new FlushConsolidationHandler(8, true),
                            new HttpServerCodec(),
                            new ChunkedWriteHandler(),
                            new MetricsHandler());
                  }
                })
            .bind(port);
    listener = binding.channel();
    channels.add(listener);
    try {
      binding.get(45, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ExecutionException(e);
    }
  }

  int port() {
    return ((InetSocketAddress) listener.localAddress()).getPort();
  }

  @Override
  public synchronized void close() throws ExecutionException, TimeoutException {
    if (loops == null) {
      return;
    }
    stopping = true;
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
    try {
      if (listener != null) {
        listener.close();
      }
      ChannelGroupFuture closed;
      int phase = inFlight.arriveAndDeregister();
      try {
        inFlight.awaitAdvanceInterruptibly(
            phase, deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
      } finally {
        // Force remaining connections closed on timeout or interruption as well.
        closed = channels.close();
      }
      closed.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ExecutionException(e);
    } finally {
      loops = null;
      releaseLoops();
    }
  }

  private static boolean isMetricsPath(String target) {
    if (target.startsWith("/")) {
      return "/metrics".equals(new QueryStringDecoder(target).rawPath());
    }
    // Proxies can send an absolute URI in the request line.
    try {
      URI uri = new URI(target);
      return uri.getRawAuthority() != null
          && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
          && "/metrics".equals(uri.getRawPath());
    } catch (URISyntaxException e) {
      return false;
    }
  }

  // Keep neither request headers (including credentials) nor snapshots in the pipeline queue.
  private record PendingRequest(
      HttpVersion version, HttpResponseStatus status, boolean keepAlive) {}

  private final class MetricsHandler extends SimpleChannelInboundHandler<HttpObject> {
    private static final int MAX_PENDING_REQUESTS = 16;
    private final ArrayDeque<PendingRequest> pending = new ArrayDeque<>();
    private boolean writing;
    private boolean closing;

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject message) {
      // Route on headers. SimpleChannelInboundHandler releases each unused body chunk.
      if (!(message instanceof HttpRequest request)) {
        if (!message.decoderResult().isSuccess()) {
          ctx.close();
        }
        return;
      }
      if (closing) {
        return;
      }
      // Turning off auto-read cannot recall requests already decoded in this read. Reserve
      // the last slot for a final 503 so overload never reorders earlier responses.
      HttpResponseStatus status =
          pending.size() == MAX_PENDING_REQUESTS - 1
              ? HttpResponseStatus.SERVICE_UNAVAILABLE
              : requestStatus(request);
      boolean keepAlive =
          request.decoderResult().isSuccess()
              && HttpUtil.isKeepAlive(request)
              && !HttpUtil.is100ContinueExpected(request)
              && !HttpResponseStatus.SERVICE_UNAVAILABLE.equals(status);
      closing = !keepAlive;
      PendingRequest next = new PendingRequest(request.protocolVersion(), status, keepAlive);
      if (writing) {
        pending.addLast(next);
        ctx.channel().config().setAutoRead(false);
      } else {
        respond(ctx, next);
      }
    }

    private HttpResponseStatus requestStatus(HttpRequest request) {
      if (!request.decoderResult().isSuccess()) {
        Throwable cause = request.decoderResult().cause();
        if (cause instanceof TooLongHttpLineException) {
          return HttpResponseStatus.REQUEST_URI_TOO_LONG;
        }
        if (cause instanceof TooLongHttpHeaderException) {
          return HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE;
        }
        return HttpResponseStatus.BAD_REQUEST;
      }
      if (!HttpMethod.GET.equals(request.method()) || !isMetricsPath(request.uri())) {
        return HttpResponseStatus.NOT_FOUND;
      }
      return authenticate.test(request.headers().get(HttpHeaderNames.AUTHORIZATION))
          ? HttpResponseStatus.OK
          : HttpResponseStatus.UNAUTHORIZED;
    }

    private void respond(ChannelHandlerContext ctx, PendingRequest request) {
      writing = true;
      if (stopping || inFlight.register() < 0) {
        reject(ctx, request, HttpResponseStatus.SERVICE_UNAVAILABLE);
        return;
      }
      ChannelFuture write = null;
      try {
        if (stopping) {
          write = reject(ctx, request, HttpResponseStatus.SERVICE_UNAVAILABLE);
        } else if (request.status() != HttpResponseStatus.OK) {
          write = reject(ctx, request, request.status());
        } else {
          write = sendMetrics(ctx, request);
        }
      } finally {
        if (write == null) {
          inFlight.arriveAndDeregister();
        } else {
          write.addListener((ChannelFutureListener) future -> finishWrite(ctx, request, future));
        }
      }
    }

    private void finishWrite(
        ChannelHandlerContext ctx, PendingRequest request, ChannelFuture future) {
      inFlight.arriveAndDeregister();
      if (!future.isSuccess() || !request.keepAlive() || !ctx.channel().isActive()) {
        ctx.close();
      } else if (pending.isEmpty()) {
        writing = false;
        ctx.channel().config().setAutoRead(ctx.channel().isWritable());
      } else {
        respond(ctx, pending.removeFirst());
      }
    }

    private ChannelFuture sendMetrics(ChannelHandlerContext ctx, PendingRequest request) {
      String metrics;
      try {
        metrics = scrape.get();
      } catch (RuntimeException e) {
        LOGGER.error(MetricsMessages.LOG_FAILED_TO_COLLECT_PROMETHEUS_METRICS_4C5DE8B5, e);
        return reject(ctx, request, HttpResponseStatus.INTERNAL_SERVER_ERROR);
      }
      HttpResponse response = new DefaultHttpResponse(request.version(), HttpResponseStatus.OK);
      response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain");
      if (HttpVersion.HTTP_1_1.equals(request.version())) {
        HttpUtil.setTransferEncodingChunked(response, true);
      } else {
        HttpUtil.setContentLength(response, ByteBufUtil.utf8Bytes(metrics));
      }
      HttpUtil.setKeepAlive(response, request.keepAlive());
      ctx.write(response);
      return ctx.writeAndFlush(new HttpChunkedInput(new MetricsChunks(metrics)));
    }

    private ChannelFuture reject(
        ChannelHandlerContext ctx, PendingRequest request, HttpResponseStatus status) {
      HttpResponse response = new DefaultFullHttpResponse(request.version(), status);
      if (status.equals(HttpResponseStatus.UNAUTHORIZED)) {
        response.headers().set(HttpHeaderNames.WWW_AUTHENTICATE, "Basic realm=\"metrics\"");
      }
      HttpUtil.setContentLength(response, 0);
      boolean keepAlive = request.keepAlive() && status.code() < 500;
      HttpUtil.setKeepAlive(response, keepAlive);
      ChannelFuture write = ctx.writeAndFlush(response);
      if (status.code() >= 500) {
        // A terminal error overrides the original request's keep-alive preference.
        closing = true;
        write.addListener(ChannelFutureListener.CLOSE);
      }
      return write;
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
      ctx.channel()
          .config()
          .setAutoRead(pending.isEmpty() && !closing && ctx.channel().isWritable());
      ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
      ctx.close();
    }
  }

  // ChunkedWriteHandler pulls the next chunk only when the channel is writable.
  static final class MetricsChunks implements ChunkedInput<ByteBuf> {
    private static final int CHUNK_SIZE = 8 * 1024;
    private final String metrics;
    private int offset;
    private long written;

    MetricsChunks(String metrics) {
      this.metrics = metrics;
    }

    @Override
    public boolean isEndOfInput() {
      return offset == metrics.length();
    }

    @Override
    public ByteBuf readChunk(ByteBufAllocator allocator) {
      if (isEndOfInput()) {
        return null;
      }
      int end = offset + Math.min(CHUNK_SIZE, metrics.length() - offset);
      if (end < metrics.length()
          && Character.isSurrogatePair(metrics.charAt(end - 1), metrics.charAt(end))) {
        end--;
      }
      ByteBuf chunk = ByteBufUtil.writeUtf8(allocator, metrics.substring(offset, end));
      offset = end;
      written += chunk.readableBytes();
      return chunk;
    }

    @Override
    @Deprecated
    public ByteBuf readChunk(ChannelHandlerContext ctx) {
      return readChunk(ctx.alloc());
    }

    @Override
    public long length() {
      return -1;
    }

    @Override
    public long progress() {
      return written;
    }

    @Override
    public void close() {
      // No resources are retained between reads.
    }
  }
}
