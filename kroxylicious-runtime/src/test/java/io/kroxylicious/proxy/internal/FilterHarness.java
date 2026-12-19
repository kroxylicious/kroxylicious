/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.proxy.internal;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collector;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.protocol.ApiKeys;
import io.kroxylicious.kafka.common.protocol.ApiMessage;
import io.kroxylicious.proxy.config.CacheConfiguration;
import io.kroxylicious.proxy.config.ProxyProtocolMode;
import io.kroxylicious.proxy.config.TargetCluster;
import io.kroxylicious.proxy.filter.Filter;
import io.kroxylicious.proxy.frame.DecodedRequestFrame;
import io.kroxylicious.proxy.frame.DecodedResponseFrame;
import io.kroxylicious.proxy.frame.OpaqueRequestFrame;
import io.kroxylicious.proxy.frame.OpaqueResponseFrame;
import io.kroxylicious.proxy.frame.PathElement;
import io.kroxylicious.proxy.internal.filter.FilterAndInvoker;
import io.kroxylicious.proxy.internal.net.EndpointBinding;
import io.kroxylicious.proxy.internal.net.EndpointGateway;
import io.kroxylicious.proxy.internal.routing.DirectRouting;
import io.kroxylicious.proxy.internal.subject.DefaultSubjectBuilder;
import io.kroxylicious.proxy.model.VirtualClusterModel;
import io.kroxylicious.proxy.service.HostPort;
import io.kroxylicious.proxy.service.NodeIdentificationStrategy;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A test harness for {@link Filter} implementations.
 */
public abstract class FilterHarness {
    public static final String TEST_CLIENT = "test-client";
    public static final InetSocketAddress TEST_PEER_ADDRESS = new InetSocketAddress("192.0.2.1", 12345);
    public static final List<HostPort> TARGET_CLUSTER_BOOTSTRAP = List.of(HostPort.parse("targetCluster:9091"));
    protected EmbeddedChannel channel;
    protected EmbeddedChannel inboundChannel;

    private final AtomicInteger outboundCorrelationId = new AtomicInteger(1);
    private final Map<Integer, Correlation> pendingInternalRequestMap = new HashMap<>();
    private long timeoutMs = 1000L;
    ClientConnectionStateMachine clientConnectionStateMachine;

    /**
     * Sets the timeout for applied to the filters.
     *
     * @param timeoutMs timeout in millis
     * @return this
     */
    protected FilterHarness timeout(long timeoutMs) {
        this.timeoutMs = timeoutMs;
        return this;
    }

    /**
     * Build a {@link #channel} containing a {@link FilterHandler} for each the given {@link Filter}.
     *
     * @param filters - the filters to associate with the channel.
     */
    // FutureReturnValueIgnored: closing the EmbeddedChannel in this test-only mock callback is
    // best-effort; tests observe the outcome via channel.isOpen(), not the close future.
    @SuppressWarnings("FutureReturnValueIgnored")
    protected void buildChannel(Filter... filters) {
        assertNull(channel, "Channel already built");

        final TargetCluster targetCluster = new TargetCluster(TARGET_CLUSTER_BOOTSTRAP.get(0).toString(), Optional.empty());
        var testVirtualCluster = new VirtualClusterModel("TestVirtualCluster", new DirectRouting("upstream", targetCluster), false,
                false, List.of(), CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);
        NodeIdentificationStrategy nodeIdentificationStrategy = mock(NodeIdentificationStrategy.class);
        testVirtualCluster.addGateway("default", nodeIdentificationStrategy, Optional.empty(), ProxyProtocolMode.FORBIDDEN);
        inboundChannel = new EmbeddedChannel() {
            @Override
            protected SocketAddress remoteAddress0() {
                return TEST_PEER_ADDRESS;
            }
        };
        var channelProcessors = Stream.<ChannelHandler> of(new CorrelationIdIssuer(), new InternalRequestTracker());

        var endpointBinding = mock(EndpointBinding.class);
        when(endpointBinding.nodeId()).thenReturn(0);
        var gw = mock(EndpointGateway.class);
        when(gw.virtualCluster()).thenReturn(testVirtualCluster);
        when(endpointBinding.endpointGateway()).thenReturn(gw);

        var kafkaSession = new KafkaSession(KafkaSessionState.ESTABLISHING);
        clientConnectionStateMachine = new ClientConnectionStateMachine(endpointBinding, new DefaultSubjectBuilder(List.of()), kafkaSession);
        var forwarding = new ClientConnectionState.Forwarding();
        var mockScsm = mock(ServerConnectionStateMachine.class);
        var mockFrontendHandler = mock(KafkaProxyFrontendHandler.class);
        when(mockFrontendHandler.clientChannel()).thenReturn(inboundChannel);
        clientConnectionStateMachine.forceState(
                forwarding,
                mockFrontendHandler,
                java.util.Map.of(new io.kroxylicious.proxy.service.HostPort("broker", 9092), mockScsm),
                kafkaSession,
                true);
        var filterHandlers = IntStream.range(0, filters.length)
                .mapToObj(i -> Map.entry(i, filters[i]))
                .collect(Collector.of(ArrayDeque<Map.Entry<Integer, Filter>>::new, ArrayDeque::addLast, (d1, d2) -> {
                    d2.addAll(d1);
                    return d2;
                })) // reverses order
                .stream()
                .map(e -> new FilterHandler(getOnlyElement(FilterAndInvoker.build(e.getValue().getClass().getSimpleName(), e.getValue())), timeoutMs, null,
                        inboundChannel, clientConnectionStateMachine, e.getKey()))

                .map(ChannelHandler.class::cast);
        var frontendAdapter = new ChannelDuplexHandler() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                boolean isInternal = msg instanceof InternalResponseFrame<?>;
                if (!isInternal) {
                    clientConnectionStateMachine.onBeforeClientResponse(msg);
                }
                super.write(ctx, msg, promise);
                if (!isInternal) {
                    clientConnectionStateMachine.onClientResponseWritten();
                }
            }
        };
        var handlers = Stream.concat(Stream.of(frontendAdapter), Stream.concat(filterHandlers, channelProcessors));

        channel = new EmbeddedChannel(handlers.toArray(ChannelHandler[]::new));
        // When requestClose() initiates drain, the CCSM calls inClosed() on the frontend handler
        // once all in-flight requests drain. Configure that callback to close the test channel so
        // that channel.isOpen() correctly reflects the connection-closed state in tests.
        doAnswer(inv -> {
            channel.close();
            return null;
        }).when(mockFrontendHandler).inClosed(any());
    }

    /**
     * Write a client request to the pipeline.
     * @param data The request body.
     * @return The frame that was sent.
     * @param <B> The type of the request.
     */
    protected <B extends ApiMessage> DecodedRequestFrame<B> writeRequest(B data) {
        var apiKey = ApiKeys.forId(data.apiKey());
        var header = new RequestHeaderData();
        int correlationId = 42;
        header.setCorrelationId(correlationId);
        header.setRequestApiKey(apiKey.id);
        header.setRequestApiVersion(apiKey.latestVersion());
        header.setClientId(TEST_CLIENT);
        return writeRequest(header, data);
    }

    /**
     * Write a client request to the pipeline.
     * @param data The request body.
     * @return The frame that was sent.
     * @param <B> The type of the request.
     */
    protected <B extends ApiMessage> InternalRequestFrame<B> writeInternalRequest(B data, Filter recipient) {
        var apiKey = ApiKeys.forId(data.apiKey());
        var header = new RequestHeaderData();
        int correlationId = 42;
        header.setCorrelationId(correlationId);
        header.setRequestApiKey(apiKey.id);
        header.setRequestApiVersion(apiKey.latestVersion());
        header.setClientId(TEST_CLIENT);
        return writeInternalRequest(header, data, recipient);
    }

    /**
     * Write a client request to the pipeline.
     * @param headerData The request header.
     * @param data The request body.
     * @return The frame that was sent.
     * @param <B> The type of the request.
     */
    protected <B extends ApiMessage> DecodedRequestFrame<B> writeRequest(RequestHeaderData headerData, B data) {
        var frame = new DecodedRequestFrame<>(headerData.requestApiVersion(), headerData.correlationId(), false, headerData, data);
        return writeRequest(frame);
    }

    protected <B extends ApiMessage> InternalRequestFrame<B> writeInternalRequest(RequestHeaderData headerData, B data, Filter recipient) {
        var frame = new InternalRequestFrame<>(headerData.requestApiVersion(), headerData.correlationId(), false, headerData, data);
        frame.setRouting(new PathElement.FilterOriginator(filterIdentity(recipient), 0, new CompletableFuture<>(), PathElement.ClientOrigin.INSTANCE));
        writeRequest(frame);
        return frame;
    }

    /**
     * A name that uniquely identifies {@code recipient} for the lifetime of the test, standing in
     * for the recipient identity a real {@code RouteFilterHandler} would derive from its own
     * filter's configured name and position.
     */
    private static String filterIdentity(Filter recipient) {
        return recipient.getClass().getSimpleName() + "@" + System.identityHashCode(recipient);
    }

    /**
     * Write a client request frame to the pipeline.
     * @param frame The request header.
     * @return The frame that was sent.
     * @param <B> The type of the request.
     */
    protected <B extends ApiMessage> DecodedRequestFrame<B> writeRequest(DecodedRequestFrame<B> frame) {
        channel.writeInbound(frame);
        return frame;
    }

    /**
     * Writes an opaque request, simulating the case where no Filter in the chain
     * is interested in this RPC, so it is not decoded
     * @return the opaque frame written to the channel
     */
    protected OpaqueRequestFrame writeArbitraryOpaqueRequest() {
        ByteBuf buffer = Unpooled.buffer();
        return writeArbitraryOpaqueRequest(buffer);
    }

    protected OpaqueRequestFrame writeArbitraryOpaqueRequest(ByteBuf buffer) {
        OpaqueRequestFrame frame = new OpaqueRequestFrame(buffer, ApiKeys.PRODUCE.id, ApiKeys.PRODUCE.latestVersion(), 55, false, buffer.readableBytes(), false);
        assertNull(channel.writeOneInbound(frame).cause());
        return frame;
    }

    /**
     * Writes an opaque response, simulating the case where no Filter in the chain
     * is interested in this RPC, so it is not decoded
     * @return the opaque frame written to the channel
     */
    protected OpaqueResponseFrame writeArbitraryOpaqueResponse() {
        ByteBuf buffer = Unpooled.buffer();
        return writeArbitraryOpaqueResponse(buffer);
    }

    protected OpaqueResponseFrame writeArbitraryOpaqueResponse(ByteBuf buffer) {
        OpaqueResponseFrame frame = new OpaqueResponseFrame(ApiKeys.PRODUCE.id, ApiKeys.PRODUCE.latestVersion(), buffer, 55, buffer.readableBytes());
        assertNull(channel.writeOneOutbound(frame).cause());
        return frame;
    }

    /**
     * Write a normal client response, as if from the broker.
     * @param data The body of the response.
     * @return The frame that was written.
     * @param <B> The type of the response body.
     */
    protected <B extends ApiMessage> DecodedResponseFrame<B> writeResponse(B data) {
        var apiKey = ApiKeys.forId(data.apiKey());
        var header = new ResponseHeaderData();
        int correlationId = 42;
        header.setCorrelationId(correlationId);
        var frame = new DecodedResponseFrame<>(apiKey.latestVersion(), correlationId, header, data);
        channel.writeOutbound(frame);
        return frame;
    }

    /**
     * Write a response for a filter-originated out-of-band request, as if from the broker. The caller must provide
     * a valid {@code requestCorrelationId} that corresponds to an internal request that is already pending.  This
     * is used to determine the recipient filter and the promise.
     *
     * @param <B>                  The type of the response body.
     * @param requestCorrelationId the correlation id of the internal request for which this response is being generated for.
     * @param data                 The body of the response.
     * @return The frame that was written.
     */
    protected <B extends ApiMessage> DecodedResponseFrame<B> writeInternalResponse(int requestCorrelationId, B data) {
        var apiKey = ApiKeys.forId(data.apiKey());
        var header = new ResponseHeaderData();
        header.setCorrelationId(requestCorrelationId);
        var correlation = pendingInternalRequestMap.remove(requestCorrelationId);
        if (correlation == null) {
            throw new IllegalStateException("No corresponding internal request known for correlationId=" + requestCorrelationId);
        }
        var frame = new InternalResponseFrame<>(apiKey.latestVersion(), requestCorrelationId, header, data);
        frame.setRouting(correlation.routing());
        channel.writeOutbound(frame);
        return frame;

    }

    /**
     * Runs all pending tasks on both the main channel and the inbound channel event loops.
     * Needed when the CCSM drain dispatches work to {@code inboundChannel}'s event loop
     * (e.g. when a filter calls closeConnection()).
     */
    protected void runAllPendingTasks() {
        channel.runPendingTasks();
        inboundChannel.runPendingTasks();
        channel.runPendingTasks(); // inboundChannel tasks may enqueue further work on channel
    }

    @AfterEach
    public void assertFinish() {
        if (channel == null) {
            // enable mixing FilterHarness tests with other unit tests that don't create the channel
            return;
        }
        inboundChannel.finishAndReleaseAll();
        boolean finish = channel.finish();
        if (finish) {
            Object inbound = channel.readInbound();
            Object outbound = channel.readOutbound();
            if (inbound != null && outbound != null) {
                fail("Unexpected inbound and outbound messages: inbound: " + inbound + ", outbound: " + outbound);
            }
            else if (inbound != null) {
                fail("Unexpected inbound message: inbound: " + inbound);
            }
            else if (outbound != null) {
                fail("Unexpected outbound message: outbound: " + outbound);
            }
            else {
                fail("Logically this is impossible");
            }
        }
    }

    public record Correlation(PathElement routing) {}

    /**
     * Tracks outstanding internal requests by associating the correlation id with the recipient/promise tuple.
     */
    private class InternalRequestTracker extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof InternalRequestFrame<?> irf) {
                if (irf.hasResponse()) {
                    if (pendingInternalRequestMap.put(irf.header().correlationId(), new Correlation(irf.routing())) != null) {
                        throw new IllegalStateException("correlationId %d already has a promise associated with it".formatted(irf.correlationId()));
                    }
                }
                else {
                    // no response expected, complete the promise immediately
                    irf.promise().complete(null);
                }
            }
            super.channelRead(ctx, msg);
        }
    }

    /**
     * Issues a unique correlation id to every request.
     */
    private class CorrelationIdIssuer extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof DecodedRequestFrame<?> drf) {
                drf.header().setCorrelationId(outboundCorrelationId.getAndIncrement());
            }
            super.channelRead(ctx, msg);
        }
    }
}
