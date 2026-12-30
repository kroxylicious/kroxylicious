/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.proxy.internal;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.security.scram.internals.ScramMechanism;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.haproxy.HAProxyCommand;
import io.netty.handler.codec.haproxy.HAProxyProxiedProtocol;
import io.netty.util.ReferenceCountUtil;

import io.kroxylicious.kafka.common.message.ApiMessageType;
import io.kroxylicious.kafka.common.message.ApiVersionsRequestData;
import io.kroxylicious.kafka.common.message.ApiVersionsResponseData;
import io.kroxylicious.kafka.common.message.FetchRequestData;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.MetadataRequestData;
import io.kroxylicious.kafka.common.message.MetadataResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.SaslAuthenticateRequestData;
import io.kroxylicious.kafka.common.message.SaslAuthenticateResponseData;
import io.kroxylicious.kafka.common.protocol.ApiKeys;
import io.kroxylicious.kafka.common.protocol.ApiMessage;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.protocol.types.RawTaggedField;
import io.kroxylicious.proxy.authentication.Subject;
import io.kroxylicious.proxy.authentication.User;
import io.kroxylicious.proxy.filter.ApiVersionsRequestFilter;
import io.kroxylicious.proxy.filter.ApiVersionsResponseFilter;
import io.kroxylicious.proxy.filter.FetchRequestFilter;
import io.kroxylicious.proxy.filter.FetchResponseFilter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilter;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.SaslAuthenticateRequestFilter;
import io.kroxylicious.proxy.frame.DecodedRequestFrame;
import io.kroxylicious.proxy.frame.DecodedResponseFrame;
import io.kroxylicious.proxy.frame.OpaqueRequestFrame;
import io.kroxylicious.proxy.frame.OpaqueResponseFrame;
import io.kroxylicious.proxy.frame.PathElement;
import io.kroxylicious.proxy.internal.filter.RequestFilterResultBuilderImpl;
import io.kroxylicious.proxy.internal.filter.ResponseFilterResultBuilderImpl;
import io.kroxylicious.proxy.internal.net.ProxyProtocolContext;
import io.kroxylicious.proxy.internal.util.ByteBufOutputStream;
import io.kroxylicious.proxy.proxyprotocol.ClientProxyProtocolContext;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

@SuppressWarnings("removal")
// Suppress removal warnings for deprecated Subject and User APIs
class FilterHandlerTest extends FilterHarness {

    private static final int ARBITRARY_TAG = 500;
    private static final RawTaggedField MARK = createTag(ARBITRARY_TAG, "mark");
    public static final long TIMEOUT_MS = 50L;
    public static final String AUTHORIZATION_ID = "Bob's yer uncle";

    private SimpleMeterRegistry simpleMeterRegistry;

    @BeforeEach
    void setUpMetrics() {
        simpleMeterRegistry = new SimpleMeterRegistry();
        io.micrometer.core.instrument.Metrics.globalRegistry.add(simpleMeterRegistry);
    }

    @AfterEach
    void tearDownMetrics() {
        if (simpleMeterRegistry != null) {
            simpleMeterRegistry.getMeters().forEach(io.micrometer.core.instrument.Metrics.globalRegistry::remove);
            io.micrometer.core.instrument.Metrics.globalRegistry.remove(simpleMeterRegistry);
        }
    }

    @Test
    void testForwardRequest() {
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().forward(header, request)
                .completed();
        buildChannel(filter);
        var frame = writeRequest(new ApiVersionsRequestData());
        var propagated = channel.readInbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    // Note: Unpooled.EMPTY_BUFFER is used by KafkaProxyFrontendHandler#closeOnFlush
    @Test
    void canForwardEmptyBuffers() {
        buildChannel();
        channel.writeOutbound(Unpooled.EMPTY_BUFFER);
        var propagated = channel.readOutbound();
        assertThat(propagated).isSameAs(Unpooled.EMPTY_BUFFER);
    }

    @Test
    void canForwardEmptyBuffersOnRead() {
        buildChannel((ApiVersionsRequestFilter) (apiVersion, header, request, context) -> context.forwardRequest(header, request));
        channel.writeInbound(Unpooled.EMPTY_BUFFER);
        var propagated = channel.readInbound();
        assertThat(propagated).isSameAs(Unpooled.EMPTY_BUFFER);
    }

    @Test
    void writeRejectsNullMessage() {
        buildChannel((ApiVersionsRequestFilter) (apiVersion, header, request, context) -> context.forwardRequest(header, request));
        FilterHandler handler = channel.pipeline().get(FilterHandler.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        ChannelPromise promise = mock(ChannelPromise.class);
        assertThatThrownBy(() -> handler.write(ctx, null, promise))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unexpected message writing to downstream");
    }

    @Test
    void channelReadRejectsNullMessage() {
        buildChannel((ApiVersionsRequestFilter) (apiVersion, header, request, context) -> context.forwardRequest(header, request));
        FilterHandler handler = channel.pipeline().get(FilterHandler.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        assertThatThrownBy(() -> handler.channelRead(ctx, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unexpected message writing to upstream");
    }

    @Test
    void testShortCircuitResponse() {
        ApiVersionsResponseData responseData = new ApiVersionsResponseData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().shortCircuitResponse(responseData)
                .completed();
        buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertEquals(responseData, propagated.body(), "expected ApiVersionsResponseData to be forwarded");
    }

    @Test
    void testShortCircuitInternalResponse() {
        ApiVersionsResponseData responseData = new ApiVersionsResponseData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().shortCircuitResponse(responseData)
                .completed();
        buildChannel(filter);
        InternalRequestFrame<ApiVersionsRequestData> request = writeInternalRequest(new ApiVersionsRequestData(), filter);
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertEquals(responseData, propagated.body(), "expected ApiVersionsResponseData to be forwarded");
        assertThat(propagated).isInstanceOfSatisfying(InternalResponseFrame.class, internalResponse -> {
            assertThat(internalResponse.routing()).isSameAs(request.routing());
            assertThat(internalResponse.promise()).isSameAs(request.promise());
        });
    }

    // We want to prevent a Kroxylicious filter unexpectedly responding to zero-ack produce requests
    @Test
    void testShortCircuitResponseZeroAcksProduceResponseDropped() {
        ProduceResponseData responseData = new ProduceResponseData();
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().shortCircuitResponse(responseData)
                .completed();
        buildChannel(filter);
        writeRequest(new ProduceRequestData().setAcks((short) 0));
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertNull(propagated, "no message should have been propagated");
    }

    @Test
    void testShortCircuitResponseNonZeroAcksProduceResponseForwarded() {
        ProduceResponseData responseData = new ProduceResponseData();
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().shortCircuitResponse(responseData)
                .completed();
        buildChannel(filter);
        writeRequest(new ProduceRequestData().setAcks((short) 1));
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertEquals(responseData, propagated.body(), "expected ProduceResponseData to be forwarded");
    }

    @Test
    void errorResponseToZeroAcksProduceDropsRequestAndKeepsConnectionOpen() {
        // Given
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .errorResponse(header, request, Errors.TOPIC_AUTHORIZATION_FAILED)
                .completed();
        buildChannel(filter);

        // When
        writeRequest(new ProduceRequestData().setAcks((short) 0));
        runAllPendingTasks();

        // Then
        assertThat(channel.isOpen()).isTrue();
        var forwardedRequestFrame = channel.readInbound();
        assertThat(forwardedRequestFrame).isNull();
        var forwardedResponseFrame = channel.readOutbound();
        assertThat(forwardedResponseFrame).isNull();
    }

    @Test
    void errorResponseToZeroAcksProduceWithCloseConnectionClosesChannel() {
        // Given
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .errorResponse(header, request, Errors.TOPIC_AUTHORIZATION_FAILED)
                .withCloseConnection()
                .completed();
        buildChannel(filter);

        // When
        writeRequest(new ProduceRequestData().setAcks((short) 0));
        runAllPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
        var forwardedRequestFrame = channel.readInbound();
        assertThat(forwardedRequestFrame).isNull();
        var forwardedResponseFrame = channel.readOutbound();
        assertThat(forwardedResponseFrame).isNull();
    }

    @Test
    void shortCircuitSendsIncorrectApiResponse() {
        ProduceResponseData responseData = new ProduceResponseData();
        FetchRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder().shortCircuitResponse(responseData)
                .completed();
        buildChannel(filter);
        writeRequest(new FetchRequestData());

        DecodedResponseFrame<?> propagated = channel.readInbound();
        assertThat(propagated).isNull();
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    // identity check: Thread has no value semantics
    @SuppressWarnings("ReferenceEquality")
    void deferredRequestMethodsDispatchedOnEventloop() {
        var req1 = new ApiVersionsRequestData().setClientSoftwareName("req1");
        var req2 = new ApiVersionsRequestData().setClientSoftwareName("req2");

        var requestFutureMap = new LinkedHashMap<ApiVersionsRequestData, CompletableFuture<Void>>();
        requestFutureMap.put(req1, new CompletableFuture<>());
        requestFutureMap.put(req2, new CompletableFuture<>());

        // we expect the embedded netty eventloop to run on this thread
        AtomicReference<Thread> expectedDispatchThread = new AtomicReference<>();
        ApiVersionsRequestFilter filter = new ApiVersionsRequestFilter() {

            @Override
            public boolean shouldHandleApiVersionsRequest(short apiVersion) {
                if (Thread.currentThread() != expectedDispatchThread.get()) {
                    throw new IllegalStateException("Filter method dispatched on unexpected thread!");
                }
                return true;
            }

            @Override
            public CompletionStage<RequestFilterResult> onApiVersionsRequest(short apiVersion, RequestHeaderData header, ApiVersionsRequestData request,
                                                                             FilterContext context) {
                if (Thread.currentThread() != expectedDispatchThread.get()) {
                    return CompletableFuture.failedFuture(new IllegalStateException("Filter method dispatched on unexpected thread!"));
                }
                // delay required to provoke the second request to be queued
                return requestFutureMap.get(request)
                        .thenCompose(u -> context.forwardRequest(header, request));
            }
        };
        buildChannel(filter);
        expectedDispatchThread.set(obtainEventLoop());
        writeRequest(req1);
        writeRequest(req2);

        // simulate Filter completing from an uncontrolled thread
        CompletableFuture.runAsync(() -> requestFutureMap.get(req1).complete(null)).join();
        channel.runPendingTasks();

        DecodedRequestFrame<?> forwardedRequest1 = channel.readInbound();

        assertThat(forwardedRequest1).extracting(DecodedRequestFrame::body).isEqualTo(req1);

        // simulate Filter completing from an uncontrolled thread
        CompletableFuture.runAsync(() -> requestFutureMap.get(req2).complete(null)).join();
        channel.runPendingTasks();

        DecodedRequestFrame<?> forwardedRequest2 = channel.readInbound();

        assertThat(channel.isOpen()).isTrue();
        assertThat(forwardedRequest2).extracting(DecodedRequestFrame::body).isEqualTo(req2);
    }

    static Stream<Arguments> deferredRequests() {
        var deferredApiRequest1 = new ApiVersionsRequestData().setClientSoftwareName("req1");
        var deferredApiRequest2 = new ApiVersionsRequestData().setClientSoftwareName("req2");
        var deferredApiRequest3 = new ApiVersionsRequestData().setClientSoftwareName("req3");
        return Stream.of(
                Arguments.argumentSet("single api request deferred",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeRequest(deferredApiRequest1);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            DecodedRequestFrame<?> forwardedRequest = test.channel.readInbound();
                            assertThat(forwardedRequest)
                                    .extracting(DecodedRequestFrame::body)
                                    .isEqualTo(deferredApiRequest1);

                        }),
                Arguments.argumentSet("many deferred api requests received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeRequest(deferredApiRequest1);
                            test.writeRequest(deferredApiRequest2);
                            test.writeRequest(deferredApiRequest3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            List<DecodedRequestFrame<?>> requests = new ArrayList<>();
                            requests.add(test.channel.readInbound());
                            requests.add(test.channel.readInbound());
                            requests.add(test.channel.readInbound());
                            assertThat(requests)
                                    .extracting(DecodedRequestFrame::body)
                                    .asInstanceOf(InstanceOfAssertFactories.list(ApiVersionsRequestData.class))
                                    .containsExactly(deferredApiRequest1, deferredApiRequest2, deferredApiRequest3);

                        }),
                Arguments.argumentSet("many deferred opaque requests received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            var resp1 = Unpooled.buffer();
                            resp1.writeByte((byte) 1);
                            var resp2 = Unpooled.buffer();
                            resp2.writeByte((byte) 2);
                            var resp3 = Unpooled.buffer();
                            resp3.writeByte((byte) 3);
                            test.writeArbitraryOpaqueRequest(resp1);
                            test.writeArbitraryOpaqueRequest(resp2);
                            test.writeArbitraryOpaqueRequest(resp3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            List<OpaqueRequestFrame> requests = new ArrayList<>();
                            requests.add(test.channel.readInbound());
                            requests.add(test.channel.readInbound());
                            requests.add(test.channel.readInbound());
                            List<Byte> expected = List.of((byte) 1, (byte) 2, (byte) 3);
                            assertThat(requests)
                                    .extracting(OpaqueRequestFrame::buf)
                                    .extracting(ByteBuf::readByte)
                                    .containsExactlyElementsOf(expected);

                        }),
                Arguments.argumentSet("mixed deferred requests received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeRequest(deferredApiRequest1);
                            var opaqueRequest2 = Unpooled.buffer();
                            opaqueRequest2.writeByte((byte) 2);
                            test.writeArbitraryOpaqueRequest(opaqueRequest2);
                            test.writeRequest(deferredApiRequest3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            DecodedRequestFrame<?> request1 = test.channel.readInbound();
                            assertThat(request1)
                                    .extracting(DecodedRequestFrame::body)
                                    .isEqualTo(deferredApiRequest1);

                            OpaqueRequestFrame request2 = test.channel.readInbound();
                            assertThat(request2)
                                    .extracting(OpaqueRequestFrame::buf)
                                    .extracting(ByteBuf::readByte)
                                    .isEqualTo((byte) 2);

                            DecodedRequestFrame<?> request3 = test.channel.readInbound();
                            assertThat(request3)
                                    .extracting(DecodedRequestFrame::body)
                                    .isEqualTo(deferredApiRequest3);
                        }));
    }

    @ParameterizedTest
    @MethodSource
    void deferredRequests(Consumer<FilterHandlerTest> deferredWork, Consumer<FilterHandlerTest> requestAssertions) {
        var first = new ApiVersionsRequestData().setClientSoftwareName("req0");
        var firstFuture = new CompletableFuture<Void>();

        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> firstFuture.thenCompose(u -> context.forwardRequest(header, request));
        buildChannel(filter);

        writeRequest(first);
        deferredWork.accept(this);
        channel.runPendingTasks();

        // Nothing should be propagated yet, as the first request is awaiting the future
        var propagated = channel.readInbound();
        assertThat(propagated).isNull();

        // complete first's future, now expect both requests to flow.
        firstFuture.complete(null);
        channel.runPendingTasks();

        DecodedRequestFrame<?> forwardedRequest1 = channel.readInbound();
        assertThat(forwardedRequest1).extracting(DecodedRequestFrame::body).isEqualTo(first);

        requestAssertions.accept(this);
    }

    static Stream<Arguments> deferredResponses() {
        var deferredApiResponse1 = new ApiVersionsResponseData().setErrorCode((short) 1);
        var deferredApiResponse2 = new ApiVersionsResponseData().setErrorCode((short) 2);
        var deferredApiResponse3 = new ApiVersionsResponseData().setErrorCode((short) 3);
        return Stream.of(
                Arguments.argumentSet("single api response deferred",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeResponse(deferredApiResponse1);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            DecodedResponseFrame<?> forwardedResponseFrame = test.channel.readOutbound();
                            assertThat(forwardedResponseFrame)
                                    .extracting(DecodedResponseFrame::body)
                                    .isEqualTo(deferredApiResponse1);

                        }),
                Arguments.argumentSet("many deferred api responses received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeResponse(deferredApiResponse1);
                            test.writeResponse(deferredApiResponse2);
                            test.writeResponse(deferredApiResponse3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            List<DecodedResponseFrame<?>> responses = new ArrayList<>();
                            responses.add(test.channel.readOutbound());
                            responses.add(test.channel.readOutbound());
                            responses.add(test.channel.readOutbound());
                            assertThat(responses)
                                    .extracting(DecodedResponseFrame::body)
                                    .asInstanceOf(InstanceOfAssertFactories.list(ApiVersionsResponseData.class))
                                    .containsExactly(deferredApiResponse1, deferredApiResponse2, deferredApiResponse3);

                        }),
                Arguments.argumentSet("many deferred opaque responses received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            var resp1 = Unpooled.buffer();
                            resp1.writeByte((byte) 1);
                            var resp2 = Unpooled.buffer();
                            resp2.writeByte((byte) 2);
                            var resp3 = Unpooled.buffer();
                            resp3.writeByte((byte) 3);
                            test.writeArbitraryOpaqueResponse(resp1);
                            test.writeArbitraryOpaqueResponse(resp2);
                            test.writeArbitraryOpaqueResponse(resp3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            List<OpaqueResponseFrame> responses = new ArrayList<>();
                            responses.add(test.channel.readOutbound());
                            responses.add(test.channel.readOutbound());
                            responses.add(test.channel.readOutbound());
                            List<Byte> expected = List.of((byte) 1, (byte) 2, (byte) 3);
                            assertThat(responses)
                                    .extracting(OpaqueResponseFrame::buf)
                                    .extracting(ByteBuf::readByte)
                                    .containsExactlyElementsOf(expected);

                        }),
                Arguments.argumentSet("mixed deferred responses received correctly ordered",
                        (Consumer<FilterHandlerTest>) test -> {
                            test.writeResponse(deferredApiResponse1);
                            var opaqueResponse2 = Unpooled.buffer();
                            opaqueResponse2.writeByte((byte) 2);
                            test.writeArbitraryOpaqueResponse(opaqueResponse2);
                            test.writeResponse(deferredApiResponse3);
                        },
                        (Consumer<FilterHandlerTest>) test -> {
                            DecodedResponseFrame<?> response1 = test.channel.readOutbound();
                            assertThat(response1)
                                    .extracting(DecodedResponseFrame::body)
                                    .isEqualTo(deferredApiResponse1);

                            OpaqueResponseFrame response2 = test.channel.readOutbound();
                            assertThat(response2)
                                    .extracting(OpaqueResponseFrame::buf)
                                    .extracting(ByteBuf::readByte)
                                    .isEqualTo((byte) 2);

                            DecodedResponseFrame<?> response3 = test.channel.readOutbound();
                            assertThat(response3)
                                    .extracting(DecodedResponseFrame::body)
                                    .isEqualTo(deferredApiResponse3);
                        }));
    }

    @ParameterizedTest
    @MethodSource
    void deferredResponses(Consumer<FilterHandlerTest> deferredWork, Consumer<FilterHandlerTest> responseAssertions) {
        var first = new ApiVersionsResponseData().setErrorCode((short) -1);
        var firstFuture = new CompletableFuture<Void>();

        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> firstFuture.thenCompose(u -> context.forwardResponse(header, response));
        buildChannel(filter);

        writeResponse(first);
        deferredWork.accept(this);

        channel.runPendingTasks();

        // Nothing should be propagated yet, as the first response is awaiting the future
        var propagated = channel.readOutbound();
        assertThat(propagated).isNull();

        // complete first's future, now expect both response to flow.
        firstFuture.complete(null);
        channel.runPendingTasks();

        // clientResponseFrame (avoiding name related to client/server terminology)
        DecodedResponseFrame<?> forwardedResponseFrame = channel.readOutbound();
        assertThat(forwardedResponseFrame).extracting(DecodedResponseFrame::body).isEqualTo(first);

        responseAssertions.accept(this);
    }

    @Test
    void testDeferredRequestTimeout() {
        var filterFuture = new CompletableFuture<RequestFilterResult>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> filterFuture;
        timeout(TIMEOUT_MS).buildChannel(filter);
        channel.freezeTime();
        writeRequest(new ApiVersionsRequestData());
        channel.advanceTimeBy(TIMEOUT_MS - 1, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
        assertThat(filterFuture).isNotDone();
        channel.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();

        assertThat(filterFuture).isCompletedExceptionally().isNotCancelled();
        assertThatThrownBy(filterFuture::get).hasCauseInstanceOf(TimeoutException.class);
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testDeferredResponseTimeout() {
        var filterFuture = new CompletableFuture<ResponseFilterResult>();
        ApiVersionsResponseFilter filter = (apiVersion, header, request, context) -> filterFuture;
        timeout(TIMEOUT_MS).buildChannel(filter);
        channel.freezeTime();
        writeResponse(new ApiVersionsResponseData());
        channel.advanceTimeBy(TIMEOUT_MS - 1, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
        assertThat(filterFuture).isNotDone();
        channel.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();

        assertThat(filterFuture).isCompletedExceptionally().isNotCancelled();
        assertThatThrownBy(filterFuture::get).hasCauseInstanceOf(TimeoutException.class);
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testUserResponseFilterReturnsNullFuture() {
        ApiVersionsResponseFilter filter = (apiVersion, header, request, context) -> null;
        timeout(TIMEOUT_MS).buildChannel(filter);
        writeResponse(new ApiVersionsResponseData());
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testUserResponseFilterReturnsEmptyFuture() {
        CompletableFuture<ResponseFilterResult> filterFuture = CompletableFuture.completedFuture(null);
        ApiVersionsResponseFilter filter = (apiVersion, header, request, context) -> filterFuture;
        timeout(TIMEOUT_MS).buildChannel(filter);
        writeResponse(new ApiVersionsResponseData());
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testUserRequestFilterReturnsNullFuture() {
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> null;
        timeout(TIMEOUT_MS).buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testUserRequestFilterReturnsEmptyFuture() {
        CompletableFuture<RequestFilterResult> filterFuture = CompletableFuture.completedFuture(null);
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> filterFuture;
        timeout(TIMEOUT_MS).buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());
        assertThat(channel.isOpen()).isFalse();
    }

    static Stream<Arguments> requestFilterClosesChannel() {
        return Stream.of(
                Arguments.of("completes exceptionally",
                        (BiFunction<RequestHeaderData, ApiMessage, CompletionStage<RequestFilterResult>>) (header, request) -> CompletableFuture
                                .failedStage(new RuntimeException("filter error")),
                        false),
                Arguments.of("filter result signals close",
                        (BiFunction<RequestHeaderData, ApiMessage, CompletionStage<RequestFilterResult>>) (header, request) -> new RequestFilterResultBuilderImpl()
                                .withCloseConnection().completed(),
                        false),
                Arguments.of("filter result signals close with forward",
                        (BiFunction<RequestHeaderData, ApiMessage, CompletionStage<RequestFilterResult>>) (header, request) -> new RequestFilterResultBuilderImpl()
                                .forward(header, request).withCloseConnection().completed(),
                        true));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void requestFilterClosesChannel(String name,
                                    BiFunction<RequestHeaderData, ApiMessage, CompletableFuture<RequestFilterResult>> stageFunction,
                                    boolean forwardExpected) {
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> stageFunction.apply(header, request);
        buildChannel(filter);
        var frame = writeRequest(new ApiVersionsRequestData());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readInbound();
        if (forwardExpected) {
            assertThat(propagated).isEqualTo(frame);
        }
        else {
            assertThat(propagated).isNull();
        }
    }

    static Stream<Arguments> responseFilterClosesChannel() {
        return Stream.of(
                Arguments.of("completes exceptionally",
                        (BiFunction<ResponseHeaderData, ApiMessage, CompletionStage<ResponseFilterResult>>) (header, response) -> CompletableFuture
                                .failedStage(new RuntimeException("filter error")),
                        false),
                Arguments.of("filter result signals close",
                        (BiFunction<ResponseHeaderData, ApiMessage, CompletionStage<ResponseFilterResult>>) (header, response) -> new ResponseFilterResultBuilderImpl()
                                .withCloseConnection().completed(),
                        false),
                Arguments.of("filter result signals close with forward",
                        (BiFunction<ResponseHeaderData, ApiMessage, CompletionStage<ResponseFilterResult>>) (header, response) -> new ResponseFilterResultBuilderImpl()
                                .forward(header, response).withCloseConnection().completed(),
                        true));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void responseFilterClosesChannel(String name,
                                     BiFunction<ResponseHeaderData, ApiMessage, CompletableFuture<ResponseFilterResult>> stageFunction,
                                     boolean forwardExpected) {
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> stageFunction.apply(header, response);
        buildChannel(filter);
        var frame = writeResponse(new ApiVersionsResponseData());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readOutbound();
        if (forwardExpected) {
            assertThat(propagated).isEqualTo(frame);
        }
        else {
            assertThat(propagated).isNull();
        }
    }

    @Test
    void closedChannelIgnoresDeferredPendingRequests() {
        var seen = new ArrayList<ApiMessage>();
        var filterFuture = new CompletableFuture<RequestFilterResult>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            seen.add(request);
            return filterFuture;
        };
        buildChannel(filter);
        var frame1 = writeRequest(new ApiVersionsRequestData());
        writeRequest(new ApiVersionsRequestData().setClientSoftwareName("should not be processed"));
        // the filter handler will have queued up the second request, awaiting the completion of the first.
        filterFuture.complete(new RequestFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readOutbound();
        assertThat(propagated).isNull();
        assertThat(seen).containsExactly(frame1.body());
    }

    @Test
    void closedChannelReleasesOpaqueDeferredPendingRequests() {
        var seen = new ArrayList<ApiMessage>();
        var filterFuture = new CompletableFuture<RequestFilterResult>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            seen.add(request);
            return filterFuture;
        };
        buildChannel(filter);
        var first = writeRequest(new ApiVersionsRequestData());
        var opaqueBuf = spy(Unpooled.buffer());
        writeArbitraryOpaqueRequest(opaqueBuf);
        // the filter handler will have queued up the opaque request, awaiting the completion of the first.
        filterFuture.complete(new RequestFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readOutbound();
        assertThat(propagated).isNull();
        assertThat(seen).containsExactly(first.body());

        verify(opaqueBuf).release();
    }

    @Test
    void closedChannelReleasesDecodedDeferredPendingRequests() {
        // Given
        var filterFuture = new CompletableFuture<RequestFilterResult>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> filterFuture;
        buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());

        // a buffer associated with the queued request, as by a filter earlier in the chain
        var buffer = Unpooled.buffer();
        var header = new RequestHeaderData()
                .setRequestApiKey(ApiKeys.API_VERSIONS.id)
                .setRequestApiVersion(ApiKeys.API_VERSIONS.latestVersion())
                .setCorrelationId(43);
        var queued = new DecodedRequestFrame<>(header.requestApiVersion(), 43, false, header, new ApiVersionsRequestData());
        queued.add(buffer);
        writeRequest(queued);

        // When
        // the filter handler will have queued up the second request, awaiting the completion of the first.
        filterFuture.complete(new RequestFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
        assertThat(buffer.refCnt()).isZero();
    }

    @Test
    void closedChannelIgnoresDeferredPendingResponse() {
        var seen = new ArrayList<ApiMessage>();
        var filterFuture = new CompletableFuture<ResponseFilterResult>();
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> {
            seen.add(response);
            return filterFuture;
        };
        buildChannel(filter);
        var frame1 = writeResponse(new ApiVersionsResponseData().setErrorCode((short) 1));
        writeResponse(new ApiVersionsResponseData().setErrorCode((short) 2));
        // the filter handler will have queued up the second response, awaiting the completion of the first.
        filterFuture.complete(new ResponseFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readInbound();
        assertThat(propagated).isNull();
        assertThat(seen).containsExactly(frame1.body());
    }

    @Test
    void closedChannelReleasesOpaqueDeferredPendingResponses() {
        var seen = new ArrayList<ApiMessage>();
        var filterFuture = new CompletableFuture<ResponseFilterResult>();
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> {
            seen.add(response);
            return filterFuture;
        };
        buildChannel(filter);
        var frame1 = writeResponse(new ApiVersionsResponseData().setErrorCode((short) 1));
        var opaqueBuf = spy(Unpooled.buffer());
        writeArbitraryOpaqueResponse(opaqueBuf);

        writeResponse(new ApiVersionsResponseData().setErrorCode((short) 2));
        // the filter handler will have queued up the second response, awaiting the completion of the first.
        filterFuture.complete(new ResponseFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isFalse();
        var propagated = channel.readOutbound();
        assertThat(propagated).isNull();
        assertThat(seen).containsExactly(frame1.body());

        verify(opaqueBuf).release();
    }

    @Test
    void closedChannelReleasesDecodedDeferredPendingResponses() {
        // Given
        var filterFuture = new CompletableFuture<ResponseFilterResult>();
        FetchResponseFilter filter = (apiVersion, header, response, context) -> filterFuture;
        buildChannel(filter);
        writeResponse(new FetchResponseData());

        // a buffer associated with the queued response, as by a filter later in the chain
        var buffer = Unpooled.buffer();
        var queued = new DecodedResponseFrame<>(ApiKeys.FETCH.latestVersion(), 43, new ResponseHeaderData().setCorrelationId(43), new FetchResponseData());
        queued.add(buffer);
        channel.writeOutbound(queued);

        // When
        // the filter handler will have queued up the second response, awaiting the completion of the first.
        filterFuture.complete(new ResponseFilterResultBuilderImpl().withCloseConnection().build());
        runAllPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
        assertThat(buffer.refCnt()).isZero();
    }

    @Test
    void testShouldNotDeserialiseRequest() {
        ApiVersionsRequestFilter filter = new ApiVersionsRequestFilter() {
            @Override
            public boolean shouldHandleApiVersionsRequest(short apiVersion) {
                return false;
            }

            @Override
            public CompletionStage<RequestFilterResult> onApiVersionsRequest(short apiVersion, RequestHeaderData header, ApiVersionsRequestData request,
                                                                             FilterContext context) {
                fail("Should not be called");
                return null;
            }
        };
        buildChannel(filter);
        var frame = writeRequest(new ApiVersionsRequestData());
        var propagated = channel.readInbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    @Test
    void testDropRequest() {
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            /* don't call forwardRequest => drop the request */
            return context.requestFilterResultBuilder().drop().completed();
        };
        buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());
        var propagated = channel.readOutbound();
        assertNull(propagated);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void requestShortCircuit(boolean withClose) {
        var shortCircuitResponse = new ApiVersionsResponseData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            var builder = context.requestFilterResultBuilder()
                    .shortCircuitResponse(shortCircuitResponse);

            if (withClose) {
                builder.withCloseConnection();
            }
            return builder.completed();
        };
        buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());
        runAllPendingTasks();

        assertThat(channel.isOpen()).isEqualTo(!withClose);

        var forwardedRequestFrame = channel.readInbound();
        assertThat(forwardedRequestFrame).isNull();

        var forwardedResponseFrame = channel.readOutbound();
        assertThat(forwardedResponseFrame).isNotNull();
        assertThat(((DecodedResponseFrame<?>) forwardedResponseFrame).body()).isEqualTo(shortCircuitResponse);
    }

    @Test
    void shortCircuitResponseForClientRequestDecrementsInFlightCount() {
        // Given: a client request already counted as in-flight by the CCSM
        var shortCircuitResponse = new ApiVersionsResponseData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .shortCircuitResponse(shortCircuitResponse)
                .completed();
        buildChannel(filter);
        var request = new DecodedRequestFrame<>((short) 3, 1, false, new RequestHeaderData(), new ApiVersionsRequestData());
        clientConnectionStateMachine.onClientRequest(request);

        // When
        writeRequest(request);
        runAllPendingTasks();
        var closedFuture = clientConnectionStateMachine.drain(Duration.ofSeconds(30));
        runAllPendingTasks();

        // Then: the in-flight count dropped to zero, so the drain fires immediately rather than
        // waiting out the full drain timeout
        assertThat(closedFuture).isCompleted();
        channel.readOutbound();
    }

    @Test
    void shortCircuitResponseForInternalRequestDoesNotDecrementInFlightCount() {
        // Given: a real client request counted as in-flight, and a separate OOB/internal
        // request that a filter short-circuits — the OOB request was never counted
        var shortCircuitResponse = new ApiVersionsResponseData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .shortCircuitResponse(shortCircuitResponse)
                .completed();
        buildChannel(filter);
        var clientRequest = new DecodedRequestFrame<>((short) 3, 1, false, new RequestHeaderData(), new ApiVersionsRequestData());
        clientConnectionStateMachine.onClientRequest(clientRequest);

        // When
        writeInternalRequest(new ApiVersionsRequestData(), filter);
        runAllPendingTasks();
        var closedFuture = clientConnectionStateMachine.drain(Duration.ofSeconds(30));
        runAllPendingTasks();

        // Then: the client request's in-flight count is untouched, so the drain does not fire
        assertThat(closedFuture).isNotCompleted();
        channel.readOutbound();
    }

    @Test
    void closeWithoutResponseForClientRequestDecrementsInFlightCount() {
        // Given: a client request already counted as in-flight, and a filter (like EagerMetadataLearner)
        // that closes the connection without sending a response frame back to the client
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .withCloseConnection()
                .completed();
        buildChannel(filter);
        var request = new DecodedRequestFrame<>((short) 3, 1, false, new RequestHeaderData(), new ApiVersionsRequestData());
        clientConnectionStateMachine.onClientRequest(request);

        // When
        writeRequest(request);
        runAllPendingTasks();
        var closedFuture = clientConnectionStateMachine.drain(Duration.ofSeconds(30));
        runAllPendingTasks();

        // Then: the in-flight count dropped to zero, so the drain completes immediately
        assertThat(closedFuture).isCompleted();
    }

    @Test
    void dropClientRequestDecrementsInFlightCount() {
        // Given: a client request already counted as in-flight, and a filter that drops it
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .drop()
                .completed();
        buildChannel(filter);
        var request = new DecodedRequestFrame<>((short) 3, 1, false, new RequestHeaderData(), new ApiVersionsRequestData());
        clientConnectionStateMachine.onClientRequest(request);

        // When
        writeRequest(request);
        runAllPendingTasks();
        var closedFuture = clientConnectionStateMachine.drain(Duration.ofSeconds(30));
        runAllPendingTasks();

        // Then: the in-flight count dropped to zero, so the drain completes immediately
        assertThat(closedFuture).isCompleted();
    }

    @Test
    void testForwardResponse() {
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> context.forwardResponse(header, response);
        buildChannel(filter);
        var frame = writeResponse(new ApiVersionsResponseData());
        var propagated = channel.readOutbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    @Test
    void testShouldNotDeserializeResponse() {
        ApiVersionsResponseFilter filter = new ApiVersionsResponseFilter() {
            @Override
            public boolean shouldHandleApiVersionsResponse(short apiVersion) {
                return false;
            }

            @Override
            public CompletionStage<ResponseFilterResult> onApiVersionsResponse(short apiVersion, ResponseHeaderData header, ApiVersionsResponseData response,
                                                                               FilterContext context) {
                fail("Should not be called");
                return null;
            }
        };
        buildChannel(filter);
        var frame = writeResponse(new ApiVersionsResponseData());
        var propagated = channel.readOutbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    @Test
    void testDropResponse() {
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> {
            return context.responseFilterResultBuilder().drop().completed();
        };
        buildChannel(filter);
        writeResponse(new ApiVersionsResponseData());
        var propagated = channel.readInbound();
        assertNull(propagated);

    }

    /**
     * Tests that a filter is capable of marking an out-of-band (oob) request and the
     * result is delayed until the out-of-band response is received.
     */
    @Test
    void sendRequest() {
        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        var snoopedOobRequestResponseStage = new AtomicReference<CompletionStage<FetchResponseData>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            assertNull(snoopedOobRequestResponseStage.get(), "Expected to only be called once");
            snoopedOobRequestResponseStage.set(context.sendRequest(oobHeader, oobRequestBody));
            return snoopedOobRequestResponseStage.get()
                    .thenCompose(u -> context.forwardRequest(header, request));
        };

        buildChannel(filter);

        // trigger filter
        var requestFrame = writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the send request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readInbound();
        assertThat(propagatedOobRequest.body()).isEqualTo(oobRequestBody);
        assertThat(propagatedOobRequest.header()).isNotNull();

        // verify oob request response future is in the expected state
        assertThat(snoopedOobRequestResponseStage).isNotNull();
        var snoopedOobRequestResponseFuture = toCompletableFuture(snoopedOobRequestResponseStage.get());
        assertThat(snoopedOobRequestResponseFuture).withFailMessage("out-of-band request response future was expected to be pending but it is done.").isNotDone();

        // mimic the broker sending the oob response
        var responseFrame = writeInternalResponse(propagatedOobRequest.header().correlationId(), new FetchResponseData());
        assertThat(snoopedOobRequestResponseFuture).isCompletedWithValueMatching(r -> Objects.equals(r, responseFrame.body()));

        // verify the filter has forwarded the request showing the that OOB request future completed.
        var propagated = channel.readInbound();
        assertThat(propagated).isEqualTo(requestFrame);
    }

    @Test
    void shouldTimeoutSendRequest() {
        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        var snoopedOobRequestResponseStage = new AtomicReference<CompletionStage<FetchResponseData>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            assertNull(snoopedOobRequestResponseStage.get(), "Expected to only be called once");
            snoopedOobRequestResponseStage.set(context.sendRequest(oobHeader, oobRequestBody));
            return snoopedOobRequestResponseStage.get()
                    .thenCompose(u -> context.forwardRequest(header, request));
        };

        timeout(TIMEOUT_MS).buildChannel(filter);

        // trigger filter
        writeRequest(new ApiVersionsRequestData());
        channel.readInbound();

        var snoopedOobRequestResponseFuture = toCompletableFuture(snoopedOobRequestResponseStage.get());

        // When
        channel.advanceTimeBy(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();

        // Then
        assertThat(snoopedOobRequestResponseFuture).isDone().isCompletedExceptionally();
    }

    static Stream<Arguments> sendRequestRejectsNulls() {
        return Stream.of(
                Arguments.of(new RequestHeaderData(), null),
                Arguments.of(null, new FetchRequestData()));
    }

    @ParameterizedTest
    @MethodSource
    void sendRequestRejectsNulls(RequestHeaderData oobRequestHeader, FetchRequestData oobRequest) {
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            assertThatThrownBy(() -> {
                context.sendRequest(oobRequestHeader, oobRequest);
            }).isInstanceOf(NullPointerException.class);
            return null;
        };

        buildChannel(filter);

        // trigger filter
        writeRequest(new ApiVersionsRequestData());

        // verify filter has not sent the send request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readOutbound();
        assertThat(propagatedOobRequest).isNull();

        // verify that the filter has propagated nothing
        var propagated = channel.readInbound();
        assertThat(propagated).isNull();
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void sendRequestRejectsRequestVersionThatIsOutOfRange() {
        var oobRequest = new FetchRequestData();
        RequestHeaderData oobRequestHeader = new RequestHeaderData().setRequestApiVersion((short) (oobRequest.highestSupportedVersion() + 1));
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            assertThatThrownBy(() -> {
                context.sendRequest(oobRequestHeader, oobRequest);
            }).isInstanceOf(IllegalArgumentException.class);
            return null;
        };

        buildChannel(filter);

        // trigger filter
        writeRequest(new ApiVersionsRequestData());

        // verify filter has not sent the send request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readOutbound();
        assertThat(propagatedOobRequest).isNull();

        // verify that the filter has propagated nothing
        var propagated = channel.readInbound();
        assertThat(propagated).isNull();
        assertThat(channel.isOpen()).isFalse();
    }

    static Stream<Arguments> sendRequestHeaderHandling() {
        ApiMessageType fetch = ApiMessageType.FETCH;
        return Stream.of(
                Arguments.of("api key set",
                        (Supplier<RequestHeaderData>) () -> new RequestHeaderData().setRequestApiVersion(fetch.lowestSupportedVersion()),
                        (Consumer<RequestHeaderData>) h -> assertThat(h.requestApiKey()).isEqualTo(fetch.apiKey())),
                Arguments.of("clientid",
                        (Supplier<RequestHeaderData>) () -> new RequestHeaderData().setClientId("clientid").setRequestApiVersion(fetch.lowestSupportedVersion()),
                        (Consumer<RequestHeaderData>) h -> assertThat(h.clientId()).isEqualTo("clientid")),
                Arguments.of("version",
                        (Supplier<RequestHeaderData>) () -> new RequestHeaderData().setRequestApiVersion(fetch.highestSupportedVersion(false)),
                        (Consumer<RequestHeaderData>) h -> assertThat(h.requestApiVersion()).isEqualTo(fetch.highestSupportedVersion(false))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void sendRequestHeaderHandling(String name, Supplier<RequestHeaderData> headerSupplier, Consumer<RequestHeaderData> headerConsumer) {
        var oobRequestBody = new FetchRequestData();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.sendRequest(headerSupplier.get(), oobRequestBody)
                .thenCompose(u -> context.requestFilterResultBuilder().drop().completed());

        buildChannel(filter);

        // trigger filter
        writeRequest(new ApiVersionsRequestData());

        // verify the header
        InternalRequestFrame<?> propagatedOobRequest = channel.readInbound();
        assertThat(propagatedOobRequest.header()).isNotNull();
        headerConsumer.accept(propagatedOobRequest.header());

        // mimic the broker sending the oob response
        writeInternalResponse(propagatedOobRequest.header().correlationId(), new FetchResponseData());

        var propagated = channel.readOutbound();
        assertThat(propagated).isNull();
    }

    /**
     * Test the special case within {@link FilterHandler} for
     * {@link FilterContext#sendRequest(RequestHeaderData, ApiMessage)}
     * with acks=0 Produce requests.
     */
    @Test
    void sendAcklessProduceRequest() {
        var oobRequestBody = new ProduceRequestData().setAcks((short) 0);
        var oobRequestHeader = new RequestHeaderData().setRequestApiVersion(ProduceRequestData.LOWEST_SUPPORTED_VERSION);
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.sendRequest(oobRequestHeader, oobRequestBody)
                .thenCompose(u -> context.forwardRequest(header, request));

        buildChannel(filter);

        // trigger filter
        var requestFrame = writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the send request.
        InternalRequestFrame<?> propagatedAsyncRequest = channel.readInbound();
        assertThat(propagatedAsyncRequest.body()).isEqualTo(oobRequestBody);

        // verify the filter has forwarded the request showing the that OOB request future completed.
        var propagated = channel.readInbound();
        assertThat(propagated).isEqualTo(requestFrame);
    }

    @Test
    void sendRequestTimeout() {
        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        var snoopedOobRequestResponseStage = new AtomicReference<CompletionStage<FetchResponseData>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            snoopedOobRequestResponseStage.set(context.sendRequest(oobHeader, oobRequestBody));
            return context.requestFilterResultBuilder().drop().completed();
        };

        timeout(TIMEOUT_MS).buildChannel(filter);
        channel.freezeTime();

        // trigger filter
        writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the send request.
        InternalRequestFrame<?> propagatedAsyncRequest = channel.readInbound();
        assertThat(propagatedAsyncRequest.body()).isEqualTo(oobRequestBody);

        // verify async request response future is in the expected state
        assertThat(snoopedOobRequestResponseStage).isNotNull();
        var snoopedOobRequestResponseFuture = toCompletableFuture(snoopedOobRequestResponseStage.get());
        assertThat(snoopedOobRequestResponseFuture).withFailMessage("out-of-band request response future in wrong state").isNotDone();

        // advance to 1ms before timeout
        channel.advanceTimeBy(49, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
        assertThat(snoopedOobRequestResponseFuture).withFailMessage("out-of-band request response future in wrong state").isNotDone();

        // advance to timeout
        channel.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();

        assertThat(snoopedOobRequestResponseFuture).withFailMessage("Future should be finished").isCompletedExceptionally();
        assertThatThrownBy(snoopedOobRequestResponseFuture::get).hasCauseInstanceOf(TimeoutException.class).hasMessageContaining("failed to complete within");
    }

    @Test
    void sendRequestChainedActionsRunOnNettyEventLoop() {

        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        var applyActionThread = new AtomicReference<Thread>();
        var applyAsyncActionThread = new AtomicReference<Thread>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.sendRequest(oobHeader, oobRequestBody)
                .thenApply(u1 -> {
                    applyActionThread.set(Thread.currentThread());
                    return null;
                }).thenApplyAsync(u2 -> {
                    applyAsyncActionThread.set(Thread.currentThread());
                    return null;
                }).thenCompose(u3 -> context.forwardRequest(header, request));

        buildChannel(filter);

        // trigger filter
        var requestFrame = writeRequest(new ApiVersionsRequestData());

        // capture the thread used by the embedded channel
        Thread eventloopThread = obtainEventLoop();

        // verify filter has sent the send request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readInbound();
        assertThat(propagatedOobRequest.body()).isEqualTo(oobRequestBody);

        // mimic the broker sending the response
        writeInternalResponse(propagatedOobRequest.header().correlationId(), new FetchResponseData());

        // Running the tasks will run the actions chained to the async response
        channel.runPendingTasks();

        // Verify actions ran on the expected thread.
        assertThat(applyActionThread)
                .describedAs("first chained action (apply) must run on event loop")
                .hasValue(eventloopThread);

        assertThat(applyAsyncActionThread)
                .describedAs("second chained action (applySync) must run on event loop")
                .hasValue(eventloopThread);

        // Verify the filtered request arrived at outcome.
        var propagated = channel.readInbound();
        assertThat(propagated).isEqualTo(requestFrame);
    }

    private Thread obtainEventLoop() {
        var eventLoopThreadFuture = new CompletableFuture<Thread>();
        var submitFuture = channel.eventLoop().submit(() -> eventLoopThreadFuture.complete(Thread.currentThread()));
        channel.runPendingTasks();
        assertThat(submitFuture.isSuccess()).isTrue();
        assertThat(eventLoopThreadFuture).isCompleted();
        return eventLoopThreadFuture.getNow(null);
    }

    @Test
    void sendMultipleRequests() {
        var firstRequestBody = new FetchRequestData();
        var firstRequestHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        var secondRequestBody = new MetadataRequestData();
        var snoopedFirstRequestResponseStage = new AtomicReference<CompletionStage<FetchResponseData>>();
        var snoopedSecondRequestResponseStage = new AtomicReference<CompletionStage<MetadataResponseData>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            assertNull(snoopedFirstRequestResponseStage.get(), "Expected to only be called once");
            snoopedFirstRequestResponseStage.set(context.sendRequest(firstRequestHeader, firstRequestBody));
            return snoopedFirstRequestResponseStage.get()
                    .thenCompose(u -> {
                        assertNull(snoopedSecondRequestResponseStage.get(), "Expected to only be called once");
                        snoopedSecondRequestResponseStage.set(context.sendRequest(firstRequestHeader, secondRequestBody));
                        return snoopedSecondRequestResponseStage.get();
                    })
                    .thenComposeAsync(u -> context.forwardRequest(header, request));
        };

        buildChannel(filter);

        // trigger filter
        var requestFrame = writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the send first request.
        InternalRequestFrame<?> propagatedFirstRequest = channel.readInbound();
        assertThat(propagatedFirstRequest.body()).isEqualTo(firstRequestBody);
        assertThat(propagatedFirstRequest.header()).isNotNull();

        // verify first request response future is in the expected state
        assertThat(snoopedFirstRequestResponseStage).isNotNull();
        var snoopedFirstRequestResponseFuture = toCompletableFuture(snoopedFirstRequestResponseStage.get());
        assertThat(snoopedFirstRequestResponseFuture).withFailMessage("out-of-band request response future was expected to be pending but it is done.").isNotDone();

        // mimic the broker sending the first response
        var firstResponseFrame = writeInternalResponse(propagatedFirstRequest.header().correlationId(), new FetchResponseData());
        assertThat(snoopedFirstRequestResponseFuture).isCompletedWithValueMatching(r -> Objects.equals(r, firstResponseFrame.body()));

        // verify filter has sent the send second request.
        InternalRequestFrame<?> propagatedSecondRequest = channel.readInbound();
        assertThat(propagatedSecondRequest.body()).isEqualTo(secondRequestBody);
        assertThat(propagatedSecondRequest.header()).isNotNull();

        // verify second request response future is in the expected state
        assertThat(snoopedSecondRequestResponseStage).isNotNull();
        var snoopedSecondRequestResponseFuture = toCompletableFuture(snoopedSecondRequestResponseStage.get());
        assertThat(snoopedSecondRequestResponseFuture).withFailMessage("out-of-band request response future was expected to be pending but it is done.").isNotDone();

        // mimic the broker sending the second response
        var secondResponseFrame = writeInternalResponse(propagatedSecondRequest.header().correlationId(), new MetadataResponseData());
        assertThat(snoopedSecondRequestResponseFuture).isCompletedWithValueMatching(r -> Objects.equals(r, secondResponseFrame.body()));

        // verify the filter has forwarded the request showing the that OOB request future completed.
        var propagated = channel.readInbound();
        assertThat(propagated).isEqualTo(requestFrame);
    }

    @Test
    void upstreamFiltersCanFilterOutOfBandRequest() {
        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.sendRequest(oobHeader, oobRequestBody)
                .thenCompose(outOfBandResponse -> context.requestFilterResultBuilder().drop().completed());

        // this filter will intercept the out-of-band request and add the mark
        FetchRequestFilter markingFilter = (apiVersion, header, request, context) -> {
            request.unknownTaggedFields().add(MARK);
            return context.forwardRequest(header, request);
        };

        buildChannel(filter, markingFilter);

        // trigger first filter
        writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the out-of-band request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readInbound();
        assertThat(propagatedOobRequest.body()).isEqualTo(oobRequestBody);
        // and ensure that it carries the expected mark added by the intercepting filter
        assertThat(propagatedOobRequest.body().unknownTaggedFields()).containsExactly(MARK);
    }

    @Test
    void upstreamFiltersCanFilterOutOfBandResponse() {
        var oobRequestBody = new FetchRequestData();
        var oobHeader = new RequestHeaderData().setRequestApiVersion(FetchRequestData.LOWEST_SUPPORTED_VERSION);
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.sendRequest(oobHeader, oobRequestBody)
                .thenCompose(outOfBandResponse -> {
                    assertThat(outOfBandResponse.unknownTaggedFields()).containsExactly(MARK);
                    return context.forwardRequest(header, request);
                });

        // this filter will intercept the response to the out-of-band request and add the mark
        FetchResponseFilter markingFilter = (apiVersion, header, response, context) -> {
            response.unknownTaggedFields().add(MARK);
            return context.forwardResponse(header, response);
        };

        buildChannel(filter, markingFilter);

        // trigger first filter
        var requestFrame = writeRequest(new ApiVersionsRequestData());

        // verify filter has sent the out-of-band request.
        InternalRequestFrame<?> propagatedOobRequest = channel.readInbound();
        assertThat(propagatedOobRequest.body()).isEqualTo(oobRequestBody);

        // mimic the broker sending the out-of-band response
        writeInternalResponse(propagatedOobRequest.header().correlationId(), new FetchResponseData());
        channel.runPendingTasks();

        // Verify the filtered response arrived at inbound.
        var propagated = channel.readInbound();
        assertThat(propagated).isEqualTo(requestFrame);
    }

    @Test
    void forwardRequestUsingNonSpecificFilterApi() {
        var filter = new RequestFilter() {
            @Override
            public CompletionStage<RequestFilterResult> onRequest(ApiKeys apiKey, short apiVersion, RequestHeaderData header, ApiMessage request, FilterContext context) {
                return context.requestFilterResultBuilder().forward(header, request)
                        .completed();
            }
        };
        buildChannel(filter);
        var frame = writeRequest(new ApiVersionsRequestData());
        var propagated = channel.readInbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    @Test
    void forwardResponseUsingNonSpecificFilterApi() {
        var filter = new ResponseFilter() {
            @Override
            public CompletionStage<ResponseFilterResult> onResponse(ApiKeys apiKey, short apiVersion, ResponseHeaderData header, ApiMessage response,
                                                                    FilterContext context) {
                return context.forwardResponse(header, response);
            }
        };
        buildChannel(filter);
        var frame = writeResponse(new ApiVersionsResponseData());
        var propagated = channel.readOutbound();
        assertEquals(frame, propagated, "Expect it to be the frame that was sent");
    }

    private static RawTaggedField createTag(int arbitraryTag, String data) {
        return new RawTaggedField(arbitraryTag, data.getBytes(UTF_8));
    }

    private static <T> CompletableFuture<T> toCompletableFuture(CompletionStage<T> completionStage) {
        var future = new CompletableFuture<T>();
        completionStage.whenComplete((o, throwable) -> {
            if (throwable != null) {
                future.completeExceptionally(throwable);
            }
            else {
                future.complete(o);
            }
        });
        return future;
    }

    @Test
    void shouldUpdateClientSaslContextOnSaslAuthSuccessWithSubject() {
        // Given
        SaslAuthenticateResponseData responseData = new SaslAuthenticateResponseData().setSessionLifetimeMs(10_000);
        buildChannel((SaslAuthenticateRequestFilter) (apiVersion, header, request, context) -> {
            context.clientSaslAuthenticationSuccess(ScramMechanism.SCRAM_SHA_512.mechanismName(), new Subject(new User(AUTHORIZATION_ID)));
            return context.requestFilterResultBuilder().shortCircuitResponse(responseData).completed();
        });

        // When
        writeRequest(new SaslAuthenticateRequestData().setAuthBytes("Let me IN!".getBytes(UTF_8)));

        // Then
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertThat(propagated.body()).isEqualTo(responseData);

        assertThat(clientConnectionStateMachine.clientSaslContext())
                .isNotEmpty()
                .hasValueSatisfying(saslContext -> {
                    assertThat(saslContext.authorizationId()).isEqualTo(AUTHORIZATION_ID);
                    assertThat(saslContext.mechanismName()).isEqualTo(ScramMechanism.SCRAM_SHA_512.mechanismName());
                });

        assertThat(simpleMeterRegistry.get("kroxylicious_client_auth_total")
                .tags("virtual_cluster", "TestVirtualCluster",
                        "mechanism", ScramMechanism.SCRAM_SHA_512.mechanismName(),
                        "outcome", "success")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void shouldUpdateClientSaslContextOnSaslAuthFailure() {
        // Given
        SaslAuthenticateResponseData responseData = new SaslAuthenticateResponseData().setErrorMessage("the doors are closed");
        buildChannel((SaslAuthenticateRequestFilter) (apiVersion, header, request, context) -> {
            context.clientSaslAuthenticationFailure(ScramMechanism.SCRAM_SHA_512.mechanismName(), null, new SaslAuthenticationException("the doors re closed"));
            return context.requestFilterResultBuilder().shortCircuitResponse(responseData).completed();
        });

        // When
        writeRequest(new SaslAuthenticateRequestData().setAuthBytes("Let me IN!".getBytes(UTF_8)));

        // Then
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertThat(propagated.body()).isEqualTo(responseData);

        assertThat(clientConnectionStateMachine.clientSaslContext())
                .isEmpty();

        assertThat(simpleMeterRegistry.get("kroxylicious_client_auth_total")
                .tags("virtual_cluster", "TestVirtualCluster",
                        "mechanism", ScramMechanism.SCRAM_SHA_512.mechanismName(),
                        "outcome", "failure")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void shouldAccumulateAuthMetricsOnReauthentication() {
        // Given
        SaslAuthenticateResponseData responseData = new SaslAuthenticateResponseData().setSessionLifetimeMs(10_000);
        buildChannel((SaslAuthenticateRequestFilter) (apiVersion, header, request, context) -> {
            context.clientSaslAuthenticationSuccess(ScramMechanism.SCRAM_SHA_512.mechanismName(), new Subject(new User(AUTHORIZATION_ID)));
            return context.requestFilterResultBuilder().shortCircuitResponse(responseData).completed();
        });

        // When
        writeRequest(new SaslAuthenticateRequestData().setAuthBytes("Let me IN!".getBytes(UTF_8)));
        channel.readOutbound();
        writeRequest(new SaslAuthenticateRequestData().setAuthBytes("Let me IN again!".getBytes(UTF_8)));
        channel.readOutbound();

        // Then
        assertThat(simpleMeterRegistry.get("kroxylicious_client_auth_total")
                .tags("virtual_cluster", "TestVirtualCluster",
                        "mechanism", ScramMechanism.SCRAM_SHA_512.mechanismName(),
                        "outcome", "success")
                .counter().count()).isEqualTo(2.0);
    }

    @Test
    void shouldRecordUnknownMechanismOnSaslAuthFailureWithNullMechanism() {
        // Given
        SaslAuthenticateResponseData responseData = new SaslAuthenticateResponseData().setErrorMessage("denied");
        buildChannel((SaslAuthenticateRequestFilter) (apiVersion, header, request, context) -> {
            context.clientSaslAuthenticationFailure(null, null, new SaslAuthenticationException("denied"));
            return context.requestFilterResultBuilder().shortCircuitResponse(responseData).completed();
        });

        // When
        writeRequest(new SaslAuthenticateRequestData().setAuthBytes("Let me IN!".getBytes(UTF_8)));

        // Then
        channel.readOutbound();

        assertThat(simpleMeterRegistry.get("kroxylicious_client_auth_total")
                .tags("virtual_cluster", "TestVirtualCluster",
                        "mechanism", "unknown",
                        "outcome", "failure")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void peerAddressIsInboundChannelRemoteAddress() {
        // Given
        var observed = new AtomicReference<SocketAddress>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            observed.set(context.peerAddress());
            return context.requestFilterResultBuilder().forward(header, request).completed();
        };
        buildChannel(filter);

        // When
        writeRequest(new ApiVersionsRequestData());
        channel.readInbound();

        // Then
        assertThat(observed).hasValue(TEST_PEER_ADDRESS);
    }

    @Test
    void clientAddressIsProxySourceAddressWithTcp4ProxyHeader() {
        // Given
        var observedClient = new AtomicReference<SocketAddress>();
        var observedPeer = new AtomicReference<SocketAddress>();
        var observedContext = new AtomicReference<Optional<ClientProxyProtocolContext>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            observedClient.set(context.clientAddress());
            observedPeer.set(context.peerAddress());
            observedContext.set(context.clientProxyProtocolContext());
            return context.requestFilterResultBuilder().forward(header, request).completed();
        };
        buildChannel(filter);
        clientConnectionStateMachine.kafkaSession().setProxyProtocolContext(
                new ProxyProtocolContext(HAProxyCommand.PROXY, HAProxyProxiedProtocol.TCP4,
                        "192.168.1.100", "10.0.0.1", 54321, 9092, Map.of()));
        var expectedSource = new InetSocketAddress("192.168.1.100", 54321);
        var expectedDestination = new InetSocketAddress("10.0.0.1", 9092);

        // When
        writeRequest(new ApiVersionsRequestData());
        channel.readInbound();

        // Then
        assertThat(observedClient).hasValue(expectedSource);
        assertThat(observedPeer).hasValue(TEST_PEER_ADDRESS);
        assertThat(observedContext.get()).hasValueSatisfying(proxyProtocol -> {
            assertThat(proxyProtocol.sourceAddress()).isEqualTo(expectedSource);
            assertThat(proxyProtocol.destinationAddress()).isEqualTo(expectedDestination);
        });
    }

    @Test
    void clientAddressIsPeerAddressWithoutProxyHeader() {
        // Given
        var observedClient = new AtomicReference<SocketAddress>();
        var observedContext = new AtomicReference<Optional<ClientProxyProtocolContext>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            observedClient.set(context.clientAddress());
            observedContext.set(context.clientProxyProtocolContext());
            return context.requestFilterResultBuilder().forward(header, request).completed();
        };
        buildChannel(filter);

        // When
        writeRequest(new ApiVersionsRequestData());
        channel.readInbound();

        // Then
        assertThat(observedClient).hasValue(TEST_PEER_ADDRESS);
        assertThat(observedContext.get()).isEmpty();
    }

    @Test
    void clientAddressIsPeerAddressWithUnixStreamProxyHeader() {
        // Given
        var observedClient = new AtomicReference<SocketAddress>();
        var observedContext = new AtomicReference<Optional<ClientProxyProtocolContext>>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> {
            observedClient.set(context.clientAddress());
            observedContext.set(context.clientProxyProtocolContext());
            return context.requestFilterResultBuilder().forward(header, request).completed();
        };
        buildChannel(filter);
        clientConnectionStateMachine.kafkaSession().setProxyProtocolContext(
                new ProxyProtocolContext(HAProxyCommand.PROXY, HAProxyProxiedProtocol.UNIX_STREAM,
                        "/run/haproxy/src.sock", "/run/haproxy/dst.sock", 0, 0, Map.of()));

        // When
        writeRequest(new ApiVersionsRequestData());
        channel.readInbound();

        // Then
        assertThat(observedClient).hasValue(TEST_PEER_ADDRESS);
        assertThat(observedContext.get()).isEmpty();
    }

    @Test
    void internalResponsePassedThroughNonRecipientFilterThatFailsClosesChannel() {
        // Given
        ApiVersionsResponseFilter failingFilter = (apiVersion, header, response, context) -> CompletableFuture.failedStage(new RuntimeException("filter failed"));
        buildChannel(failingFilter);
        var responseData = new ApiVersionsResponseData();
        var responseHeader = new ResponseHeaderData().setCorrelationId(42);
        var frame = new InternalResponseFrame<>(ApiKeys.API_VERSIONS.latestVersion(), 42, responseHeader, responseData);
        // Addressed to some other (non-recipient) filter, so this handler observes it via onResponse.
        frame.setRouting(new PathElement.FilterOriginator("dummy-recipient", 0, new CompletableFuture<>(), PathElement.ClientOrigin.INSTANCE));

        // When
        assertThat(channel.writeOneOutbound(frame).cause()).isNull();
        channel.runPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void internalRequestFrameThroughFailingFilterClosesChannel() {
        // Given
        ApiVersionsRequestFilter failingFilter = (apiVersion, header, request, context) -> CompletableFuture.failedStage(new RuntimeException("filter failed"));
        buildChannel(failingFilter);
        var dummyRecipient = (ApiVersionsRequestFilter) (apiVersion, header, request, context) -> null;

        // When
        writeInternalRequest(new ApiVersionsRequestData(), dummyRecipient);
        channel.runPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void deferredRequestFilterCompletesExceptionallyClosesChannel() {
        // Given
        var filterFuture = new CompletableFuture<RequestFilterResult>();
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> filterFuture;
        buildChannel(filter);
        writeRequest(new ApiVersionsRequestData());

        // When
        filterFuture.completeExceptionally(new RuntimeException("filter failed"));
        channel.runPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void deferredResponseFilterCompletesExceptionallyClosesChannel() {
        // Given
        var filterFuture = new CompletableFuture<ResponseFilterResult>();
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> filterFuture;
        buildChannel(filter);
        writeResponse(new ApiVersionsResponseData());

        // When
        filterFuture.completeExceptionally(new RuntimeException("filter failed"));
        channel.runPendingTasks();

        // Then
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void opaqueResponseWriteFailurePropagatesToCallerPromise() {
        // Given
        var cause = new RuntimeException("simulated write failure");
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> context.forwardResponse(header, response);
        buildChannel(filter);
        channel.pipeline().addFirst("failWrites", new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ReferenceCountUtil.release(msg);
                promise.setFailure(cause);
            }
        });

        // When
        ByteBuf buffer = Unpooled.buffer();
        var frame = new OpaqueResponseFrame(ApiKeys.PRODUCE.id, ApiKeys.PRODUCE.latestVersion(), buffer, 55, buffer.readableBytes());
        ChannelFuture future = channel.writeOneOutbound(frame);

        // Then
        assertThat(future.isDone()).isTrue();
        assertThat(future.cause()).isSameAs(cause);
    }

    @Test
    void upstreamResponseWriteFailurePropagatesToCallerPromise() {
        // Given
        var cause = new RuntimeException("simulated write failure");
        ApiVersionsResponseFilter filter = (apiVersion, header, response, context) -> context.forwardResponse(header, response);
        buildChannel(filter);
        channel.pipeline().addFirst("failWrites", new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ReferenceCountUtil.release(msg);
                promise.setFailure(cause);
            }
        });

        // When
        var responseData = new ApiVersionsResponseData();
        var header = new ResponseHeaderData().setCorrelationId(42);
        var frame = new DecodedResponseFrame<>(ApiKeys.API_VERSIONS.latestVersion(), 42, header, responseData);
        ChannelFuture future = channel.writeOneOutbound(frame);

        // Then
        assertThat(future.isDone()).isTrue();
        assertThat(future.cause()).isSameAs(cause);
    }

    @Test
    void shortCircuitResponseWriteFailureReachesExceptionCaught() {
        // Given
        var cause = new RuntimeException("simulated write failure");
        ApiVersionsRequestFilter filter = (apiVersion, header, request, context) -> context.requestFilterResultBuilder()
                .shortCircuitResponse(new ApiVersionsResponseData())
                .completed();
        buildChannel(filter);
        channel.pipeline().addFirst("failWrites", new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                ReferenceCountUtil.release(msg);
                promise.setFailure(cause);
            }
        });

        // When
        var when = assertThatThrownBy(() -> writeRequest(new ApiVersionsRequestData()));

        // Then
        when.isSameAs(cause);
    }

    static Stream<Arguments> discardedRequestReleasesFilterAllocatedBuffers() {
        return Stream.of(
                Arguments.argumentSet("dropped",
                        (Function<FilterContext, CompletionStage<RequestFilterResult>>) context -> context.requestFilterResultBuilder()
                                .drop().completed()),
                Arguments.argumentSet("closed without forwarding",
                        (Function<FilterContext, CompletionStage<RequestFilterResult>>) context -> context.requestFilterResultBuilder()
                                .withCloseConnection().completed()),
                Arguments.argumentSet("completes exceptionally",
                        (Function<FilterContext, CompletionStage<RequestFilterResult>>) context -> CompletableFuture
                                .failedStage(new RuntimeException("filter error"))),
                // a zero-acks produce has no response, so the short-circuit response is dropped too
                Arguments.argumentSet("short-circuit response to zero-acks produce",
                        (Function<FilterContext, CompletionStage<RequestFilterResult>>) context -> context.requestFilterResultBuilder()
                                .shortCircuitResponse(new ProduceResponseData()).completed()));
    }

    @ParameterizedTest
    @MethodSource
    void discardedRequestReleasesFilterAllocatedBuffers(Function<FilterContext, CompletionStage<RequestFilterResult>> result) {
        // Given
        var allocated = new AtomicReference<ByteBuf>();
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> {
            allocated.set(((ByteBufOutputStream) context.createByteBufferOutputStream(16)).byteBuf());
            return result.apply(context);
        };
        buildChannel(filter);

        // When
        writeRequest(new ProduceRequestData().setAcks((short) 0));
        runAllPendingTasks();

        // Then
        assertThat((Object) channel.readInbound()).isNull();
        assertThat((Object) channel.readOutbound()).isNull();
        assertThat(allocated.get().refCnt()).isZero();
    }

    @Test
    void forwardedRequestKeepsFilterAllocatedBuffersForTheNextHandler() {
        // Given
        var allocated = new AtomicReference<ByteBuf>();
        ProduceRequestFilter filter = (apiVersion, header, request, context) -> {
            allocated.set(((ByteBufOutputStream) context.createByteBufferOutputStream(16)).byteBuf());
            return context.forwardRequest(header, request);
        };
        buildChannel(filter);

        // When
        var frame = writeRequest(new ProduceRequestData().setAcks((short) 1));

        // Then
        DecodedRequestFrame<?> propagated = channel.readInbound();
        assertThat(propagated).isSameAs(frame);
        assertThat(allocated.get().refCnt()).isEqualTo(1);
        propagated.release();
        assertThat(allocated.get().refCnt()).isZero();
    }

    static Stream<Arguments> discardedResponseReleasesFilterAllocatedBuffers() {
        return Stream.of(
                Arguments.argumentSet("dropped",
                        (Function<FilterContext, CompletionStage<ResponseFilterResult>>) context -> context.responseFilterResultBuilder()
                                .drop().completed()),
                Arguments.argumentSet("closed without forwarding",
                        (Function<FilterContext, CompletionStage<ResponseFilterResult>>) context -> context.responseFilterResultBuilder()
                                .withCloseConnection().completed()),
                Arguments.argumentSet("completes exceptionally",
                        (Function<FilterContext, CompletionStage<ResponseFilterResult>>) context -> CompletableFuture
                                .failedStage(new RuntimeException("filter error"))));
    }

    @ParameterizedTest
    @MethodSource
    void discardedResponseReleasesFilterAllocatedBuffers(Function<FilterContext, CompletionStage<ResponseFilterResult>> result) {
        // Given
        var allocated = new AtomicReference<ByteBuf>();
        FetchResponseFilter filter = (apiVersion, header, response, context) -> {
            allocated.set(((ByteBufOutputStream) context.createByteBufferOutputStream(16)).byteBuf());
            return result.apply(context);
        };
        buildChannel(filter);

        // When
        writeResponse(new FetchResponseData());
        runAllPendingTasks();

        // Then
        assertThat((Object) channel.readOutbound()).isNull();
        assertThat(allocated.get().refCnt()).isZero();
    }

    @Test
    void forwardedResponseKeepsFilterAllocatedBuffersForTheNextHandler() {
        // Given
        var allocated = new AtomicReference<ByteBuf>();
        FetchResponseFilter filter = (apiVersion, header, response, context) -> {
            allocated.set(((ByteBufOutputStream) context.createByteBufferOutputStream(16)).byteBuf());
            return context.forwardResponse(header, response);
        };
        buildChannel(filter);

        // When
        var frame = writeResponse(new FetchResponseData());

        // Then
        DecodedResponseFrame<?> propagated = channel.readOutbound();
        assertThat(propagated).isSameAs(frame);
        assertThat(allocated.get().refCnt()).isEqualTo(1);
        propagated.release();
        assertThat(allocated.get().refCnt()).isZero();
    }
}
