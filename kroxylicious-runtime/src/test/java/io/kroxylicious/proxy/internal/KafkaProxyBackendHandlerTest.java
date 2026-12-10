/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal;

import java.util.concurrent.atomic.AtomicBoolean;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSession;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaProxyBackendHandlerTest {

    @Mock(strictness = Mock.Strictness.LENIENT)
    ServerConnectionStateMachine serverConnectionStateMachine;

    private KafkaProxyBackendHandler kafkaProxyBackendHandler;
    private ChannelHandlerContext outboundContext;
    private Channel outboundChannel;

    @BeforeEach
    void setUp() {
        outboundChannel = new EmbeddedChannel();
        kafkaProxyBackendHandler = new KafkaProxyBackendHandler(serverConnectionStateMachine);
        outboundChannel.pipeline().addFirst(kafkaProxyBackendHandler);
        outboundContext = outboundChannel.pipeline().firstContext();
    }

    @Test
    void shouldNotifyServerActiveOnPlainConnection() throws Exception {
        // Given

        // When
        kafkaProxyBackendHandler.channelActive(outboundContext);

        // Then
        verify(serverConnectionStateMachine).onServerActive(null);
    }

    @Test
    void shouldNotifyServerExceptionOnExceptionCaught() {
        // Given
        RuntimeException kaboom = new RuntimeException("Kaboom");

        // When
        kafkaProxyBackendHandler.exceptionCaught(outboundContext, kaboom);

        // Then
        verify(serverConnectionStateMachine).onServerException(kaboom);
    }

    @Test
    void shouldNotifyServerActiveOnTlsNegotiated() throws Exception {
        // Given
        var serverCtx = mock(ChannelHandlerContext.class);
        var pipeline = mock(ChannelPipeline.class);
        var sslHandler = mock(SslHandler.class);
        var sslEngine = mock(SSLEngine.class);
        var sslSession = mock(SSLSession.class);
        when(serverCtx.pipeline()).thenReturn(pipeline);
        when(pipeline.get(SslHandler.class)).thenReturn(sslHandler);
        when(sslHandler.engine()).thenReturn(sslEngine);
        when(sslEngine.getSession()).thenReturn(sslSession);

        // When
        kafkaProxyBackendHandler.userEventTriggered(serverCtx, SslHandshakeCompletionEvent.SUCCESS);

        // Then
        verify(serverConnectionStateMachine).onServerActive(sslSession);
    }

    @Test
    void shouldNotifyServerActiveWithNullSessionWhenNoSslHandlerPresent() throws Exception {
        // Given
        var serverCtx = mock(ChannelHandlerContext.class);
        var pipeline = mock(ChannelPipeline.class);
        when(serverCtx.pipeline()).thenReturn(pipeline);
        when(pipeline.get(SslHandler.class)).thenReturn(null);

        // When
        kafkaProxyBackendHandler.userEventTriggered(serverCtx, SslHandshakeCompletionEvent.SUCCESS);

        // Then
        verify(serverConnectionStateMachine).onServerActive(null);
    }

    @Test
    void shouldNotifyServerActiveOnFailedTls() throws Exception {
        // Given
        var serverCtx = mock(ChannelHandlerContext.class);
        SSLHandshakeException cause = new SSLHandshakeException("Oops!");

        // When
        kafkaProxyBackendHandler.userEventTriggered(serverCtx, new SslHandshakeCompletionEvent(cause));

        // Then
        verify(serverConnectionStateMachine).onServerException(cause);
    }

    @Test
    void shouldCloseDirectly() {
        // Given
        final AtomicBoolean flushed = new AtomicBoolean(false);
        final AtomicBoolean closed = new AtomicBoolean(false);
        outboundChannel.closeFuture().addListener(future -> closed.set(true));

        // When
        outboundChannel.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener((ChannelFutureListener) future -> {
            flushed.set(true);
            future.channel().close().syncUninterruptibly();
        }).syncUninterruptibly();

        // Then
        await().untilTrue(flushed);
        await().untilTrue(closed);
    }

    @Test
    void shouldCloseChannelWhenInClosedState() {
        // Given
        final AtomicBoolean closed = new AtomicBoolean(false);
        outboundChannel.closeFuture().addListener(future -> closed.set(true));
        outboundChannel.pipeline().fireChannelRegistered();
        outboundChannel.pipeline().fireChannelActive();

        // When
        kafkaProxyBackendHandler.inClosed();

        // Then
        await().untilTrue(closed);

        assertThat(outboundChannel.isActive()).isFalse();
        assertThat(outboundChannel.isOpen()).isFalse();
    }

    @Test
    void shouldCloseChannelWhenInClosedStateUsingTls() throws Exception {
        // Given
        final AtomicBoolean closed = new AtomicBoolean(false);
        final SslHandler sslHandler = SslContextBuilder.forClient().build().newHandler(outboundChannel.alloc());
        outboundChannel.pipeline().addFirst(sslHandler);
        outboundChannel.closeFuture().addListener(future -> closed.set(true));
        outboundChannel.pipeline().fireChannelRegistered();
        outboundChannel.pipeline().fireChannelActive();

        // When
        kafkaProxyBackendHandler.inClosed();

        // Then
        await().untilTrue(closed);

        assertThat(outboundChannel.isActive()).isFalse();
        assertThat(outboundChannel.isOpen()).isFalse();
    }

    @Test
    void shouldCloseChannelWhenInClosedBeforeChannelIsActive() throws Exception {
        // Given — serverCtx is populated in channelRegistered(), which fires as soon as the
        // outbound channel exists, well before Bootstrap.connect()'s TCP/TLS handshake to the
        // real upstream broker completes. isActive() is false throughout that window (this is
        // the scenario an EmbeddedChannel, which is active from construction, can't simulate —
        // hence the mock, matching the pattern used elsewhere in this file).
        final ChannelHandlerContext handlerContext = mock(ChannelHandlerContext.class);
        final Channel channel = mock(Channel.class);
        when(handlerContext.channel()).thenReturn(channel);
        when(channel.isActive()).thenReturn(false);
        ChannelFuture closeFuture = mock(ChannelFuture.class);
        when(channel.close()).thenReturn(closeFuture);
        kafkaProxyBackendHandler.channelRegistered(handlerContext);

        // When
        kafkaProxyBackendHandler.inClosed();

        // Then — without the else branch, this connection would leak forever: the in-flight
        // connect completes on its own moments later, fully connected, with nothing left to
        // ever close it.
        verify(channel).close();
    }

    @Test
    void shouldNotifyStateMachineWhenChannelBecomesUnWriteable() throws Exception {
        // Given
        // Using a mock as we can't influence the writeability of an embedded channel
        final ChannelHandlerContext handlerContext = mock(ChannelHandlerContext.class);
        final Channel channel = mock(Channel.class);
        when(handlerContext.channel()).thenReturn(channel);
        when(channel.isWritable()).thenReturn(false);

        // When
        kafkaProxyBackendHandler.channelWritabilityChanged(handlerContext);

        // Then
        verify(serverConnectionStateMachine).onServerUnwritable();
    }

    @Test
    void shouldNotifyStateMachineWhenChannelBecomesWriteable() throws Exception {
        // Given
        final ChannelHandlerContext handlerContext = mock(ChannelHandlerContext.class);
        final Channel channel = mock(Channel.class);
        when(handlerContext.channel()).thenReturn(channel);
        when(channel.isWritable()).thenReturn(true);

        // When
        kafkaProxyBackendHandler.channelWritabilityChanged(handlerContext);

        // Then
        verify(serverConnectionStateMachine).onServerWritable();
    }

    @Test
    void serverChannelReturnsNullBeforeRegistration() {
        // Given — a fresh handler not yet attached to any pipeline (serverCtx still null)
        var freshHandler = new KafkaProxyBackendHandler(serverConnectionStateMachine);

        // When / Then
        assertThat(freshHandler.serverChannel()).isNull();
    }

    @Test
    void serverChannelReturnsContextChannelAfterRegistration() {
        // Given — adding the handler to a registered channel does not retroactively fire
        // channelRegistered, so we need to fire it explicitly to populate serverCtx
        outboundChannel.pipeline().fireChannelRegistered();

        // When
        Channel resolved = kafkaProxyBackendHandler.serverChannel();

        // Then
        assertThat(resolved).isSameAs(outboundChannel);
    }
}
