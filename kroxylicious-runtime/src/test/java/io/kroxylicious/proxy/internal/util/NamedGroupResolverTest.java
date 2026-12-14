/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal.util;

import java.util.function.Function;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.SSLSession;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.Mockito.mock;

class NamedGroupResolverTest {

    @Test
    void shouldReturnNamedGroupWhenGetterReturnsValue() {
        // Given
        var resolver = new NamedGroupResolver(session -> "X25519MLKEM768");

        // When
        var namedGroup = resolver.resolve(mock(ExtendedSSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo("X25519MLKEM768");
    }

    @Test
    void shouldReturnNoneWhenGetterReturnsNull() {
        // Given
        var resolver = new NamedGroupResolver(session -> null);

        // When
        var namedGroup = resolver.resolve(mock(ExtendedSSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo(NamedGroupResolver.NONE);
    }

    @Test
    void shouldReturnNotAvailableWhenGetterIsNull() {
        // Given
        var resolver = new NamedGroupResolver(null);

        // When
        var namedGroup = resolver.resolve(mock(ExtendedSSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo(NamedGroupResolver.NOT_AVAILABLE);
    }

    @Test
    void shouldReturnNotAvailableWhenSessionIsNotExtended() {
        // Given
        var resolver = new NamedGroupResolver(session -> "X25519MLKEM768");

        // When
        var namedGroup = resolver.resolve(mock(SSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo(NamedGroupResolver.NOT_AVAILABLE);
    }

    @Test
    void shouldReturnNotAvailableWhenGetterThrows() {
        // Given
        Function<ExtendedSSLSession, String> throwingGetter = session -> {
            throw new IllegalStateException("boom");
        };
        var resolver = new NamedGroupResolver(throwingGetter);

        // When
        var namedGroup = resolver.resolve(mock(ExtendedSSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo(NamedGroupResolver.NOT_AVAILABLE);
    }

    @Test
    void defaultResolverReturnsNotAvailableWhenApiAbsent() {
        // Given
        // ExtendedSSLSession#getNamedGroup() was added in JDK 28 (JDK-8388519); only JDKs predating it
        // lack the method, so DEFAULT's getter is null and the resolver reports NOT_AVAILABLE.
        assumeThat(Runtime.version().feature()).isLessThan(28);

        // When
        var namedGroup = NamedGroupResolver.DEFAULT.resolve(mock(ExtendedSSLSession.class));

        // Then
        assertThat(namedGroup).isEqualTo(NamedGroupResolver.NOT_AVAILABLE);
    }
}
