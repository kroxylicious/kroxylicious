/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal.util;

import javax.net.ssl.SSLSession;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class NegotiatedTlsParametersTest {

    @Test
    void ofShouldMapProtocolAndCipherSuiteFromSession() {
        // Given
        var session = mock(SSLSession.class);
        when(session.getProtocol()).thenReturn("TLSv1.3");
        when(session.getCipherSuite()).thenReturn("TLS_AES_256_GCM_SHA384");

        // When
        var parameters = NegotiatedTlsParameters.of(session);

        // Then
        assertThat(parameters.protocol()).isEqualTo("TLSv1.3");
        assertThat(parameters.cipherSuite()).isEqualTo("TLS_AES_256_GCM_SHA384");
        // the mock session is not an ExtendedSSLSession, so the named group is unavailable
        assertThat(parameters.namedGroup()).isEqualTo(NamedGroupResolver.NOT_AVAILABLE);
    }

    @Test
    void plaintextShouldHaveEmptyValues() {
        // Given

        // When
        var parameters = NegotiatedTlsParameters.PLAINTEXT;

        // Then
        assertThat(parameters.protocol()).isEmpty();
        assertThat(parameters.cipherSuite()).isEmpty();
        assertThat(parameters.namedGroup()).isEmpty();
    }
}
