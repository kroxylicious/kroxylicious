/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.internal.util.NegotiatedTlsParameters;

import static org.assertj.core.api.Assertions.assertThat;

class ConnectionLogTest {

    private static final NegotiatedTlsParameters TLS = new NegotiatedTlsParameters("TLSv1.3", "TLS_AES_256_GCM_SHA384", "x25519");

    @Test
    void clientFieldsForPlainTextOmitsTlsFields() {
        // Given / When
        Map<String, String> fields = ConnectionLog.clientFields("sess-1", "vc", "gw", "127.0.0.1:1234", null, null);

        // Then
        assertThat(fields)
                .containsOnlyKeys("sessionId", "virtualCluster", "gateway", "clientAddress")
                .containsEntry("sessionId", "sess-1")
                .containsEntry("virtualCluster", "vc")
                .containsEntry("gateway", "gw")
                .containsEntry("clientAddress", "127.0.0.1:1234");
    }

    @Test
    void clientFieldsForPlainTextOmitsTlsFieldsEvenWhenCertificateSubjectGiven() {
        // Given / When
        Map<String, String> fields = ConnectionLog.clientFields("sess-1", "vc", "gw", "127.0.0.1:1234", "CN=client", null);

        // Then
        assertThat(fields).containsOnlyKeys("sessionId", "virtualCluster", "gateway", "clientAddress");
    }

    @Test
    void clientFieldsForTlsIncludesTlsFields() {
        // Given / When
        Map<String, String> fields = ConnectionLog.clientFields("sess-1", "vc", "gw", "127.0.0.1:1234", null, TLS);

        // Then
        assertThat(fields)
                .doesNotContainKey("clientCertificateSubject")
                .containsEntry("tlsProtocol", "TLSv1.3")
                .containsEntry("tlsCipherSuite", "TLS_AES_256_GCM_SHA384")
                .containsEntry("tlsNamedGroup", "x25519");
    }

    @Test
    void clientFieldsIncludesCertificateSubjectOnlyWhenPresent() {
        // Given / When
        Map<String, String> fields = ConnectionLog.clientFields("sess-1", "vc", "gw", "127.0.0.1:1234", "CN=client", TLS);

        // Then
        assertThat(fields).containsEntry("clientCertificateSubject", "CN=client");
    }

    @Test
    void serverFieldsForPlainTextOmitsTlsFields() {
        // Given / When
        Map<String, String> fields = ConnectionLog.serverFields("sess-1", "vc", "tc", "broker:9092", null);

        // Then
        assertThat(fields)
                .containsOnlyKeys("sessionId", "virtualCluster", "targetCluster", "serverAddress")
                .containsEntry("targetCluster", "tc")
                .containsEntry("serverAddress", "broker:9092");
    }

    @Test
    void serverFieldsForTlsIncludesTlsFields() {
        // Given / When
        Map<String, String> fields = ConnectionLog.serverFields("sess-1", "vc", "tc", "broker:9092", TLS);

        // Then
        assertThat(fields)
                .containsEntry("tlsProtocol", "TLSv1.3")
                .containsEntry("tlsCipherSuite", "TLS_AES_256_GCM_SHA384")
                .containsEntry("tlsNamedGroup", "x25519");
    }

    @Test
    void serverFieldsMapsNullTargetClusterToUnnamedInline() {
        // Given / When
        Map<String, String> fields = ConnectionLog.serverFields("sess-1", "vc", null, "broker:9092", null);

        // Then
        assertThat(fields).containsEntry("targetCluster", "unnamed_inline");
    }
}
