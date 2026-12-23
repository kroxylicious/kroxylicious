/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal;

import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.proxy.internal.util.Metrics;
import io.kroxylicious.proxy.internal.util.NegotiatedTlsParameters;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Emits one INFO line per established connection (client-to-proxy and proxy-to-server) on a dedicated
 * logger, as specified by the connection-logging design.
 */
public final class ConnectionLog {

    /**
     * The connection logger's name. This is deliberately a fixed string rather than a class name:
     * it is documented, user-facing (public API) — operators configure this logger and can route it
     * to a separate file — so it must remain stable and must NOT change when this class is refactored
     * or renamed. Do not replace with {@code LoggerFactory.getLogger(ConnectionLog.class)}.
     */
    public static final String LOGGER_NAME = "kroxylicious.proxy.connection";

    private static final Logger LOGGER = LoggerFactory.getLogger(LOGGER_NAME);

    private ConnectionLog() {
    }

    /**
     * Logs a single INFO line recording that a client-to-proxy connection has been established.
     *
     * @param sessionId the proxy session id
     * @param virtualCluster the virtual cluster name
     * @param gateway the gateway the connection was accepted on
     * @param clientAddress the client address ({@code host:port})
     * @param clientCertificateSubject the subject of the client certificate, or null if none was presented
     * @param tls the negotiated TLS parameters, or null for a plain-text connection
     */
    static void clientConnectionEstablished(String sessionId, String virtualCluster, String gateway, String clientAddress,
                                            @Nullable String clientCertificateSubject, @Nullable NegotiatedTlsParameters tls) {
        if (!LOGGER.isInfoEnabled()) {
            return;
        }
        var builder = LOGGER.atInfo();
        for (var field : clientFields(sessionId, virtualCluster, gateway, clientAddress, clientCertificateSubject, tls).entrySet()) {
            builder = builder.addKeyValue(field.getKey(), field.getValue());
        }
        builder.log("Client connection established");
    }

    /**
     * Logs a single INFO line recording that a proxy-to-server connection has been established.
     *
     * @param sessionId the proxy session id
     * @param virtualCluster the virtual cluster name
     * @param targetCluster the target cluster name, or null for the deprecated inline {@code targetCluster:}
     * @param serverAddress the server address ({@code host:port})
     * @param tls the negotiated TLS parameters, or null for a plain-text connection
     */
    static void serverConnectionEstablished(String sessionId, String virtualCluster, @Nullable String targetCluster,
                                            String serverAddress, @Nullable NegotiatedTlsParameters tls) {
        if (!LOGGER.isInfoEnabled()) {
            return;
        }
        var builder = LOGGER.atInfo();
        for (var field : serverFields(sessionId, virtualCluster, targetCluster, serverAddress, tls).entrySet()) {
            builder = builder.addKeyValue(field.getKey(), field.getValue());
        }
        builder.log("Server connection established");
    }

    /**
     * Builds the ordered key-value fields for a client connection log line. TLS fields are present only
     * for TLS connections ({@code tls != null}); {@code clientCertificateSubject} only when non-null.
     *
     * @param tls the negotiated TLS parameters, or null for a plain-text connection
     * @return the fields, in log order
     */
    static Map<String, String> clientFields(String sessionId, String virtualCluster, String gateway, String clientAddress,
                                            @Nullable String clientCertificateSubject, @Nullable NegotiatedTlsParameters tls) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("sessionId", sessionId);
        fields.put("virtualCluster", virtualCluster);
        fields.put("gateway", gateway);
        fields.put("clientAddress", clientAddress);
        if (tls != null) {
            if (clientCertificateSubject != null) {
                fields.put("clientCertificateSubject", clientCertificateSubject);
            }
            fields.put("tlsProtocol", tls.protocol());
            fields.put("tlsCipherSuite", tls.cipherSuite());
            fields.put("tlsNamedGroup", tls.namedGroup());
        }
        return fields;
    }

    /**
     * Builds the ordered key-value fields for a server connection log line. TLS fields are present only
     * for TLS connections ({@code tls != null}). A null {@code targetCluster} is mapped to
     * {@link Metrics#UNNAMED_INLINE_TARGET_CLUSTER}, matching the metric label.
     *
     * @param tls the negotiated TLS parameters, or null for a plain-text connection
     * @return the fields, in log order
     */
    static Map<String, String> serverFields(String sessionId, String virtualCluster, @Nullable String targetCluster,
                                            String serverAddress, @Nullable NegotiatedTlsParameters tls) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("sessionId", sessionId);
        fields.put("virtualCluster", virtualCluster);
        fields.put("targetCluster", targetCluster != null ? targetCluster : Metrics.UNNAMED_INLINE_TARGET_CLUSTER);
        fields.put("serverAddress", serverAddress);
        if (tls != null) {
            fields.put("tlsProtocol", tls.protocol());
            fields.put("tlsCipherSuite", tls.cipherSuite());
            fields.put("tlsNamedGroup", tls.namedGroup());
        }
        return fields;
    }
}
