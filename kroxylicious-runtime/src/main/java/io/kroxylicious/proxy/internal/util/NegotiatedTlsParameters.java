/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal.util;

import java.util.Objects;

import javax.net.ssl.SSLSession;

/**
 * The TLS parameters negotiated for a connection, captured as the label values used by the opened-connection
 * metrics. For a plain-text (non-TLS) connection use {@link #PLAINTEXT}, which carries empty strings so the
 * {@code tls_*} labels are present but empty.
 *
 * @param protocol the negotiated TLS protocol (e.g. {@code TLSv1.3}), or empty for a plain-text connection
 * @param cipherSuite the negotiated TLS cipher suite, or empty for a plain-text connection
 * @param namedGroup the negotiated TLS named group, or empty for a plain-text connection; for a TLS connection
 *                   this is a group name (e.g. {@code X25519MLKEM768}), {@link NamedGroupResolver#NONE}, or
 *                   {@link NamedGroupResolver#NOT_AVAILABLE}
 */
public record NegotiatedTlsParameters(String protocol, String cipherSuite, String namedGroup) {

    /** The parameters for a plain-text (non-TLS) connection: all three values are empty strings. */
    public static final NegotiatedTlsParameters PLAINTEXT = new NegotiatedTlsParameters("", "", "");

    /**
     * Validates that all values are present.
     */
    public NegotiatedTlsParameters {
        Objects.requireNonNull(protocol);
        Objects.requireNonNull(cipherSuite);
        Objects.requireNonNull(namedGroup);
    }

    /**
     * Captures the negotiated parameters from a TLS session, resolving the named group via
     * {@link NamedGroupResolver#DEFAULT}.
     *
     * @param session the negotiated TLS session
     * @return the negotiated TLS parameters
     */
    public static NegotiatedTlsParameters of(SSLSession session) {
        return new NegotiatedTlsParameters(session.getProtocol(), session.getCipherSuite(),
                NamedGroupResolver.DEFAULT.resolve(session));
    }
}
