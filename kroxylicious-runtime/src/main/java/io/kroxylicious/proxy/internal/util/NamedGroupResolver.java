/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal.util;

import java.lang.reflect.Method;
import java.util.function.Function;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.SSLSession;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Resolves the name of the TLS named group (key-exchange group) negotiated for an {@link SSLSession}.
 * <p>
 * The underlying API, {@code javax.net.ssl.ExtendedSSLSession#getNamedGroup()}, was added by
 * <a href="https://bugs.openjdk.org/browse/JDK-8388519">JDK-8388519</a> and is not present on every JDK
 * Kroxylicious may build or run on. To stay compatible with JDKs that predate it, the method must not be
 * referenced directly; it is looked up reflectively once (see {@link #DEFAULT}). When the running JDK lacks
 * the method, or the session is not an {@link ExtendedSSLSession}, or the reflective call fails, the resolver
 * reports {@link #NOT_AVAILABLE} rather than throwing.
 *
 * @see <a href="https://github.com/kroxylicious/kroxylicious/issues/5491">kroxylicious/kroxylicious#5491</a>
 */
public class NamedGroupResolver {

    /** Reported when the session negotiated no named group (the API returned {@code null}). */
    public static final String NONE = "none";

    /** Reported when the named-group API is unavailable on the running JDK, or for the session type, or on failure. */
    public static final String NOT_AVAILABLE = "not_available";

    /**
     * The default resolver. Its getter is bound once, in the static initializer, to
     * {@code ExtendedSSLSession#getNamedGroup()} when the running JDK provides that method, or to {@code null}
     * (always reporting {@link #NOT_AVAILABLE}) otherwise.
     */
    public static final NamedGroupResolver DEFAULT = new NamedGroupResolver(lookupGetter());

    private final @Nullable Function<ExtendedSSLSession, String> getter;

    /**
     * Package-private constructor so unit tests can supply a fake getter (the tests must run on JDKs that lack
     * the real {@code getNamedGroup()} method).
     *
     * @param getter invoked with an {@link ExtendedSSLSession} to obtain the named group name (possibly null),
     *               or null when the API is not available
     */
    NamedGroupResolver(@Nullable Function<ExtendedSSLSession, String> getter) {
        this.getter = getter;
    }

    @Nullable
    private static Function<ExtendedSSLSession, String> lookupGetter() {
        try {
            Method method = ExtendedSSLSession.class.getMethod("getNamedGroup");
            return session -> {
                try {
                    return (String) method.invoke(session);
                }
                catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
            };
        }
        catch (NoSuchMethodException e) {
            return null;
        }
    }

    /**
     * Resolves the negotiated named group for the session.
     *
     * @param session the TLS session
     * @return the named group name (e.g. {@code X25519MLKEM768}); {@link #NONE} when the session negotiated none;
     *         {@link #NOT_AVAILABLE} when the API is unavailable, the session is not an {@link ExtendedSSLSession},
     *         or the reflective call fails
     */
    public String resolve(SSLSession session) {
        if (getter == null || !(session instanceof ExtendedSSLSession extendedSession)) {
            return NOT_AVAILABLE;
        }
        try {
            String namedGroup = getter.apply(extendedSession);
            return namedGroup != null ? namedGroup : NONE;
        }
        catch (RuntimeException e) {
            return NOT_AVAILABLE;
        }
    }
}
