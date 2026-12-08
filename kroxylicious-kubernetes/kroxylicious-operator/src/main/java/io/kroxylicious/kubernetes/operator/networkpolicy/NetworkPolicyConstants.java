/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import io.kroxylicious.kubernetes.operator.Annotations;

/**
 * Labels, annotations and other constants shared by the code which generates
 * {@code NetworkPolicy} resources.
 */
public final class NetworkPolicyConstants {

    /**
     * Label carrying the name of the {@code KafkaProxy} a generated {@code NetworkPolicy} belongs to.
     * It is present on every generated policy and is the selector used to find, and delete, all the
     * policies generated for a proxy, regardless of which resource owns them.
     */
    public static final String PROXY_NAME_LABEL = "kroxylicious.io/proxy-name";

    /**
     * Label recording why a particular {@code NetworkPolicy} was generated.
     */
    public static final String POLICY_ORIGIN_LABEL = "kroxylicious.io/policy-origin";

    /**
     * Annotation carrying the hash of all the inputs used to generate a {@code NetworkPolicy}.
     * It allows the {@code KafkaProxyNetworkPolicy} reconciler to tell whether a policy was
     * produced from the current state of the world.
     *
     * @see Annotations#NETWORK_POLICY_INPUT_HASH_ANNOTATION_KEY
     */
    public static final String INPUT_HASH_ANNOTATION = Annotations.NETWORK_POLICY_INPUT_HASH_ANNOTATION_KEY;

    private NetworkPolicyConstants() {
        // utility class
    }

    /**
     * Values of the {@link #POLICY_ORIGIN_LABEL} label.
     */
    public enum PolicyOrigin {

        /** A fallback policy generated from {@code KROXYLICIOUS_KPNP_ABSENT=allow-all}. */
        DEFAULT_ALLOW_ALL("default-allow-all"),

        /** A fallback policy generated from {@code KROXYLICIOUS_KPNP_ABSENT=deny-all} or a {@code deny-all} default. */
        DEFAULT_DENY_ALL("default-deny-all"),

        /** A policy generated from rules declared, or derived, for a {@code KafkaProxyNetworkPolicy}. */
        USER_SPECIFIED("user-specified");

        private final String value;

        PolicyOrigin(String value) {
            this.value = value;
        }

        /**
         * @return the label value
         */
        public String value() {
            return value;
        }
    }
}
