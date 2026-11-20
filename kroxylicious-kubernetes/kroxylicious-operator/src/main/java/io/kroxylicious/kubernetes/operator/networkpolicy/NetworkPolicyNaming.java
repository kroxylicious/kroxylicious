/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;

/**
 * The names of the {@code NetworkPolicy} resources generated for a {@code KafkaProxy}.
 * <p>
 * The naming tokens are those defined by the network policy proposal. Kubernetes resource names
 * are DNS subdomains, so at most 253 characters. When a name would be too long only the
 * resource-name token is truncated; an {@code -} and eight lowercase hex characters derived from
 * a stable hash of the complete, untruncated name are appended so the result stays unique.
 */
public final class NetworkPolicyNaming {

    /** The maximum length of a Kubernetes resource name (a DNS subdomain). */
    static final int MAX_NAME_LENGTH = 253;

    private static final String PROXY_INGRESS_PREFIX = "kafkaproxy-ingress";
    private static final String PROXY_EGRESS_PREFIX = "kafkaproxy-egress";
    private static final String INGRESS_INGRESS_PREFIX = "kafkaproxyingress-ingress";
    private static final String SERVICE_EGRESS_PREFIX = "kafkaservice-egress";
    private static final String FILTER_INGRESS_PREFIX = "kafkaprotocolfilter-ingress";
    private static final String FILTER_EGRESS_PREFIX = "kafkaprotocolfilter-egress";

    private static final int SHORT_HASH_LENGTH = 8;

    private NetworkPolicyNaming() {
        // utility class
    }

    /**
     * @param proxy the proxy
     * @return the name of the proxy-level ingress policy
     */
    public static String proxyIngressPolicyName(KafkaProxy proxy) {
        return qualify(PROXY_INGRESS_PREFIX, name(proxy));
    }

    /**
     * @param proxy the proxy
     * @return the name of the proxy-level egress policy
     */
    public static String proxyEgressPolicyName(KafkaProxy proxy) {
        return qualify(PROXY_EGRESS_PREFIX, name(proxy));
    }

    /**
     * @param ingress the ingress
     * @return the name of the ingress policy generated for the ingress
     */
    public static String ingressPolicyName(KafkaProxyIngress ingress) {
        return qualify(INGRESS_INGRESS_PREFIX, name(ingress));
    }

    /**
     * @param proxyName the proxy name
     * @param serviceName the service name
     * @return the name of the egress policy generated for the service, for the given proxy
     */
    public static String serviceEgressPolicyName(String proxyName, String serviceName) {
        return qualify(SERVICE_EGRESS_PREFIX + "." + proxyName, serviceName);
    }

    /**
     * @param proxyName the proxy name
     * @param filterName the filter name
     * @return the name of the ingress policy generated for the filter, for the given proxy
     */
    public static String filterIngressPolicyName(String proxyName, String filterName) {
        return qualify(FILTER_INGRESS_PREFIX + "." + proxyName, filterName);
    }

    /**
     * @param proxyName the proxy name
     * @param filterName the filter name
     * @return the name of the egress policy generated for the filter, for the given proxy
     */
    public static String filterEgressPolicyName(String proxyName, String filterName) {
        return qualify(FILTER_EGRESS_PREFIX + "." + proxyName, filterName);
    }

    /**
     * Joins a prefix and a name, truncating only the name and adding a stable hash suffix if the
     * result would exceed the maximum Kubernetes resource name length.
     *
     * @param prefix the fixed prefix, including any proxy-name qualification
     * @param resourceName the name of the resource the policy is generated for
     * @return a Kubernetes resource name
     */
    static String qualify(String prefix, String resourceName) {
        String full = prefix + "." + resourceName;
        if (full.length() <= MAX_NAME_LENGTH) {
            return full;
        }
        String hash = shortHash(full);
        int availableForName = MAX_NAME_LENGTH - prefix.length() - 1 - 1 - SHORT_HASH_LENGTH;
        if (availableForName < 1) {
            // Pathological case: the prefix alone is too long. Fall back to hashing the whole name.
            String truncated = full.substring(0, MAX_NAME_LENGTH - 1 - SHORT_HASH_LENGTH);
            return truncated + "-" + shortHash(full);
        }
        String truncated = resourceName.substring(0, Math.min(resourceName.length(), availableForName));
        return prefix + "." + truncated + "-" + hash;
    }

    /**
     * Returns eight lowercase hexadecimal characters derived from a SHA-256 hash of the given value.
     *
     * @param value the value to hash
     * @return an eight character hex string
     */
    static String shortHash(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash, 0, SHORT_HASH_LENGTH / 2);
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
