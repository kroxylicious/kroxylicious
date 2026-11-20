/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.HasMetadata;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

/**
 * Computes the hash of every input used to generate a proxy's {@code NetworkPolicy} resources.
 * <p>
 * The hash is written as the {@link NetworkPolicyConstants#INPUT_HASH_ANNOTATION} annotation on
 * each generated policy, letting the {@code KafkaProxyNetworkPolicy} reconciler tell whether the
 * policies it can observe were generated from the current state.
 */
public final class NetworkPolicyInputHash {

    private static final int HASH_BYTES = 8;
    private static final Comparator<HasMetadata> BY_KIND_NAME_AND_UID = Comparator
            .comparing(ResourcesUtil::kind)
            .thenComparing(ResourcesUtil::name)
            .thenComparing(ResourcesUtil::uid, Comparator.nullsFirst(Comparator.naturalOrder()));

    private NetworkPolicyInputHash() {
        // utility class
    }

    /**
     * Computes the input hash.
     *
     * @param proxy the proxy
     * @param policy the effective policy for the proxy, if any
     * @param kpnpAbsent the policy applied when the proxy has no policy
     * @param clusters the proxy's virtual clusters
     * @param targets the targets reachable from the proxy's clusters
     * @return a hexadecimal hash
     */
    public static String compute(KafkaProxy proxy,
                                 Optional<KafkaProxyNetworkPolicy> policy,
                                 KpnpAbsencePolicy kpnpAbsent,
                                 Collection<VirtualKafkaCluster> clusters,
                                 Collection<? extends HasMetadata> targets) {
        StringBuilder input = new StringBuilder();
        append(input, "proxy", proxy);
        policy.ifPresent(p -> append(input, "policy", p));
        input.append("|absent=").append(kpnpAbsent.value());

        // Sorted by name, not uid, so that the hash is stable even for resources that lack a uid
        // (as test fixtures do); the uid is still part of the hashed data.
        clusters.stream()
                .sorted(Comparator.comparing(ResourcesUtil::name))
                .forEach(cluster -> append(input, "cluster", cluster));

        targets.stream()
                .sorted(BY_KIND_NAME_AND_UID)
                .forEach(target -> append(input, "target", target));

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash, 0, HASH_BYTES);
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static void append(StringBuilder input, String role, HasMetadata resource) {
        input.append('|')
                .append(role)
                .append(':')
                .append(ResourcesUtil.uid(resource))
                .append(':')
                .append(resource.getMetadata().getGeneration());
    }
}
