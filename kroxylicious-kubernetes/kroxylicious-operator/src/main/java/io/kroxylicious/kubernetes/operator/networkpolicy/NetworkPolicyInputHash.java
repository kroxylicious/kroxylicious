/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Collection;
import java.util.Comparator;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.HasMetadata;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.operator.Annotations;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.checksum.Crc32ChecksumGenerator;
import io.kroxylicious.kubernetes.operator.checksum.MetadataChecksumGenerator;

/**
 * Computes the hash of every input used to generate a proxy's {@code NetworkPolicy} resources.
 * <p>
 * The hash is written as the {@link Annotations#NETWORK_POLICY_INPUT_HASH_ANNOTATION_KEY}
 * annotation on each generated policy, letting the {@code KafkaProxyNetworkPolicy} reconciler
 * tell whether the policies it can observe were generated from the current state.
 */
public final class NetworkPolicyInputHash {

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
     * @return a checksum
     */
    public static String compute(KafkaProxy proxy,
                                 Optional<KafkaProxyNetworkPolicy> policy,
                                 KpnpAbsencePolicy kpnpAbsent,
                                 Collection<VirtualKafkaCluster> clusters,
                                 Collection<? extends HasMetadata> targets) {
        MetadataChecksumGenerator checksum = new Crc32ChecksumGenerator();
        append(checksum, "proxy", proxy);
        policy.ifPresent(p -> append(checksum, "policy", p));
        checksum.appendString("|absent=");
        checksum.appendString(kpnpAbsent.value());

        // Sorted by name so that the hash is independent of the order of the collection; the uid
        // and generation are still part of the hashed data.
        clusters.stream()
                .sorted(Comparator.comparing(ResourcesUtil::name))
                .forEach(cluster -> append(checksum, "cluster", cluster));

        targets.stream()
                .sorted(BY_KIND_NAME_AND_UID)
                .forEach(target -> append(checksum, "target", target));
        return checksum.encode();
    }

    private static void append(MetadataChecksumGenerator checksum, String role, HasMetadata resource) {
        checksum.appendString("|" + role + "|");
        checksum.appendString(ResourcesUtil.kind(resource));
        checksum.appendMetadata(resource);
    }
}
