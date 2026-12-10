/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Collection;
import java.util.Comparator;
import java.util.Optional;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

/**
 * Selects the single effective {@code KafkaProxyNetworkPolicy} for a proxy when more than one
 * policy targets it.
 * <p>
 * Policies are ordered ascending by {@code metadata.creationTimestamp}, then by
 * {@code metadata.name} to break ties deterministically. The first policy in that order is the
 * effective one; every other policy reports {@code Accepted: False} with reason
 * {@link io.kroxylicious.kubernetes.api.common.Condition#REASON_CONFLICTING}.
 */
public final class EffectiveKafkaProxyNetworkPolicy {

    /**
     * The effective-policy order: ascending {@code metadata.creationTimestamp}, then
     * {@code metadata.name}. The first policy in this order wins.
     */
    public static final Comparator<KafkaProxyNetworkPolicy> EFFECTIVE_POLICY_ORDER = Comparator
            .comparing((KafkaProxyNetworkPolicy policy) -> policy.getMetadata().getCreationTimestamp(),
                    Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(ResourcesUtil::name);

    private EffectiveKafkaProxyNetworkPolicy() {
        // utility class
    }

    /**
     * Returns the effective policy among the given candidates.
     *
     * @param candidates the policies targeting the same proxy
     * @return the effective policy, or empty if there are no candidates
     */
    public static Optional<KafkaProxyNetworkPolicy> select(Collection<KafkaProxyNetworkPolicy> candidates) {
        return candidates.stream().min(EFFECTIVE_POLICY_ORDER);
    }
}
