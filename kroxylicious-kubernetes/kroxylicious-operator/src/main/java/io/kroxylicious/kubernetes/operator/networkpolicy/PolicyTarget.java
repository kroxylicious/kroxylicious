/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Optional;

import io.fabric8.kubernetes.api.model.HasMetadata;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

/**
 * Abstraction for a resource referenced by a {@code KafkaProxyNetworkPolicy}.
 * <p>
 * A target is responsible for validating the policy rules declared for it. Resolution of the target
 * itself (whether it exists, has {@code ResolvedRefs: True} and resolves to the policy's proxy) is
 * performed before a target is constructed, by {@link PolicyTargets}.
 *
 * @param <T> the type of target, such as a {@code KafkaProxyIngress}, {@code KafkaService} or
 *            {@code KafkaProtocolFilter}
 */
@SuppressWarnings("java:S2326") // TODO(pr-5b): remove the unused type parameter with the PolicyTarget hierarchy cleanup
public sealed interface PolicyTarget<T extends HasMetadata>
        permits ErrorPolicyTarget, IngressPolicyTarget, KafkaServicePolicyTarget, FilterPolicyTarget {

    /**
     * A single reason/message pair for a {@code False} condition. A target reports at most one issue
     * per condition type: its checks are ordered, short-circuiting precedence rules, not an
     * accumulation of independent problems.
     *
     * @param reason the condition reason
     * @param message the human-readable message
     */
    record ReasonMessage(String reason, String message) {}

    /**
     * Validates that the references needed by this target are resolved. Targets constructed after
     * successful resolution normally return an empty value.
     *
     * @param kafkaProxyNetworkPolicy the policy being reconciled
     * @return an issue, or empty if the references are resolved
     */
    default Optional<ReasonMessage> validateRefsResolved(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.empty();
    }

    /**
     * Validates that the rules declared for this target are accepted.
     *
     * @param kafkaProxyNetworkPolicy the policy being reconciled
     * @return an issue, or empty if the target is accepted
     */
    Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy);
}
