/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

/**
 * A {@link PolicyTarget} representing one mechanism by which a {@code KafkaProxyIngress} exposes
 * the proxy.
 */
public sealed interface IngressPolicyTarget extends PolicyTarget<KafkaProxyIngress>
        permits ClusterIpIngressPolicyTarget, LoadBalancerIngressPolicyTarget, OpenShiftRouteIngressPolicyTarget {

    /**
     * @return the referenced ingress
     */
    KafkaProxyIngress ingress();

    /**
     * Builds the ingress rules for a declared entry for this ingress.
     * <p>
     * The caller must only invoke this for an entry whose validation
     * ({@link #validateRefsResolved(KafkaProxyNetworkPolicy)} and
     * {@link #validateAccepted(KafkaProxyNetworkPolicy)}) succeeded. An empty list of rules
     * denies ingress; a rule set built from rules which failed validation must never be
     * generated.
     *
     * @param kafkaProxyNetworkPolicy the policy containing the entry
     * @param ports the ports exposed by the ingress, computed by the operator
     * @return the rules, or empty if generation for this mechanism is not implemented yet
     */
    default Optional<List<NetworkPolicyIngressRule>> ingressRules(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                  List<Integer> ports) {
        // TODO(pr-5): implement generation for openShiftRoute.
        return Optional.empty();
    }
}
