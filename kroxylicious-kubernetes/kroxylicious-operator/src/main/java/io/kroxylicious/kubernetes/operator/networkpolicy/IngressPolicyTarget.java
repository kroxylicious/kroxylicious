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
     * @return the rules; an empty list denies ingress
     */
    Optional<List<NetworkPolicyIngressRule>> ingressRules(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                          List<Integer> ports);

    /**
     * Returns true when this target's declared rules must still generate a policy even though
     * {@link #validateAccepted(KafkaProxyNetworkPolicy)} rejects the entry.
     * <p>
     * This exists for the OpenShift Route annotation conflict: the KPNP remains the source of
     * truth for the Route aliases and the pod-level policy only admits the Router, so generation
     * must proceed while the conflict is reported in status. Every other validation failure must
     * prevent generation of the invalid rules.
     *
     * @param kafkaProxyNetworkPolicy the policy containing the entry
     * @return true if generation should proceed despite a rejected entry
     */
    default boolean generatesPolicyDespiteInvalid(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return false;
    }
}
