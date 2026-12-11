/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

/**
 * A {@link PolicyTarget} for a {@code KafkaProxyIngress} using {@code spec.clusterIP} networking.
 */
public record ClusterIpIngressPolicyTarget(KafkaProxyIngress ingress)
        implements IngressPolicyTarget {

    /**
     * @param ingress an ingress
     * @return true if the ingress uses {@code spec.clusterIP}
     */
    public static boolean isClusterIP(KafkaProxyIngress ingress) {
        return ingress.getSpec() != null && ingress.getSpec().getClusterIP() != null;
    }

    /**
     * Creates a target for a clusterIP ingress.
     *
     * @param ingress the ingress
     * @throws IllegalArgumentException if the ingress does not use {@code spec.clusterIP}
     */
    public ClusterIpIngressPolicyTarget {
        if (!isClusterIP(ingress)) {
            throw new IllegalArgumentException("ingress does not use spec.clusterIP");
        }
    }

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (PolicyTargets.hasIpBlockPeer(peers) || PolicyTargets.hasPeerWithoutSelectors(peers)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.clusterIP can only have rules using podSelector and/or namespaceSelector."));
        }
        return Optional.empty();
    }

    @Override
    public Optional<List<NetworkPolicyIngressRule>> ingressRules(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, List<Integer> ports) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (peers.isEmpty()) {
            // An empty list denies ingress: emit no rules at all. Emitting a rule without
            // `from` would mean "from anywhere", which is the opposite of what was declared.
            return Optional.of(List.of());
        }
        return Optional.of(List.of(new NetworkPolicyIngressRuleBuilder()
                .withFrom(peers)
                .withPorts(NetworkPolicyFactory.tcpPorts(ports))
                .build()));
    }
}
