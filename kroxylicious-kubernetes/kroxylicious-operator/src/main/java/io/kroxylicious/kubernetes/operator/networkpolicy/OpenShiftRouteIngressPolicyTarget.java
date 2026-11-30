/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

/**
 * A {@link PolicyTarget} for a {@code KafkaProxyIngress} using {@code spec.openShiftRoute} networking.
 */
public record OpenShiftRouteIngressPolicyTarget(KafkaProxyIngress ingress)
        implements IngressPolicyTarget {

    /**
     * @param ingress an ingress
     * @return true if the ingress uses {@code spec.openShiftRoute}
     */
    public static boolean isOpenShiftRoute(KafkaProxyIngress ingress) {
        return ingress.getSpec() != null && ingress.getSpec().getOpenShiftRoute() != null;
    }

    /**
     * Creates a target for an openShiftRoute ingress.
     *
     * @param ingress the ingress
     * @throws IllegalArgumentException if the ingress does not use {@code spec.openShiftRoute}
     */
    public OpenShiftRouteIngressPolicyTarget {
        if (!isOpenShiftRoute(ingress)) {
            throw new IllegalArgumentException("ingress does not use spec.openShiftRoute");
        }
    }

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (PolicyTargets.hasNonIpBlockPeer(peers)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.openShiftRoute can only have rules using ipBlock."));
        }
        return Optional.empty();
    }
}
