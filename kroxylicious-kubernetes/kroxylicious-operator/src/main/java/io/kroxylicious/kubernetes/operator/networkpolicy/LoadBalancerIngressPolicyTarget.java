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
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancer;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

/**
 * A {@link PolicyTarget} for a {@code KafkaProxyIngress} using {@code spec.loadBalancer} networking,
 * i.e. access from outside the Kubernetes cluster.
 */
public record LoadBalancerIngressPolicyTarget(KafkaProxyIngress ingress)
        implements IngressPolicyTarget {

    /**
     * @param ingress an ingress
     * @return true if the ingress uses {@code spec.loadBalancer}
     */
    public static boolean isLoadBalancer(KafkaProxyIngress ingress) {
        return ingress.getSpec() != null && ingress.getSpec().getLoadBalancer() != null;
    }

    /**
     * Creates a target for a loadBalancer ingress.
     *
     * @param ingress the ingress
     * @throws IllegalArgumentException if the ingress does not use {@code spec.loadBalancer}
     */
    public LoadBalancerIngressPolicyTarget {
        if (!isLoadBalancer(ingress)) {
            throw new IllegalArgumentException("ingress does not use spec.loadBalancer");
        }
    }

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (PolicyTargets.hasNonIpBlockPeer(peers)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer can only have rules using ipBlock."));
        }
        if (PolicyTargets.hasIpBlockPeer(peers) && !isExternalTrafficPolicyLocal(ingress)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    ("The KafkaProxyIngress '%s' uses spec.loadBalancer with ipBlock rules, but its externalTrafficPolicy is not Local, "
                            + "so the client's real source address would not be preserved.").formatted(ResourcesUtil.name(ingress))));
        }
        return Optional.empty();
    }

    private static boolean isExternalTrafficPolicyLocal(KafkaProxyIngress ingress) {
        return Optional.ofNullable(ingress.getSpec().getLoadBalancer())
                .map(LoadBalancer::getService)
                .map(Service::getExternalTrafficPolicy)
                .filter(Service.ExternalTrafficPolicy.LOCAL::equals)
                .isPresent();
    }
}
