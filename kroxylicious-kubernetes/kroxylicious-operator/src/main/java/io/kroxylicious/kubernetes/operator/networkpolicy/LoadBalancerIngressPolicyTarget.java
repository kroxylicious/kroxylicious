/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.networking.v1.IPBlock;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancer;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

import edu.umd.cs.findbugs.annotations.Nullable;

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
        if (PolicyTargets.hasIpBlockExcept(peers)) {
            // ipBlock.except cannot be enforced on the Service: spec.loadBalancerSourceRanges is a plain
            // allowlist with no notion of exclusions, and the semantics of loadBalancerSourceRanges are not
            // rich enough to accommodate an "except" clause. Rather than silently widen access, reject the rule.
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer cannot use ipBlock.except."));
        }
        if (PolicyTargets.hasIpBlockPeer(peers) && !isExternalTrafficPolicyLocal(ingress)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    ("The KafkaProxyIngress '%s' uses spec.loadBalancer with ipBlock rules, but its externalTrafficPolicy is not Local, "
                            + "so the client's real source address would not be preserved.").formatted(ResourcesUtil.name(ingress))));
        }
        return Optional.empty();
    }

    @Override
    public Optional<List<NetworkPolicyIngressRule>> ingressRules(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, List<Integer> ports) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (peers.isEmpty()) {
            // An empty list denies ingress. See ClusterIpIngressPolicyTarget.ingressRules.
            return Optional.of(List.of());
        }
        return Optional.of(List.of(new NetworkPolicyIngressRuleBuilder()
                .withFrom(peers)
                .withPorts(NetworkPolicyFactory.tcpPorts(ports))
                .build()));
    }

    /**
     * Returns the CIDRs which should be used for the generated LoadBalancer {@code Service}'s
     * {@code spec.loadBalancerSourceRanges}, derived from the same declared entry as the
     * pod-level {@code NetworkPolicy}. Returns an empty list when there is no policy, no entry,
     * or the entry is invalid; in that case the {@code Service} is left unmodified.
     *
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param ingress the loadBalancer ingress
     * @return the CIDRs, deduplicated and sorted
     */
    public static List<String> loadBalancerSourceRanges(@Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                        KafkaProxyIngress ingress) {
        if (kafkaProxyNetworkPolicy == null || !isLoadBalancer(ingress)) {
            return List.of();
        }
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(ingress);
        if (target.validateAccepted(kafkaProxyNetworkPolicy).isPresent()) {
            // An invalid entry must not restrict the Service either; the user has to fix the
            // declaration, and the KPNP status explains why.
            return List.of();
        }
        return PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress).stream()
                .map(NetworkPolicyPeer::getIpBlock)
                .filter(Objects::nonNull)
                .map(IPBlock::getCidr)
                .filter(Objects::nonNull)
                .distinct()
                .sorted()
                .toList();
    }

    private static boolean isExternalTrafficPolicyLocal(KafkaProxyIngress ingress) {
        return Optional.ofNullable(ingress.getSpec().getLoadBalancer())
                .map(LoadBalancer::getService)
                .map(Service::getExternalTrafficPolicy)
                .filter(Service.ExternalTrafficPolicy.LOCAL::equals)
                .isPresent();
    }
}
