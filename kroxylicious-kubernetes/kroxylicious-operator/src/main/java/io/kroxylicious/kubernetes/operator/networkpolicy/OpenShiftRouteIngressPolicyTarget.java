/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.networking.v1.IPBlock;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.utils.KubernetesResourceUtil;
import io.fabric8.openshift.api.model.Route;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A {@link PolicyTarget} for a {@code KafkaProxyIngress} using {@code spec.openShiftRoute} networking.
 * <p>
 * An OpenShift {@code Route} is fronted by the OpenShift Ingress Router, so the proxy Pods only ever
 * see traffic from the Router's namespace. Client CIDR restrictions therefore cannot be expressed in
 * the pod-level {@code NetworkPolicy}: they are written to the {@code Route}'s
 * {@value #IP_WHITELIST_ANNOTATION} annotation instead, and the generated policy allows only the
 * Router namespace. This necessarily means that auditing the generated policy alone is not enough
 * to determine which clients can reach an {@code openShiftRoute} ingress; the {@code Route}'s
 * annotation has to be read too.
 */
public record OpenShiftRouteIngressPolicyTarget(KafkaProxyIngress ingress, boolean routeApiSupported)
        implements IngressPolicyTarget {

    /** Annotation carrying the client allowlist enforced by the OpenShift Ingress Router. */
    public static final String IP_WHITELIST_ANNOTATION = "haproxy.router.openshift.io/ip_whitelist";

    /**
     * Namespace label identifying the OpenShift Ingress Router. Traffic reaching a proxy Pod through
     * a {@code Route} comes from a namespace with this label.
     */
    public static final Map<String, String> ROUTER_NAMESPACE_SELECTOR = Map.of("network.openshift.io/policy-group", "ingress");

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

    /**
     * @param client the Kubernetes client, possibly {@code null}
     * @return true if the cluster supports the OpenShift {@link Route} API
     */
    public static boolean isSupported(@Nullable KubernetesClient client) {
        if (client == null) {
            return false;
        }
        try {
            return client.supports(Route.class);
        }
        catch (RuntimeException e) {
            // Treat an API-discovery failure as "not supported" rather than failing the reconcile.
            return false;
        }
    }

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        if (!routeApiSupported) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "The Kubernetes API server does not support the OpenShift Route API, so a KafkaProxyNetworkPolicy cannot target the spec.openShiftRoute KafkaProxyIngress '%s'."
                            .formatted(ResourcesUtil.name(ingress))));
        }
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (PolicyTargets.hasNonIpBlockPeer(peers)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.openShiftRoute can only have rules using ipBlock."));
        }
        if (PolicyTargets.hasIpBlockExcept(peers)) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.openShiftRoute cannot use ipBlock.except."));
        }
        Optional<String> invalidCidr = PolicyTargets.firstInvalidIpBlockCidr(peers);
        if (invalidCidr.isPresent()) {
            return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                    "The KafkaProxyNetworkPolicy contains an invalid CIDR '%s' for the spec.openShiftRoute KafkaProxyIngress '%s'."
                            .formatted(invalidCidr.get(), ResourcesUtil.name(ingress))));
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
        // The declared CIDRs are enforced by the Route's ip_whitelist annotation; the pod-level
        // policy can only admit the Router, which terminates the Route connection.
        return Optional.of(List.of(new NetworkPolicyIngressRuleBuilder()
                .addNewFrom()
                .withNewNamespaceSelector()
                .withMatchLabels(ROUTER_NAMESPACE_SELECTOR)
                .endNamespaceSelector()
                .endFrom()
                .withPorts(NetworkPolicyFactory.tcpPorts(ports))
                .build()));
    }

    /**
     * Returns the value for the {@value #IP_WHITELIST_ANNOTATION} annotation implied by the
     * declared entry, or empty when the annotation should be left alone.
     * <p>
     * The value is a space-separated, deduplicated, sorted list of client CIDRs. There is no
     * 61-entry cap: OpenShift writes larger allowlists to a separate HAProxy file, and the only
     * hard limit is Kubernetes' 256 kB total annotation size. An empty declared list is not
     * represented as an annotation; the generated pod-level policy denies all ingress instead.
     *
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param ingress the openShiftRoute ingress
     * @return the annotation value, or empty if no valid entry exists
     */
    public static Optional<String> ipWhitelist(@Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                               KafkaProxyIngress ingress) {
        if (kafkaProxyNetworkPolicy == null || !isOpenShiftRoute(ingress)) {
            return Optional.empty();
        }
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);
        if (target.validateAccepted(kafkaProxyNetworkPolicy).isPresent()) {
            // An invalid entry must not restrict the Route either; the KPNP status explains why.
            return Optional.empty();
        }
        List<String> cidrs = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress).stream()
                .map(NetworkPolicyPeer::getIpBlock)
                .filter(Objects::nonNull)
                .map(IPBlock::getCidr)
                .filter(Objects::nonNull)
                .distinct()
                .sorted()
                .toList();
        if (cidrs.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(String.join(" ", cidrs));
    }

    /**
     * Applies the operator-managed {@value #IP_WHITELIST_ANNOTATION} annotation to a Route, when the
     * effective policy has a valid declared entry for the Route's ingress. The operator-managed
     * value deliberately replaces any value supplied via
     * {@code KafkaProxyIngress.spec.infrastructure.annotations}.
     *
     * @param route the generated Route
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param ingress the openShiftRoute ingress
     */
    public static void applyIpWhitelist(Route route,
                                        @Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                        KafkaProxyIngress ingress) {
        ipWhitelist(kafkaProxyNetworkPolicy, ingress)
                .ifPresent(value -> KubernetesResourceUtil.getOrCreateAnnotations(route).put(IP_WHITELIST_ANNOTATION, value));
    }
}
