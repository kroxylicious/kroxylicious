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
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.Infrastructure;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A {@link PolicyTarget} for a {@code KafkaProxyIngress} using {@code spec.openShiftRoute} networking.
 * <p>
 * An OpenShift {@code Route} is fronted by the OpenShift Ingress Router, so the proxy Pods only ever
 * see traffic from the Router's namespace. Client CIDR restrictions therefore cannot be expressed in
 * the pod-level {@code NetworkPolicy}: they are written to the {@code Route}'s
 * {@value #IP_WHITELIST_ANNOTATION} and {@value #IP_ALLOWLIST_ANNOTATION} annotations instead, and
 * the generated policy allows only the Router namespace. This necessarily means that auditing the
 * generated policy alone is not enough to determine which clients can reach an
 * {@code openShiftRoute} ingress; the {@code Route}'s annotations have to be read too.
 */
public record OpenShiftRouteIngressPolicyTarget(KafkaProxyIngress ingress, boolean routeApiSupported)
        implements IngressPolicyTarget {

    /**
     * Legacy annotation carrying the client allowlist enforced by the OpenShift Ingress Router.
     * Older Routers only read this alias.
     */
    public static final String IP_WHITELIST_ANNOTATION = "haproxy.router.openshift.io/ip_whitelist";

    /**
     * Newer alias carrying the client allowlist enforced by the OpenShift Ingress Router. Newer
     * Routers prefer this alias, so the operator writes both.
     */
    public static final String IP_ALLOWLIST_ANNOTATION = "haproxy.router.openshift.io/ip_allowlist";

    /**
     * Namespace label identifying the OpenShift Ingress Router. Traffic reaching a proxy Pod through
     * a {@code Route} comes from a namespace with this label.
     */
    public static final Map<String, String> ROUTER_NAMESPACE_SELECTOR = Map.of("network.openshift.io/policy-group", "ingress");

    private static final List<String> ROUTE_ALLOWLIST_ANNOTATIONS = List.of(IP_WHITELIST_ANNOTATION, IP_ALLOWLIST_ANNOTATION);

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
        Optional<ReasonMessage> mechanismIssue = validateMechanism(kafkaProxyNetworkPolicy);
        if (mechanismIssue.isPresent()) {
            return mechanismIssue;
        }
        return validateAliasAnnotations(kafkaProxyNetworkPolicy);
    }

    @Override
    public boolean generatesPolicyDespiteInvalid(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        // The Route alias conflict is reported in status, but the KPNP remains authoritative for
        // the Route and the pod-level policy only admits the Router, so generation proceeds.
        return validateMechanism(kafkaProxyNetworkPolicy).isEmpty()
                && validateAliasAnnotations(kafkaProxyNetworkPolicy).isPresent();
    }

    @Override
    public Optional<List<NetworkPolicyIngressRule>> ingressRules(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, List<Integer> ports) {
        List<NetworkPolicyPeer> peers = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress);
        if (peers.isEmpty()) {
            // An empty list denies ingress. See ClusterIpIngressPolicyTarget.ingressRules.
            return Optional.of(List.of());
        }
        // The declared CIDRs are enforced by the Route's annotations; the pod-level policy can
        // only admit the Router, which terminates the Route connection.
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
     * Validates the mechanism-specific rules, ignoring the {@code spec.infrastructure.annotations}
     * alias consistency. A target which passes this check can generate the Router-namespace policy
     * even when an alias conflict makes the entry {@code Accepted: False}.
     *
     * @param kafkaProxyNetworkPolicy the policy containing the entry
     * @return an issue, or empty if the rules are valid for this mechanism
     */
    Optional<ReasonMessage> validateMechanism(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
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

    private Optional<ReasonMessage> validateAliasAnnotations(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        Optional<String> expected = expectedDeclaredAllowlist(kafkaProxyNetworkPolicy, ingress);
        if (expected.isEmpty()) {
            // No declared entry: fallbacks are evaluated by the KPI-side check (PR 5b), not here.
            return Optional.empty();
        }
        Map<String, String> userAnnotations = userAnnotations(ingress);
        for (String annotation : ROUTE_ALLOWLIST_ANNOTATIONS) {
            if (!userAnnotations.containsKey(annotation)) {
                continue;
            }
            String userValue = userAnnotations.get(annotation);
            Optional<List<String>> userCanonical = IpAllowlist.canonicalise(userValue);
            Optional<List<String>> expectedCanonical = IpAllowlist.canonicalise(expected.get());
            if (userCanonical.isEmpty() || expectedCanonical.isEmpty() || !userCanonical.get().equals(expectedCanonical.get())) {
                return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                        ("The KafkaProxyIngress '%s' sets the %s annotation to '%s', which does not match the allowlist declared by this KafkaProxyNetworkPolicy ('%s'). "
                                + "Remove the annotation or make it equivalent to the declared allowIngressFrom.")
                                .formatted(ResourcesUtil.name(ingress), annotation, userValue, expected.get())));
            }
        }
        return Optional.empty();
    }

    /**
     * Returns the value the operator must write to both Route allowlist annotations, or empty when
     * the operator should not write either annotation.
     * <p>
     * A declared entry is authoritative: its canonical {@code allowIngressFrom} set is written, or
     * the {@value IpAllowlist#IP_WHITELIST_DENY_ALL} sentinel when the list is empty. An entry
     * rejected for a non-{@code ipBlock} peer or {@code ipBlock.except} produces no operator value:
     * the user's annotations are left alone and the KPNP status explains the invalid rule.
     * <p>
     * With no entry, a {@code deny-all} default (or {@code KROXYLICIOUS_KPNP_ABSENT=deny-all} when
     * there is no policy) writes the sentinel; {@code allow-all}/{@code no-np} write nothing.
     *
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param kpnpAbsent the fallback policy when no {@code KafkaProxyNetworkPolicy} exists
     * @param ingress the openShiftRoute ingress
     * @return the annotation value, or empty if the operator should not write the annotations
     */
    public static Optional<String> expectedIpAllowlist(@Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                       KpnpAbsencePolicy kpnpAbsent,
                                                       KafkaProxyIngress ingress) {
        if (!isOpenShiftRoute(ingress)) {
            return Optional.empty();
        }
        if (kafkaProxyNetworkPolicy == null) {
            return kpnpAbsent == KpnpAbsencePolicy.DENY_ALL
                    ? Optional.of(IpAllowlist.IP_WHITELIST_DENY_ALL)
                    : Optional.empty();
        }
        if (PolicyTargets.findEntry(kafkaProxyNetworkPolicy, ingress).isEmpty()) {
            boolean denyAllDefault = Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                    .map(KafkaProxyNetworkPolicySpec::getDefaultIngress)
                    .filter(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL::equals)
                    .isPresent();
            return denyAllDefault ? Optional.of(IpAllowlist.IP_WHITELIST_DENY_ALL) : Optional.empty();
        }
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);
        if (target.validateMechanism(kafkaProxyNetworkPolicy).isPresent()) {
            // A genuinely invalid entry must not have its rules applied to the Route either.
            return Optional.empty();
        }
        return expectedDeclaredAllowlist(kafkaProxyNetworkPolicy, ingress);
    }

    /**
     * Returns a conflict when an ingress with no declared entry has a user-set alias which does
     * not match the fallback Route policy. This is the fallback counterpart of the per-entry check
     * in {@link #validateAccepted(KafkaProxyNetworkPolicy)}: the {@code KafkaProxyIngress} is the
     * resource which owns the annotation, so the conflict is surfaced on the ingress (PR 5b) and
     * included in the KPNP roll-up message. This overload is for an existing policy, where the
     * absent-policy flag is irrelevant.
     *
     * @param kafkaProxyNetworkPolicy the effective policy
     * @param routeApiSupported whether the cluster supports the OpenShift {@code Route} API
     * @param ingress the openShiftRoute ingress
     * @return a conflict, or empty if there is no operator-controlled fallback value or the
     *         user's annotations are absent/equivalent
     */
    public static Optional<ReasonMessage> fallbackAliasConflict(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                boolean routeApiSupported,
                                                                KafkaProxyIngress ingress) {
        // The absent-policy flag is irrelevant when a policy exists.
        return fallbackAliasConflict(kafkaProxyNetworkPolicy, KpnpAbsencePolicy.NO_NP, routeApiSupported, ingress);
    }

    /**
     * Returns a conflict when an ingress with no declared entry has a user-set alias which does
     * not match the fallback Route policy.
     *
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param kpnpAbsent the fallback policy when no {@code KafkaProxyNetworkPolicy} exists
     * @param routeApiSupported whether the cluster supports the OpenShift {@code Route} API
     * @param ingress the openShiftRoute ingress
     * @return a conflict, or empty if there is no operator-controlled fallback value or the
     *         user's annotations are absent/equivalent
     */
    public static Optional<ReasonMessage> fallbackAliasConflict(@Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                KpnpAbsencePolicy kpnpAbsent,
                                                                boolean routeApiSupported,
                                                                KafkaProxyIngress ingress) {
        if (!isOpenShiftRoute(ingress) || !routeApiSupported) {
            return Optional.empty();
        }
        if (kafkaProxyNetworkPolicy != null && PolicyTargets.findEntry(kafkaProxyNetworkPolicy, ingress).isPresent()) {
            // A declared entry is validated per-entry instead.
            return Optional.empty();
        }
        Optional<String> expected = expectedIpAllowlist(kafkaProxyNetworkPolicy, kpnpAbsent, ingress);
        if (expected.isEmpty()) {
            // allow-all/no-np write no operator value, so there is nothing to conflict with.
            return Optional.empty();
        }
        String source = kafkaProxyNetworkPolicy == null
                ? "KROXYLICIOUS_KPNP_ABSENT=deny-all"
                : "defaultIngress: deny-all";
        Map<String, String> userAnnotations = userAnnotations(ingress);
        for (String annotation : ROUTE_ALLOWLIST_ANNOTATIONS) {
            if (!userAnnotations.containsKey(annotation)) {
                continue;
            }
            String userValue = userAnnotations.get(annotation);
            Optional<List<String>> userCanonical = IpAllowlist.canonicalise(userValue);
            Optional<List<String>> expectedCanonical = IpAllowlist.canonicalise(expected.get());
            if (userCanonical.isEmpty() || expectedCanonical.isEmpty() || !userCanonical.get().equals(expectedCanonical.get())) {
                return Optional.of(new ReasonMessage(Condition.REASON_INVALID,
                        ("The KafkaProxyIngress '%s' sets the %s annotation to '%s', which does not match the effective Route policy from %s ('%s'). "
                                + "Remove the annotation or make it equivalent to the fallback policy.")
                                .formatted(ResourcesUtil.name(ingress), annotation, userValue, source, expected.get())));
            }
        }
        return Optional.empty();
    }

    /**
     * Applies the operator-managed allowlist to both Route aliases when the effective policy
     * dictates a value. The operator-managed values deliberately replace any value supplied via
     * {@code KafkaProxyIngress.spec.infrastructure.annotations}; a conflict is reported in status.
     * <p>
     * When the operator has no value ({@code allow-all}/{@code no-np} fallbacks), the annotations
     * are left untouched so that the user's values remain and server-side apply can stop managing
     * the operator-owned ones.
     *
     * @param route the generated Route
     * @param kafkaProxyNetworkPolicy the effective policy, or {@code null} when none exists
     * @param kpnpAbsent the fallback policy when no {@code KafkaProxyNetworkPolicy} exists
     * @param ingress the openShiftRoute ingress
     */
    public static void applyIpAllowlist(Route route,
                                        @Nullable KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                        KpnpAbsencePolicy kpnpAbsent,
                                        KafkaProxyIngress ingress) {
        expectedIpAllowlist(kafkaProxyNetworkPolicy, kpnpAbsent, ingress)
                .ifPresent(value -> {
                    Map<String, String> annotations = KubernetesResourceUtil.getOrCreateAnnotations(route);
                    for (String annotation : ROUTE_ALLOWLIST_ANNOTATIONS) {
                        annotations.put(annotation, value);
                    }
                });
    }

    private static Optional<String> expectedDeclaredAllowlist(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                              KafkaProxyIngress ingress) {
        if (PolicyTargets.findEntry(kafkaProxyNetworkPolicy, ingress).isEmpty()) {
            return Optional.empty();
        }
        List<String> cidrs = PolicyTargets.declaredPeers(kafkaProxyNetworkPolicy, ingress).stream()
                .map(NetworkPolicyPeer::getIpBlock)
                .filter(Objects::nonNull)
                .map(IPBlock::getCidr)
                .filter(Objects::nonNull)
                .toList();
        if (cidrs.isEmpty()) {
            return Optional.of(IpAllowlist.IP_WHITELIST_DENY_ALL);
        }
        return IpAllowlist.canonicalise(String.join(" ", cidrs)).map(IpAllowlist::format);
    }

    private static Map<String, String> userAnnotations(KafkaProxyIngress ingress) {
        return Optional.ofNullable(ingress.getSpec())
                .map(spec -> spec.getInfrastructure())
                .map(Infrastructure::getAnnotations)
                .orElse(Map.of());
    }
}
