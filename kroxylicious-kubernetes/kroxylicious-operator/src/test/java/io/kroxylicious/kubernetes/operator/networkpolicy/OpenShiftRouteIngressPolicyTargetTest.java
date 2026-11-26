/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeerBuilder;
import io.fabric8.openshift.api.model.Route;
import io.fabric8.openshift.api.model.RouteBuilder;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressSpecBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;

import static org.assertj.core.api.Assertions.assertThat;

class OpenShiftRouteIngressPolicyTargetTest {

    private static final String PROXY_NAME = "my-proxy";
    private static final String INGRESS_NAME = "my-ingress";

    @Test
    void shouldGenerateARuleAllowingOnlyTheRouterOnTheIngressPorts() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9291, 9292));

        // Then
        assertThat(target.validateAccepted(policy)).isEmpty();
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).singleElement().satisfies(peer -> assertThat(peer.getNamespaceSelector().getMatchLabels())
                    .containsEntry("network.openshift.io/policy-group", "ingress"));
            assertThat(rule.getPorts()).extracting(port -> port.getPort().getIntVal()).containsExactly(9291, 9292);
            assertThat(rule.getPorts()).allSatisfy(port -> assertThat(port.getProtocol()).isEqualTo("TCP"));
        }));
    }

    @Test
    void shouldNotUseTheDeclaredClientCidrsInThePodLevelPolicy() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // When
        List<NetworkPolicyIngressRule> rules = target.ingressRules(policy, List.of(9291)).orElseThrow();

        // Then - the declared CIDRs are enforced by the Route annotation instead
        assertThat(rules).singleElement().satisfies(rule -> assertThat(rule.getFrom())
                .noneSatisfy(peer -> assertThat(peer.getIpBlock()).isNotNull()));
    }

    @Test
    void shouldDenyIngressWhenTheDeclaredListIsEmpty() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9291));

        // Then
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).isEmpty());
    }

    @Test
    void shouldRejectNamespaceSelectors() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(new NetworkPolicyPeerBuilder()
                .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "clients")).endNamespaceSelector()
                .build()));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("can only have rules using ipBlock");
        });
        assertThat(target.generatesPolicyDespiteInvalid(policy)).isFalse();
    }

    @Test
    void shouldRejectIpBlockExcept() {
        // Given
        NetworkPolicyPeer peerWithExcept = new NetworkPolicyPeerBuilder()
                .withNewIpBlock()
                .withCidr("203.0.113.0/24")
                .withExcept(List.of("203.0.113.128/25"))
                .endIpBlock()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(peerWithExcept));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("cannot use ipBlock.except");
        });
    }

    @Test
    void shouldRejectWhenRoutesAreNotSupported() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), false);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("does not support the OpenShift Route API");
        });
    }

    @Test
    void shouldRejectInvalidCidrs() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("not-a-cidr")));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(openShiftRouteIngress(), true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("invalid CIDR 'not-a-cidr'");
        });
    }

    @Test
    void shouldFormatTheAllowlistAsSpaceSeparatedDedupedSortedValues() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                ipBlock("203.0.113.0/24"),
                ipBlock("198.51.100.10/32"),
                ipBlock("203.0.113.0/24"),
                ipBlock("2001:db8::/32")));

        // When
        Optional<String> allowlist = OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress());

        // Then
        assertThat(allowlist).hasValue("198.51.100.10/32 2001:db8::/32 203.0.113.0/24");
    }

    @Test
    void shouldWriteTheDenySentinelWhenTheEntryIsEmpty() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());

        // Then - an empty annotation would mean "no restriction" to the Router
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress()))
                .hasValue(IpAllowlist.IP_WHITELIST_DENY_ALL);
    }

    @Test
    void shouldNotProduceAnAllowlistWhenTheEntryIsInvalid() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("not-a-cidr")));

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldNotProduceAnAllowlistWhenThereIsNoPolicyAndTheAbsentPolicyIsAllowAll() {
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(null, KpnpAbsencePolicy.ALLOW_ALL, openShiftRouteIngress())).isEmpty();
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(null, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldWriteTheDenySentinelWhenThereIsNoPolicyAndTheAbsentPolicyIsDenyAll() {
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(null, KpnpAbsencePolicy.DENY_ALL, openShiftRouteIngress()))
                .hasValue(IpAllowlist.IP_WHITELIST_DENY_ALL);
    }

    @Test
    void shouldWriteTheDenySentinelForADenyAllFallbackEntry() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL);

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress()))
                .hasValue(IpAllowlist.IP_WHITELIST_DENY_ALL);
    }

    @Test
    void shouldNotProduceAnAllowlistForAnAllowAllFallbackEntry() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL);

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.expectedIpAllowlist(policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldAcceptAnEquivalentUserWhitelistAnnotation() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24"), ipBlock("198.51.100.10/32")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.10 203.0.113.99/24"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).isEmpty();
        assertThat(target.generatesPolicyDespiteInvalid(policy)).isFalse();
    }

    @Test
    void shouldAcceptAnEquivalentUserAllowlistAnnotation() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "203.0.113.0/24 203.0.113.0/24"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).isEmpty();
    }

    @Test
    void shouldRejectADifferingUserWhitelistAnnotationButStillGenerate() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.0/24"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("198.51.100.0/24", "203.0.113.0/24");
        });
        assertThat(target.generatesPolicyDespiteInvalid(policy)).isTrue();
    }

    @Test
    void shouldRejectADifferingUserAllowlistAnnotation() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "198.51.100.0/24"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID));
    }

    @Test
    void shouldRejectAnEmptyStringUserAnnotationAsAnEmptySet() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, ""));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID));
    }

    @Test
    void shouldRejectAnInvalidUserAnnotationValue() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "not-an-ip"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID));
    }

    @Test
    void shouldReportTheMechanismIssueRatherThanAnAliasConflictForAnInvalidRule() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(new NetworkPolicyPeerBuilder()
                .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "clients")).endNamespaceSelector()
                .build()));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.0/24"));
        OpenShiftRouteIngressPolicyTarget target = new OpenShiftRouteIngressPolicyTarget(ingress, true);

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> assertThat(issue.message()).contains("can only have rules using ipBlock"));
        assertThat(target.generatesPolicyDespiteInvalid(policy)).isFalse();
    }

    @Test
    void shouldNotReportAFallbackConflictWhenTheUserAliasMatchesTheSentinel() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL);
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "0.0.0.0"));

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(policy, true, ingress)).isEmpty();
    }

    @Test
    void shouldReportAFallbackConflictForAnAbsentPolicyUnderDenyAll() {
        // Given
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24"));

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(null, KpnpAbsencePolicy.DENY_ALL, true, ingress))
                .hasValueSatisfying(issue -> {
                    assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
                    assertThat(issue.message()).contains("KROXYLICIOUS_KPNP_ABSENT=deny-all", "0.0.0.0/32");
                });
    }

    @Test
    void shouldNotReportAFallbackConflictForAnAllowAllFallback() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL);
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24"));

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(policy, true, ingress)).isEmpty();
        assertThat(OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(null, KpnpAbsencePolicy.ALLOW_ALL, true, ingress)).isEmpty();
        assertThat(OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(null, KpnpAbsencePolicy.NO_NP, true, ingress)).isEmpty();
    }

    @Test
    void shouldReplaceBothAliasesWithTheAuthoritativeValue() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route")
                .addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "0.0.0.0/0")
                .addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "0.0.0.0/0")
                .endMetadata()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpAllowlist(route, policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress());

        // Then
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24")
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "203.0.113.0/24");
    }

    @Test
    void shouldWriteTheDenySentinelToBothAliasesForAnEmptyEntry() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route").endMetadata()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpAllowlist(route, policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress());

        // Then
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, IpAllowlist.IP_WHITELIST_DENY_ALL)
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, IpAllowlist.IP_WHITELIST_DENY_ALL);
    }

    @Test
    void shouldWriteTheDenySentinelToBothAliasesForADenyAllFallback() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route").endMetadata()
                .build();

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpAllowlist(route, null, KpnpAbsencePolicy.DENY_ALL, openShiftRouteIngress());

        // Then
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, IpAllowlist.IP_WHITELIST_DENY_ALL)
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, IpAllowlist.IP_WHITELIST_DENY_ALL);
    }

    @Test
    void shouldNotAnnotateTheRouteWhenThereIsNoEntryAndTheFallbackIsAllowAll() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route")
                .addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24")
                .endMetadata()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL);

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpAllowlist(route, policy, KpnpAbsencePolicy.NO_NP, openShiftRouteIngress());

        // Then - the user's annotation is left untouched
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24")
                .doesNotContainKey(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION);
    }

    @Test
    void shouldStillApplyTheAuthoritativeValueWhenTheUserAnnotationConflicts() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = openShiftRouteIngressWithAnnotations(Map.of(
                OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.0/24"));
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route")
                .addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.0/24")
                .endMetadata()
                .build();

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpAllowlist(route, policy, KpnpAbsencePolicy.NO_NP, ingress);

        // Then
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24")
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_ALLOWLIST_ANNOTATION, "203.0.113.0/24");
    }

    private static KafkaProxyIngress openShiftRouteIngress() {
        return openShiftRouteIngressWithAnnotations(Map.of());
    }

    private static KafkaProxyIngress openShiftRouteIngressWithAnnotations(Map<String, String> annotations) {
        KafkaProxyIngressSpecBuilder specBuilder = new KafkaProxyIngressSpecBuilder()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewOpenShiftRoute().endOpenShiftRoute();
        if (!annotations.isEmpty()) {
            specBuilder.withNewInfrastructure().withAnnotations(annotations).endInfrastructure();
        }
        return new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(INGRESS_NAME).endMetadata()
                .withSpec(specBuilder.build())
                .build();
    }

    private static NetworkPolicyPeer ipBlock(String cidr) {
        return new NetworkPolicyPeerBuilder().withNewIpBlock().withCidr(cidr).endIpBlock().build();
    }

    private static KafkaProxyNetworkPolicy policyWithPeers(List<NetworkPolicyPeer> peers) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName("policy").endMetadata()
                .withNewSpec()
                .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .withNewKafkaProxy()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withAllowEgressToClusterDns(false)
                .withAllowIngressForMetrics(List.of())
                .endKafkaProxy()
                .withKafkaProxyIngresses(List.of())
                .withKafkaServices(List.of())
                .withKafkaProtocolFilters(List.of())
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName(INGRESS_NAME).endIngressRef()
                .withAllowIngressFrom(peers)
                .endKafkaProxyIngress()
                .endSpec()
                .build();
    }

    private static KafkaProxyNetworkPolicy policyWithNoEntry(KafkaProxyNetworkPolicySpec.DefaultIngress defaultIngress) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName("policy").endMetadata()
                .withNewSpec()
                .withDefaultIngress(defaultIngress)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .withNewKafkaProxy()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withAllowEgressToClusterDns(false)
                .withAllowIngressForMetrics(List.of())
                .endKafkaProxy()
                .withKafkaProxyIngresses(List.of())
                .withKafkaServices(List.of())
                .withKafkaProtocolFilters(List.of())
                .endSpec()
                .build();
    }
}
