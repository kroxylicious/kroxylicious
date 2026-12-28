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
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;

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
    void shouldFormatTheWhitelistAsSpaceSeparatedDedupedSortedValues() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                ipBlock("203.0.113.0/24"),
                ipBlock("198.51.100.10/32"),
                ipBlock("203.0.113.0/24"),
                ipBlock("2001:db8::/32")));

        // When
        Optional<String> whitelist = OpenShiftRouteIngressPolicyTarget.ipWhitelist(policy, openShiftRouteIngress());

        // Then
        assertThat(whitelist).hasValue("198.51.100.10/32 2001:db8::/32 203.0.113.0/24");
    }

    @Test
    void shouldNotProduceAWhitelistWhenTheEntryIsEmpty() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());

        // Then - the pod-level policy denies ingress instead
        assertThat(OpenShiftRouteIngressPolicyTarget.ipWhitelist(policy, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldNotProduceAWhitelistWhenTheEntryIsInvalid() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("not-a-cidr")));

        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.ipWhitelist(policy, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldNotProduceAWhitelistWhenThereIsNoPolicy() {
        // Then
        assertThat(OpenShiftRouteIngressPolicyTarget.ipWhitelist(null, openShiftRouteIngress())).isEmpty();
    }

    @Test
    void shouldReplaceAnyExistingWhitelistAnnotation() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route").addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "0.0.0.0/0").endMetadata()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpWhitelist(route, policy, openShiftRouteIngress());

        // Then
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24");
    }

    @Test
    void shouldNotAnnotateTheRouteWhenThereIsNoEntry() {
        // Given
        Route route = new RouteBuilder()
                .withNewMetadata().withName("route").addToAnnotations(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24").endMetadata()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());
        // Remove the entry by using a policy that declares an empty ingress list
        KafkaProxyNetworkPolicy policyWithoutEntry = new KafkaProxyNetworkPolicyBuilder(policy)
                .editSpec().withKafkaProxyIngresses(List.of()).endSpec()
                .build();

        // When
        OpenShiftRouteIngressPolicyTarget.applyIpWhitelist(route, policyWithoutEntry, openShiftRouteIngress());

        // Then - the user's annotation is left untouched
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "203.0.113.0/24");
    }

    private static KafkaProxyIngress openShiftRouteIngress() {
        return new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(INGRESS_NAME).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewOpenShiftRoute().endOpenShiftRoute()
                .endSpec()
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
}
