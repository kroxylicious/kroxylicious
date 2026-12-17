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

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;

import static org.assertj.core.api.Assertions.assertThat;

class ClusterIpIngressPolicyTargetTest {

    private static final String PROXY_NAME = "my-proxy";
    private static final String INGRESS_NAME = "my-ingress";

    @Test
    void shouldCopyNamespaceSelectorPeerVerbatimAndUseModelPorts() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                new NetworkPolicyPeerBuilder()
                        .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "clients")).endNamespaceSelector()
                        .build(),
                new NetworkPolicyPeerBuilder()
                        .withNewPodSelector().withMatchLabels(Map.of("app", "client")).endPodSelector()
                        .build()));
        ClusterIpIngressPolicyTarget target = new ClusterIpIngressPolicyTarget(ingress);

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9292, 9293));

        // Then
        assertThat(target.validateAccepted(policy)).isEmpty();
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).hasSize(2);
            assertThat(rule.getFrom().get(0).getNamespaceSelector().getMatchLabels())
                    .containsEntry("kubernetes.io/metadata.name", "clients");
            assertThat(rule.getFrom().get(1).getPodSelector().getMatchLabels()).containsEntry("app", "client");
            assertThat(rule.getPorts()).extracting(port -> port.getPort().getIntVal()).containsExactly(9292, 9293);
            assertThat(rule.getPorts()).allSatisfy(port -> assertThat(port.getProtocol()).isEqualTo("TCP"));
        }));
    }

    @Test
    void shouldDenyIngressWhenTheDeclaredListIsEmpty() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());
        ClusterIpIngressPolicyTarget target = new ClusterIpIngressPolicyTarget(clusterIpIngress());

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9292));

        // Then
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).isEmpty());
    }

    @Test
    void shouldRejectIpBlockPeers() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                new NetworkPolicyPeerBuilder().withNewIpBlock().withCidr("203.0.113.0/24").endIpBlock().build()));
        ClusterIpIngressPolicyTarget target = new ClusterIpIngressPolicyTarget(clusterIpIngress());

        // Then
        assertThat(target.validateAccepted(policy))
                .hasValueSatisfying(issue -> {
                    assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
                    assertThat(issue.message()).contains("can only have rules using podSelector and/or namespaceSelector");
                });
    }

    @Test
    void shouldRejectPeersWithoutSelectors() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(new NetworkPolicyPeerBuilder().build()));
        ClusterIpIngressPolicyTarget target = new ClusterIpIngressPolicyTarget(clusterIpIngress());

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("can only have rules using podSelector and/or namespaceSelector");
        });
    }

    private static KafkaProxyIngress clusterIpIngress() {
        return new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(INGRESS_NAME).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewClusterIP().endClusterIP()
                .endSpec()
                .build();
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
