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
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;

import static org.assertj.core.api.Assertions.assertThat;

class LoadBalancerIngressPolicyTargetTest {

    private static final String PROXY_NAME = "my-proxy";
    private static final String INGRESS_NAME = "my-ingress";

    @Test
    void shouldCopyIpBlockPeersAndUseModelPorts() {
        // Given
        KafkaProxyIngress ingress = loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL);
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                ipBlock("203.0.113.0/24"),
                ipBlock("2001:db8::/64")));
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(ingress);

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9291));

        // Then
        assertThat(target.validateAccepted(policy)).isEmpty();
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).extracting(peer -> peer.getIpBlock().getCidr())
                    .containsExactly("203.0.113.0/24", "2001:db8::/64");
            assertThat(rule.getPorts()).singleElement().satisfies(port -> {
                assertThat(port.getProtocol()).isEqualTo("TCP");
                assertThat(port.getPort().getIntVal()).isEqualTo(9291);
            });
        }));
    }

    @Test
    void shouldDenyIngressWhenTheDeclaredListIsEmpty() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of());
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL));

        // When
        Optional<List<NetworkPolicyIngressRule>> rules = target.ingressRules(policy, List.of(9291));

        // Then
        assertThat(rules).hasValueSatisfying(ruleList -> assertThat(ruleList).isEmpty());
    }

    @Test
    void shouldRejectSelectorPeers() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                new NetworkPolicyPeerBuilder()
                        .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "clients")).endNamespaceSelector()
                        .build()));
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL));

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("can only have rules using ipBlock");
        });
    }

    @Test
    void shouldRejectIpBlockExcept() {
        // Given
        NetworkPolicyPeer peer = new NetworkPolicyPeerBuilder()
                .withNewIpBlock()
                .withCidr("203.0.113.0/24")
                .withExcept(List.of("203.0.113.128/25"))
                .endIpBlock()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(peer));
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL));

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("cannot use ipBlock.except");
        });
    }

    @Test
    void shouldRequireLocalExternalTrafficPolicyForIpBlocks() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        LoadBalancerIngressPolicyTarget target = new LoadBalancerIngressPolicyTarget(loadBalancerIngress(Service.ExternalTrafficPolicy.CLUSTER));

        // Then
        assertThat(target.validateAccepted(policy)).hasValueSatisfying(issue -> {
            assertThat(issue.reason()).isEqualTo(Condition.REASON_INVALID);
            assertThat(issue.message()).contains("externalTrafficPolicy is not Local");
        });
    }

    @Test
    void shouldReturnDeduplicatedSortedSourceRangesForAValidEntry() {
        // Given
        KafkaProxyIngress ingress = loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL);
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(
                ipBlock("203.0.113.0/24"),
                ipBlock("2001:db8::/64"),
                ipBlock("203.0.113.0/24")));

        // When
        List<String> ranges = LoadBalancerIngressPolicyTarget.loadBalancerSourceRanges(policy, ingress);

        // Then
        assertThat(ranges).containsExactly("2001:db8::/64", "203.0.113.0/24");
    }

    @Test
    void shouldNotReturnSourceRangesForAnInvalidEntry() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithPeers(List.of(ipBlock("203.0.113.0/24")));
        KafkaProxyIngress ingress = loadBalancerIngress(Service.ExternalTrafficPolicy.CLUSTER);

        // Then
        assertThat(LoadBalancerIngressPolicyTarget.loadBalancerSourceRanges(policy, ingress)).isEmpty();
    }

    @Test
    void shouldNotReturnSourceRangesWithoutAPolicy() {
        // Then
        assertThat(LoadBalancerIngressPolicyTarget.loadBalancerSourceRanges(null, loadBalancerIngress(Service.ExternalTrafficPolicy.LOCAL)))
                .isEmpty();
    }

    private static NetworkPolicyPeer ipBlock(String cidr) {
        return new NetworkPolicyPeerBuilder().withNewIpBlock().withCidr(cidr).endIpBlock().build();
    }

    private static KafkaProxyIngress loadBalancerIngress(Service.ExternalTrafficPolicy externalTrafficPolicy) {
        return new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(INGRESS_NAME).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewLoadBalancer()
                .withBootstrapAddress("bootstrap.example.com")
                .withAdvertisedBrokerAddressPattern("broker-$(nodeId).example.com")
                .withNewService().withExternalTrafficPolicy(externalTrafficPolicy).endService()
                .endLoadBalancer()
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
