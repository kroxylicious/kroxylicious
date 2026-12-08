/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NetworkPolicyInputHashTest {

    @Test
    void shouldBeStableForIdenticalInputs() {
        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheAbsentPolicy() {
        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.DENY_ALL, 1L, null, List.of(), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheProxyGeneration() {
        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 2L, null, List.of(), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheEffectivePolicy() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicy("policy", 3L);

        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, policy, List.of(), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheEffectivePolicyGeneration() {
        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, networkPolicy("policy", 3L), List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, networkPolicy("policy", 4L), List.of(), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheClusters() {
        // Given
        VirtualKafkaCluster cluster = new VirtualKafkaClusterBuilder().withNewMetadata().withName("cluster").withUid("cluster-uid").endMetadata().build();

        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(cluster), List.of()));
    }

    @Test
    void shouldBeSensitiveToTheTargets() {
        // Given
        KafkaService service = new KafkaServiceBuilder().withNewMetadata().withName("service").withUid("service-uid").endMetadata().build();

        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of()))
                .isNotEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of(service)));
    }

    @Test
    void shouldBeInsensitiveToCollectionOrdering() {
        // Given
        KafkaService serviceOne = new KafkaServiceBuilder().withNewMetadata().withName("service-one").withUid("service-one-uid").endMetadata().build();
        KafkaService serviceTwo = new KafkaServiceBuilder().withNewMetadata().withName("service-two").withUid("service-two-uid").endMetadata().build();

        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of(serviceOne, serviceTwo)))
                .isEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), List.of(serviceTwo, serviceOne)));
    }

    @Test
    void shouldBeInsensitiveToClusterSetOrdering() {
        // Given
        VirtualKafkaCluster clusterOne = new VirtualKafkaClusterBuilder().withNewMetadata().withName("cluster-one").withUid("cluster-one-uid").endMetadata().build();
        VirtualKafkaCluster clusterTwo = new VirtualKafkaClusterBuilder().withNewMetadata().withName("cluster-two").withUid("cluster-two-uid").endMetadata().build();

        // Then
        assertThat(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, Set.of(clusterOne, clusterTwo), List.of()))
                .isEqualTo(hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(clusterTwo, clusterOne), List.of()));
    }

    @Test
    void shouldRejectTargetsWithoutUid() {
        // Given
        KafkaService serviceWithoutUid = new KafkaServiceBuilder().withNewMetadata().withName("service").endMetadata().build();
        List<KafkaService> targets = List.of(serviceWithoutUid);

        // When / Then
        assertThatThrownBy(() -> hashFor(KpnpAbsencePolicy.ALLOW_ALL, 1L, null, List.of(), targets))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("service")
                .hasMessageContaining("UID");
    }

    private static String hashFor(KpnpAbsencePolicy kpnpAbsent,
                                  long proxyGeneration,
                                  KafkaProxyNetworkPolicy policy,
                                  Iterable<VirtualKafkaCluster> clusters,
                                  Iterable<KafkaService> targets) {
        var proxy = new KafkaProxyBuilder()
                .withNewMetadata().withName("proxy").withUid("proxy-uid").withGeneration(proxyGeneration).endMetadata()
                .build();
        List<VirtualKafkaCluster> clusterList = new java.util.ArrayList<>();
        clusters.forEach(clusterList::add);
        List<KafkaService> targetList = new java.util.ArrayList<>();
        targets.forEach(targetList::add);
        return NetworkPolicyInputHash.compute(proxy, Optional.ofNullable(policy), kpnpAbsent, clusterList, targetList);
    }

    private static KafkaProxyNetworkPolicy networkPolicy(String name, long generation) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withGeneration(generation).endMetadata()
                .build();
    }
}
