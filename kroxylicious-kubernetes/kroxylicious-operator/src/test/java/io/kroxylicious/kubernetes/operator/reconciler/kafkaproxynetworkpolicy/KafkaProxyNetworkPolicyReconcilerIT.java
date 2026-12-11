/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Set;

import org.awaitility.core.ConditionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeerBuilder;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.common.Protocol;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;
import io.kroxylicious.kubernetes.operator.informer.SharedInformerManager;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxyingress.KafkaProxyIngressReconciler;
import io.kroxylicious.testing.operator.ClusterUser;
import io.kroxylicious.testing.operator.LocalKroxyliciousOperatorExtension;
import io.kroxylicious.testing.operator.OperatorTestUtils;
import io.kroxylicious.testing.operator.assertj.AssertFactory;
import io.kroxylicious.testing.operator.assertj.KafkaProxyNetworkPolicyStatusAssert;

import static io.kroxylicious.testing.operator.OperatorTestUtils.uniqueSuffix;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@EnabledIf(value = "io.kroxylicious.testing.operator.OperatorTestUtils#isKubeClientAvailable", disabledReason = "no viable kube client available")
@SuppressWarnings("java:S8692") // ITs run against a live API server; a fixed clock would be misleading since time is not controlled
class KafkaProxyNetworkPolicyReconcilerIT {

    private static final ConditionFactory AWAIT = await().timeout(Duration.ofSeconds(60));
    private static final SharedInformerManager sharedInformerManager = new SharedInformerManager(OperatorTestUtils.kubeClient(), Set.of());

    @RegisterExtension
    static LocalKroxyliciousOperatorExtension operator = LocalKroxyliciousOperatorExtension.builder()
            .withReconciler(new KafkaProxyIngressReconciler(Clock.systemUTC()))
            .withReconciler(new KafkaProxyNetworkPolicyReconciler(Clock.systemUTC(), sharedInformerManager))
            .replaceClusterRoleGlobs("*.ClusterRole*.yaml")
            .build();

    private ClusterUser clusterUser;

    @BeforeEach
    void setUp() {
        clusterUser = operator.clusterUser();
    }

    @Test
    void shouldResolveOnceResourcesCreated() {
        // Given
        String suffix = uniqueSuffix();
        String proxyName = "proxy-" + suffix;
        String ingressName = "ingress-" + suffix;
        String policyName = "policy-" + suffix;

        // When - the policy is created before the resources it references
        clusterUser.create(networkPolicy(policyName, proxyName, ingressName));

        // Then
        assertResolvedRefsFalse(policyName, Condition.REASON_REFS_NOT_FOUND);

        // And when
        clusterUser.create(kafkaProxy(proxyName));
        clusterUser.create(clusterIpIngress(ingressName, proxyName));

        // Then
        assertAccepted(policyName, ingressName);
    }

    @Test
    void shouldBecomeConflictingWhenSecondPolicyCreated() {
        // Given
        String suffix = uniqueSuffix();
        String proxyName = "proxy-" + suffix;
        String ingressName = "ingress-" + suffix;
        String firstPolicyName = "policy-a-" + suffix;
        String secondPolicyName = "policy-b-" + suffix;
        clusterUser.create(kafkaProxy(proxyName));
        clusterUser.create(clusterIpIngress(ingressName, proxyName));
        clusterUser.create(networkPolicy(firstPolicyName, proxyName, ingressName));
        assertAccepted(firstPolicyName, ingressName);

        // When
        clusterUser.create(networkPolicy(secondPolicyName, proxyName, ingressName));

        // Then - the first-created policy remains effective and the second is rejected as conflicting
        AWAIT.alias("SecondPolicyConflicting").untilAsserted(() -> {
            KafkaProxyNetworkPolicy second = clusterUser.get(KafkaProxyNetworkPolicy.class, secondPolicyName);
            assertThat(second).isNotNull();
            KafkaProxyNetworkPolicyStatusAssert.assertThat(second.getStatus())
                    .conditionList()
                    .singleOfType(Condition.Type.Accepted)
                    .isAcceptedFalse(Condition.REASON_CONFLICTING,
                            "KafkaProxyNetworkPolicy '%s' is the effective policy for KafkaProxy '%s'".formatted(firstPolicyName, proxyName));
        });
        assertAccepted(firstPolicyName, ingressName);
    }

    @Test
    void shouldReflectIngressUpdates() {
        // Given
        String suffix = uniqueSuffix();
        String proxyAName = "proxy-a-" + suffix;
        String proxyBName = "proxy-b-" + suffix;
        String ingressName = "ingress-" + suffix;
        String policyName = "policy-" + suffix;
        clusterUser.create(kafkaProxy(proxyAName));
        clusterUser.create(kafkaProxy(proxyBName));
        clusterUser.create(clusterIpIngress(ingressName, proxyAName));
        clusterUser.create(networkPolicy(policyName, proxyAName, ingressName));
        assertAccepted(policyName, ingressName);

        // When - the ingress is moved to a different proxy
        clusterUser.replace(clusterIpIngress(ingressName, proxyBName));

        // Then
        assertResolvedRefsFalse(policyName, Condition.REASON_TRANSITIVE_REFS_NOT_FOUND);

        // And when - the ingress is moved back
        clusterUser.replace(clusterIpIngress(ingressName, proxyAName));

        // Then
        assertAccepted(policyName, ingressName);
    }

    @Test
    void shouldReportIncompleteUntilEveryAttachedIngressIsDeclared() {
        // Given
        String suffix = uniqueSuffix();
        String proxyName = "proxy-" + suffix;
        String declaredIngressName = "ingress-declared-" + suffix;
        String otherIngressName = "ingress-other-" + suffix;
        String policyName = "policy-" + suffix;
        clusterUser.create(kafkaProxy(proxyName));
        clusterUser.create(clusterIpIngress(declaredIngressName, proxyName));
        clusterUser.create(clusterIpIngress(otherIngressName, proxyName));

        // When
        clusterUser.create(networkPolicy(policyName, proxyName, declaredIngressName));

        // Then
        AWAIT.alias("PolicyIncomplete").untilAsserted(() -> {
            KafkaProxyNetworkPolicy policy = clusterUser.get(KafkaProxyNetworkPolicy.class, policyName);
            assertThat(policy).isNotNull();
            KafkaProxyNetworkPolicyStatusAssert.assertThat(policy.getStatus())
                    .conditionList()
                    .singleOfType(Condition.Type.Accepted)
                    .isAcceptedFalse(Condition.REASON_INCOMPLETE,
                            "KafkaProxyIngress '%s' is attached to this proxy but has no entry in this KafkaProxyNetworkPolicy".formatted(otherIngressName));
        });

        // And when - the policy declares both ingresses
        clusterUser.replace(networkPolicy(policyName, proxyName, declaredIngressName, otherIngressName));

        // Then
        AWAIT.alias("PolicyAccepted").untilAsserted(() -> {
            KafkaProxyNetworkPolicy policy = clusterUser.get(KafkaProxyNetworkPolicy.class, policyName);
            assertThat(policy).isNotNull();
            KafkaProxyNetworkPolicyStatusAssert.assertThat(policy.getStatus())
                    .conditionList()
                    .singleOfType(Condition.Type.Accepted)
                    .isAcceptedTrue();
        });
    }

    @Test
    void shouldRejectIpBlockExceptOnLoadBalancerIngress() {
        // Given
        String suffix = uniqueSuffix();
        String proxyName = "proxy-" + suffix;
        String ingressName = "lb-ingress-" + suffix;
        String policyName = "policy-" + suffix;
        clusterUser.create(kafkaProxy(proxyName));
        clusterUser.create(loadBalancerIngress(ingressName, proxyName));
        NetworkPolicyPeer peer = new NetworkPolicyPeerBuilder()
                .withNewIpBlock()
                .withCidr("203.0.113.0/24")
                .withExcept(List.of("203.0.113.128/25"))
                .endIpBlock()
                .build();

        // When
        clusterUser.create(networkPolicy(policyName, proxyName, List.of(peer), ingressName));

        // Then
        AWAIT.alias("IpBlockExceptRejected").untilAsserted(() -> {
            KafkaProxyNetworkPolicy policy = clusterUser.get(KafkaProxyNetworkPolicy.class, policyName);
            assertThat(policy).isNotNull();
            var statusAssert = KafkaProxyNetworkPolicyStatusAssert.assertThat(policy.getStatus());
            statusAssert.conditionList().singleOfType(Condition.Type.Accepted)
                    .isAcceptedFalse(Condition.REASON_INVALID,
                            "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer cannot use ipBlock.except.");
            var entry = statusAssert.kafkaProxyIngresses().singleElement(AssertFactory.kafkaProxyNetworkPolicyIngress());
            entry.hasIngressRefName(ingressName);
            entry.conditionList().singleOfType(Condition.Type.Accepted)
                    .isAcceptedFalse(Condition.REASON_INVALID,
                            "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer cannot use ipBlock.except.");
        });
    }

    private void assertAccepted(String policyName, String ingressName) {
        AWAIT.alias("PolicyAccepted").untilAsserted(() -> {
            KafkaProxyNetworkPolicy policy = clusterUser.get(KafkaProxyNetworkPolicy.class, policyName);
            assertThat(policy).isNotNull();
            assertThat(policy.getStatus()).isNotNull();
            var statusAssert = KafkaProxyNetworkPolicyStatusAssert.assertThat(policy.getStatus())
                    .hasObservedGenerationInSyncWithMetadataOf(policy);
            statusAssert.conditionList().singleOfType(Condition.Type.ResolvedRefs).isResolvedRefsTrue();
            statusAssert.conditionList().singleOfType(Condition.Type.Accepted).isAcceptedTrue();
            var entry = statusAssert.kafkaProxyIngresses().singleElement(AssertFactory.kafkaProxyNetworkPolicyIngress());
            entry.hasIngressRefName(ingressName);
            entry.conditionList().singleOfType(Condition.Type.ResolvedRefs).isResolvedRefsTrue();
            entry.conditionList().singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        });
    }

    private void assertResolvedRefsFalse(String policyName, String expectedReason) {
        AWAIT.alias("PolicyResolvedRefsFalse").untilAsserted(() -> {
            KafkaProxyNetworkPolicy policy = clusterUser.get(KafkaProxyNetworkPolicy.class, policyName);
            assertThat(policy).isNotNull();
            assertThat(policy.getStatus()).isNotNull();
            KafkaProxyNetworkPolicyStatusAssert.assertThat(policy.getStatus())
                    .hasObservedGenerationInSyncWithMetadataOf(policy)
                    .conditionList()
                    .singleOfType(Condition.Type.ResolvedRefs)
                    .hasStatus(Condition.Status.FALSE)
                    .hasReason(expectedReason);
        });
    }

    private static KafkaProxy kafkaProxy(String name) {
        // @formatter:off
        return new KafkaProxyBuilder()
                .withNewMetadata()
                    .withName(name)
                .endMetadata()
                .build();
        // @formatter:on
    }

    private static KafkaProxyIngress clusterIpIngress(String ingressName, String proxyName) {
        // @formatter:off
        return new KafkaProxyIngressBuilder()
                .withNewMetadata()
                    .withName(ingressName)
                .endMetadata()
                .withNewSpec()
                    .withNewClusterIP()
                        .withProtocol(Protocol.TCP)
                    .endClusterIP()
                    .withNewProxyRef()
                        .withName(proxyName)
                    .endProxyRef()
                .endSpec()
                .build();
        // @formatter:on
    }

    private static KafkaProxyIngress loadBalancerIngress(String ingressName, String proxyName) {
        // @formatter:off
        return new KafkaProxyIngressBuilder()
                .withNewMetadata()
                    .withName(ingressName)
                .endMetadata()
                .withNewSpec()
                    .withNewLoadBalancer()
                        .withBootstrapAddress("bootstrap.example.com")
                        .withAdvertisedBrokerAddressPattern("broker-$(nodeId).example.com")
                        .withNewService()
                            .withExternalTrafficPolicy(Service.ExternalTrafficPolicy.LOCAL)
                        .endService()
                    .endLoadBalancer()
                    .withNewProxyRef()
                        .withName(proxyName)
                    .endProxyRef()
                .endSpec()
                .build();
        // @formatter:on
    }

    private static KafkaProxyNetworkPolicy networkPolicy(String name, String proxyName, String... ingressNames) {
        return networkPolicy(name, proxyName, List.of(), ingressNames);
    }

    private static KafkaProxyNetworkPolicy networkPolicy(String name, String proxyName, List<NetworkPolicyPeer> peers, String... ingressNames) {
        // @formatter:off
        var builder = new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata()
                    .withName(name)
                .endMetadata()
                .withNewSpec()
                    .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                    .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                    .withNewKafkaProxy()
                        .withNewProxyRef()
                            .withName(proxyName)
                        .endProxyRef()
                        .withAllowEgressToClusterDns(false)
                        .withAllowIngressForMetrics(List.of())
                    .endKafkaProxy()
                    .withKafkaProxyIngresses(List.of())
                    .withKafkaServices(List.of())
                    .withKafkaProtocolFilters(List.of())
                .endSpec();
        // @formatter:on
        for (String ingressName : ingressNames) {
            builder = builder.editSpec()
                    .addNewKafkaProxyIngress()
                    .withNewIngressRef()
                    .withName(ingressName)
                    .endIngressRef()
                    .withAllowIngressFrom(peers)
                    .endKafkaProxyIngress()
                    .endSpec();
        }
        return builder.build();
    }
}
