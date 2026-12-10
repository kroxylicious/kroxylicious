/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.awaitility.core.ConditionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.client.readiness.Readiness;

import io.kroxylicious.kubernetes.api.common.FilterRefBuilder;
import io.kroxylicious.kubernetes.api.common.IngressRefBuilder;
import io.kroxylicious.kubernetes.api.common.Protocol;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilterStatusBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressStatusBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceStatusBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterStatusBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.Ingresses;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.IngressesBuilder;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.SecureConfigInterpolator;
import io.kroxylicious.testing.operator.ClusterUser;
import io.kroxylicious.testing.operator.LocalKroxyliciousOperatorExtension;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.generation;
import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;
import static io.kroxylicious.testing.operator.OperatorTestUtils.uniqueSuffix;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration tests for the {@code no-np} setting of {@code KROXYLICIOUS_KPNP_ABSENT}: when a
 * proxy has no {@code KafkaProxyNetworkPolicy}, nothing is generated and any previously generated
 * policies are deleted. A proxy with a {@code KafkaProxyNetworkPolicy} still generates, because
 * the environment variable only controls the absent case.
 */
@EnabledIf(value = "io.kroxylicious.testing.operator.OperatorTestUtils#isKubeClientAvailable", disabledReason = "no viable kube client available")
@SuppressWarnings("java:S8692") // ITs run against a live API server; a fixed clock would be misleading since time is not controlled
class KafkaProxyNetworkPolicyNoNpIT {

    private static final ConditionFactory AWAIT = await().timeout(Duration.ofSeconds(90));

    @RegisterExtension
    static LocalKroxyliciousOperatorExtension operator = LocalKroxyliciousOperatorExtension.builder()
            .withReconciler(new KafkaProxyReconciler(Clock.systemUTC(), SecureConfigInterpolator.DEFAULT_INTERPOLATOR, KpnpAbsencePolicy.NO_NP))
            .build();

    private ClusterUser clusterUser;

    @BeforeEach
    void setUp() {
        clusterUser = operator.clusterUser();
    }

    @Test
    void shouldGenerateNothingWithoutAPolicy() {
        // Given
        String suffix = uniqueSuffix();
        CreatedResources created = createResources(suffix);

        // Then
        // The network-policy dependent resource runs in the same workflow as the deployment, so
        // once the deployment is ready the proxy's policies cannot appear later; assert directly.
        assertDeploymentBecomesReady(created.proxy());
        assertThat(clusterUser.resources(NetworkPolicy.class).list().getItems()).isEmpty();
    }

    @Test
    void shouldDeleteGeneratedPoliciesWhenThePolicyIsRemoved() {
        // Given
        String suffix = uniqueSuffix();
        CreatedResources created = createResources(suffix);
        KafkaProxyNetworkPolicy policy = clusterUser.create(networkPolicy("policy-" + suffix, created.proxy()));
        String proxyPolicyName = "kafkaproxy-egress." + name(created.proxy());
        AWAIT.alias("policies generated from the policy").untilAsserted(
                () -> assertThat(clusterUser.get(NetworkPolicy.class, proxyPolicyName)).isNotNull());

        // When
        clusterUser.delete(policy);

        // Then - no-np removes every policy generated for the proxy
        AWAIT.alias("policies deleted").untilAsserted(
                () -> assertThat(clusterUser.resources(NetworkPolicy.class).list().getItems()).isEmpty());
    }

    private record CreatedResources(KafkaProxy proxy, VirtualKafkaCluster cluster, KafkaService service, KafkaProxyIngress ingress,
                                    KafkaProtocolFilter filter) {}

    private CreatedResources createResources(String suffix) {
        String proxyName = "proxy-" + suffix;
        String serviceName = "service-" + suffix;
        String ingressName = "ingress-" + suffix;
        String filterName = "filter-" + suffix;
        String clusterName = "cluster-" + suffix;
        String bootstrap = "bootstrap-" + suffix + ".kafka.svc.cluster.local:9092";

        KafkaProxy proxy = clusterUser.create(new KafkaProxyBuilder()
                .withNewMetadata().withName(proxyName).endMetadata()
                .withNewSpec().endSpec()
                .build());
        KafkaProtocolFilter filter = clusterUser.create(new KafkaProtocolFilterBuilder()
                .withNewMetadata().withName(filterName).endMetadata()
                .withNewSpec()
                .withType("ProduceRequestTransformation")
                .withConfigTemplate(Map.of("transformation", "UpperCasing", "transformationConfig", Map.of("charset", "UTF-8")))
                .endSpec()
                .build());
        updateStatus(filter);
        KafkaService service = clusterUser.create(new KafkaServiceBuilder()
                .withNewMetadata().withName(serviceName).endMetadata()
                .withNewSpec().withBootstrapServers(bootstrap).endSpec()
                .build());
        updateStatus(service, bootstrap);
        KafkaProxyIngress ingress = clusterUser.create(new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(ingressName).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewClusterIP().withProtocol(Protocol.TCP).endClusterIP()
                .endSpec()
                .build());
        updateStatus(ingress);
        List<Ingresses> ingresses = List.of(new IngressesBuilder().withIngressRef(new IngressRefBuilder().withName(ingressName).build()).build());
        VirtualKafkaCluster cluster = clusterUser.create(new VirtualKafkaClusterBuilder()
                .withNewMetadata().withName(clusterName).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewTargetKafkaServiceRef().withName(serviceName).endTargetKafkaServiceRef()
                .withIngresses(ingresses)
                .withFilterRefs(List.of(new FilterRefBuilder().withName(filterName).build()))
                .endSpec()
                .build());
        updateStatus(cluster);
        return new CreatedResources(proxy, cluster, service, ingress, filter);
    }

    private void assertDeploymentBecomesReady(KafkaProxy proxy) {
        AWAIT.alias("deployment ready").untilAsserted(() -> {
            Deployment deployment = clusterUser.get(Deployment.class, ProxyDeploymentDependentResource.deploymentName(proxy));
            assertThat(deployment).isNotNull();
            assertThat(Readiness.isDeploymentReady(deployment)).isTrue();
        });
    }

    private static KafkaProxyNetworkPolicy networkPolicy(String policyName, KafkaProxy proxy) {
        // @formatter:off
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata()
                    .withName(policyName)
                .endMetadata()
                .withNewSpec()
                    .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL)
                    .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.ALLOWALL)
                    .withNewKafkaProxy()
                        .withNewProxyRef().withName(name(proxy)).endProxyRef()
                        .withAllowEgressToClusterDns(false)
                        .withAllowIngressForMetrics(List.of())
                    .endKafkaProxy()
                    .withKafkaProxyIngresses(List.of())
                    .withKafkaServices(List.of())
                    .withKafkaProtocolFilters(List.of())
                .endSpec()
                .build();
        // @formatter:on
    }

    private void updateStatus(KafkaProtocolFilter filter) {
        var externalOperator = operator.externalOperator();
        externalOperator.updateStatus(KafkaProtocolFilter.class, name(filter), fresh -> {
            fresh.setStatus(new KafkaProtocolFilterStatusBuilder().withObservedGeneration(generation(fresh)).build());
            return fresh;
        });
    }

    private void updateStatus(KafkaService service, String bootstrapServers) {
        var externalOperator = operator.externalOperator();
        externalOperator.updateStatus(KafkaService.class, name(service), fresh -> {
            fresh.setStatus(new KafkaServiceStatusBuilder()
                    .withObservedGeneration(generation(fresh))
                    .withBootstrapServers(bootstrapServers)
                    .build());
            return fresh;
        });
    }

    private void updateStatus(KafkaProxyIngress ingress) {
        var externalOperator = operator.externalOperator();
        externalOperator.updateStatus(KafkaProxyIngress.class, name(ingress), fresh -> {
            fresh.setStatus(new KafkaProxyIngressStatusBuilder().withObservedGeneration(generation(fresh)).build());
            return fresh;
        });
    }

    private void updateStatus(VirtualKafkaCluster cluster) {
        var externalOperator = operator.externalOperator();
        externalOperator.updateStatus(VirtualKafkaCluster.class, name(cluster), fresh -> {
            fresh.setStatus(new VirtualKafkaClusterStatusBuilder().withObservedGeneration(generation(fresh)).build());
            return fresh;
        });
    }
}
