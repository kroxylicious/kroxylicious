/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.model.networking;

import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancer;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancerBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.Tls;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.TlsBuilder;
import io.kroxylicious.kubernetes.operator.Annotations;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy.KafkaProxyReconciler;
import io.kroxylicious.proxy.config.VirtualClusterGateway;
import io.kroxylicious.proxy.service.HostPort;

import static io.kroxylicious.kubernetes.operator.model.networking.LoadBalancerClusterIngressNetworkingModel.DEFAULT_CLIENT_FACING_LOADBALANCER_PORT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;

class LoadBalancerClusterIngressNetworkingModelTest {
    private static final SharedSniContainerPort TEST_SNI_PORT = new SharedSniContainerPort(9093, "test-sni-port");

    private static final String INGRESS_NAME = "my-ingress";
    private static final String CLUSTER_NAME = "my-cluster";
    private static final String NAMESPACE = "my-namespace";

    private static final String BOOTSTRAP_ADDRESS = "$(virtualClusterName).kafkaproxy";
    private static final String ADVERTISED_BROKER_ADDRESS_PATTERN = "$(virtualClusterName)-$(nodeId).kafkaproxy";

    private static final LoadBalancer LOAD_BALANCER = new LoadBalancerBuilder()
            .withBootstrapAddress(BOOTSTRAP_ADDRESS)
            .withAdvertisedBrokerAddressPattern(ADVERTISED_BROKER_ADDRESS_PATTERN)
            .build();

    private static final KafkaProxyIngress INGRESS = new KafkaProxyIngressBuilder()
            .withNewMetadata()
            .withName(INGRESS_NAME)
            .withNamespace(NAMESPACE)
            .endMetadata()
            .withNewSpec()
            .withLoadBalancer(LOAD_BALANCER)
            .endSpec()
            .build();
    // @formatter:on

    private static final Tls TLS = new TlsBuilder().withNewCertificateRef().withName("server-cert").endCertificateRef().build();

    private static final VirtualKafkaCluster VIRTUAL_KAFKA_CLUSTER = new VirtualKafkaClusterBuilder()
            .withNewMetadata()
            .withName(CLUSTER_NAME)
            .withNamespace(NAMESPACE)
            .endMetadata()
            .withNewSpec()
            .addNewIngress()
            .withNewIngressRef()
            .withName(INGRESS_NAME)
            .endIngressRef()
            .withTls(TLS)
            .endIngress()
            .endSpec()
            .build();
    // @formatter:on

    @Test
    void createInstancesWithExpectedSniPort() {
        // given
        // when
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                new SharedSniContainerPort(1, "test-sni-port"));
        // then
        // expect to be allocated an SNI port
        assertThat(model).isNotNull();
    }

    @Test
    void gatewayConfig() {
        // given
        SharedSniContainerPort sharedSniPort = new SharedSniContainerPort(1, "test-sni-port");
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                sharedSniPort);

        // when
        VirtualClusterGateway gateway = KafkaProxyReconciler.buildVirtualClusterGateway(model).fragment();

        // then
        assertThat(gateway).isNotNull();
        assertThat(gateway.name()).isEqualTo(INGRESS_NAME);
        assertThat(gateway.tls()).isNotNull();
        assertThat(gateway.portIdentifiesNode()).isNull();
        assertThat(gateway.sniHostIdentifiesNode()).isNotNull().satisfies(sniStrategy -> {
            assertThat(sniStrategy.getBootstrapAddress()).isEqualTo(new HostPort(BOOTSTRAP_ADDRESS, sharedSniPort.containerPort()).toString());
            assertThat(sniStrategy.getAdvertisedBrokerAddressPattern()).isEqualTo(new HostPort(ADVERTISED_BROKER_ADDRESS_PATTERN, 9083).toString());
        });
    }

    @Test
    void doesNotSupplyAnyServices() {
        // given
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                TEST_SNI_PORT);
        assertThat(model).isNotNull();

        // when
        Stream<ServiceBuilder> services = model.services();

        // then
        assertThat(services).isEmpty();
    }

    @Test
    void requestsLoadBalancerServicePorts() {
        // given
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                TEST_SNI_PORT);
        assertThat(model).isNotNull();

        // when
        var services = model.sharedLoadBalancerServiceRequirements();

        // then
        assertThat(services).isPresent();
        assertThat(services.get().requiredClientFacingPorts()).containsExactly(9083);
    }

    @Test
    void requestsSharedSniPort() {
        // Given
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                TEST_SNI_PORT);

        // When / Then
        assertThat(model.sharedSniContainerPort()).contains(TEST_SNI_PORT);
    }

    @Test
    void ingressPortsIsTheSharedSniPort() {
        // Given
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                TEST_SNI_PORT);

        // When / Then
        assertThat(model.ingressPorts()).containsExactly(TEST_SNI_PORT.containerPort());
    }

    @Test
    void sharedLoadBalancerServiceBootstrapServers() {
        // given
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, TLS,
                TEST_SNI_PORT);

        // when
        Optional<SharedLoadBalancerServiceRequirements> requirements = model.sharedLoadBalancerServiceRequirements();

        // then
        assertThat(requirements).isPresent();
        assertThat(requirements.get().bootstrapServersToAnnotate()).satisfies(bootstrapServers -> {
            assertThat(bootstrapServers.clusterName()).isEqualTo(CLUSTER_NAME);
            assertThat(bootstrapServers.ingressName()).isEqualTo(INGRESS_NAME);
            assertThat(bootstrapServers.bootstrapServers()).isEqualTo("my-cluster.kafkaproxy:" + DEFAULT_CLIENT_FACING_LOADBALANCER_PORT);
        });
    }

    @Test
    void applyInfrastructureAnnotationsAddsUserAnnotations() {
        // given
        // @formatter:off
        KafkaProxyIngress ingressWithAnnotations = new KafkaProxyIngressBuilder(INGRESS)
                .editSpec()
                    .withNewInfrastructure()
                        .addToAnnotations("example.com/custom-annotation", "test-value")
                    .endInfrastructure()
                .endSpec()
                .build();
        // @formatter:on
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, ingressWithAnnotations, LOAD_BALANCER,
                TLS, TEST_SNI_PORT);
        ObjectMetaBuilder builder = new ObjectMetaBuilder();

        // when
        model.applyInfrastructureAnnotations(builder);

        // then
        assertThat(builder.build().getAnnotations()).containsEntry("example.com/custom-annotation", "test-value");
    }

    @Test
    void applyInfrastructureAnnotationsDropsReservedPrefixKeys() {
        // given
        // @formatter:off
        KafkaProxyIngress ingressWithReservedAnnotation = new KafkaProxyIngressBuilder(INGRESS)
                .editSpec()
                    .withNewInfrastructure()
                        .addToAnnotations("kroxylicious.io/some-operator-key", "errant-user-supplied-value")
                    .endInfrastructure()
                .endSpec()
                .build();
        // @formatter:on
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, ingressWithReservedAnnotation,
                LOAD_BALANCER, TLS, TEST_SNI_PORT);
        ObjectMetaBuilder builder = new ObjectMetaBuilder();

        // when
        model.applyInfrastructureAnnotations(builder);

        // then
        assertThat(builder.build().getAnnotations()).isNullOrEmpty();
    }

    @Test
    void applyInfrastructureAnnotationsDropsReservedKeyMatchingBootstrapServersAnnotation() {
        // given
        // the reserved-prefix filter in applyInfrastructureAnnotations drops this key before it ever
        // reaches the builder, so there is no collision for annotateWithBootstrapServers to resolve
        // this test exists to pin that the real bootstrap-servers value is what ends up on the resource,
        // not to exercise precedence between infrastructure and operator-managed annotations.
        // @formatter:off
        KafkaProxyIngress ingressWithReservedAnnotation = new KafkaProxyIngressBuilder(INGRESS)
                .editSpec()
                    .withNewInfrastructure()
                        .addToAnnotations(Annotations.BOOTSTRAP_SERVERS_ANNOTATION_KEY, "errant-user-supplied-value")
                    .endInfrastructure()
                .endSpec()
                .build();
        // @formatter:on
        LoadBalancerClusterIngressNetworkingModel model = new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, ingressWithReservedAnnotation,
                LOAD_BALANCER, TLS, TEST_SNI_PORT);
        ObjectMetaBuilder builder = new ObjectMetaBuilder();
        Set<Annotations.ClusterIngressBootstrapServers> bootstraps = Set.of(model.bootstrapServersToAnnotate());

        // when
        model.applyInfrastructureAnnotations(builder);
        Annotations.annotateWithBootstrapServers(builder, bootstraps);

        // then
        assertThat(builder.build().getAnnotations())
                .containsKey(Annotations.BOOTSTRAP_SERVERS_ANNOTATION_KEY)
                .extractingByKey(Annotations.BOOTSTRAP_SERVERS_ANNOTATION_KEY)
                .asString()
                .doesNotContain("errant-user-supplied-value")
                .contains(CLUSTER_NAME);
    }

    public static Stream<Arguments> constructorArgsMustBeNonNull() {
        ThrowableAssert.ThrowingCallable nullIngress = () -> new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, null, LOAD_BALANCER, TLS,
                new SharedSniContainerPort(1, "test-sni-port"));
        ThrowableAssert.ThrowingCallable nullCluster = () -> new LoadBalancerClusterIngressNetworkingModel(null, INGRESS, LOAD_BALANCER, TLS,
                new SharedSniContainerPort(1, "test-sni-port"));
        ThrowableAssert.ThrowingCallable nullLoadBalancer = () -> new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, null, TLS,
                new SharedSniContainerPort(1, "test-sni-port"));
        ThrowableAssert.ThrowingCallable nullTls = () -> new LoadBalancerClusterIngressNetworkingModel(VIRTUAL_KAFKA_CLUSTER, INGRESS, LOAD_BALANCER, null,
                new SharedSniContainerPort(1, "test-sni-port"));
        return Stream.of(argumentSet("ingress", nullIngress),
                argumentSet("cluster", nullCluster),
                argumentSet("loadBalancer", nullLoadBalancer),
                argumentSet("tls", nullTls));
    }

    @MethodSource
    @ParameterizedTest
    void constructorArgsMustBeNonNull(ThrowableAssert.ThrowingCallable callable) {
        assertThatThrownBy(callable).isInstanceOf(NullPointerException.class);
    }

}
