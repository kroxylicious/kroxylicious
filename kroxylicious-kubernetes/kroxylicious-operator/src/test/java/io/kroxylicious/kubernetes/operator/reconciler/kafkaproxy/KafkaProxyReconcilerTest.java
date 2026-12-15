/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.javaoperatorsdk.operator.OperatorException;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.dependent.managed.ManagedWorkflowAndDependentResourceContext;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancerBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.ProxyProtocol;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.TlsBuilder;
import io.kroxylicious.kubernetes.operator.Annotations;
import io.kroxylicious.kubernetes.operator.InvalidResourceException;
import io.kroxylicious.kubernetes.operator.SecureConfigInterpolator;
import io.kroxylicious.kubernetes.operator.StaleReferentStatusException;
import io.kroxylicious.kubernetes.operator.StatusFactory;
import io.kroxylicious.kubernetes.operator.TestPortConstants;
import io.kroxylicious.kubernetes.operator.checkers.AbsentSpecDeprecationChecker;
import io.kroxylicious.kubernetes.operator.checkers.DeprecationCheckContext;
import io.kroxylicious.kubernetes.operator.checkers.DeprecationChecker;
import io.kroxylicious.kubernetes.operator.model.networking.LoadBalancerClusterIngressNetworkingModel;
import io.kroxylicious.kubernetes.operator.model.networking.SharedSniContainerPort;
import io.kroxylicious.proxy.config.ProxyProtocolMode;
import io.kroxylicious.testing.operator.assertj.AssertFactory;
import io.kroxylicious.testing.operator.assertj.OperatorAssertions;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

class KafkaProxyReconcilerTest {

    public static final Clock TEST_CLOCK = Clock.fixed(Instant.EPOCH, ZoneId.of("Z"));
    private static final String DEPRECATION_SPEC_MESSAGE = "No spec, please add an empty one. Support for spec-less KafkaProxy resources is deprecated and will be removed in a future release.";

    @Mock(strictness = Mock.Strictness.LENIENT)
    Context<KafkaProxy> reconcilerContext;

    @Mock
    ManagedWorkflowAndDependentResourceContext workdflowContext;

    private AutoCloseable closeable;

    @BeforeEach
    void openMocks() {
        closeable = MockitoAnnotations.openMocks(this);
        when(reconcilerContext.managedWorkflowAndDependentResourceContext()).thenReturn(workdflowContext);
    }

    @AfterEach
    void releaseMocks() throws Exception {
        closeable.close();
    }

    @Test
    void successfulInitialReconciliationShouldResultInReadyTrueCondition() {
        // Given
        // @formatter:off
        long generation = 42L;
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withUid(UUID.randomUUID().toString())
                    .withName("my-proxy")
                .endMetadata()
                .build();
        // @formatter:on

        // When
        var updateControl = newKafkaProxyReconciler(TEST_CLOCK).reconcile(primary, reconcilerContext);

        // Then
        assertThat(updateControl.isPatchStatus()).isTrue();
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .conditionList()
                .containsOnlyTypes(Condition.Type.Ready, Condition.Type.DeprecationWarning)
                .singleOfType(Condition.Type.Ready)
                .isReadyTrue();
        assertThat(updateControl.isPatchResource()).isFalse();
        assertThat(updateControl.getResource().get())
                .satisfies(kp -> OperatorAssertions.assertThat(kp).doesNotHaveAnnotation(Annotations.REFERENT_CHECKSUM_ANNOTATION_KEY));
    }

    @Test
    void failedInitialReconciliationShouldResultInReadyTrueCondition() {
        // Given
        // @formatter:off
        long generation = 42L;
        var proxy = new KafkaProxyBuilder()
                .withNewMetadata()
                .withGeneration(generation)
                .withName("my-proxy")
                .endMetadata()
                .build();
        // @formatter:on

        // When
        var updateControl = newKafkaProxyReconciler(TEST_CLOCK)
                .updateErrorStatus(proxy, reconcilerContext, new InvalidResourceException("Resource was terrible"));

        // Then
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .singleCondition()
                .hasObservedGeneration(generation)
                .hasLastTransitionTime(TEST_CLOCK.instant())
                .hasType(Condition.Type.Ready)
                .hasStatus(Condition.Status.UNKNOWN)
                .hasReason(InvalidResourceException.class.getName())
                .hasMessage("Resource was terrible");

    }

    @Test
    void remainInReadyTrueShouldRetainTransitionTime() {
        // Given
        long generation = 42L;
        // @formatter:off
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withUid(UUID.randomUUID().toString())
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.TRUE)
                        .withObservedGeneration(generation)
                        .withMessage("")
                        .withReason("")
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on

        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime).reconcile(primary, reconcilerContext);

        // Then
        assertThat(updateControl.isPatchStatus()).isTrue();
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .conditionList()
                .containsOnlyTypes(Condition.Type.Ready, Condition.Type.DeprecationWarning)
                .singleOfType(Condition.Type.Ready)
                .isReadyTrue();
    }

    @Test
    void transitionToReadyUnknownShouldChangeTransitionTime() {
        // Given
        long generation = 42L;
        // @formatter:off
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withObservedGeneration(generation)
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.TRUE)
                        .withObservedGeneration(generation)
                        .withMessage("")
                        .withReason("")
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime)
                .updateErrorStatus(primary, reconcilerContext, new InvalidResourceException("Resource was terrible"));

        // Then
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .singleCondition()
                .hasObservedGeneration(generation)
                .hasLastTransitionTime(reconciliationTime.instant())
                .hasType(Condition.Type.Ready)
                .hasStatus(Condition.Status.UNKNOWN)
                .hasReason(InvalidResourceException.class.getName())
                .hasMessage("Resource was terrible");
    }

    @Test
    void remainInReadyUnknownShouldRetainTransitionTime() {
        // Given
        long generation = 42L;
        // @formatter:off
        Instant originalInstant = TEST_CLOCK.instant();
        var primary = new KafkaProxyBuilder()
                 .withNewMetadata()
                    .withGeneration(generation)
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.UNKNOWN)
                        .withObservedGeneration(generation)
                        .withMessage("Resource was terrible")
                        .withReason(InvalidResourceException.class.getSimpleName())
                        .withLastTransitionTime(originalInstant)
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime)
                .updateErrorStatus(primary, reconcilerContext, new InvalidResourceException("Resource was terrible"));

        // Then
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());

        statusAssert.hasObservedGeneration(generation)
                .singleCondition()
                .hasObservedGeneration(generation)
                .hasLastTransitionTime(originalInstant)
                .hasType(Condition.Type.Ready)
                .hasStatus(Condition.Status.UNKNOWN)
                .hasReason(InvalidResourceException.class.getName())
                .hasMessage("Resource was terrible");
    }

    @Test
    void staleReferentStatusExceptionResultsInNoStatusUpdate() {
        // Given
        long generation = 42L;
        // @formatter:off
        Instant originalInstant = TEST_CLOCK.instant();
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.UNKNOWN)
                        .withObservedGeneration(generation)
                        .withMessage("Resource was terrible")
                        .withReason(InvalidResourceException.class.getSimpleName())
                        .withLastTransitionTime(originalInstant)
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime)
                .updateErrorStatus(primary, reconcilerContext, new StaleReferentStatusException("stale virtualcluster status"));

        // Then
        assertThat(updateControl.getResource()).isEmpty();
    }

    @Test
    void staleReferentStatusExceptionCausingOperatorExceptionResultsInNoStatusUpdate() {
        // Given
        long generation = 42L;
        // @formatter:off
        Instant originalInstant = TEST_CLOCK.instant();
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.UNKNOWN)
                        .withObservedGeneration(generation)
                        .withMessage("Resource was terrible")
                        .withReason(InvalidResourceException.class.getSimpleName())
                        .withLastTransitionTime(originalInstant)
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime)
                .updateErrorStatus(primary, reconcilerContext, new OperatorException(new StaleReferentStatusException("stale virtualcluster status")));

        // Then
        assertThat(updateControl.getResource()).isEmpty();
    }

    @Test
    void transitionToReadyTrueShouldChangeTransitionTime() {
        // Given
        long generation = 42L;
        // @formatter:off
        var proxy = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withUid(UUID.randomUUID().toString())
                    .withName("my-proxy")
                .endMetadata()
                .withNewStatus()
                    .addNewCondition()
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.FALSE)
                        .withMessage("Resource was terrible")
                        .withReason(InvalidResourceException.class.getSimpleName())
                        .withObservedGeneration(generation)
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime).reconcile(proxy, reconcilerContext);

        // Then
        assertThat(updateControl.isPatchStatus()).isTrue();
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .conditionList()
                .containsOnlyTypes(Condition.Type.Ready, Condition.Type.DeprecationWarning)
                .singleOfType(Condition.Type.Ready)
                .isReadyTrue();
    }

    @Test
    void transitionToReadyFalseShouldChangeTransitionTime2() {
        // Given
        long generation = 42L;
        // @formatter:off
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withUid(UUID.randomUUID().toString())
                    .withName("my-proxy")
                    .withNamespace("my-ns")
                .endMetadata()
                .withNewSpec()
                .endSpec()
                .withNewStatus()
                    .addNewCondition()
                        .withObservedGeneration(generation)
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.TRUE)
                        .withObservedGeneration(generation)
                        .withMessage("")
                        .withReason("")
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));
        doReturn(workdflowContext).when(reconcilerContext).managedWorkflowAndDependentResourceContext();
        doReturn(Set.of(new VirtualKafkaClusterBuilder().withNewMetadata().withName("my-cluster").withNamespace("my-ns").endMetadata().withNewSpec().withNewProxyRef()
                .withName("my-proxy").endProxyRef().endSpec().build())).when(reconcilerContext).getSecondaryResources(VirtualKafkaCluster.class);

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime).reconcile(primary, reconcilerContext);

        // Then
        assertThat(updateControl.isPatchStatus()).isTrue();
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .conditionList()
                .containsOnlyTypes(Condition.Type.Ready)
                .singleOfType(Condition.Type.Ready)
                .isReadyTrue();
    }

    private static KafkaProxyReconciler newKafkaProxyReconciler(Clock reconciliationTime) {
        return new KafkaProxyReconciler(reconciliationTime, SecureConfigInterpolator.DEFAULT_INTERPOLATOR);
    }

    @Test
    void shouldIncludeReadyReplicaCountInStatus() {
        // Given
        //@formatter:off
        KafkaProxy proxy = proxyBuilder("proxy")
                .withNewSpec()
                    .withReplicas(3)
                .endSpec()
                .build();
        //@formatter:on

        //@formatter:off
        var deployment = new DeploymentBuilder()
                .withNewMetadata()
                    .withName("deployment")
                .endMetadata()
                .withNewStatus()
                    .withReplicas(3)
                    .withReadyReplicas(2)
                .endStatus()
                .build();
        //@formatter:on

        when(reconcilerContext.getSecondaryResource(Deployment.class, KafkaProxyReconciler.DEPLOYMENT_DEP)).thenReturn(Optional.of(deployment));

        // When
        UpdateControl<KafkaProxy> updateControl = newKafkaProxyReconciler(TEST_CLOCK).reconcile(proxy, reconcilerContext);

        // Then
        assertThat(updateControl).isNotNull()
                .extracting(UpdateControl::getResource, InstanceOfAssertFactories.OPTIONAL)
                .isPresent()
                .get(InstanceOfAssertFactories.type(KafkaProxy.class))
                .satisfies(kp -> {
                    assertThat(kp).isNotNull();
                    assertThat(kp.getStatus())
                            .isNotNull()
                            .extracting(KafkaProxyStatus::getReplicas)
                            .isEqualTo(2);
                });
    }

    @Test
    void shouldHandleDeploymentWithoutStatus() {
        // Given
        //@formatter:off
        KafkaProxy proxy = proxyBuilder("proxy")
                .withNewSpec()
                    .withReplicas(3)
                .endSpec()
                .build();
        //@formatter:on

        //@formatter:off
        var deployment = new DeploymentBuilder()
                .withNewMetadata()
                    .withName("deployment")
                .endMetadata()
                .build();
        //@formatter:on

        when(reconcilerContext.getSecondaryResource(Deployment.class, KafkaProxyReconciler.DEPLOYMENT_DEP)).thenReturn(Optional.of(deployment));

        // When
        UpdateControl<KafkaProxy> updateControl = newKafkaProxyReconciler(TEST_CLOCK).reconcile(proxy, reconcilerContext);

        // Then
        assertThat(updateControl).isNotNull()
                .extracting(UpdateControl::getResource, InstanceOfAssertFactories.OPTIONAL)
                .isPresent()
                .get(InstanceOfAssertFactories.type(KafkaProxy.class))
                .satisfies(kp -> {
                    assertThat(kp).isNotNull();
                    assertThat(kp.getStatus())
                            .isNotNull()
                            .extracting(KafkaProxyStatus::getReplicas)
                            .isEqualTo(0); // No status implies no replicas running
                });
    }

    @Test
    void shouldHandleMissingDeployment() {
        // Given
        //@formatter:off
        KafkaProxy proxy = proxyBuilder("proxy")
                .withNewSpec()
                    .withReplicas(3)
                .endSpec()
                .build();
        //@formatter:on

        when(reconcilerContext.getSecondaryResource(Deployment.class, KafkaProxyReconciler.DEPLOYMENT_DEP)).thenReturn(Optional.empty());

        // When
        UpdateControl<KafkaProxy> updateControl = newKafkaProxyReconciler(TEST_CLOCK).reconcile(proxy, reconcilerContext);

        // Then
        assertThat(updateControl).isNotNull()
                .extracting(UpdateControl::getResource, InstanceOfAssertFactories.OPTIONAL)
                .isPresent()
                .get(InstanceOfAssertFactories.type(KafkaProxy.class))
                .satisfies(kp -> {
                    assertThat(kp).isNotNull();
                    assertThat(kp.getStatus())
                            .isNotNull()
                            .extracting(KafkaProxyStatus::getReplicas)
                            .isEqualTo(0); // No status implies no replicas running
                });
    }

    static Stream<Arguments> absentSourceScenarios() {
        return Stream.of(
                Arguments.argumentSet("absent spec",
                        proxyBuilder("proxy").editMetadata().withNamespace("ns").withUid(UUID.randomUUID().toString()).endMetadata().withSpec(null).build(),
                        true),
                Arguments.argumentSet("spec present",
                        proxyBuilder("proxy").editMetadata().withNamespace("ns").withUid(UUID.randomUUID().toString()).endMetadata().withNewSpec().endSpec().build(),
                        false));
    }

    @ParameterizedTest
    @MethodSource("absentSourceScenarios")
    void shouldWarnAboutAbsentSpec(KafkaProxy proxy, boolean warnExpected) {
        // Given
        var statusFactory = new KafkaProxyStatusFactory(Objects.requireNonNull(TEST_CLOCK));
        List<DeprecationChecker<KafkaProxySpec, KafkaProxyStatus, KafkaProxy, StatusFactory<KafkaProxy>>> deprecationCheckers = List.of(
                new AbsentSpecDeprecationChecker());
        // Need to be explicit with the type here to stop SonarQube from complaining
        DeprecationCheckContext<KafkaProxySpec, KafkaProxyStatus, KafkaProxy, StatusFactory<KafkaProxy>> deprecationCheckContext = new DeprecationCheckContext<>(proxy,
                statusFactory);

        // When
        deprecationCheckers.forEach(checker -> checker.check(deprecationCheckContext));
        // Then

        if (warnExpected) {
            assertThat(deprecationCheckContext.conditions()).hasSize(1).allSatisfy(condition -> {
                assertThat(condition.getType()).isEqualTo(Condition.Type.DeprecationWarning);
                assertThat(condition.getStatus()).isEqualTo(Condition.Status.TRUE);
                assertThat(condition.getReason()).isEqualTo(Condition.Type.DeprecationWarning.name());
                assertThat(condition.getMessage()).isEqualTo(DEPRECATION_SPEC_MESSAGE);
            });
        }
        else {
            assertThat(deprecationCheckContext.conditions()).isEmpty();
        }
    }

    @Test
    void shouldRemoveDeprecationWarningWhenSpecIsAdded() {
        // Given
        long generation = 42L;
        // @formatter:off
        var primary = new KafkaProxyBuilder()
                .withNewMetadata()
                    .withGeneration(generation)
                    .withName("my-proxy")
                .endMetadata()
                .withNewSpec()
                .endSpec()
                .withNewStatus()
                    .addNewCondition()
                        .withObservedGeneration(generation)
                        .withType(Condition.Type.DeprecationWarning)
                        .withStatus(Condition.Status.TRUE)
                        .withReason(Condition.Type.DeprecationWarning.name())
                        .withMessage(DEPRECATION_SPEC_MESSAGE)
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                    .addNewCondition()
                        .withObservedGeneration(generation)
                        .withType(Condition.Type.Ready)
                        .withStatus(Condition.Status.TRUE)
                        .withMessage("")
                        .withReason("")
                        .withLastTransitionTime(TEST_CLOCK.instant())
                    .endCondition()
                .endStatus()
                .build();
        // @formatter:on
        Clock reconciliationTime = Clock.offset(TEST_CLOCK, Duration.ofSeconds(1));

        // When
        var updateControl = newKafkaProxyReconciler(reconciliationTime).reconcile(primary, reconcilerContext);

        // Then
        assertThat(updateControl.isPatchStatus()).isTrue();
        var statusAssert = assertThat(updateControl.getResource())
                .isNotEmpty().get()
                .extracting(KafkaProxy::getStatus, AssertFactory.status());
        statusAssert.hasObservedGeneration(generation)
                .conditionList()
                .containsOnlyTypes(Condition.Type.Ready);
    }

    private static KafkaProxyBuilder proxyBuilder(String name) {
        return new KafkaProxyBuilder().withNewMetadata().withName(name).endMetadata();
    }

    static Stream<Arguments> proxyProtocolConfigProvider() {
        return Stream.of(
                Arguments.of(ProxyProtocol.Mode.REQUIRED,
                        ProxyProtocolMode.REQUIRED,
                        new SharedSniContainerPort(TestPortConstants.PROXY_PROTOCOL_SNI_PORT, TestPortConstants.PROXY_PROTOCOL_SNI_PORT_NAME)),
                Arguments.of(ProxyProtocol.Mode.FORBIDDEN,
                        ProxyProtocolMode.FORBIDDEN,
                        new SharedSniContainerPort(TestPortConstants.PLAIN_SNI_PORT, TestPortConstants.PLAIN_SNI_PORT_NAME)),
                Arguments.of(null, null,
                        new SharedSniContainerPort(TestPortConstants.PLAIN_SNI_PORT, TestPortConstants.PLAIN_SNI_PORT_NAME)));
    }

    @ParameterizedTest
    @MethodSource("proxyProtocolConfigProvider")
    void buildVirtualClusterGatewayConvertsProxyProtocolModeCorrectly(
                                                                      @Nullable ProxyProtocol.Mode kubeMode,
                                                                      @Nullable ProxyProtocolMode runtimeMode,
                                                                      SharedSniContainerPort sharedSniPort) {
        // Given
        var lbBuilder = new LoadBalancerBuilder()
                .withBootstrapAddress("bootstrap.kafka")
                .withAdvertisedBrokerAddressPattern("$(nodeId)-broker.kafka");
        if (kubeMode != null) {
            lbBuilder.withNewProxyProtocol().withMode(kubeMode).endProxyProtocol();
        }
        var loadBalancer = lbBuilder.build();

        var ingress = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName("test-ingress").withNamespace("test-ns").endMetadata()
                .withNewSpec().withLoadBalancer(loadBalancer).endSpec()
                .build();

        var tls = new TlsBuilder()
                .withNewCertificateRef().withName("cert").endCertificateRef()
                .build();

        var cluster = new VirtualKafkaClusterBuilder()
                .withNewMetadata().withName("test-cluster").withNamespace("test-ns").endMetadata()
                .build();

        var networkingModel = new LoadBalancerClusterIngressNetworkingModel(
                cluster, ingress, loadBalancer, tls, sharedSniPort);

        // When
        var result = KafkaProxyReconciler.buildVirtualClusterGateway(networkingModel);

        // Then
        var gateway = result.fragment();
        if (runtimeMode != null) {
            assertThat(gateway.proxyProtocol()).isNotNull();
            assertThat(gateway.proxyProtocol().mode()).isEqualTo(runtimeMode);
        }
        else {
            assertThat(gateway.proxyProtocol()).isNull();
        }
    }

}
