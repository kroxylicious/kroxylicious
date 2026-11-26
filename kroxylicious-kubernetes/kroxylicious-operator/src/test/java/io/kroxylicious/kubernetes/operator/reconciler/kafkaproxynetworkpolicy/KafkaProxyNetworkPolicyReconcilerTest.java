/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeerBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.openshift.api.model.Route;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ErrorStatusUpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.common.ConditionBuilder;
import io.kroxylicious.kubernetes.api.common.FilterRefBuilder;
import io.kroxylicious.kubernetes.api.common.Protocol;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressSpecBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;
import io.kroxylicious.kubernetes.operator.informer.SharedInformerManager;
import io.kroxylicious.testing.operator.assertj.AssertFactory;
import io.kroxylicious.testing.operator.assertj.ConditionListAssert;
import io.kroxylicious.testing.operator.assertj.KafkaProxyNetworkPolicyIngressAssert;
import io.kroxylicious.testing.operator.assertj.OperatorAssertions;

import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.ALL_PROXY_FILTERS_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.ALL_PROXY_SERVICES_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.FILTER_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.INGRESS_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.POLICIES_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.PROXY_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.SERVICE_EVENT_SOURCE_NAME;
import static io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler.VIRTUAL_KAFKA_CLUSTERS_EVENT_SOURCE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaProxyNetworkPolicyReconcilerTest {

    private static final Clock TEST_CLOCK = Clock.fixed(Instant.EPOCH, ZoneId.of("Z"));
    private static final String NAMESPACE = "test-ns";
    private static final long GENERATION = 7L;
    private static final String PROXY_NAME = "my-proxy";

    private KafkaProxyNetworkPolicyReconciler reconciler;

    @BeforeEach
    void setUp() {
        reconciler = new KafkaProxyNetworkPolicyReconciler(TEST_CLOCK, mock(SharedInformerManager.class));
    }

    @Test
    void shouldSetResolvedRefsToUnknownOnError() {
        // Given
        KafkaProxyNetworkPolicy policy = new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName("policy").withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .build();

        // When
        ErrorStatusUpdateControl<KafkaProxyNetworkPolicy> update = reconciler.updateErrorStatus(policy, mock(Context.class), new RuntimeException("Boom!"));

        // Then
        assertThat(update.getResource()).isPresent();
        OperatorAssertions.assertThat(update.getResource().get().getStatus())
                .hasObservedGenerationInSyncWithMetadataOf(policy)
                .conditionList()
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsUnknown("java.lang.RuntimeException", "Boom!")
                .hasLastTransitionTime(TEST_CLOCK.instant());
    }

    @Test
    void shouldReportMissingProxy() {
        // Given
        KafkaProxyNetworkPolicy policy = policy("policy", PROXY_NAME);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context().build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND, "KafkaProxy 'my-proxy' for spec.kafkaProxy.proxyRef.name not found");
        conditions(status)
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, "Other conditions prevent the resource being acceptable.");
    }

    @Test
    void shouldAcceptPolicyWithNoTargets() {
        // Given
        KafkaProxyNetworkPolicy policy = policy("policy", PROXY_NAME);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context().proxy(proxy(PROXY_NAME)).build());

        // Then
        conditions(status).singleOfType(Condition.Type.ResolvedRefs).isResolvedRefsTrue();
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        assertThat(status.getKafkaProxyIngresses()).isEmpty();
        assertThat(status.getKafkaServices()).isEmpty();
        assertThat(status.getKafkaProtocolFilters()).isEmpty();
    }

    @Test
    void shouldReportMissingDeclaredIngressAndWritePerEntryStatus() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "missing-ingress", List.of());

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context().proxy(proxy(PROXY_NAME)).build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND,
                        "The KafkaProxyIngress 'missing-ingress' referenced by spec.kafkaProxyIngresses[0].ingressRef.name was not found");
        KafkaProxyNetworkPolicyIngressAssert entry = assertThat(status.getKafkaProxyIngresses())
                .singleElement(AssertFactory.kafkaProxyNetworkPolicyIngress());
        entry.hasIngressRefName("missing-ingress");
        entry.conditionList()
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND,
                        "The KafkaProxyIngress 'missing-ingress' referenced by spec.kafkaProxyIngresses[0].ingressRef.name was not found");
        entry.conditionList()
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, "Other conditions prevent the resource being acceptable.");
    }

    @Test
    void shouldReportIngressWhoseResolvedRefsIsFalse() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("ingress", PROXY_NAME, false);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "ingress", List.of());
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                        "The KafkaProxyIngress 'ingress' referenced by spec.kafkaProxyIngresses[0].ingressRef.name lacks ResolvedRefs condition with Status:True");
    }

    @Test
    void shouldReportIngressBelongingToAnotherProxy() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("ingress", "other-proxy", true);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "ingress", List.of());
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                        "The KafkaProxyIngress 'ingress' referenced by spec.kafkaProxyIngresses[0].ingressRef.name does not have the same proxy ('other-proxy') as this policy ('my-proxy')");
    }

    @Test
    void shouldReportConsistentStatusWhenProxyMissingDespiteResolvableIngress() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("ingress", PROXY_NAME, true);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "ingress", List.of());
        ContextStub context = context().declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND, "KafkaProxy 'my-proxy' for spec.kafkaProxy.proxyRef.name not found");
        KafkaProxyNetworkPolicyIngressAssert entry = assertThat(status.getKafkaProxyIngresses())
                .singleElement(AssertFactory.kafkaProxyNetworkPolicyIngress());
        entry.conditionList()
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND, "KafkaProxy 'my-proxy' for spec.kafkaProxy.proxyRef.name not found");
        entry.conditionList()
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, "Other conditions prevent the resource being acceptable.");
    }

    @Test
    void shouldReportServiceNotReachableViaVirtualKafkaCluster() {
        // Given
        KafkaService service = bootstrapService("service", true);
        KafkaProxyNetworkPolicy policy = policyWithService("policy", PROXY_NAME, "service");
        ContextStub context = context()
                .proxy(proxy(PROXY_NAME))
                .declaredServices(service)
                .allProxyServices(service);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                        "The KafkaService 'service' referenced by spec.kafkaServices[0].serviceRef.name is not reachable via a VirtualKafkaCluster of KafkaProxy 'my-proxy'");
    }

    @Test
    void shouldAcceptReachableService() {
        // Given
        KafkaService service = bootstrapService("service", true);
        VirtualKafkaCluster cluster = cluster(PROXY_NAME, "service");
        KafkaProxyNetworkPolicy policy = policyWithService("policy", PROXY_NAME, "service");
        ContextStub context = context()
                .proxy(proxy(PROXY_NAME))
                .declaredServices(service)
                .allProxyServices(service)
                .clusters(cluster);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.ResolvedRefs).isResolvedRefsTrue();
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        assertThat(status.getKafkaServices()).singleElement().satisfies(entry -> {
            assertThat(entry.getServiceRef().getName()).isEqualTo("service");
            ConditionListAssert.assertThat(entry.getConditions()).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        });
    }

    @Test
    void shouldReportMissingDeclaredFilter() {
        // Given
        KafkaProxyNetworkPolicy policy = policyWithFilter("policy", PROXY_NAME, "missing-filter");

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context().proxy(proxy(PROXY_NAME)).build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.ResolvedRefs)
                .isResolvedRefsFalse(Condition.REASON_REFS_NOT_FOUND,
                        "The KafkaProtocolFilter 'missing-filter' referenced by spec.kafkaProtocolFilters[0].filterRef.name was not found");
    }

    @Test
    void shouldAcceptFilterReachableViaCluster() {
        // Given
        KafkaProtocolFilter filter = filter("filter", true);
        VirtualKafkaCluster cluster = cluster(PROXY_NAME, "service", "filter");
        KafkaProxyNetworkPolicy policy = policyWithFilter("policy", PROXY_NAME, "filter");
        ContextStub context = context()
                .proxy(proxy(PROXY_NAME))
                .declaredFilters(filter)
                .allProxyFilters(filter)
                .clusters(cluster);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.ResolvedRefs).isResolvedRefsTrue();
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        assertThat(status.getKafkaProtocolFilters()).singleElement().satisfies(entry -> {
            assertThat(entry.getFilterRef().getName()).isEqualTo("filter");
            ConditionListAssert.assertThat(entry.getConditions()).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        });
    }

    @Test
    void shouldResolveSharedServiceIndependentlyForEachProxy() {
        // Given
        KafkaService service = bootstrapService("shared-service", true);
        VirtualKafkaCluster cluster = cluster(PROXY_NAME, "shared-service");
        KafkaProxyNetworkPolicy policy = policyWithService("policy", PROXY_NAME, "shared-service");
        ContextStub context = context()
                .proxy(proxy(PROXY_NAME))
                .declaredServices(service)
                .allProxyServices(service)
                .clusters(cluster);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then - the shared service is not exclusive to one proxy
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
    }

    @Test
    void shouldListEveryMissingAttachedTarget() {
        // Given
        KafkaProxyIngress declared = clusterIpIngress("declared-ingress", PROXY_NAME, true);
        KafkaProxyIngress missingIngress = clusterIpIngress("missing-ingress", PROXY_NAME, true);
        KafkaService missingService = bootstrapService("missing-service", true);
        KafkaProtocolFilter missingFilter = filter("missing-filter", true);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "declared-ingress", List.of());
        ContextStub context = context()
                .proxy(proxy(PROXY_NAME))
                .declaredIngresses(declared)
                .allProxyIngresses(declared, missingIngress)
                .allProxyServices(missingService)
                .allProxyFilters(missingFilter);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INCOMPLETE,
                        "KafkaProtocolFilter 'missing-filter', KafkaProxyIngress 'missing-ingress', KafkaService 'missing-service' are attached to this proxy but have no entry in this KafkaProxyNetworkPolicy");
    }

    @Test
    void shouldRejectDuplicateIngressEntries() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("ingress", PROXY_NAME, true);
        KafkaProxyNetworkPolicy policy = new KafkaProxyNetworkPolicyBuilder(basePolicy("policy", PROXY_NAME).build())
                .editSpec()
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName("ingress").endIngressRef()
                .withAllowIngressFrom(List.of())
                .endKafkaProxyIngress()
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName("ingress").endIngressRef()
                .withAllowIngressFrom(List.of())
                .endKafkaProxyIngress()
                .endSpec()
                .build();
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status)
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "spec.kafkaProxyIngresses contains more than one entry for KafkaProxyIngress 'ingress'");
        assertThat(status.getKafkaProxyIngresses()).hasSize(2);
        status.getKafkaProxyIngresses().forEach(entry -> ConditionListAssert.assertThat(entry.getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, "spec contains more than one entry for KafkaProxyIngress 'ingress'"));
    }

    @Test
    void shouldSelectEarliestPolicyAndMarkLaterPolicyConflicting() {
        // Given
        KafkaProxyNetworkPolicy earlier = withCreationTimestamp(policy("earlier", PROXY_NAME), "2024-01-01T00:00:00Z");
        KafkaProxyNetworkPolicy later = withCreationTimestamp(policy("later", PROXY_NAME), "2024-01-02T00:00:00Z");
        ContextStub context = context().proxy(proxy(PROXY_NAME)).policies(earlier, later);

        // When
        KafkaProxyNetworkPolicyStatus earlierStatus = reconcileStatus(earlier, context.build());
        KafkaProxyNetworkPolicyStatus laterStatus = reconcileStatus(later, context.build());

        // Then
        conditions(earlierStatus).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        conditions(laterStatus)
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_CONFLICTING, "KafkaProxyNetworkPolicy 'earlier' is the effective policy for KafkaProxy 'my-proxy'");
    }

    @Test
    void shouldBreakCreationTimestampTieByPolicyName() {
        // Given
        KafkaProxyNetworkPolicy a = withCreationTimestamp(policy("a-policy", PROXY_NAME), "2024-01-01T00:00:00Z");
        KafkaProxyNetworkPolicy b = withCreationTimestamp(policy("b-policy", PROXY_NAME), "2024-01-01T00:00:00Z");
        ContextStub context = context().proxy(proxy(PROXY_NAME)).policies(a, b);

        // When
        KafkaProxyNetworkPolicyStatus bStatus = reconcileStatus(b, context.build());

        // Then
        conditions(bStatus)
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_CONFLICTING, "KafkaProxyNetworkPolicy 'a-policy' is the effective policy for KafkaProxy 'my-proxy'");
    }

    @Test
    void shouldRejectIpBlockOnClusterIpIngress() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("ingress", PROXY_NAME, true);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "ingress", List.of(ipBlock("203.0.113.0/24")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.clusterIP can only have rules using podSelector and/or namespaceSelector.");
        ConditionListAssert.assertThat(status.getKafkaProxyIngresses().get(0).getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.clusterIP can only have rules using podSelector and/or namespaceSelector.");
    }

    @Test
    void shouldRejectSelectorsOnLoadBalancerAndRequireLocalExternalTrafficPolicy() {
        // Given
        KafkaProxyIngress selectorPeerIngress = loadBalancerIngress("selector-ingress", PROXY_NAME, Service.ExternalTrafficPolicy.LOCAL);
        KafkaProxyNetworkPolicy selectorPolicy = policyWithIngress("selector-policy", PROXY_NAME, "selector-ingress", List.of(namespacePeer()));
        ContextStub selectorContext = context().proxy(proxy(PROXY_NAME)).declaredIngresses(selectorPeerIngress).allProxyIngresses(selectorPeerIngress);

        KafkaProxyIngress clusterPolicyIngress = loadBalancerIngress("cluster-policy-ingress", PROXY_NAME, Service.ExternalTrafficPolicy.CLUSTER);
        KafkaProxyNetworkPolicy ipBlockPolicy = policyWithIngress("ipblock-policy", PROXY_NAME, "cluster-policy-ingress", List.of(ipBlock("203.0.113.0/24")));
        ContextStub ipBlockContext = context().proxy(proxy(PROXY_NAME)).declaredIngresses(clusterPolicyIngress).allProxyIngresses(clusterPolicyIngress);

        // When
        KafkaProxyNetworkPolicyStatus selectorStatus = reconcileStatus(selectorPolicy, selectorContext.build());
        KafkaProxyNetworkPolicyStatus ipBlockStatus = reconcileStatus(ipBlockPolicy, ipBlockContext.build());

        // Then
        conditions(selectorStatus).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer can only have rules using ipBlock.");
        conditions(ipBlockStatus).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "The KafkaProxyIngress 'cluster-policy-ingress' uses spec.loadBalancer with ipBlock rules, but its externalTrafficPolicy is not Local, so the client's real source address would not be preserved.");
    }

    @Test
    void shouldRejectIpBlockExceptOnLoadBalancerIngress() {
        // Given
        KafkaProxyIngress ingress = loadBalancerIngress("lb-ingress", PROXY_NAME, Service.ExternalTrafficPolicy.LOCAL);
        NetworkPolicyPeer withExcept = new NetworkPolicyPeerBuilder()
                .withNewIpBlock()
                .withCidr("203.0.113.0/24")
                .withExcept(List.of("203.0.113.128/25"))
                .endIpBlock()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "lb-ingress", List.of(withExcept));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer cannot use ipBlock.except.");
        ConditionListAssert.assertThat(status.getKafkaProxyIngresses().get(0).getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.loadBalancer cannot use ipBlock.except.");
    }

    @Test
    void shouldRejectSelectorsOnOpenShiftRouteIngress() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(namespacePeer()));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.openShiftRoute can only have rules using ipBlock.");
    }

    @Test
    void shouldAcceptIpBlockRulesOnOpenShiftRouteIngress() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(ipBlock("203.0.113.0/24")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
        ConditionListAssert.assertThat(status.getKafkaProxyIngresses().get(0).getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedTrue();
    }

    @Test
    void shouldIncludeADenyAllFallbackAliasConflictInTheIncompleteMessage() {
        // Given - the ingress has no entry, so the deny-all fallback applies
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME,
                Map.of("haproxy.router.openshift.io/ip_whitelist", "198.51.100.0/24"));
        KafkaProxyNetworkPolicy policy = policy("policy", PROXY_NAME);
        ContextStub context = context().proxy(proxy(PROXY_NAME)).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        String expectedMessage = ("KafkaProxyIngress 'route-ingress' is attached to this proxy but has no entry in this KafkaProxyNetworkPolicy. "
                + "The KafkaProxyIngress 'route-ingress' sets the haproxy.router.openshift.io/ip_whitelist annotation to '198.51.100.0/24', "
                + "which does not match the effective Route policy from defaultIngress: deny-all ('0.0.0.0/32'). "
                + "Remove the annotation or make it equivalent to the fallback policy.");
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INCOMPLETE, expectedMessage);
    }

    @Test
    void shouldRejectAnOpenShiftRouteEntryWhoseUserWhitelistDisagreesWithTheDeclaredPolicy() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME,
                Map.of("haproxy.router.openshift.io/ip_whitelist", "198.51.100.0/24"));
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(ipBlock("203.0.113.0/24")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        String expectedMessage = ("The KafkaProxyIngress 'route-ingress' sets the haproxy.router.openshift.io/ip_whitelist annotation to '198.51.100.0/24', "
                + "which does not match the allowlist declared by this KafkaProxyNetworkPolicy ('203.0.113.0/24'). "
                + "Remove the annotation or make it equivalent to the declared allowIngressFrom.");
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, expectedMessage);
        ConditionListAssert.assertThat(status.getKafkaProxyIngresses().get(0).getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID, expectedMessage);
    }

    @Test
    void shouldAcceptAnOpenShiftRouteEntryWhoseUserAllowlistIsEquivalentToTheDeclaredPolicy() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME,
                Map.of("haproxy.router.openshift.io/ip_allowlist", "203.0.113.0/24 198.51.100.10"));
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress",
                List.of(ipBlock("203.0.113.0/24"), ipBlock("198.51.100.10/32")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted).isAcceptedTrue();
    }

    @Test
    void shouldRejectOpenShiftRouteIngressWhenTheRouteApiIsNotSupported() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(ipBlock("203.0.113.0/24")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress)
                .supportsOpenShiftRoutes(false);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "The Kubernetes API server does not support the OpenShift Route API, so a KafkaProxyNetworkPolicy cannot target the spec.openShiftRoute KafkaProxyIngress 'route-ingress'.");
        ConditionListAssert.assertThat(status.getKafkaProxyIngresses().get(0).getConditions())
                .singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "The Kubernetes API server does not support the OpenShift Route API, so a KafkaProxyNetworkPolicy cannot target the spec.openShiftRoute KafkaProxyIngress 'route-ingress'.");
    }

    @Test
    void shouldRejectIpBlockExceptOnOpenShiftRouteIngress() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME);
        NetworkPolicyPeer withExcept = new NetworkPolicyPeerBuilder()
                .withNewIpBlock()
                .withCidr("203.0.113.0/24")
                .withExcept(List.of("203.0.113.128/25"))
                .endIpBlock()
                .build();
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(withExcept));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "A KafkaProxyNetworkPolicy targeting a KafkaProxyIngress with spec.openShiftRoute cannot use ipBlock.except.");
    }

    @Test
    void shouldRejectInvalidCidrOnOpenShiftRouteIngress() {
        // Given
        KafkaProxyIngress ingress = routeIngress("route-ingress", PROXY_NAME);
        KafkaProxyNetworkPolicy policy = policyWithIngress("policy", PROXY_NAME, "route-ingress", List.of(ipBlock("not-a-cidr")));
        ContextStub context = context().proxy(proxy(PROXY_NAME)).declaredIngresses(ingress).allProxyIngresses(ingress);

        // When
        KafkaProxyNetworkPolicyStatus status = reconcileStatus(policy, context.build());

        // Then
        conditions(status).singleOfType(Condition.Type.Accepted)
                .isAcceptedFalse(Condition.REASON_INVALID,
                        "The KafkaProxyNetworkPolicy contains an invalid CIDR 'not-a-cidr' for the spec.openShiftRoute KafkaProxyIngress 'route-ingress'.");
    }

    private KafkaProxyNetworkPolicyStatus reconcileStatus(KafkaProxyNetworkPolicy policy, Context<KafkaProxyNetworkPolicy> context) {
        UpdateControl<KafkaProxyNetworkPolicy> update = reconciler.reconcile(policy, context);
        assertThat(update.getResource()).isPresent();
        KafkaProxyNetworkPolicyStatus status = update.getResource().get().getStatus();
        assertThat(status).isNotNull();
        assertThat(status.getObservedGeneration()).isEqualTo(GENERATION);
        return status;
    }

    private static ConditionListAssert conditions(KafkaProxyNetworkPolicyStatus status) {
        return ConditionListAssert.assertThat(status.getConditions());
    }

    private static KafkaProxyNetworkPolicy policy(String name, String proxyName) {
        return basePolicy(name, proxyName).build();
    }

    private static KafkaProxyNetworkPolicyBuilder basePolicy(String name, String proxyName) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(NAMESPACE)
                .withGeneration(GENERATION)
                .withCreationTimestamp("2024-01-01T00:00:00Z")
                .endMetadata()
                .withNewSpec()
                .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .withNewKafkaProxy()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withAllowEgressToClusterDns(false)
                .withAllowIngressForMetrics(List.of())
                .endKafkaProxy()
                .withKafkaProxyIngresses(List.of())
                .withKafkaServices(List.of())
                .withKafkaProtocolFilters(List.of())
                .endSpec();
    }

    private static KafkaProxyNetworkPolicy withCreationTimestamp(KafkaProxyNetworkPolicy policy, String creationTimestamp) {
        return new KafkaProxyNetworkPolicyBuilder(policy)
                .editMetadata()
                .withCreationTimestamp(creationTimestamp)
                .endMetadata()
                .build();
    }

    private static KafkaProxyNetworkPolicy policyWithIngress(String name, String proxyName, String ingressName, List<NetworkPolicyPeer> peers) {
        return new KafkaProxyNetworkPolicyBuilder(basePolicy(name, proxyName).build())
                .editSpec()
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName(ingressName).endIngressRef()
                .withAllowIngressFrom(peers)
                .endKafkaProxyIngress()
                .endSpec()
                .build();
    }

    private static KafkaProxyNetworkPolicy policyWithService(String name, String proxyName, String serviceName) {
        return new KafkaProxyNetworkPolicyBuilder(basePolicy(name, proxyName).build())
                .editSpec()
                .addNewKafkaService()
                .withNewServiceRef().withName(serviceName).endServiceRef()
                .endKafkaService()
                .endSpec()
                .build();
    }

    private static KafkaProxyNetworkPolicy policyWithFilter(String name, String proxyName, String filterName) {
        return new KafkaProxyNetworkPolicyBuilder(basePolicy(name, proxyName).build())
                .editSpec()
                .addNewKafkaProtocolFilter()
                .withNewFilterRef().withName(filterName).endFilterRef()
                .withAllowIngress(List.of())
                .withAllowEgress(List.of())
                .endKafkaProtocolFilter()
                .endSpec()
                .build();
    }

    private static KafkaProxy proxy(String name) {
        return new KafkaProxyBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .build();
    }

    private static KafkaProxyIngress clusterIpIngress(String name, String proxyName, boolean resolvedRefs) {
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewClusterIP().withProtocol(Protocol.TCP).endClusterIP()
                .endSpec();
        return withStatus(builder, resolvedRefs).build();
    }

    private static KafkaProxyIngress loadBalancerIngress(String name, String proxyName, Service.ExternalTrafficPolicy externalTrafficPolicy) {
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewLoadBalancer()
                .withAdvertisedBrokerAddressPattern("broker-$(nodeId).example.com")
                .withBootstrapAddress("bootstrap.example.com")
                .withNewService().withExternalTrafficPolicy(externalTrafficPolicy).endService()
                .endLoadBalancer()
                .endSpec();
        return withStatus(builder, true).build();
    }

    private static KafkaProxyIngress routeIngress(String name, String proxyName) {
        return routeIngress(name, proxyName, Map.of());
    }

    private static KafkaProxyIngress routeIngress(String name, String proxyName, Map<String, String> infrastructureAnnotations) {
        KafkaProxyIngressSpecBuilder specBuilder = new KafkaProxyIngressSpecBuilder()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewOpenShiftRoute()
                .endOpenShiftRoute();
        if (!infrastructureAnnotations.isEmpty()) {
            specBuilder.withNewInfrastructure().withAnnotations(infrastructureAnnotations).endInfrastructure();
        }
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .withSpec(specBuilder.build());
        return withStatus(builder, true).build();
    }

    private static KafkaProxyIngressBuilder withStatus(KafkaProxyIngressBuilder builder, boolean resolvedRefs) {
        List<Condition> conditions = new ArrayList<>();
        conditions.add(condition(Condition.Type.ResolvedRefs, resolvedRefs ? Condition.Status.TRUE : Condition.Status.FALSE));
        conditions.add(condition(Condition.Type.Accepted, resolvedRefs ? Condition.Status.TRUE : Condition.Status.FALSE));
        return builder.withNewStatus().withConditions(conditions).endStatus();
    }

    private static KafkaService bootstrapService(String name, boolean resolvedRefs) {
        KafkaServiceBuilder builder = new KafkaServiceBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .withNewSpec()
                .withBootstrapServers("bootstrap.example.com:9092")
                .endSpec();
        return withStatus(builder, resolvedRefs);
    }

    private static KafkaService withStatus(KafkaServiceBuilder builder, boolean resolvedRefs) {
        List<Condition> conditions = new ArrayList<>();
        conditions.add(condition(Condition.Type.ResolvedRefs, resolvedRefs ? Condition.Status.TRUE : Condition.Status.FALSE));
        return builder.withNewStatus().withConditions(conditions).endStatus().build();
    }

    private static KafkaProtocolFilter filter(String name, boolean resolvedRefs) {
        KafkaProtocolFilterBuilder builder = new KafkaProtocolFilterBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).withGeneration(GENERATION).endMetadata()
                .withNewSpec()
                .withType("RecordEncryption")
                .endSpec();
        List<Condition> conditions = new ArrayList<>();
        conditions.add(condition(Condition.Type.ResolvedRefs, resolvedRefs ? Condition.Status.TRUE : Condition.Status.FALSE));
        return builder.withNewStatus().withConditions(conditions).endStatus().build();
    }

    private static VirtualKafkaCluster cluster(String proxyName, String serviceName, String... filterNames) {
        VirtualKafkaClusterBuilder builder = new VirtualKafkaClusterBuilder()
                .withNewMetadata().withName("cluster-" + serviceName).withNamespace(NAMESPACE).endMetadata();
        var spec = builder.withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef();
        if (serviceName != null) {
            spec.withNewTargetKafkaServiceRef().withName(serviceName).endTargetKafkaServiceRef();
        }
        for (String filterName : filterNames) {
            spec.addToFilterRefs(new FilterRefBuilder().withName(filterName).build());
        }
        spec.endSpec();
        return builder.build();
    }

    private static Condition condition(Condition.Type type, Condition.Status status) {
        return new ConditionBuilder()
                .withType(type)
                .withStatus(status)
                .withLastTransitionTime(TEST_CLOCK.instant())
                .withObservedGeneration(GENERATION)
                .withReason("Test")
                .withMessage("")
                .build();
    }

    private static NetworkPolicyPeer ipBlock(String cidr) {
        return new NetworkPolicyPeerBuilder().withNewIpBlock().withCidr(cidr).endIpBlock().build();
    }

    private static NetworkPolicyPeer namespacePeer() {
        return new NetworkPolicyPeerBuilder().withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "client")).endNamespaceSelector()
                .build();
    }

    private static ContextStub context() {
        return new ContextStub();
    }

    private static final class ContextStub {

        private Optional<KafkaProxy> proxy = Optional.empty();
        private List<KafkaProxyIngress> declaredIngresses = List.of();
        private List<KafkaService> declaredServices = List.of();
        private List<KafkaProtocolFilter> declaredFilters = List.of();
        private List<KafkaProxyIngress> allProxyIngresses = List.of();
        private List<KafkaService> allProxyServices = List.of();
        private List<KafkaProtocolFilter> allProxyFilters = List.of();
        private List<VirtualKafkaCluster> clusters = List.of();
        private List<KafkaProxyNetworkPolicy> policies = List.of();
        private boolean supportsOpenShiftRoutes = true;

        ContextStub proxy(KafkaProxy proxy) {
            this.proxy = Optional.of(proxy);
            return this;
        }

        ContextStub supportsOpenShiftRoutes(boolean supported) {
            this.supportsOpenShiftRoutes = supported;
            return this;
        }

        ContextStub declaredIngresses(KafkaProxyIngress... ingresses) {
            this.declaredIngresses = List.of(ingresses);
            return this;
        }

        ContextStub declaredServices(KafkaService... services) {
            this.declaredServices = List.of(services);
            return this;
        }

        ContextStub declaredFilters(KafkaProtocolFilter... filters) {
            this.declaredFilters = List.of(filters);
            return this;
        }

        ContextStub allProxyIngresses(KafkaProxyIngress... ingresses) {
            this.allProxyIngresses = List.of(ingresses);
            return this;
        }

        ContextStub allProxyServices(KafkaService... services) {
            this.allProxyServices = List.of(services);
            return this;
        }

        ContextStub allProxyFilters(KafkaProtocolFilter... filters) {
            this.allProxyFilters = List.of(filters);
            return this;
        }

        ContextStub clusters(VirtualKafkaCluster... clusters) {
            this.clusters = List.of(clusters);
            return this;
        }

        ContextStub policies(KafkaProxyNetworkPolicy... policies) {
            this.policies = List.of(policies);
            return this;
        }

        @SuppressWarnings("unchecked")
        Context<KafkaProxyNetworkPolicy> build() {
            Context<KafkaProxyNetworkPolicy> context = mock(Context.class);
            KubernetesClient client = mock(KubernetesClient.class);
            when(client.supports(Route.class)).thenReturn(supportsOpenShiftRoutes);
            when(context.getClient()).thenReturn(client);
            when(context.getSecondaryResource(KafkaProxy.class, PROXY_EVENT_SOURCE_NAME)).thenReturn(proxy);
            when(context.getSecondaryResourcesAsStream(KafkaProxyIngress.class, INGRESS_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> declaredIngresses.stream());
            when(context.getSecondaryResourcesAsStream(KafkaService.class, SERVICE_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> declaredServices.stream());
            when(context.getSecondaryResourcesAsStream(KafkaProtocolFilter.class, FILTER_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> declaredFilters.stream());
            when(context.getSecondaryResourcesAsStream(KafkaProxyIngress.class, ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> allProxyIngresses.stream());
            when(context.getSecondaryResourcesAsStream(KafkaService.class, ALL_PROXY_SERVICES_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> allProxyServices.stream());
            when(context.getSecondaryResourcesAsStream(KafkaProtocolFilter.class, ALL_PROXY_FILTERS_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> allProxyFilters.stream());
            when(context.getSecondaryResourcesAsStream(VirtualKafkaCluster.class, VIRTUAL_KAFKA_CLUSTERS_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> clusters.stream());
            when(context.getSecondaryResourcesAsStream(KafkaProxyNetworkPolicy.class, POLICIES_EVENT_SOURCE_NAME))
                    .thenAnswer(invocation -> policies.stream());
            return context;
        }
    }
}
