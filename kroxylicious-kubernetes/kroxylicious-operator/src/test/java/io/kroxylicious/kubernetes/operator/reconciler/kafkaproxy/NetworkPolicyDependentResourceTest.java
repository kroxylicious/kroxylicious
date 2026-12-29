/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeerBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.openshift.api.model.Route;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.dependent.managed.DefaultManagedWorkflowAndDependentResourceContext;
import io.javaoperatorsdk.operator.processing.event.EventSourceRetriever;
import io.javaoperatorsdk.operator.processing.event.source.EventSource;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.common.ConditionBuilder;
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
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.Service;
import io.kroxylicious.kubernetes.operator.Annotations;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.model.ProxyModel;
import io.kroxylicious.kubernetes.operator.model.networking.ClusterIngressNetworkingModel;
import io.kroxylicious.kubernetes.operator.model.networking.ProxyNetworkingModel;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyConstants;
import io.kroxylicious.kubernetes.operator.networkpolicy.OpenShiftRouteIngressPolicyTarget;
import io.kroxylicious.kubernetes.operator.reconciler.virtualkafkacluster.VirtualKafkaClusterReconciler;
import io.kroxylicious.kubernetes.operator.resolver.ClusterResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.ProxyResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.ResolutionResult;

import static io.kroxylicious.kubernetes.operator.resolver.DependencyResolver.EMPTY_RESOLUTION_RESULT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NetworkPolicyDependentResourceTest {

    private static final String PROXY_NAME = "my-proxy";
    private static final String NAMESPACE = "my-ns";

    private final NetworkPolicyDependentResource dependentResource = new NetworkPolicyDependentResource();

    @Mock
    private Context<KafkaProxy> context;

    @Mock
    private KubernetesClient client;

    private KafkaProxy proxy;

    @BeforeEach
    void setUp() {
        proxy = new KafkaProxyBuilder()
                .withNewMetadata().withName(PROXY_NAME).withUid(PROXY_NAME + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec().endSpec()
                .build();
        lenient().when(context.getClient()).thenReturn(client);
    }

    @Test
    void shouldGenerateNothingWhenGenerationIsDisabled() {
        // Given
        initContext(KpnpAbsencePolicy.NO_NP, null, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired).isEmpty();
    }

    @Test
    void shouldGenerateNothingWhenGenerationIsDisabledEvenWithTargets() {
        // Given
        KafkaService service = kafkaService("my-service");
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), service, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, null, modelWith(List.of(cluster), List.of()));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired).isEmpty();
    }

    @Test
    void shouldGenerateAllowAllProxyPoliciesWhenNoPolicyExists() {
        // Given
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired).containsOnlyKeys("kafkaproxy-ingress." + PROXY_NAME, "kafkaproxy-egress." + PROXY_NAME);
        NetworkPolicy ingress = desired.get("kafkaproxy-ingress." + PROXY_NAME);
        assertThat(ingress.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).isNullOrEmpty();
            assertThat(rule.getPorts()).isNullOrEmpty();
        });
        NetworkPolicy egress = desired.get("kafkaproxy-egress." + PROXY_NAME);
        assertThat(egress.getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getTo()).isEmpty();
            assertThat(rule.getPorts()).isNullOrEmpty();
        });
    }

    @Test
    void shouldGenerateDenyAllProxyPoliciesWhenNoPolicyExists() {
        // Given
        initContext(KpnpAbsencePolicy.DENY_ALL, null, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired).containsOnlyKeys("kafkaproxy-ingress." + PROXY_NAME, "kafkaproxy-egress." + PROXY_NAME);
        assertThat(desired.get("kafkaproxy-ingress." + PROXY_NAME).getSpec().getIngress()).isEmpty();
        assertThat(desired.get("kafkaproxy-egress." + PROXY_NAME).getSpec().getEgress()).isEmpty();
    }

    @Test
    void shouldGenerateProxyPoliciesFromDeclaredRules() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(true, List.of(new NetworkPolicyIngressRuleBuilder()
                .withFrom(List.of(new NetworkPolicyPeerBuilder()
                        .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "prometheus")).endNamespaceSelector()
                        .build()))
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        NetworkPolicy ingress = desired.get("kafkaproxy-ingress." + PROXY_NAME);
        assertThat(ingress.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).singleElement().satisfies(peer -> {
                assertThat(peer.getNamespaceSelector().getMatchLabels())
                        .containsEntry("kubernetes.io/metadata.name", "prometheus");
            });
            assertThat(rule.getPorts()).singleElement().satisfies(port -> {
                assertThat(port.getProtocol()).isEqualTo("TCP");
                assertThat(port.getPort().getIntVal()).isEqualTo(9190);
            });
        });
        NetworkPolicy egress = desired.get("kafkaproxy-egress." + PROXY_NAME);
        assertThat(egress.getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getPorts()).extracting(port -> port.getProtocol() + ":" + port.getPort().getIntVal())
                    .containsExactlyInAnyOrder("UDP:53", "TCP:53");
        });
    }

    @Test
    void shouldUseVanillaDnsTopologyByDefault() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(true, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxy-egress." + PROXY_NAME).getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getTo()).hasSize(2).allSatisfy(peer -> {
                assertThat(peer.getNamespaceSelector().getMatchLabels())
                        .containsEntry("kubernetes.io/metadata.name", "kube-system");
            });
            assertThat(rule.getTo()).extracting(peer -> peer.getPodSelector().getMatchLabels().get("k8s-app"))
                    .containsExactlyInAnyOrder("kube-dns", "node-local-dns");
        });
    }

    @Test
    void shouldUseOpenShiftDnsTopologyWhenRoutesAreSupported() {
        // Given
        when(client.supports(Route.class)).thenReturn(true);
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(true, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxy-egress." + PROXY_NAME).getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getTo()).singleElement().satisfies(peer -> {
                assertThat(peer.getNamespaceSelector().getMatchLabels())
                        .containsEntry("kubernetes.io/metadata.name", "openshift-dns");
                assertThat(peer.getPodSelector().getMatchLabels())
                        .containsEntry("dns.operator.openshift.io/daemonset-dns", "default");
            });
        });
    }

    @Test
    void shouldEmitNoDnsRuleWhenClusterDnsIsNotAllowed() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(false, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxy-egress." + PROXY_NAME).getSpec().getEgress()).isEmpty();
    }

    @Test
    void shouldTreatEmptyMetricsListAsDenyAll() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(false, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxy-ingress." + PROXY_NAME).getSpec().getIngress()).isEmpty();
    }

    @Test
    void shouldGenerateIngressFallbackWithModelPorts() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094, 9095))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        NetworkPolicy policy = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(policy).isNotNull();
        assertThat(policy.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).isNullOrEmpty();
            assertThat(rule.getPorts()).extracting(port -> port.getPort().getIntVal()).containsExactly(9094, 9095);
            assertThat(rule.getPorts()).allSatisfy(port -> assertThat(port.getProtocol()).isEqualTo("TCP"));
        });
    }

    @Test
    void shouldUsePolicyDefaultIngressForTargetsWithoutEntry() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = networkPolicyWithDefaults(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL,
                KafkaProxyNetworkPolicySpec.DefaultEgress.ALLOWALL).build();
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxyingress-ingress.my-ingress").getSpec().getIngress()).isEmpty();
    }

    @Test
    void shouldUseFlagFallbackForTargetsWithoutEntryWhenNoPolicyExists() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        initContext(KpnpAbsencePolicy.DENY_ALL, null, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaproxyingress-ingress.my-ingress").getSpec().getIngress()).isEmpty();
        assertThat(desired.get("kafkaproxy-egress." + PROXY_NAME).getSpec().getEgress()).isEmpty();
    }

    @Test
    void shouldGenerateServiceFallbackAllowingAllTcp() {
        // Given
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, modelWith(List.of(cluster), List.of()));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        NetworkPolicy policy = desired.get("kafkaservice-egress." + PROXY_NAME + ".my-service");
        assertThat(policy).isNotNull();
        assertThat(policy.getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getTo()).isNullOrEmpty();
            assertThat(rule.getPorts()).singleElement().satisfies(port -> {
                assertThat(port.getProtocol()).isEqualTo("TCP");
                assertThat(port.getPort()).isNull();
            });
        });
    }

    @Test
    void shouldGenerateFilterFallbackPerDirection() {
        // Given
        KafkaProtocolFilter filter = kafkaProtocolFilter("my-filter");
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of(filter));
        KafkaProxyNetworkPolicy policy = networkPolicyWithDefaults(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL,
                KafkaProxyNetworkPolicySpec.DefaultEgress.ALLOWALL).build();
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of()));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaprotocolfilter-ingress." + PROXY_NAME + ".my-filter").getSpec().getIngress()).isEmpty();
        NetworkPolicy egress = desired.get("kafkaprotocolfilter-egress." + PROXY_NAME + ".my-filter");
        assertThat(egress.getSpec().getEgress()).singleElement().satisfies(rule -> {
            assertThat(rule.getTo()).isNullOrEmpty();
            assertThat(rule.getPorts()).isNullOrEmpty();
        });
    }

    @Test
    void shouldGenerateFilterFallbackForBothDirectionsWhenNoPolicyExists() {
        // Given
        KafkaProtocolFilter filter = kafkaProtocolFilter("my-filter");
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of(filter));
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, modelWith(List.of(cluster), List.of()));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.get("kafkaprotocolfilter-ingress." + PROXY_NAME + ".my-filter").getSpec().getIngress())
                .singleElement().satisfies(rule -> {
                    assertThat(rule.getFrom()).isNullOrEmpty();
                    assertThat(rule.getPorts()).isNullOrEmpty();
                });
        assertThat(desired.get("kafkaprotocolfilter-egress." + PROXY_NAME + ".my-filter").getSpec().getEgress())
                .singleElement().satisfies(rule -> {
                    assertThat(rule.getTo()).isNullOrEmpty();
                    assertThat(rule.getPorts()).isNullOrEmpty();
                });
    }

    @Test
    void shouldGenerateDeclaredClusterIpPolicyWithPeerAndModelPorts() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", true);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewNamespaceSelector().withMatchLabels(Map.of("kubernetes.io/metadata.name", "clients")).endNamespaceSelector()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified");
        assertThat(generated.getMetadata().getOwnerReferences()).singleElement().satisfies(owner -> {
            assertThat(owner.getKind()).isEqualTo("KafkaProxyIngress");
            assertThat(owner.getName()).isEqualTo("my-ingress");
        });
        assertThat(generated.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).singleElement().satisfies(peer -> assertThat(peer.getNamespaceSelector().getMatchLabels())
                    .containsEntry("kubernetes.io/metadata.name", "clients"));
            assertThat(rule.getPorts()).singleElement().satisfies(port -> {
                assertThat(port.getProtocol()).isEqualTo("TCP");
                assertThat(port.getPort().getIntVal()).isEqualTo(9094);
            });
        });
    }

    @Test
    void shouldDenyIngressForADeclaredEntryWithAnEmptyPeerList() {
        // Given - the declared default would allow, so falling back would be visible
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", true);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(), KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL);
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - an empty list denies rather than generating a rule with no `from`
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getSpec().getIngress()).isEmpty();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified");
    }

    @Test
    void shouldGenerateDeclaredLoadBalancerPolicyFromIpBlocks() {
        // Given
        KafkaProxyIngress ingress = loadBalancerIngress("my-ingress", true, Service.ExternalTrafficPolicy.LOCAL);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewIpBlock().withCidr("203.0.113.0/24").endIpBlock()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getMetadata().getOwnerReferences()).singleElement().satisfies(owner -> {
            assertThat(owner.getKind()).isEqualTo("KafkaProxyIngress");
            assertThat(owner.getName()).isEqualTo("my-ingress");
        });
        assertThat(generated.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).singleElement().satisfies(peer -> assertThat(peer.getIpBlock().getCidr()).isEqualTo("203.0.113.0/24"));
            assertThat(rule.getPorts()).singleElement().satisfies(port -> assertThat(port.getPort().getIntVal()).isEqualTo(9291));
        });
    }

    @Test
    void shouldFallBackForADeclaredLoadBalancerEntryWithIpBlockExcept() {
        // Given
        KafkaProxyIngress ingress = loadBalancerIngress("my-ingress", true, Service.ExternalTrafficPolicy.LOCAL);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewIpBlock().withCidr("203.0.113.0/24").withExcept(List.of("203.0.113.128/25")).endIpBlock()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the invalid entry does not generate its rules; the declared default applies
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getSpec().getIngress()).isEmpty();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "default-deny-all");
    }

    @Test
    void shouldGenerateDeclaredOpenShiftRoutePolicyFromTheRouterNamespace() {
        // Given
        when(client.supports(Route.class)).thenReturn(true);
        KafkaProxyIngress ingress = openShiftRouteIngress("my-ingress", true);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewIpBlock().withCidr("203.0.113.0/24").endIpBlock()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the pod-level policy admits only the Router, not the declared client CIDRs
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified");
        assertThat(generated.getMetadata().getOwnerReferences()).singleElement().satisfies(owner -> {
            assertThat(owner.getKind()).isEqualTo("KafkaProxyIngress");
            assertThat(owner.getName()).isEqualTo("my-ingress");
        });
        assertThat(generated.getSpec().getIngress()).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).singleElement().satisfies(peer -> {
                assertThat(peer.getNamespaceSelector().getMatchLabels())
                        .containsEntry("network.openshift.io/policy-group", "ingress");
                assertThat(peer.getIpBlock()).isNull();
            });
            assertThat(rule.getPorts()).singleElement().satisfies(port -> {
                assertThat(port.getProtocol()).isEqualTo("TCP");
                assertThat(port.getPort().getIntVal()).isEqualTo(9291);
            });
        });
    }

    @Test
    void shouldStillGenerateTheRouterPolicyWhenTheRouteAliasConflicts() {
        // Given
        when(client.supports(Route.class)).thenReturn(true);
        KafkaProxyIngress ingress = openShiftRouteIngress("my-ingress", true,
                Map.of(OpenShiftRouteIngressPolicyTarget.IP_WHITELIST_ANNOTATION, "198.51.100.0/24"));
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewIpBlock().withCidr("203.0.113.0/24").endIpBlock()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the KPNP remains authoritative for the Route, and the pod-level policy still
        // admits only the Router; the conflict is reported in status, not by withholding the NP
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified");
        assertThat(generated.getSpec().getIngress()).singleElement().satisfies(rule -> assertThat(rule.getFrom())
                .singleElement().satisfies(peer -> assertThat(peer.getNamespaceSelector().getMatchLabels())
                        .containsEntry("network.openshift.io/policy-group", "ingress")));
    }

    @Test
    void shouldDenyIngressForAnEmptyOpenShiftRouteEntry() {
        // Given
        when(client.supports(Route.class)).thenReturn(true);
        KafkaProxyIngress ingress = openShiftRouteIngress("my-ingress", true);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - deny is expressed as no rules, not as an allow-all rule
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified");
        assertThat(generated.getSpec().getIngress()).isEmpty();
    }

    @Test
    void shouldFallBackForAnOpenShiftRouteEntryWhenTheRouteApiIsNotSupported() {
        // Given
        when(client.supports(Route.class)).thenReturn(false);
        KafkaProxyIngress ingress = openShiftRouteIngress("my-ingress", true);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = policyWithIngressEntry(ingress, List.of(new NetworkPolicyPeerBuilder()
                .withNewIpBlock().withCidr("203.0.113.0/24").endIpBlock()
                .build()));
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9291))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the invalid entry does not generate its rules; the declared default applies
        NetworkPolicy generated = desired.get("kafkaproxyingress-ingress.my-ingress");
        assertThat(generated).isNotNull();
        assertThat(generated.getSpec().getIngress()).isEmpty();
        assertThat(generated.getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "default-deny-all");
    }

    @Test
    void shouldUseFallbackForTargetsWithAnInvalidDeclaredEntry() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = new KafkaProxyNetworkPolicyBuilder(networkPolicyWithProxyRules(false, List.of()))
                .editSpec()
                .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName("my-ingress").endIngressRef()
                .withAllowIngressFrom(List.of())
                .endKafkaProxyIngress()
                .endSpec()
                .build();
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the entry exists but does not validate (the ingress lacks a ResolvedRefs
        // condition), so the declared default applies instead.
        assertThat(desired.get("kafkaproxyingress-ingress.my-ingress").getSpec().getIngress()).isEmpty();
    }

    @Test
    void oneTargetsGapDoesNotSuppressAnotherTargetsPolicy() {
        // Given
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        KafkaProxyNetworkPolicy policy = new KafkaProxyNetworkPolicyBuilder(networkPolicyWithProxyRules(false, List.of()))
                .editSpec()
                .withDefaultIngress(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName("my-ingress").endIngressRef()
                .withAllowIngressFrom(List.of())
                .endKafkaProxyIngress()
                .endSpec()
                .build();
        initContext(KpnpAbsencePolicy.NO_NP, policy, modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - the service has no entry at all and still gets its default policy
        assertThat(desired)
                .containsKey("kafkaservice-egress." + PROXY_NAME + ".my-service")
                .containsKey("kafkaproxyingress-ingress.my-ingress");
    }

    @Test
    void shouldExcludeBrokenClustersFromGeneration() {
        // Given - the cluster is omitted from the resolution result's backing set, so it is
        // never fully resolved and therefore broken
        KafkaProxyIngress ingress = clusterIpIngress("my-ingress", false);
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        ProxyModel model = new ProxyModel(new ProxyResolutionResult(Set.of()),
                modelWith(List.of(cluster), List.of(ingressModel(ingress, 9094))).networkingModel(), List.of(cluster));
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, model);

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then - only the proxy-level policies remain
        assertThat(desired).containsOnlyKeys("kafkaproxy-ingress." + PROXY_NAME, "kafkaproxy-egress." + PROXY_NAME);
    }

    @Test
    void shouldLabelAndOwnEveryGeneratedPolicy() {
        // Given
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, modelWith(List.of(cluster), List.of()));

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.values()).isNotEmpty().allSatisfy(policy -> {
            assertThat(policy.getMetadata().getLabels())
                    .containsEntry(NetworkPolicyConstants.PROXY_NAME_LABEL, PROXY_NAME)
                    .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "default-allow-all");
            assertThat(policy.getMetadata().getAnnotations()).containsKey(Annotations.NETWORK_POLICY_INPUT_HASH_ANNOTATION_KEY);
            assertThat(policy.getSpec().getPodSelector().getMatchLabels())
                    .containsEntry("app.kubernetes.io/instance", PROXY_NAME)
                    .containsEntry("app.kubernetes.io/name", "kroxylicious")
                    .containsEntry("app.kubernetes.io/component", "proxy");
            assertThat(policy.getMetadata().getOwnerReferences()).singleElement().satisfies(owner -> {
                assertThat(owner.getKind()).isEqualTo("KafkaProxy");
                assertThat(owner.getName()).isEqualTo(PROXY_NAME);
            });
        });
    }

    @Test
    void shouldLabelUserSpecifiedProxyPoliciesWhenPolicyExists() {
        // Given
        KafkaProxyNetworkPolicy policy = networkPolicyWithProxyRules(false, List.of());
        initContext(KpnpAbsencePolicy.NO_NP, policy, emptyModel());

        // When
        Map<String, NetworkPolicy> desired = dependentResource.desiredResources(proxy, context);

        // Then
        assertThat(desired.values())
                .isNotEmpty()
                .allSatisfy(networkPolicy -> assertThat(networkPolicy.getMetadata().getLabels())
                        .containsEntry(NetworkPolicyConstants.POLICY_ORIGIN_LABEL, "user-specified"));
    }

    @Test
    void shouldFailLoudlyOnNameCollisions() {
        // Given
        NetworkPolicy policy = new NetworkPolicyBuilder()
                .withNewMetadata().withName("same-name").endMetadata()
                .build();
        List<NetworkPolicyDependentResource.PlannedNetworkPolicy> planned = List.of(
                new NetworkPolicyDependentResource.PlannedNetworkPolicy("KafkaProxyIngress", "one", policy),
                new NetworkPolicyDependentResource.PlannedNetworkPolicy("KafkaService", "two", policy));

        // Then
        assertThatThrownBy(() -> NetworkPolicyDependentResource.toDesiredMap(planned))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same-name");
    }

    @Test
    void shouldReturnSecondaryResourcesKeyedByName() {
        // Given
        EventSourceRetriever<KafkaProxy> eventSourceRetriever = mock(EventSourceRetriever.class);
        when(context.eventSourceRetriever()).thenReturn(eventSourceRetriever);
        EventSource<NetworkPolicy, KafkaProxy> eventSource = mock(EventSource.class);
        when(eventSourceRetriever.getEventSourceFor(NetworkPolicy.class, NetworkPolicyDependentResource.EVENT_SOURCE_NAME))
                .thenReturn(eventSource);
        NetworkPolicy one = new NetworkPolicyBuilder().withNewMetadata().withName("one").endMetadata().build();
        NetworkPolicy two = new NetworkPolicyBuilder().withNewMetadata().withName("two").endMetadata().build();
        when(eventSource.getSecondaryResources(proxy)).thenReturn(Set.of(one, two));

        // When
        Map<String, NetworkPolicy> secondary = dependentResource.getSecondaryResources(proxy, context);

        // Then
        assertThat(secondary).containsOnlyKeys("one", "two");
    }

    @Test
    void shouldQualifySharedTargetPoliciesPerProxy() {
        // Given - the same service is reachable from two proxies
        ClusterResolutionResult cluster = resolvedCluster(virtualKafkaCluster("cluster-a"), kafkaService("my-service"), List.of());
        initContext(KpnpAbsencePolicy.ALLOW_ALL, null, modelWith(List.of(cluster), List.of()));
        KafkaProxy otherProxy = new KafkaProxyBuilder()
                .withNewMetadata().withName("other-proxy").withUid("other-proxy-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec().endSpec()
                .build();

        // When
        Map<String, NetworkPolicy> first = dependentResource.desiredResources(proxy, context);
        Map<String, NetworkPolicy> second = dependentResource.desiredResources(otherProxy, context);

        // Then
        assertThat(first).containsKey("kafkaservice-egress." + PROXY_NAME + ".my-service");
        assertThat(second).containsKey("kafkaservice-egress.other-proxy.my-service");
        assertThat(first.get("kafkaservice-egress." + PROXY_NAME + ".my-service").getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.PROXY_NAME_LABEL, PROXY_NAME);
        assertThat(second.get("kafkaservice-egress.other-proxy.my-service").getMetadata().getLabels())
                .containsEntry(NetworkPolicyConstants.PROXY_NAME_LABEL, "other-proxy");
    }

    private void initContext(KpnpAbsencePolicy kpnpAbsent, KafkaProxyNetworkPolicy policy, ProxyModel model) {
        var resourceContext = new DefaultManagedWorkflowAndDependentResourceContext<>(null, proxy, context);
        resourceContext.put(KafkaProxyContext.KEY_CTX,
                new KafkaProxyContext(policy, kpnpAbsent, VirtualKafkaClusterReconciler.newStatusFactory(Clock.systemUTC()), model,
                        Optional.empty(), List.of(), List.of()));
        lenient().when(context.managedWorkflowAndDependentResourceContext()).thenReturn(resourceContext);
        lenient().when(context.getSecondaryResources(VirtualKafkaCluster.class)).thenReturn(Set.of());
    }

    private static ProxyModel emptyModel() {
        return new ProxyModel(EMPTY_RESOLUTION_RESULT, new ProxyNetworkingModel(List.of()), List.of());
    }

    private static ProxyModel modelWith(List<ClusterResolutionResult> clusters, List<ClusterIngressNetworkingModel> ingressModels) {
        VirtualKafkaCluster cluster = clusters.getFirst().cluster();
        var clusterModel = new ProxyNetworkingModel.ClusterNetworkingModel(cluster,
                ingressModels.stream().map(model -> new ProxyNetworkingModel.ClusterIngressNetworkingModelResult(model, null)).toList());
        return new ProxyModel(new ProxyResolutionResult(Set.copyOf(clusters)),
                new ProxyNetworkingModel(List.of(clusterModel)), clusters);
    }

    private static ClusterResolutionResult resolvedCluster(VirtualKafkaCluster cluster,
                                                           KafkaService service,
                                                           List<KafkaProtocolFilter> filters) {
        return new ClusterResolutionResult(cluster,
                new ResolutionResult<>(ResourcesUtil.toLocalRef(cluster), ResourcesUtil.toLocalRef(proxyForRef()), proxyForRef()),
                filters.stream()
                        .map(filter -> (ResolutionResult<KafkaProtocolFilter>) new ResolutionResult<KafkaProtocolFilter>(
                                ResourcesUtil.toLocalRef(cluster), ResourcesUtil.toLocalRef(filter), filter))
                        .toList(),
                new ResolutionResult<>(ResourcesUtil.toLocalRef(cluster), ResourcesUtil.toLocalRef(service), service),
                List.of());
    }

    private static KafkaProxy proxyForRef() {
        return new KafkaProxyBuilder().withNewMetadata().withName(PROXY_NAME).withUid(PROXY_NAME + "-uid").withNamespace(NAMESPACE).endMetadata().build();
    }

    private static ClusterIngressNetworkingModel ingressModel(KafkaProxyIngress ingress, int... ports) {
        ClusterIngressNetworkingModel model = mock(ClusterIngressNetworkingModel.class);
        lenient().when(model.ingress()).thenReturn(ingress);
        lenient().when(model.cluster()).thenReturn(virtualKafkaCluster("cluster-a"));
        lenient().when(model.ingressPorts()).thenReturn(IntStream.of(ports));
        lenient().when(model.services()).thenReturn(Stream.empty());
        lenient().when(model.routes()).thenReturn(Stream.empty());
        lenient().when(model.identifyingProxyContainerPorts()).thenReturn(Stream.empty());
        return model;
    }

    private static VirtualKafkaCluster virtualKafkaCluster(String name) {
        return new VirtualKafkaClusterBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .endSpec()
                .build();
    }

    private static KafkaService kafkaService(String name) {
        return new KafkaServiceBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec().withBootstrapServers("bootstrap:9092").endSpec()
                .build();
    }

    private static KafkaProtocolFilter kafkaProtocolFilter(String name) {
        return new KafkaProtocolFilterBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec().withType("com.example.Filter").endSpec()
                .build();
    }

    private static KafkaProxyNetworkPolicy policyWithIngressEntry(KafkaProxyIngress ingress,
                                                                  List<io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer> peers) {
        return policyWithIngressEntry(ingress, peers, KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL);
    }

    private static KafkaProxyNetworkPolicy policyWithIngressEntry(KafkaProxyIngress ingress,
                                                                  List<io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer> peers,
                                                                  KafkaProxyNetworkPolicySpec.DefaultIngress defaultIngress) {
        return new KafkaProxyNetworkPolicyBuilder(networkPolicyWithProxyRules(false, List.of()))
                .editSpec()
                .withDefaultIngress(defaultIngress)
                .withDefaultEgress(KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .addNewKafkaProxyIngress()
                .withNewIngressRef().withName(ResourcesUtil.name(ingress)).endIngressRef()
                .withAllowIngressFrom(peers)
                .endKafkaProxyIngress()
                .endSpec()
                .build();
    }

    private static KafkaProxyIngress loadBalancerIngress(String name, boolean resolvedRefs, Service.ExternalTrafficPolicy externalTrafficPolicy) {
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewLoadBalancer()
                .withBootstrapAddress("bootstrap.example.com")
                .withAdvertisedBrokerAddressPattern("broker-$(nodeId).example.com")
                .withNewService().withExternalTrafficPolicy(externalTrafficPolicy).endService()
                .endLoadBalancer()
                .endSpec();
        List<Condition> conditions = new ArrayList<>();
        if (resolvedRefs) {
            conditions.add(new ConditionBuilder()
                    .withType(Condition.Type.ResolvedRefs)
                    .withStatus(Condition.Status.TRUE)
                    .withLastTransitionTime(java.time.Instant.parse("2026-01-01T00:00:00Z"))
                    .withObservedGeneration(1L)
                    .withReason("Test")
                    .withMessage("")
                    .build());
        }
        return builder.withNewStatus().withConditions(conditions).endStatus().build();
    }

    private static KafkaProxyIngress clusterIpIngress(String name, boolean resolvedRefs) {
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewClusterIP().endClusterIP()
                .endSpec();
        List<Condition> conditions = new ArrayList<>();
        if (resolvedRefs) {
            conditions.add(new ConditionBuilder()
                    .withType(Condition.Type.ResolvedRefs)
                    .withStatus(Condition.Status.TRUE)
                    .withLastTransitionTime(java.time.Instant.parse("2026-01-01T00:00:00Z"))
                    .withObservedGeneration(1L)
                    .withReason("Test")
                    .withMessage("")
                    .build());
        }
        return builder.withNewStatus().withConditions(conditions).endStatus().build();
    }

    private static KafkaProxyIngress openShiftRouteIngress(String name, boolean resolvedRefs) {
        return openShiftRouteIngress(name, resolvedRefs, Map.of());
    }

    private static KafkaProxyIngress openShiftRouteIngress(String name, boolean resolvedRefs, Map<String, String> infrastructureAnnotations) {
        KafkaProxyIngressSpecBuilder specBuilder = new KafkaProxyIngressSpecBuilder()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withNewOpenShiftRoute().endOpenShiftRoute();
        if (!infrastructureAnnotations.isEmpty()) {
            specBuilder.withNewInfrastructure().withAnnotations(infrastructureAnnotations).endInfrastructure();
        }
        KafkaProxyIngressBuilder builder = new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withUid(name + "-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withSpec(specBuilder.build());
        List<Condition> conditions = new ArrayList<>();
        if (resolvedRefs) {
            conditions.add(new ConditionBuilder()
                    .withType(Condition.Type.ResolvedRefs)
                    .withStatus(Condition.Status.TRUE)
                    .withLastTransitionTime(java.time.Instant.parse("2026-01-01T00:00:00Z"))
                    .withObservedGeneration(1L)
                    .withReason("Test")
                    .withMessage("")
                    .build());
        }
        return builder.withNewStatus().withConditions(conditions).endStatus().build();
    }

    private static KafkaProxyNetworkPolicy networkPolicyWithProxyRules(boolean allowDns,
                                                                       List<io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule> metricsRules) {
        return networkPolicyWithDefaults(KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL,
                KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .editSpec()
                .editOrNewKafkaProxy()
                .withAllowEgressToClusterDns(allowDns)
                .withAllowIngressForMetrics(metricsRules)
                .endKafkaProxy()
                .endSpec()
                .build();
    }

    private static KafkaProxyNetworkPolicyBuilder networkPolicyWithDefaults(KafkaProxyNetworkPolicySpec.DefaultIngress defaultIngress,
                                                                            KafkaProxyNetworkPolicySpec.DefaultEgress defaultEgress) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName("policy").withUid("policy-uid").withNamespace(NAMESPACE).withGeneration(1L).endMetadata()
                .withNewSpec()
                .withDefaultIngress(defaultIngress)
                .withDefaultEgress(defaultEgress)
                .withKafkaProxyIngresses(List.of())
                .withKafkaServices(List.of())
                .withKafkaProtocolFilters(List.of())
                .editOrNewKafkaProxy()
                .withNewProxyRef().withName(PROXY_NAME).endProxyRef()
                .withAllowEgressToClusterDns(false)
                .withAllowIngressForMetrics(List.of())
                .endKafkaProxy()
                .endSpec();
    }
}
