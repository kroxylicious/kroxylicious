/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.KubernetesResourceList;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.IndexerResourceCache;

import io.kroxylicious.kubernetes.api.common.Protocol;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaClusterBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SuppressWarnings({ "unchecked", "rawtypes" })
class KafkaProxyNetworkPolicyEventSourceMappersTest {

    @Test
    void shouldReadProxyNameFromPolicySpec() {
        // Given
        KafkaProxyNetworkPolicy policy = policy("policy", "my-proxy");

        // When
        String proxyName = KafkaProxyNetworkPolicyEventSourceMappers.proxyName(policy);

        // Then
        assertThat(proxyName).isEqualTo("my-proxy");
    }

    @Test
    void shouldReturnNullProxyNameWhenSpecIsAbsent() {
        // Given
        KafkaProxyNetworkPolicy policy = new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName("policy").withNamespace("ns").endMetadata()
                .build();

        // When
        String proxyName = KafkaProxyNetworkPolicyEventSourceMappers.proxyName(policy);

        // Then
        assertThat(proxyName).isNull();
    }

    @Test
    void shouldFindOnlyPoliciesForTheSameProxy() {
        // Given
        EventSourceContext<KafkaProxyNetworkPolicy> context = mock();
        stubClientList(context, KafkaProxyNetworkPolicy.class,
                policy("same-proxy", "my-proxy"),
                policy("other-proxy", "other-proxy"));

        // When
        Set<ResourceID> ids = KafkaProxyNetworkPolicyEventSourceMappers.policiesForSameProxy(context)
                .toSecondaryResourceIDs(policy("primary", "my-proxy"));

        // Then
        assertThat(ids).containsExactly(new ResourceID("same-proxy", "ns"));
    }

    @Test
    void shouldFindKpnpsForAnIngressOfTheSameProxy() {
        // Given
        KafkaProxyNetworkPolicy sameProxy = policy("same-proxy", "my-proxy");
        KafkaProxyNetworkPolicy otherProxy = policy("other-proxy", "other-proxy");
        EventSourceContext<KafkaProxyNetworkPolicy> context = mock();
        IndexerResourceCache<KafkaProxyNetworkPolicy> primaryCache = mock();
        when(context.getPrimaryCache()).thenReturn(primaryCache);
        when(primaryCache.list(any(), any())).thenAnswer(invocation -> {
            Predicate<KafkaProxyNetworkPolicy> predicate = invocation.getArgument(1);
            return Stream.of(sameProxy, otherProxy).filter(predicate);
        });

        // When
        Set<ResourceID> ids = KafkaProxyNetworkPolicyEventSourceMappers.allIngressesOfProxyToKpnps(context)
                .toPrimaryResourceIDs(ingress("ingress", "my-proxy"));

        // Then
        assertThat(ids).containsExactly(new ResourceID("same-proxy", "ns"));
    }

    @Test
    void shouldFindServicesReachableViaTheProxysClusters() {
        // Given
        EventSourceContext<KafkaProxyNetworkPolicy> context = mock();
        stubClientList(context, VirtualKafkaCluster.class,
                cluster("cluster-a", "my-proxy", "service-a"),
                cluster("cluster-b", "other-proxy", "service-b"));

        // When
        Set<ResourceID> ids = KafkaProxyNetworkPolicyEventSourceMappers.allServicesOfProxy(context)
                .toSecondaryResourceIDs(policy("policy", "my-proxy"));

        // Then
        assertThat(ids).containsExactly(new ResourceID("service-a", "ns"));
    }

    private static <T extends io.fabric8.kubernetes.api.model.HasMetadata> void stubClientList(EventSourceContext<KafkaProxyNetworkPolicy> context,
                                                                                               Class<T> type,
                                                                                               T... items) {
        KubernetesClient client = mock();
        when(context.getClient()).thenReturn(client);
        MixedOperation<T, KubernetesResourceList<T>, Resource<T>> operation = mock();
        when(client.resources(type)).thenReturn(operation);
        when(operation.inNamespace("ns")).thenReturn(operation);
        KubernetesResourceList<T> list = mock();
        when(operation.list()).thenReturn(list);
        when(list.getItems()).thenReturn(List.of(items));
    }

    private static KafkaProxyNetworkPolicy policy(String name, String proxyName) {
        return new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata().withName(name).withNamespace("ns").endMetadata()
                .withNewSpec()
                .withDefaultIngress(io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec.DefaultIngress.DENYALL)
                .withDefaultEgress(io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec.DefaultEgress.DENYALL)
                .withNewKafkaProxy()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withAllowEgressToClusterDns(false)
                .withAllowIngressForMetrics(List.of())
                .endKafkaProxy()
                .withKafkaProxyIngresses(List.of())
                .withKafkaServices(List.of())
                .withKafkaProtocolFilters(List.of())
                .endSpec()
                .build();
    }

    private static KafkaProxyIngress ingress(String name, String proxyName) {
        return new KafkaProxyIngressBuilder()
                .withNewMetadata().withName(name).withNamespace("ns").endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewClusterIP().withProtocol(Protocol.TCP).endClusterIP()
                .endSpec()
                .build();
    }

    private static VirtualKafkaCluster cluster(String name, String proxyName, String serviceName) {
        return new VirtualKafkaClusterBuilder()
                .withNewMetadata().withName(name).withNamespace("ns").endMetadata()
                .withNewSpec()
                .withNewProxyRef().withName(proxyName).endProxyRef()
                .withNewTargetKafkaServiceRef().withName(serviceName).endTargetKafkaServiceRef()
                .endSpec()
                .build();
    }
}
