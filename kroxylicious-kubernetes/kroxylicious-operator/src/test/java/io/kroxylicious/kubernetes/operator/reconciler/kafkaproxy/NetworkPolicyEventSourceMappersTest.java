/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyList;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NetworkAPIGroupDSL;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.IndexerResourceCache;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyConstants;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SuppressWarnings({ "unchecked", "rawtypes" })
class NetworkPolicyEventSourceMappersTest {

    private static final String NAMESPACE = "my-ns";

    @Test
    void shouldMapProxyToLabelledPoliciesInItsNamespace() {
        // Given
        NetworkPolicy mine = networkPolicy("one", "my-proxy");
        NetworkPolicy other = networkPolicy("two", "other-proxy");
        NetworkPolicy unlabelled = new NetworkPolicyBuilder().withNewMetadata().withName("three").withNamespace(NAMESPACE).endMetadata().build();
        EventSourceContext<KafkaProxy> context = mock();
        stubLabelledList(context, "my-proxy", mine, other, unlabelled);
        KafkaProxy proxy = proxy("my-proxy");

        // When
        Set<ResourceID> secondary = NetworkPolicyEventSourceMappers.networkPoliciesOfProxy(context)
                .toSecondaryResourceIDs(proxy);

        // Then
        assertThat(secondary).containsExactly(ResourceID.fromResource(mine));
    }

    @Test
    void shouldMapPolicyToTheProxyNamedByItsLabel() {
        // Given
        EventSourceContext<KafkaProxy> context = mock();
        IndexerResourceCache<KafkaProxy> primaryCache = mock();
        when(context.getPrimaryCache()).thenReturn(primaryCache);
        when(primaryCache.get(new ResourceID("my-proxy", NAMESPACE))).thenReturn(Optional.of(proxy("my-proxy")));

        // When
        Set<ResourceID> primaries = NetworkPolicyEventSourceMappers.networkPolicyToProxy(context)
                .toPrimaryResourceIDs(networkPolicy("one", "my-proxy"));

        // Then
        assertThat(primaries).containsExactly(new ResourceID("my-proxy", NAMESPACE));
    }

    @Test
    void shouldMapPolicyToNoPrimaryWhenProxyIsUnknown() {
        // Given
        EventSourceContext<KafkaProxy> context = mock();
        IndexerResourceCache<KafkaProxy> primaryCache = mock();
        when(context.getPrimaryCache()).thenReturn(primaryCache);
        when(primaryCache.get(any())).thenReturn(Optional.empty());

        // When
        Set<ResourceID> primaries = NetworkPolicyEventSourceMappers.networkPolicyToProxy(context)
                .toPrimaryResourceIDs(networkPolicy("one", "deleted-proxy"));

        // Then
        assertThat(primaries).isEmpty();
    }

    @Test
    void shouldMapUnlabelledPolicyToNoPrimary() {
        // Given
        EventSourceContext<KafkaProxy> context = mock();
        NetworkPolicy policy = new NetworkPolicyBuilder().withNewMetadata().withName("one").withNamespace(NAMESPACE).endMetadata().build();

        // When
        Set<ResourceID> primaries = NetworkPolicyEventSourceMappers.networkPolicyToProxy(context)
                .toPrimaryResourceIDs(policy);

        // Then
        assertThat(primaries).isEmpty();
    }

    @Test
    void shouldExtractProxyNameFromLabel() {
        // Given
        NetworkPolicy policy = networkPolicy("one", "my-proxy");

        // Then
        assertThat(NetworkPolicyEventSourceMappers.proxyName(policy)).isEqualTo(Optional.of("my-proxy"));
    }

    private static void stubLabelledList(EventSourceContext<KafkaProxy> context,
                                         String proxyName,
                                         NetworkPolicy... items) {
        KubernetesClient client = mock();
        NetworkAPIGroupDSL network = mock();
        MixedOperation<NetworkPolicy, NetworkPolicyList, Resource<NetworkPolicy>> networkPolicies = mock();
        NonNamespaceOperation<NetworkPolicy, NetworkPolicyList, Resource<NetworkPolicy>> inNamespace = mock();
        when(context.getClient()).thenReturn(client);
        when(client.network()).thenReturn(network);
        when(network.networkPolicies()).thenReturn(networkPolicies);
        when(networkPolicies.inNamespace(NAMESPACE)).thenReturn(inNamespace);
        when(inNamespace.withLabel(eq(NetworkPolicyConstants.PROXY_NAME_LABEL), eq(proxyName))).thenReturn(inNamespace);
        NetworkPolicyList list = new NetworkPolicyList();
        // the label selector is applied server-side, so the response only contains the labelled policies
        list.setItems(List.of(items).stream()
                .filter(item -> item.getMetadata().getLabels() != null
                        && proxyName.equals(item.getMetadata().getLabels().get(NetworkPolicyConstants.PROXY_NAME_LABEL)))
                .toList());
        when(inNamespace.list()).thenReturn(list);
    }

    private static NetworkPolicy networkPolicy(String name, String proxyName) {
        return new NetworkPolicyBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(NAMESPACE)
                .addToLabels(NetworkPolicyConstants.PROXY_NAME_LABEL, proxyName)
                .endMetadata()
                .build();
    }

    private static KafkaProxy proxy(String name) {
        return new KafkaProxyBuilder()
                .withNewMetadata().withName(name).withNamespace(NAMESPACE).endMetadata()
                .build();
    }
}
