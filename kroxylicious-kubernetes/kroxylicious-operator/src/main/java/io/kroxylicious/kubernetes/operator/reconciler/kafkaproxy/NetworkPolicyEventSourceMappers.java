/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.PrimaryToSecondaryMapper;
import io.javaoperatorsdk.operator.processing.event.source.SecondaryToPrimaryMapper;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyConstants;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;
import static io.kroxylicious.kubernetes.operator.ResourcesUtil.namespace;

/**
 * Mappers for the {@code NetworkPolicy} event source used by the {@code KafkaProxy} reconciler.
 * <p>
 * Generated policies are correlated with their proxy by the
 * {@link NetworkPolicyConstants#PROXY_NAME_LABEL} label rather than by owner references: a policy
 * for a declared entry is owned by the target resource (for example a {@code KafkaService} shared
 * with another proxy), so JOSDK's owner-reference association would not see it. The label is also
 * what scopes {@code no-np} deletion to every policy generated for the proxy, regardless of which
 * resource owns it.
 */
final class NetworkPolicyEventSourceMappers {

    private NetworkPolicyEventSourceMappers() {
    }

    /**
     * Builds the mapper from a proxy to the generated policies for that proxy. The client is
     * captured so that the lookup is a single label-selected list request against the API server.
     *
     * @param context the event source context
     * @return the primary-to-secondary mapper
     */
    static PrimaryToSecondaryMapper<KafkaProxy> networkPoliciesOfProxy(EventSourceContext<KafkaProxy> context) {
        KubernetesClient client = context.getClient();
        return proxy -> client.network()
                .networkPolicies()
                .inNamespace(namespace(proxy))
                .withLabel(NetworkPolicyConstants.PROXY_NAME_LABEL, name(proxy))
                .list()
                .getItems()
                .stream()
                .filter(policy -> proxyName(policy).map(name(proxy)::equals).orElse(false))
                .map(ResourceID::fromResource)
                .collect(Collectors.toSet());
    }

    /**
     * Builds the mapper from a generated policy to the proxy named by its label. Policies without
     * the label, and labels naming a proxy which no longer exists, map to no primary.
     *
     * @param context the event source context
     * @return the secondary-to-primary mapper
     */
    static SecondaryToPrimaryMapper<NetworkPolicy> networkPolicyToProxy(EventSourceContext<KafkaProxy> context) {
        return policy -> proxyName(policy)
                .map(proxyName -> new ResourceID(proxyName, namespace(policy)))
                .filter(id -> context.getPrimaryCache().get(id).isPresent())
                .map(Set::of)
                .orElse(Set.of());
    }

    static Optional<String> proxyName(NetworkPolicy policy) {
        return Optional.ofNullable(policy.getMetadata().getLabels())
                .map(labels -> labels.get(NetworkPolicyConstants.PROXY_NAME_LABEL));
    }
}
