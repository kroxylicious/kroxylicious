/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.PrimaryToSecondaryMapper;
import io.javaoperatorsdk.operator.processing.event.source.SecondaryToPrimaryMapper;

import io.kroxylicious.kubernetes.api.common.LocalRef;
import io.kroxylicious.kubernetes.api.common.ProxyRef;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxy;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.namespace;

/**
 * Bespoke mapper pairs for the {@code KafkaProxyNetworkPolicy} reconciler's multi-hop and
 * same-kind relationships.
 * <p>
 * The relationships "every ingress attached to the policy's proxy", "the proxy's
 * VirtualKafkaClusters", "every service/filter reachable via those clusters" and "every other
 * policy for the same proxy" cannot be expressed using the current {@code Ref} DSL: they either
 * need more than one intermediate hop or they relate the primary type to itself. They are
 * therefore built here with {@code EventSourceBuilder.withMappers(...)}.
 */
final class KafkaProxyNetworkPolicyEventSourceMappers {

    private KafkaProxyNetworkPolicyEventSourceMappers() {
    }

    static PrimaryToSecondaryMapper<KafkaProxyNetworkPolicy> allIngressesOfProxy(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return kpnp -> ResourcesUtil.filteredResourceIdsInSameNamespace(context, kpnp, KafkaProxyIngress.class,
                ingress -> isForProxy(kpnp, ingress.getSpec().getProxyRef()));
    }

    static SecondaryToPrimaryMapper<KafkaProxyIngress> allIngressesOfProxyToKpnps(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return ingress -> kpnpsForProxyNames(context, ingress, proxyName(ingress.getSpec().getProxyRef()));
    }

    static PrimaryToSecondaryMapper<KafkaProxyNetworkPolicy> virtualKafkaClustersOfProxy(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return kpnp -> ResourcesUtil.filteredResourceIdsInSameNamespace(context, kpnp, VirtualKafkaCluster.class,
                cluster -> isForProxy(kpnp, cluster.getSpec().getProxyRef()));
    }

    static SecondaryToPrimaryMapper<VirtualKafkaCluster> virtualKafkaClustersOfProxyToKpnps(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return cluster -> kpnpsForProxyNames(context, cluster, proxyName(cluster.getSpec().getProxyRef()));
    }

    static PrimaryToSecondaryMapper<KafkaProxyNetworkPolicy> allServicesOfProxy(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return kpnp -> ResourcesUtil.resourcesInSameNamespace(context, kpnp, VirtualKafkaCluster.class)
                .filter(cluster -> isForProxy(kpnp, cluster.getSpec().getProxyRef()))
                .map(cluster -> cluster.getSpec().getTargetKafkaServiceRef())
                .filter(Objects::nonNull)
                .map(ref -> new ResourceID(ref.getName(), namespace(kpnp)))
                .collect(Collectors.toSet());
    }

    static SecondaryToPrimaryMapper<KafkaService> allServicesOfProxyToKpnps(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return service -> {
            Set<String> proxyNames = ResourcesUtil.resourcesInSameNamespace(context, service, VirtualKafkaCluster.class)
                    .filter(cluster -> cluster.getSpec().getTargetKafkaServiceRef() != null)
                    .filter(cluster -> ResourcesUtil.isReferent(cluster.getSpec().getTargetKafkaServiceRef(), service))
                    .map(cluster -> proxyName(cluster.getSpec().getProxyRef()))
                    .filter(Objects::nonNull)
                    .collect(Collectors.toSet());
            return kpnpsForProxyNames(context, service, proxyNames);
        };
    }

    static PrimaryToSecondaryMapper<KafkaProxyNetworkPolicy> allFiltersOfProxy(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return kpnp -> ResourcesUtil.resourcesInSameNamespace(context, kpnp, VirtualKafkaCluster.class)
                .filter(cluster -> isForProxy(kpnp, cluster.getSpec().getProxyRef()))
                .flatMap(cluster -> Optional.ofNullable(cluster.getSpec().getFilterRefs()).orElse(List.of()).stream())
                .map(ref -> new ResourceID(ref.getName(), namespace(kpnp)))
                .collect(Collectors.toSet());
    }

    static SecondaryToPrimaryMapper<KafkaProtocolFilter> allFiltersOfProxyToKpnps(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return filter -> {
            Set<String> proxyNames = ResourcesUtil.resourcesInSameNamespace(context, filter, VirtualKafkaCluster.class)
                    .filter(cluster -> Optional.ofNullable(cluster.getSpec().getFilterRefs()).orElse(List.of()).stream()
                            .anyMatch(ref -> ResourcesUtil.isReferent(ref, filter)))
                    .map(cluster -> proxyName(cluster.getSpec().getProxyRef()))
                    .filter(Objects::nonNull)
                    .collect(Collectors.toSet());
            return kpnpsForProxyNames(context, filter, proxyNames);
        };
    }

    static PrimaryToSecondaryMapper<KafkaProxyNetworkPolicy> policiesForSameProxy(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return kpnp -> ResourcesUtil.filteredResourceIdsInSameNamespace(context, kpnp, KafkaProxyNetworkPolicy.class,
                other -> Objects.equals(proxyName(kpnp), proxyName(other)));
    }

    static SecondaryToPrimaryMapper<KafkaProxyNetworkPolicy> policiesForSameProxyToKpnps(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return policy -> kpnpsForProxyNames(context, policy, proxyName(policy));
    }

    static String proxyName(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                .map(spec -> spec.getKafkaProxy())
                .map(KafkaProxy::getProxyRef)
                .map(ProxyRef::getName)
                .orElse(null);
    }

    private static String proxyName(ProxyRef proxyRef) {
        return Optional.ofNullable(proxyRef).map(ProxyRef::getName).orElse(null);
    }

    private static boolean isForProxy(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, LocalRef<?> proxyRef) {
        return proxyRef != null && Objects.equals(proxyName(kafkaProxyNetworkPolicy), proxyRef.getName());
    }

    private static Set<ResourceID> kpnpsForProxyNames(EventSourceContext<KafkaProxyNetworkPolicy> context,
                                                      HasMetadata namespaceSource,
                                                      String proxyName) {
        return proxyName == null ? Set.of() : kpnpsForProxyNames(context, namespaceSource, Set.of(proxyName));
    }

    private static Set<ResourceID> kpnpsForProxyNames(EventSourceContext<KafkaProxyNetworkPolicy> context,
                                                      HasMetadata namespaceSource,
                                                      Set<String> proxyNames) {
        if (proxyNames.isEmpty()) {
            return Set.of();
        }
        return context.getPrimaryCache()
                .list(namespace(namespaceSource), kpnp -> proxyNames.contains(proxyName(kpnp)))
                .map(ResourceID::fromResource)
                .collect(Collectors.toSet());
    }
}
