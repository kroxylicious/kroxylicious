/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.fabric8.kubernetes.api.model.networking.v1.IPBlock;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeer;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProtocolFilters;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxyIngresses;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaServices;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;

/**
 * Helpers shared by the {@code KafkaProxyNetworkPolicy} reconciler and its {@link PolicyTarget}
 * implementations.
 */
public final class PolicyTargets {

    private PolicyTargets() {
        // utility class
    }

    /**
     * Finds the {@code spec.kafkaProxyIngresses[]} entry (if any) targeting the given ingress.
     *
     * @param kafkaProxyNetworkPolicy the policy
     * @param ingress the ingress
     * @return the entry, if the ingress is declared by the policy
     */
    public static Optional<KafkaProxyIngresses> findEntry(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, KafkaProxyIngress ingress) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec().getKafkaProxyIngresses()).orElse(List.of()).stream()
                .filter(entry -> entry.getIngressRef() != null && name(ingress).equals(entry.getIngressRef().getName()))
                .findFirst();
    }

    /**
     * Finds the {@code spec.kafkaServices[]} entry (if any) targeting the given service.
     *
     * @param kafkaProxyNetworkPolicy the policy
     * @param kafkaService the service
     * @return the entry, if the service is declared by the policy
     */
    public static Optional<KafkaServices> findEntry(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, KafkaService kafkaService) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec().getKafkaServices()).orElse(List.of()).stream()
                .filter(entry -> entry.getServiceRef() != null && name(kafkaService).equals(entry.getServiceRef().getName()))
                .findFirst();
    }

    /**
     * Finds the {@code spec.kafkaProtocolFilters[]} entry (if any) targeting the given filter.
     *
     * @param kafkaProxyNetworkPolicy the policy
     * @param filter the filter
     * @return the entry, if the filter is declared by the policy
     */
    public static Optional<KafkaProtocolFilters> findEntry(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, KafkaProtocolFilter filter) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec().getKafkaProtocolFilters()).orElse(List.of()).stream()
                .filter(entry -> entry.getFilterRef() != null && name(filter).equals(entry.getFilterRef().getName()))
                .findFirst();
    }

    /**
     * Creates the {@link PolicyTarget} for a referenced ingress, having already established that the
     * ingress exists.
     *
     * @param ingress the referenced ingress
     * @param proxyName the name of the proxy the policy applies to
     * @param path the path of the reference within the policy spec, for messages
     * @return a target, or an error target if the ingress cannot be used
     */
    public static PolicyTarget<KafkaProxyIngress> targetForIngress(KafkaProxyIngress ingress,
                                                                   String proxyName,
                                                                   String path) {
        if (!hasResolvedRefsTrue(Optional.ofNullable(ingress.getStatus()).map(s -> s.getConditions()).orElse(List.of()))) {
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaProxyIngress '%s' referenced by %s lacks ResolvedRefs condition with Status:True".formatted(
                            name(ingress), path));
        }
        else if (ingress.getSpec() == null
                || ingress.getSpec().getProxyRef() == null
                || !Objects.equals(proxyName, ingress.getSpec().getProxyRef().getName())) {
            String actualProxy = Optional.ofNullable(ingress.getSpec())
                    .map(s -> s.getProxyRef())
                    .map(r -> r.getName())
                    .orElse(null);
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaProxyIngress '%s' referenced by %s does not have the same proxy ('%s') as this policy ('%s')".formatted(
                            name(ingress), path, actualProxy, proxyName));
        }
        else if (ClusterIpIngressPolicyTarget.isClusterIP(ingress)) {
            return new ClusterIpIngressPolicyTarget(ingress);
        }
        else if (LoadBalancerIngressPolicyTarget.isLoadBalancer(ingress)) {
            return new LoadBalancerIngressPolicyTarget(ingress);
        }
        else if (OpenShiftRouteIngressPolicyTarget.isOpenShiftRoute(ingress)) {
            return new OpenShiftRouteIngressPolicyTarget(ingress);
        }
        else {
            return ErrorPolicyTarget.notAccepted(Condition.REASON_INVALID,
                    "The KafkaProxyIngress '%s' referenced by %s does not specify spec.clusterIP, spec.loadBalancer, or spec.openShiftRoute".formatted(
                            name(ingress), path));
        }
    }

    /**
     * Creates the {@link PolicyTarget} for a referenced service, having already established that the
     * service exists.
     *
     * @param service the referenced service
     * @param reachableServiceNames names of the services reachable from the policy's proxy via a
     *            {@code VirtualKafkaCluster}
     * @param proxyName the name of the proxy the policy applies to
     * @param path the path of the reference within the policy spec, for messages
     * @return a target, or an error target if the service cannot be used
     */
    public static PolicyTarget<KafkaService> targetForService(KafkaService service,
                                                              Set<String> reachableServiceNames,
                                                              String proxyName,
                                                              String path) {
        if (!hasResolvedRefsTrue(Optional.ofNullable(service.getStatus()).map(s -> s.getConditions()).orElse(List.of()))) {
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaService '%s' referenced by %s lacks ResolvedRefs condition with Status:True".formatted(
                            name(service), path));
        }
        else if (!reachableServiceNames.contains(name(service))) {
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaService '%s' referenced by %s is not reachable via a VirtualKafkaCluster of KafkaProxy '%s'".formatted(
                            name(service), path, proxyName));
        }
        else {
            return KafkaServicePolicyTarget.forService(service);
        }
    }

    /**
     * Creates the {@link PolicyTarget} for a referenced filter, having already established that the
     * filter exists.
     *
     * @param filter the referenced filter
     * @param reachableFilterNames names of the filters reachable from the policy's proxy via a
     *            {@code VirtualKafkaCluster}
     * @param proxyName the name of the proxy the policy applies to
     * @param path the path of the reference within the policy spec, for messages
     * @return a target, or an error target if the filter cannot be used
     */
    public static PolicyTarget<KafkaProtocolFilter> targetForFilter(KafkaProtocolFilter filter,
                                                                    Set<String> reachableFilterNames,
                                                                    String proxyName,
                                                                    String path) {
        if (!hasResolvedRefsTrue(Optional.ofNullable(filter.getStatus()).map(s -> s.getConditions()).orElse(List.of()))) {
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaProtocolFilter '%s' referenced by %s lacks ResolvedRefs condition with Status:True".formatted(
                            name(filter), path));
        }
        else if (!reachableFilterNames.contains(name(filter))) {
            return ErrorPolicyTarget.unresolvedRefs(
                    Condition.REASON_TRANSITIVE_REFS_NOT_FOUND,
                    "The KafkaProtocolFilter '%s' referenced by %s is not reachable via a VirtualKafkaCluster of KafkaProxy '%s'".formatted(
                            name(filter), path, proxyName));
        }
        else {
            return new FilterPolicyTarget(filter);
        }
    }

    /**
     * Returns true if any of the given peers is not an {@code ipBlock} peer.
     *
     * @param peers the peers to inspect
     * @return true if at least one peer is not an {@code ipBlock}
     */
    public static boolean hasNonIpBlockPeer(List<NetworkPolicyPeer> peers) {
        return peers.stream().anyMatch(peer -> peer.getIpBlock() == null);
    }

    /**
     * Returns true if any of the given peers is an {@code ipBlock} peer.
     *
     * @param peers the peers to inspect
     * @return true if at least one peer is an {@code ipBlock}
     */
    public static boolean hasIpBlockPeer(List<NetworkPolicyPeer> peers) {
        return peers.stream().anyMatch(peer -> peer.getIpBlock() != null);
    }

    /**
     * Returns true if any of the given peers is an {@code ipBlock} peer using {@code except}.
     *
     * @param peers the peers to inspect
     * @return true if at least one peer excludes CIDRs
     */
    public static boolean hasIpBlockExcept(List<NetworkPolicyPeer> peers) {
        return peers.stream()
                .map(NetworkPolicyPeer::getIpBlock)
                .filter(Objects::nonNull)
                .map(IPBlock::getExcept)
                .filter(Objects::nonNull)
                .anyMatch(except -> !except.isEmpty());
    }

    /**
     * Returns true if any of the given peers is neither a selector peer nor an {@code ipBlock} peer.
     * Such a peer would match everything, which is not expressible for a mechanism such as
     * {@code clusterIP} that only accepts pod and namespace selectors.
     *
     * @param peers the peers to inspect
     * @return true if at least one peer has no selectors and no {@code ipBlock}
     */
    public static boolean hasPeerWithoutSelectors(List<NetworkPolicyPeer> peers) {
        return peers.stream().anyMatch(peer -> peer.getIpBlock() == null
                && peer.getNamespaceSelector() == null
                && peer.getPodSelector() == null);
    }

    /**
     * Returns the peers declared for the given ingress, or an empty list if it has no entry.
     *
     * @param kafkaProxyNetworkPolicy the policy
     * @param ingress the ingress
     * @return the declared peers
     */
    public static List<NetworkPolicyPeer> declaredPeers(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy, KafkaProxyIngress ingress) {
        return findEntry(kafkaProxyNetworkPolicy, ingress)
                .map(KafkaProxyIngresses::getAllowIngressFrom)
                .map(peers -> peers == null ? List.<NetworkPolicyPeer> of() : peers)
                .orElse(List.of());
    }

    private static boolean hasResolvedRefsTrue(List<Condition> conditions) {
        return conditions.stream().anyMatch(Condition::isResolvedRefsTrue);
    }
}
