/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.model.networking;

import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import io.fabric8.kubernetes.api.model.ContainerPort;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.openshift.api.model.RouteBuilder;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.Tls;
import io.kroxylicious.proxy.config.NodeIdentificationStrategyFactory;
import io.kroxylicious.proxy.config.ProxyProtocolMode;

/**
 * Represents the client-facing resources, and backend plumbing required to enable a client to
 * connect to a Virtual Kafka Cluster on one of it's declared ingresses.
 * Client-facing resources could include one-of:
 * <ul>
 *     <li>kubernetes ClusterIP Services for in-cluster access</li>
 *     <li>kubernetes LoadBalancer Services for off-cluster access</li>
 * </ul>
 * Backend plumbing will include:
 * <ul>
 *     <li>container ports exposed on the Proxy Pod</li>
 *     <li>gateway configuration in the Proxy Config</li>
 * </ul>
 */
public interface ClusterIngressNetworkingModel {

    /**
     * The VirtualKafkaCluster underlying this model
     * @return a VirtualKafkaCluster
     */
    VirtualKafkaCluster cluster();

    /**
     * The KafkaProxyIngress underlying this model
     * @return a KafkaProxyIngress
     */
    KafkaProxyIngress ingress();

    /**
     * Kubernetes Services to be created for this model
     * @return a stream of ServiceBuilders
     */
    Stream<ServiceBuilder> services();

    /**
     * OpenShift Routes to be created for this model.
     * @return a stream of RouteBuilders
     */
    Stream<RouteBuilder> routes();

    /**
     * ContainerPorts to be added to the proxy for this model. These ports will be used to uniquely
     * identify an upstream node, so they cannot be shared with other ClusterIngressNetworkingModel
     * instances.
     * @return a stream of ContainerPorts
     */
    Stream<ContainerPort> identifyingProxyContainerPorts();

    /**
     * The node identification strategy to be injected into the Proxy Config for this model
     * @return a NodeIdentificationStrategy
     */
    NodeIdentificationStrategyFactory nodeIdentificationStrategy();

    /**
     * The downstream TLS to be injected into the Proxy Config for this model, if available.
     * @return an optional containing the TLS configuration, or empty if not available
     */
    Optional<Tls> downstreamTls();

    /**
     * The runtime proxy protocol mode configured for this ingress, if any.
     * Only LoadBalancer ingresses support PROXY protocol; all others return empty.
     * @return the runtime mode, or empty if proxy protocol is not configured
     */
    default Optional<ProxyProtocolMode> proxyProtocolMode() {
        return Optional.empty();
    }

    /**
     * The shared SNI container port used by this model, if any.
     * @return the shared SNI container port spec, or empty if this model does not use a shared SNI port
     */
    default Optional<SharedSniContainerPort> sharedSniContainerPort() {
        return Optional.empty();
    }

    /**
     * The ports this ingress exposes on the proxy pods, used when generating {@code NetworkPolicy}
     * rules. For port-identifies-node ingresses these are the per-node identifying ports; for
     * SNI-based ingresses they are the shared SNI port.
     *
     * @return the client-facing ports on the proxy pod, deduplicated and sorted
     */
    default IntStream ingressPorts() {
        return IntStream.concat(
                identifyingProxyContainerPorts().mapToInt(ContainerPort::getContainerPort),
                sharedSniContainerPort().stream().mapToInt(SharedSniContainerPort::containerPort))
                .distinct()
                .sorted();
    }

    /**
     * Describes the requirements this model has for a shared laod balancer service, if any
     * @return optional completed with the requirements if this model requires ingress via the shared LoadBalancer Service, else empty
     */
    default Optional<SharedLoadBalancerServiceRequirements> sharedLoadBalancerServiceRequirements() {
        return Optional.empty();
    }

    /** Annotation key prefix reserved for operator-managed annotations. */
    String RESERVED_ANNOTATION_PREFIX = "kroxylicious.io/";

    /**
     * Applies {@code spec.infrastructure.annotations} from the KafkaProxyIngress to the provided metadata builder.
     * Infrastructure annotations are applied before operator-managed annotations, so operator annotations
     * will override any conflicting keys. Annotations with the {@code kroxylicious.io/} prefix are reserved
     * for operator use and are silently dropped.
     * @param builder the ObjectMetaBuilder to add annotations to
     */
    default void applyInfrastructureAnnotations(ObjectMetaBuilder builder) {
        var infrastructure = ingress().getSpec().getInfrastructure();
        if (infrastructure != null && infrastructure.getAnnotations() != null) {
            infrastructure.getAnnotations().entrySet().stream()
                    .filter(e -> !e.getKey().startsWith(RESERVED_ANNOTATION_PREFIX))
                    .forEach(e -> builder.addToAnnotations(e.getKey(), e.getValue()));
        }
    }
}
