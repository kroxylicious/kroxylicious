/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.model.networking;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.ClusterIP;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.LoadBalancer;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.OpenShiftRoute;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaservicespec.NodeIdRanges;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaservicespec.NodeIdRangesBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.Tls;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.model.RouteHostDetails;
import io.kroxylicious.kubernetes.operator.model.networking.ProxyNetworkingModel.ClusterIngressNetworkingModelResult;
import io.kroxylicious.kubernetes.operator.model.networking.ProxyNetworkingModel.ClusterNetworkingModel;
import io.kroxylicious.kubernetes.operator.resolver.ClusterResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.IngressResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.ProxyResolutionResult;
import io.kroxylicious.proxy.config.ProxyProtocolMode;

import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;

/**
 * NetworkingPlanner is responsible for:
 * <ul>
 *     <li>planning a ProxyNetworkingModel, which is a logical model of all resources/configuration needed to connect clients to all virtual kafka clusters of the proxy</li>
 *     <li>allocating identifying container ports to the model</li>
 *     <li>detecting ClusterIngressNetworkingModels that are in conflict with each other, and selecting which to accept</li>
 * </ul>
 * We aim to produce a stable model, where port changes are minimised, therefore we may consider broken clusters even though
 * their model will not be manifested as resources.
 */
public class NetworkingPlanner {
    private NetworkingPlanner() {
    }

    private static final List<NodeIdRanges> DEFAULT_NODE_ID_RANGES = List.of(new NodeIdRangesBuilder().withName("default").withStart(0L).withEnd(2L).build());

    static final int PROXY_PORT_START = 9292;
    private static final int SHARED_SNI_PORT = 9291;
    // Kubernetes container port names must be no more than 15 characters (IETF RFC 6335)
    private static final String SHARED_SNI_PORT_NAME = "shared-sni";
    private static final int SHARED_SNI_PROXY_PROTOCOL_PORT = 9290;
    private static final String SHARED_SNI_PROXY_PROTOCOL_PORT_NAME = "shared-sni-pp";

    private static final Logger LOGGER = LoggerFactory.getLogger(NetworkingPlanner.class);

    /**
     * Allocates a ProxyNetworkingModel. The aim is to deterministically produce a model of the ports that will
     * be used by the proxy container. We want this to be as stable as possible, so we will allocate ports
     * to potentially unacceptable virtual clusters if we can.
     *
     * @param primary the KafkaProxy being reconciled
     * @param proxyResolutionResult the resolved dependencies of the proxy
     * @param routeHostDetails the route host details for OpenShift route ingresses
     * @return non-null ProxyIngressModel
     */
    public static ProxyNetworkingModel planNetworking(KafkaProxy primary,
                                                      ProxyResolutionResult proxyResolutionResult, List<RouteHostDetails> routeHostDetails) {
        AtomicInteger identifyingPorts = new AtomicInteger(PROXY_PORT_START);
        // include broken clusters in the model, so that if they are healed the ports will stay the same
        Stream<ClusterResolutionResult> virtualKafkaClusterStream = proxyResolutionResult.allResolutionResultsInClusterNameOrder();
        List<ClusterNetworkingModel> list = virtualKafkaClusterStream
                .map(it -> planClusterNetworking(primary, it, identifyingPorts, routeHostDetails))
                .toList();
        return new ProxyNetworkingModel(list);
    }

    private static ClusterNetworkingModel planClusterNetworking(KafkaProxy primary,
                                                                ClusterResolutionResult clusterResolutionResult,
                                                                AtomicInteger identifyingPorts, List<RouteHostDetails> routeHostDetails) {
        Stream<ClusterIngressNetworkingDefinition> networkingDefinitions = planClusterIngressNetworkingDefinitions(primary, clusterResolutionResult, routeHostDetails);
        List<ClusterIngressNetworkingModelResult> ingressResults = networkingDefinitions.map(networkingDefinition -> {
            int toAllocate = networkingDefinition.numIdentifyingPortsRequired();
            @Nullable
            Integer firstIdentifyingPort = null;
            @Nullable
            Integer lastIdentifyingPort = null;
            @Nullable
            SharedSniContainerPort sharedSniContainerPort = null;
            @Nullable
            IngressConflictException exception = null;
            if (toAllocate != 0) {
                if (identifyingPorts.get() != PROXY_PORT_START) {
                    exception = new IngressConflictException(name(networkingDefinition.ingress()),
                            "Currently we do not support a virtual cluster with multiple ingresses that need unique ports to identify which node the "
                                    + "client is connecting to. We currently do not have a sufficient strategy for port allocation for this case. See https://github.com/kroxylicious/kroxylicious/issues/1902");
                }
                firstIdentifyingPort = identifyingPorts.get();
                lastIdentifyingPort = identifyingPorts.addAndGet(toAllocate) - 1;
            }
            if (networkingDefinition.usesSharedSniPort()) {
                sharedSniContainerPort = networkingDefinition.usesProxyProtocol()
                        ? new SharedSniContainerPort(SHARED_SNI_PROXY_PROTOCOL_PORT, SHARED_SNI_PROXY_PROTOCOL_PORT_NAME)
                        : new SharedSniContainerPort(SHARED_SNI_PORT, SHARED_SNI_PORT_NAME);
            }
            ClusterIngressNetworkingModel networkingModel = networkingDefinition.createNetworkingModel(firstIdentifyingPort, lastIdentifyingPort, sharedSniContainerPort);
            return new ClusterIngressNetworkingModelResult(networkingModel, exception);
        }).toList();
        return new ClusterNetworkingModel(clusterResolutionResult.cluster(), ingressResults);
    }

    static Stream<ClusterIngressNetworkingDefinition> planClusterIngressNetworkingDefinitions(KafkaProxy primary,
                                                                                              ClusterResolutionResult clusterResolutionResult,
                                                                                              List<RouteHostDetails> routeHostDetails) {
        VirtualKafkaCluster cluster = clusterResolutionResult.cluster();
        return clusterResolutionResult.ingressResolutionResults().stream()
                .flatMap(
                        ingressResolutionResult -> {
                            Optional<KafkaProxyIngress> maybeIngress = ingressResolutionResult.ingressResolutionResult().maybeReferentResource();
                            Optional<KafkaService> maybeService = clusterResolutionResult.serviceResolutionResult().maybeReferentResource();
                            // skip if ingress or service unresolved
                            return maybeIngress.map(
                                    ingress -> planClusterIngressNetworkingDefinition(primary, ingressResolutionResult, ingress, maybeService, cluster, routeHostDetails))
                                    .orElseGet(Stream::empty);
                        });
    }

    @NonNull
    private static Stream<ClusterIngressNetworkingDefinition> planClusterIngressNetworkingDefinition(KafkaProxy primary,
                                                                                                     IngressResolutionResult ingressResolutionResult,
                                                                                                     KafkaProxyIngress ingress,
                                                                                                     Optional<KafkaService> service,
                                                                                                     VirtualKafkaCluster cluster,
                                                                                                     List<RouteHostDetails> routeHostDetails) {
        // todo we should change this so that we skip if KafkaService is not resolved
        List<NodeIdRanges> nodeIdRanges = service.map(s -> s.getSpec().getNodeIdRanges()).orElse(DEFAULT_NODE_ID_RANGES);
        try {
            ClusterIngressNetworkingDefinition definition = clusterIngressNetworkingDefinition(primary, cluster, ingress, nodeIdRanges,
                    ingressResolutionResult.ingress().getTls(), routeHostDetails);
            return Stream.of(
                    definition);
        }
        catch (NetworkPlanningException e) {
            LOGGER.atWarn()
                    .addKeyValue("ingress", name(ingress))
                    .addKeyValue("cluster", name(cluster))
                    .setCause(e)
                    .log("Skipping ingress for cluster due to planning exception");
            return Stream.empty();
        }
    }

    private static ClusterIngressNetworkingDefinition clusterIngressNetworkingDefinition(KafkaProxy primary,
                                                                                         VirtualKafkaCluster cluster,
                                                                                         KafkaProxyIngress ingress,
                                                                                         List<NodeIdRanges> nodeIdRanges,
                                                                                         @Nullable Tls tls,
                                                                                         List<RouteHostDetails> routeHostDetails) {
        ClusterIP clusterIP = ingress.getSpec().getClusterIP();
        LoadBalancer loadBalancer = ingress.getSpec().getLoadBalancer();
        OpenShiftRoute openShiftRoute = ingress.getSpec().getOpenShiftRoute();
        if (clusterIP != null) {
            switch (clusterIP.getProtocol()) {
                case TCP -> {
                    return new TcpClusterIPClusterIngressNetworkingDefinition(ingress, cluster, primary, nodeIdRanges);
                }
                case TLS -> {
                    return new TlsClusterIPClusterIngressNetworkingDefinition(ingress, cluster, primary, nodeIdRanges, tls);
                }
                default -> throw new IllegalStateException("Unexpected clusterIP protocol: " + clusterIP.getProtocol());
            }
        }
        else if (loadBalancer != null) {
            validateNotNull(tls, "LoadBalancer requires TLS to be provided by the virtualkafkacluster");
            return new LoadBalancerClusterIngressNetworkingDefinition(ingress, cluster, loadBalancer, tls);
        }
        else if (openShiftRoute != null) {
            validateNotNull(tls, "OpenShiftRoute requires TLS to be provided by the virtualkafkacluster");
            return new OpenShiftRouteClusterIngressNetworkingDefinition(primary, ingress, cluster, openShiftRoute, nodeIdRanges, tls, routeHostDetails);
        }
        else {
            throw new NetworkPlanningException("ingress must have either clusterIP, loadBalancer, or openShiftRoute specified");
        }
    }

    /**
     * ClusterIngressNetworkingDefinition definition for a single VirtualKafkaCluster, KafkaProxyIngress pair that:
     * <ol>
     *     <li>declares the requirements of the Ingress (e.g. how many identifying ports it requires)</li>
     *     <li>can instantiate IngressModel</li>
     * </ol>
     * Corresponds to a single ingress item in the VirtualKafkaCluster spec.ingresses
     */
    private interface ClusterIngressNetworkingDefinition {

        /**
         * The raw resource that was translated into this definition
         * @return resource
         */
        KafkaProxyIngress ingress();

        /**
         * Create an ClusterIngressNetworkingModel with identifying ports allocated to it. Identifying meaning that
         * the port on the container is expected to unambiguously identify which node the client is connecting to.
         * I.e. using a port-per-broker strategy at the proxy.
         *
         * @param firstIdentifyingPort the first identifying port allocated to this Ingress
         * @param lastIdentifyingPort the last identifying port (inclusive) allocated to this Ingress
         * @param sharedSniPort the shared SNI port (if definition required SNI port)
         * @return a non-null ClusterIngressNetworkingModel
         */
        ClusterIngressNetworkingModel createNetworkingModel(@Nullable Integer firstIdentifyingPort,
                                                            @Nullable Integer lastIdentifyingPort,
                                                            @Nullable SharedSniContainerPort sharedSniContainerPort);

        /**
         * Some Ingress strategies require a set of ports in the proxy pod to be unique and exclusive so that the Proxy
         * can use the client's connection port to identify the cluster and upstream node id they want to communicate with.
         *
         * @return the number of identifying ports this ingress requires
         */
        default int numIdentifyingPortsRequired() {
            return 0;
        }

        default boolean usesSharedSniPort() {
            return false;
        }

        default boolean usesProxyProtocol() {
            return false;
        }
    }

    private record TcpClusterIPClusterIngressNetworkingDefinition(
                                                                  KafkaProxyIngress ingress,
                                                                  VirtualKafkaCluster cluster,
                                                                  KafkaProxy primary,
                                                                  List<NodeIdRanges> nodeIdRanges)
            implements ClusterIngressNetworkingDefinition {

        @Override
        @SuppressFBWarnings("NP_PARAMETER_MUST_BE_NONNULL_BUT_MARKED_AS_NULLABLE")
        public ClusterIngressNetworkingModel createNetworkingModel(@Nullable Integer firstIdentifyingPort,
                                                                   @Nullable Integer lastIdentifyingPort,
                                                                   @Nullable SharedSniContainerPort sharedSniContainerPort) {
            validateNotNull(firstIdentifyingPort, "firstIdentifyingPort must be non null for ClusterIP ingress");
            validateNotNull(lastIdentifyingPort, "lastIdentifyingPort must be non null for ClusterIP ingress");
            return new TcpClusterIPClusterIngressNetworkingModel(primary, cluster, ingress, nodeIdRanges, firstIdentifyingPort, lastIdentifyingPort);
        }

        @Override
        public int numIdentifyingPortsRequired() {
            return TcpClusterIPClusterIngressNetworkingModel.numIdentifyingPortsRequired(nodeIdRanges);
        }

    }

    private record TlsClusterIPClusterIngressNetworkingDefinition(
                                                                  KafkaProxyIngress ingress,
                                                                  VirtualKafkaCluster cluster,
                                                                  KafkaProxy primary,
                                                                  List<NodeIdRanges> nodeIdRanges,
                                                                  @Nullable Tls tls)
            implements ClusterIngressNetworkingDefinition {

        @Override
        @SuppressFBWarnings("NP_PARAMETER_MUST_BE_NONNULL_BUT_MARKED_AS_NULLABLE")
        public ClusterIngressNetworkingModel createNetworkingModel(@Nullable Integer firstIdentifyingPort,
                                                                   @Nullable Integer lastIdentifyingPort,
                                                                   @Nullable SharedSniContainerPort sharedSniContainerPort) {
            validateNotNull(sharedSniContainerPort, "sharedSniContainerPort must be non null for TLS ClusterIP ingress");
            validateNotNull(tls, "tls must be non null for TLS ClusterIP ingress");
            return new TlsClusterIPClusterIngressNetworkingModel(primary, cluster, ingress, nodeIdRanges, tls, sharedSniContainerPort);
        }

        @Override
        public boolean usesSharedSniPort() {
            return true;
        }
    }

    private record LoadBalancerClusterIngressNetworkingDefinition(
                                                                  KafkaProxyIngress ingress,
                                                                  VirtualKafkaCluster cluster,
                                                                  LoadBalancer loadBalancer,
                                                                  Tls tls)
            implements ClusterIngressNetworkingDefinition {

        @Override
        @SuppressFBWarnings("NP_PARAMETER_MUST_BE_NONNULL_BUT_MARKED_AS_NULLABLE")
        public ClusterIngressNetworkingModel createNetworkingModel(@Nullable Integer firstIdentifyingPort,
                                                                   @Nullable Integer lastIdentifyingPort,
                                                                   @Nullable SharedSniContainerPort sharedSniContainerPort) {
            validateNotNull(sharedSniContainerPort, "sharedSniContainerPort must be non null for LoadBalancer ingress");
            return new LoadBalancerClusterIngressNetworkingModel(cluster, ingress, loadBalancer, tls, sharedSniContainerPort);
        }

        @Override
        public boolean usesSharedSniPort() {
            return true;
        }

        @Override
        public boolean usesProxyProtocol() {
            return ResourcesUtil.toProxyProtocolMode(loadBalancer.getProxyProtocol())
                    .map(mode -> mode == ProxyProtocolMode.REQUIRED)
                    .orElse(false);
        }
    }

    private record OpenShiftRouteClusterIngressNetworkingDefinition(
                                                                    KafkaProxy primary,
                                                                    KafkaProxyIngress ingress,
                                                                    VirtualKafkaCluster cluster,
                                                                    OpenShiftRoute openShiftRoute,
                                                                    List<NodeIdRanges> nodeIdRanges,
                                                                    Tls tls, List<RouteHostDetails> routeHostDetails)
            implements ClusterIngressNetworkingDefinition {

        @Override
        @SuppressFBWarnings("NP_PARAMETER_MUST_BE_NONNULL_BUT_MARKED_AS_NULLABLE")
        public ClusterIngressNetworkingModel createNetworkingModel(@Nullable Integer firstIdentifyingPort,
                                                                   @Nullable Integer lastIdentifyingPort,
                                                                   @Nullable SharedSniContainerPort sharedSniContainerPort) {
            validateNotNull(sharedSniContainerPort, "sharedSniContainerPort must be non null for OpenShiftRoute ingress");
            return new RouteClusterIngressNetworkingModel(primary, cluster, ingress, openShiftRoute, nodeIdRanges, tls, sharedSniContainerPort, routeHostDetails);
        }

        @Override
        public boolean usesSharedSniPort() {
            return true;
        }
    }

    private static void validateNotNull(@Nullable Object object, String message) {
        if (object == null) {
            throw new NetworkPlanningException(message);
        }
    }

}
