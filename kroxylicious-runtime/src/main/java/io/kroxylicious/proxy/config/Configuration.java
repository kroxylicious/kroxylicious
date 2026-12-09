/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.proxy.config;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import io.kroxylicious.proxy.bootstrap.RouterChainFactory;
import io.kroxylicious.proxy.config.admin.ManagementConfiguration;
import io.kroxylicious.proxy.internal.routing.DirectRouting;
import io.kroxylicious.proxy.internal.routing.DynamicRouting;
import io.kroxylicious.proxy.internal.routing.RouteDescriptor;
import io.kroxylicious.proxy.internal.routing.RoutingModel;
import io.kroxylicious.proxy.internal.routing.UpstreamClusterModel;
import io.kroxylicious.proxy.model.VirtualClusterModel;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The root of the proxy configuration.
 * <br>
 *
 * @param management management configuration
 * @param clusterDefinitions Named target cluster definitions, referenced by virtual clusters and routes.
 * @param filterDefinitions A list of named filter definitions (names must be unique)
 * @param defaultFilters The names of the {@link #filterDefinitions()} to be use when a {@link VirtualCluster} doesn't specify its own {@link VirtualCluster#filters()}.
 * @param routerDefinitions Named router definitions.
 * @param virtualClusters The virtual clusters
 * @param micrometer The micrometer config
 * @param useIoUring true to use iouring
 * @param development Development options
 * @param network Controls aspects of network configuration for the proxy.
 */
@JsonPropertyOrder({ "management", "clusterDefinitions", "filterDefinitions", "defaultFilters", "routerDefinitions", "virtualClusters", "micrometer", "useIoUring",
        "development", "network" })
@SuppressWarnings("removal") // targetCluster() scheduled for removal
public record Configuration(
                            @Nullable ManagementConfiguration management,
                            @Nullable List<ClusterDefinition> clusterDefinitions,
                            @Nullable List<NamedFilterDefinition> filterDefinitions,
                            @Nullable List<String> defaultFilters,
                            @Nullable List<RouterDefinition> routerDefinitions,
                            @JsonProperty(required = true) List<VirtualCluster> virtualClusters,
                            @Nullable List<MicrometerDefinition> micrometer,
                            boolean useIoUring,
                            Optional<Map<String, Object>> development,
                            @Nullable NetworkDefinition network) {

    private static final Logger LOGGER = LoggerFactory.getLogger(Configuration.class);

    /**
     * Creates an instance of configuration.
     *
     */
    public Configuration {
        Objects.requireNonNull(development);
        if (virtualClusters == null || virtualClusters.isEmpty()) {
            throw new IllegalConfigurationException("At least one virtual cluster must be defined.");
        }

        validateNoDuplicatedClusterNames(virtualClusters);
        Set<String> targetClusterNames = validateClusterDefinitions(clusterDefinitions);
        validateVirtualClusterNamedTargets(virtualClusters, targetClusterNames);

        Set<String> filterDefsByName = Set.of();
        if (filterDefinitions != null) {
            Map<String, List<NamedFilterDefinition>> groupdByName = filterDefinitions.stream().collect(Collectors.groupingBy(NamedFilterDefinition::name));
            var duplicatedNames = groupdByName.entrySet().stream().filter(entry -> entry.getValue().size() > 1).map(Map.Entry::getKey).toList();
            if (!duplicatedNames.isEmpty()) {
                throw new IllegalConfigurationException("'filterDefinitions' contains multiple items with the same names: " + duplicatedNames);
            }

            filterDefsByName = filterDefinitions.stream().map(NamedFilterDefinition::name).collect(Collectors.toSet());
            checkNamedFiltersAreDefined(filterDefsByName, defaultFilters, "defaultFilters");
            for (var virtualCluster : virtualClusters) {
                checkNamedFiltersAreDefined(filterDefsByName, virtualCluster.filters(), "virtualClusters." + virtualCluster.name() + ".filters");
            }
        }

        validateRouterDefinitions(routerDefinitions, targetClusterNames, filterDefsByName);
        validateVirtualClusterReceivers(virtualClusters, targetClusterNames, routerDefinitions);

        if (filterDefinitions != null) {
            checkAllNamedFilterAreUsed(filterDefinitions, virtualClusters, defaultFilters, routerDefinitions);
        }

        validateProxyProtocolPortConsistency(virtualClusters);
    }

    /**
     * Validates that cluster definition names are unique and returns the set of names.
     */
    private static Set<String> validateClusterDefinitions(@Nullable List<ClusterDefinition> clusterDefinitions) {
        if (clusterDefinitions == null || clusterDefinitions.isEmpty()) {
            return Set.of();
        }
        return validateUniqueNames(clusterDefinitions, ClusterDefinition::name, "clusterDefinitions");
    }

    /**
     * Validates that router definition names are unique, that all route filter references
     * are defined, and that the router graph is a valid DAG.
     */
    private static void validateRouterDefinitions(@Nullable List<RouterDefinition> routerDefinitions,
                                                  Set<String> targetClusterNames,
                                                  Set<String> filterDefsByName) {
        if (routerDefinitions == null || routerDefinitions.isEmpty()) {
            return;
        }
        validateUniqueNames(routerDefinitions, RouterDefinition::name, "routerDefinitions");

        for (var router : routerDefinitions) {
            for (var route : router.routes()) {
                if (route.filters() != null) {
                    String componentName = "routerDefinitions." + router.name() + ".routes." + route.name() + ".filters";
                    checkNamedFiltersAreDefined(filterDefsByName, route.filters(), componentName);
                }
            }
        }

        RouterGraphValidator.validate(routerDefinitions, targetClusterNames);
    }

    /**
     * Validates that named target cluster references in virtual clusters resolve to known cluster definitions.
     */
    private static void validateVirtualClusterNamedTargets(List<VirtualCluster> virtualClusters,
                                                           Set<String> targetClusterNames) {
        for (var vc : virtualClusters) {
            if (vc.namedTargetCluster() != null && !targetClusterNames.contains(vc.namedTargetCluster())) {
                throw new IllegalConfigurationException(
                        "Virtual cluster '" + vc.name() + "' references unknown target cluster '" + vc.namedTargetCluster() + "'");
            }
        }
    }

    /**
     * Validates that virtual cluster target references (both cluster and router) resolve
     * to known definitions.
     */
    private static void validateVirtualClusterReceivers(List<VirtualCluster> virtualClusters,
                                                        Set<String> targetClusterNames,
                                                        @Nullable List<RouterDefinition> routerDefinitions) {
        Set<String> routerNames = Optional.ofNullable(routerDefinitions).orElse(List.of()).stream()
                .map(RouterDefinition::name)
                .collect(Collectors.toSet());

        for (var vc : virtualClusters) {
            if (vc.namedTargetCluster() != null && !targetClusterNames.contains(vc.namedTargetCluster())) {
                throw new IllegalConfigurationException(
                        "Virtual cluster '" + vc.name() + "' references unknown target cluster '" + vc.namedTargetCluster() + "'");
            }
            if (vc.router() != null && !routerNames.contains(vc.router())) {
                throw new IllegalConfigurationException(
                        "Virtual cluster '" + vc.name() + "' references unknown router '" + vc.router() + "'");
            }
        }
    }

    private static void checkNamedFiltersAreDefined(Set<String> filterDefsByName,
                                                    @Nullable List<String> filterNames,
                                                    String componentName) {
        var unknown = Optional.ofNullable(filterNames)
                .orElse(List.of())
                .stream()
                .filter(filterName -> !filterDefsByName.contains(filterName))
                .toList();
        if (!unknown.isEmpty()) {
            throw new IllegalConfigurationException("'" + componentName + "' references filters not defined in 'filterDefinitions': " + unknown);
        }
    }

    /**
     * Validates that virtual cluster names are unique (case-insensitive comparison).
     */
    private void validateNoDuplicatedClusterNames(List<VirtualCluster> clusters) {
        Set<String> seen = new HashSet<>();
        Set<String> duplicates = new LinkedHashSet<>();
        for (var vc : clusters) {
            if (!seen.add(vc.name().toLowerCase(Locale.ROOT))) {
                duplicates.add(vc.name().toLowerCase(Locale.ROOT));
            }
        }
        if (!duplicates.isEmpty()) {
            throw new IllegalConfigurationException(
                    "Virtual cluster must be unique (case insensitive). The following virtual cluster names are duplicated: [%s]".formatted(
                            String.join(", ", duplicates)));
        }
    }

    private static <T> Set<String> validateUniqueNames(List<T> items,
                                                       Function<T, String> nameExtractor,
                                                       String context) {
        Set<String> seen = new HashSet<>();
        Set<String> duplicates = new LinkedHashSet<>();
        for (T item : items) {
            if (!seen.add(nameExtractor.apply(item))) {
                duplicates.add(nameExtractor.apply(item));
            }
        }
        if (!duplicates.isEmpty()) {
            throw new IllegalConfigurationException(
                    "'" + context + "' contains duplicate names: " + duplicates);
        }
        return seen;
    }

    private static void checkAllNamedFilterAreUsed(List<NamedFilterDefinition> filterDefinitions,
                                                   List<VirtualCluster> clusters,
                                                   @Nullable List<String> defaultFilters,
                                                   @Nullable List<RouterDefinition> routerDefinitions) {
        var defined = filterDefinitions.stream().map(NamedFilterDefinition::name).collect(Collectors.toCollection(HashSet::new));
        if (defaultFilters != null) {
            defaultFilters.forEach(defined::remove);
        }
        clusters.stream()
                .map(VirtualCluster::filters)
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .forEach(defined::remove);
        if (routerDefinitions != null) {
            routerDefinitions.stream()
                    .flatMap(r -> r.routes().stream())
                    .map(RouteDefinition::filters)
                    .filter(Objects::nonNull)
                    .flatMap(Collection::stream)
                    .forEach(defined::remove);
        }
        if (!defined.isEmpty()) {
            throw new IllegalConfigurationException(
                    "'filterDefinitions' defines filters which are not used in 'defaultFilters', "
                            + "in any virtual cluster's 'filters', or in any route's 'filters': " + defined);
        }
    }

    private VirtualClusterModel toVirtualClusterModel(VirtualCluster virtualCluster,
                                                      List<NamedFilterDefinition> filterDefinitions,
                                                      Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                                      Map<String, RouterDefinition> routersByName,
                                                      Map<String, ClusterDefinition> clustersByName,
                                                      PluginFactoryRegistry pfr) {
        RoutingModel routing;
        if (virtualCluster.router() != null) {
            var routeDescriptors = resolveRouteDescriptors(virtualCluster, filterDefinitionsByName, routersByName, clustersByName);
            var allRouteDescriptors = resolveAllRouteDescriptors(virtualCluster, filterDefinitionsByName, routersByName, clustersByName);
            var routerChainFactory = RouterChainFactory.forVirtualCluster(pfr, virtualCluster, routersByName);
            var clusterModels = new HashMap<String, UpstreamClusterModel>();
            for (var entry : allRouteDescriptors.entrySet()) {
                if (entry.getValue().targetsCluster()) {
                    clusterModels.put(entry.getKey(), UpstreamClusterModel.build(entry.getValue().clusterName(), entry.getValue().targetCluster(), pfr));
                }
            }
            routing = new DynamicRouting(virtualCluster.router(), routeDescriptors, allRouteDescriptors, routerChainFactory, clusterModels);
        }
        else {
            var targetCluster = resolveDirectTargetCluster(virtualCluster, clustersByName);
            routing = new DirectRouting(DirectRouting.routeName(virtualCluster.name()),
                    UpstreamClusterModel.build(virtualCluster.namedTargetCluster(), targetCluster, pfr));
        }

        VirtualClusterModel virtualClusterModel = new VirtualClusterModel(virtualCluster.name(),
                routing,
                virtualCluster.logNetwork(),
                virtualCluster.logFrames(),
                filterDefinitions,
                virtualCluster.topicNameCacheConfig(),
                virtualCluster.subjectBuilder(),
                virtualCluster.effectiveDrainTimeout(),
                pfr);

        addGateways(virtualCluster.gateways(), virtualClusterModel);

        return virtualClusterModel;
    }

    private TargetCluster resolveDirectTargetCluster(VirtualCluster virtualCluster,
                                                     Map<String, ClusterDefinition> clustersByName) {
        if (virtualCluster.targetCluster() != null) {
            return virtualCluster.targetCluster();
        }
        if (virtualCluster.namedTargetCluster() != null) {
            return Optional.ofNullable(clustersByName.get(virtualCluster.namedTargetCluster()))
                    .orElseThrow(() -> new IllegalConfigurationException(
                            "Virtual cluster '" + virtualCluster.name() + "' references unknown target cluster '"
                                    + virtualCluster.namedTargetCluster() + "'"))
                    .toTargetCluster();
        }
        throw new IllegalConfigurationException(
                "Virtual cluster '" + virtualCluster.name() + "' must specify either a targetCluster, a namedTargetCluster, or a router");
    }

    @Nullable
    private static TargetCluster resolveNamedTargetCluster(String name, Map<String, ClusterDefinition> clustersByName) {
        ClusterDefinition cd = clustersByName.get(name);
        return cd != null ? cd.toTargetCluster() : null;
    }

    private Map<String, RouteDescriptor> resolveRouteDescriptors(
                                                                 VirtualCluster virtualCluster,
                                                                 Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                                                 Map<String, RouterDefinition> routersByName,
                                                                 Map<String, ClusterDefinition> clustersByName) {
        RouterDefinition rd = routersByName.get(virtualCluster.router());
        if (rd == null) {
            throw new IllegalConfigurationException(
                    "Virtual cluster '" + virtualCluster.name() + "' references unknown router '"
                            + virtualCluster.router() + "'");
        }
        return resolveRouterRoutes(rd, filterDefinitionsByName, clustersByName);
    }

    private Map<String, RouteDescriptor> resolveRouterRoutes(
                                                             RouterDefinition rd,
                                                             Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                                             Map<String, ClusterDefinition> clustersByName) {
        return rd.routes().stream()
                .collect(Collectors.toMap(
                        RouteDefinition::name,
                        route -> {
                            TargetCluster tc = route.cluster() != null
                                    ? resolveNamedTargetCluster(route.cluster(), clustersByName)
                                    : null;
                            List<NamedFilterDefinition> routeFilters = route.filters() != null
                                    ? resolveFilterNames(filterDefinitionsByName, route.filters())
                                    : List.of();
                            return new RouteDescriptor(route.name(), route.id(), tc, route.cluster(), route.router(), routeFilters);
                        }));
    }

    /**
     * Resolves route descriptors for all routers reachable from the virtual cluster's
     * router graph. Top-level routes use their local (unqualified) names to match existing
     * frame routing behaviour. Nested routes use qualified names ({@code routerName/routeName})
     * to avoid collisions since route names are only unique within a single router.
     */
    private Map<String, RouteDescriptor> resolveAllRouteDescriptors(
                                                                    VirtualCluster virtualCluster,
                                                                    Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                                                    Map<String, RouterDefinition> routersByName,
                                                                    Map<String, ClusterDefinition> clustersByName) {
        RouterDefinition topRouter = routersByName.get(virtualCluster.router());
        if (topRouter == null) {
            throw new IllegalStateException(
                    "Virtual cluster '" + virtualCluster.name() + "' references router '" + virtualCluster.router()
                            + "' that was not found in routersByName — this is a bug");
        }
        Map<String, RouteDescriptor> topLevel = resolveRouterRoutes(topRouter, filterDefinitionsByName, clustersByName);
        Map<String, RouteDescriptor> all = new HashMap<>(topLevel);
        for (var entry : topLevel.entrySet()) {
            if (entry.getValue().targetsRouter()) {
                String nestedRouterName = entry.getValue().routerName();
                RouterDefinition nested = routersByName.get(nestedRouterName);
                if (nested == null) {
                    throw new IllegalStateException(
                            "Route '" + entry.getKey() + "' references router '" + nestedRouterName
                                    + "' that was not found in routersByName — this is a bug");
                }
                collectNestedRouteDescriptors(nested, routersByName, filterDefinitionsByName, clustersByName, all);
            }
        }
        return all;
    }

    private void collectNestedRouteDescriptors(
                                               RouterDefinition router,
                                               Map<String, RouterDefinition> routersByName,
                                               Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                               Map<String, ClusterDefinition> clustersByName,
                                               Map<String, RouteDescriptor> collector) {
        Map<String, RouteDescriptor> routerRoutes = resolveRouterRoutes(router, filterDefinitionsByName, clustersByName);
        for (var entry : routerRoutes.entrySet()) {
            String qualifiedName = router.name() + "/" + entry.getKey();
            collector.put(qualifiedName, entry.getValue());
            RouteDescriptor desc = entry.getValue();
            if (desc.targetsRouter()) {
                String nestedRouterName = desc.routerName();
                RouterDefinition nested = routersByName.get(nestedRouterName);
                if (nested == null) {
                    throw new IllegalStateException(
                            "Route '" + entry.getKey() + "' in router '" + router.name() + "' references router '"
                                    + nestedRouterName + "' that was not found in routersByName — this is a bug");
                }
                collectNestedRouteDescriptors(nested, routersByName, filterDefinitionsByName, clustersByName, collector);
            }
        }
    }

    private static void addGateways(List<VirtualClusterGateway> gateways, VirtualClusterModel virtualClusterModel) {
        gateways.forEach(gateway -> {
            try {
                var nodeIdentificationStrategy = gateway.buildNodeIdentificationStrategy(virtualClusterModel.getClusterName());
                var tls = gateway.tls();
                virtualClusterModel.addGateway(gateway.name(), nodeIdentificationStrategy, tls, gateway.proxyProtocolMode());
            }
            catch (SniHostIdentifiesNodeIdentificationStrategy.UnresolvedHostException e) {
                LOGGER.atWarn()
                        .addKeyValue("gateway", gateway.name())
                        .log("Not adding gateway due to unresolved host (associated OpenShift Route may not be ready yet)");
            }
        });
    }

    /**
     * The micrometer configuration hook definitions.
     *
     * @return the configured micrometer definitions, or an empty list if none were configured
     */
    public List<MicrometerDefinition> getMicrometer() {
        return micrometer() == null ? List.of() : micrometer();
    }

    /**
     * Whether the proxy should use the io_uring based Netty transport.
     *
     * @return true if io_uring is to be used
     */
    public boolean isUseIoUring() {
        return useIoUring();
    }

    /**
     * Builds the runtime {@link VirtualClusterModel} for every virtual cluster in this configuration.
     *
     * @param pfr registry used to resolve plugin (e.g. filter and router) implementations
     * @return the virtual cluster models
     */
    public List<VirtualClusterModel> virtualClusterModel(PluginFactoryRegistry pfr) {
        var filterDefinitionsByName = buildFilterDefinitionsByName();
        var routersByName = buildDefinitionsByName(routerDefinitions, RouterDefinition::name);
        var clustersByName = buildDefinitionsByName(clusterDefinitions, ClusterDefinition::name);

        return virtualClusters.stream()
                .map(virtualCluster -> {
                    List<NamedFilterDefinition> filterDefinitions = namedFilterDefinitionsForCluster(
                            filterDefinitionsByName, virtualCluster);
                    return toVirtualClusterModel(virtualCluster, filterDefinitions,
                            filterDefinitionsByName, routersByName, clustersByName, pfr);
                })
                .toList();
    }

    private static void validateProxyProtocolPortConsistency(List<VirtualCluster> virtualClusters) {
        Map<Integer, ProxyProtocolMode> portModes = new HashMap<>();
        Map<Integer, String> portGatewayDescriptions = new HashMap<>();
        for (VirtualCluster vc : virtualClusters) {
            for (VirtualClusterGateway gw : vc.gateways()) {
                int port = gw.bootstrapPort();
                if (port == 0) {
                    continue; // OS-assigned ports are always unique, no conflict possible
                }
                ProxyProtocolMode mode = gw.proxyProtocolMode();
                String description = "gateway '%s' in virtual cluster '%s'".formatted(gw.name(), vc.name());
                ProxyProtocolMode existing = portModes.put(port, mode);
                String existingDescription = portGatewayDescriptions.put(port, description);
                if (existing != null && existing != mode) {
                    throw new IllegalConfigurationException(
                            ("Gateway '%s' in virtual cluster '%s' on port %d has proxyProtocol mode %s "
                                    + "but %s on the same port uses %s. "
                                    + "All gateways sharing a port must use the same proxyProtocol mode.")
                                    .formatted(gw.name(), vc.name(), port, mode, existingDescription, existing));
                }
            }
        }
    }

    /**
     * Builds the {@link VirtualClusterModel} for a single virtual cluster by name. Unlike
     * {@link #virtualClusterModel(PluginFactoryRegistry)}, this avoids constructing models
     * (and therefore avoids running each filter's {@code initialize()}) for any virtual cluster
     * other than the one requested. Used by {@code OperationsPlanner} so a reconfigure that
     * targets one cluster doesn't orphan-initialise the filters of unrelated clusters.
     *
     * @param pfr registry used to resolve plugin (e.g. filter and router) implementations
     * @param clusterName name of the virtual cluster whose model is to be built
     * @return the virtual cluster model for the named cluster
     * @throws IllegalArgumentException if no virtual cluster with that name exists in this configuration
     */
    public VirtualClusterModel virtualClusterModel(PluginFactoryRegistry pfr, String clusterName) {
        var filterDefinitionsByName = buildFilterDefinitionsByName();
        var routersByName = buildDefinitionsByName(routerDefinitions, RouterDefinition::name);
        var clustersByName = buildDefinitionsByName(clusterDefinitions, ClusterDefinition::name);

        return virtualClusters.stream()
                .filter(virtualCluster -> virtualCluster.name().equals(clusterName))
                .findFirst()
                .map(virtualCluster -> {
                    List<NamedFilterDefinition> filterDefinitions = namedFilterDefinitionsForCluster(filterDefinitionsByName, virtualCluster);
                    return toVirtualClusterModel(virtualCluster, filterDefinitions, filterDefinitionsByName, routersByName, clustersByName, pfr);
                })
                .orElseThrow(() -> new IllegalArgumentException("No virtual cluster named '" + clusterName + "' in this configuration"));
    }

    private Map<String, NamedFilterDefinition> buildFilterDefinitionsByName() {
        return Optional.ofNullable(this.filterDefinitions()).orElse(List.of())
                .stream()
                .collect(Collectors.toMap(NamedFilterDefinition::name, Function.identity()));
    }

    private static <T> Map<String, T> buildDefinitionsByName(@Nullable List<T> defs, Function<T, String> nameOf) {
        return Optional.ofNullable(defs).orElse(List.of()).stream()
                .collect(Collectors.toMap(nameOf, Function.identity()));
    }

    private List<NamedFilterDefinition> namedFilterDefinitionsForCluster(Map<String, NamedFilterDefinition> filterDefinitionsByName,
                                                                         VirtualCluster virtualCluster) {
        List<NamedFilterDefinition> filterDefinitions;
        List<String> clusterFilters = virtualCluster.filters();
        if (clusterFilters != null) {
            filterDefinitions = resolveFilterNames(filterDefinitionsByName, clusterFilters);
        }
        else if (defaultFilters != null) {
            filterDefinitions = resolveFilterNames(filterDefinitionsByName, defaultFilters);
        }
        else {
            filterDefinitions = List.of();
        }
        return filterDefinitions;
    }

    private List<NamedFilterDefinition> resolveFilterNames(Map<String, NamedFilterDefinition> filterDefinitionsByName, List<String> filterNames) {
        return filterNames.stream()
                // Note: filterDefinitionsByName.get() returns non-null because of constructor post condition
                .map(filterDefinitionsByName::get)
                .toList();
    }

}
