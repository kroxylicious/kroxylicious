/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.config;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import io.kroxylicious.proxy.filter.Filter;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.internal.routing.DirectRouting;
import io.kroxylicious.proxy.internal.routing.DynamicRouting;
import io.kroxylicious.proxy.internal.routing.RouteDescriptor;
import io.kroxylicious.proxy.internal.routing.UpstreamClusterModel;
import io.kroxylicious.proxy.model.VirtualClusterModel;
import io.kroxylicious.proxy.router.Router;
import io.kroxylicious.proxy.router.RouterFactory;
import io.kroxylicious.proxy.router.RouterFactoryContext;
import io.kroxylicious.proxy.service.HostPort;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(MockitoExtension.class)
class ConfigurationValidationTest {
    private static final ClusterDefinition CLUSTER_DEFINITION = new ClusterDefinition("upstream", "kafka:9092", null);
    private static final List<ClusterDefinition> CLUSTER_DEFINITION_LIST = List.of(CLUSTER_DEFINITION);
    private static final RouteTarget CLUSTER_TARGET = new RouteTarget(CLUSTER_DEFINITION.name(), null);

    private static final VirtualCluster SIMPLE_VC = new VirtualCluster("demo",
            CLUSTER_TARGET,
            List.of(simpleGateway("gw")),
            false, false, null);

    private static VirtualClusterGateway simpleGateway(String name) {
        return new VirtualClusterGateway(name,
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), null);
    }

    private static Configuration config(List<VirtualCluster> vcs) {
        return new Configuration(null, CLUSTER_DEFINITION_LIST, null, null, null, vcs, null, false, Optional.empty(), null);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static PluginFactoryRegistry noOpRouterPfr() {
        return new PluginFactoryRegistry() {
            @Override
            public <P> PluginFactory<P> pluginFactory(Class<P> pluginClass) {
                if (pluginClass == FilterFactory.class) {
                    return (PluginFactory<P>) new PluginFactory<FilterFactory<?, ?>>() {
                        @Override
                        public FilterFactory<?, ?> pluginInstance(String instanceName) {
                            return new io.kroxylicious.proxy.filter.FilterFactory<>() {
                                @Override
                                public Object initialize(FilterFactoryContext context, Object config) {
                                    return null;
                                }

                                @Override
                                public Filter createFilter(FilterFactoryContext context, Object init) {
                                    return new Filter() {
                                    };
                                }
                            };
                        }

                        @Override
                        public Class<?> configType(String instanceName) {
                            return Void.class;
                        }

                        @Override
                        public Set<String> registeredInstanceNames() {
                            return Set.of();
                        }
                    };
                }
                return (PluginFactory<P>) new PluginFactory<RouterFactory<?, ?>>() {
                    @Override
                    public RouterFactory<?, ?> pluginInstance(String instanceName) {
                        return new RouterFactory<Object, Object>() {
                            @Override
                            public Object initialize(RouterFactoryContext context, Object config) {
                                return null;
                            }

                            @Override
                            public Router createRouter(RouterFactoryContext context, Object initializationData) {
                                throw new UnsupportedOperationException("no-op router factory");
                            }
                        };
                    }

                    @Override
                    public Class<?> configType(String instanceName) {
                        return Object.class;
                    }

                    @Override
                    public Set<String> registeredInstanceNames() {
                        return Set.of();
                    }
                };
            }
        };
    }

    @Test
    void shouldRejectDuplicateClusterDefinitionNames() {
        var clusters = List.of(
                new ClusterDefinition("dup", "broker1:9092", null),
                new ClusterDefinition("dup", "broker2:9092", null));

        assertThatThrownBy(() -> new Configuration(null, clusters, null, null, null,
                List.of(SIMPLE_VC), null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("duplicate names")
                .hasMessageContaining("dup");
    }

    @Test
    @SuppressWarnings("removal") // tests deprecated target cluster config feature
    void shouldAcceptNullClusterDefinitions() {
        assertThatCode(() -> config(List.of(new VirtualCluster("demo",
                new TargetCluster("kafka:9192", Optional.empty()),
                List.of(simpleGateway("gw")),
                false, false, null))))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldRejectDuplicateRouterDefinitionNames() {
        var routerTarget = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("route1", 0, null, new RouteTarget("c1", null));
        var routers = List.of(
                new RouterDefinition("dup", "Type", null, List.of(route)),
                new RouterDefinition("dup", "Type", null, List.of(route)));

        var clusterDefinitions = List.of(CLUSTER_DEFINITION, routerTarget);
        var vcs = List.of(SIMPLE_VC);
        assertThatThrownBy(() -> new Configuration(null, clusterDefinitions, null, null, routers,
                vcs, null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("duplicate names")
                .hasMessageContaining("dup");
    }

    @Test
    void shouldRejectUnknownNamedRouteTarget() {
        var vcWithNamedTarget = new VirtualCluster("demo", null,
                new RouteTarget("nonexistent", null),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var vcs = List.of(vcWithNamedTarget);

        assertThatThrownBy(() -> config(vcs))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("unknown target cluster")
                .hasMessageContaining("nonexistent");
    }

    @Test
    void shouldAcceptKnownNamedRouteTarget() {
        var cluster = new ClusterDefinition("known", "broker:9092", null);
        var vcWithNamedTarget = new VirtualCluster("demo", null,
                new RouteTarget("known", null),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        assertThatCode(() -> new Configuration(null, List.of(cluster), null, null, null,
                List.of(vcWithNamedTarget), null, false, Optional.empty(), null))
                .doesNotThrowAnyException();
    }

    @Test
    void virtualClusterWithRouterTarget() {
        RouteTarget routerTarget = new RouteTarget(null, "nonexistent");
        List<VirtualClusterGateway> gateways = List.of(simpleGateway("gw"));
        VirtualCluster demo = new VirtualCluster("demo", null,
                routerTarget,
                gateways, false, false, null, null, null, null);
        assertThat(demo.target()).isEqualTo(routerTarget);
    }

    @Test
    void virtualClusterModelWithRouterDefinitions() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("r", 0, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));
        VirtualCluster virtualCluster = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gateway")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(cluster), null, null, List.of(router),
                List.of(virtualCluster), null, false, Optional.empty(), null);
        List<VirtualClusterModel> virtualClusterModels = config.virtualClusterModel(noOpRouterPfr());
        assertThat(virtualClusterModels).hasSize(1).singleElement().satisfies(vm -> {
            assertThat(vm.routing()).isInstanceOf(DynamicRouting.class);
            assertThat(((DynamicRouting) vm.routing()).routerName()).isEqualTo("myrouter");
        });
    }

    @Test
    void routerResolvesRouteDescriptors() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("route1", 0, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(cluster), null, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null);

        var model = config.virtualClusterModel(noOpRouterPfr()).get(0);

        assertThat(((DynamicRouting) model.routing()).topLevelRouteDescriptors()).containsKey("route1");
        RouteDescriptor rd = ((DynamicRouting) model.routing()).topLevelRouteDescriptors().get("route1");
        assertThat(rd.name()).isEqualTo("route1");
        assertThat(rd.id()).isZero();
        assertThat(rd.targetsCluster()).isTrue();
        assertThat(rd.targetCluster()).isNotNull();
    }

    @Test
    void routerResolvesRouteDescriptorsForMultipleRoutes() {
        var c1 = new ClusterDefinition("c1", "broker1:9092", null);
        var c2 = new ClusterDefinition("c2", "broker2:9092", null);
        var route1 = new RouteDefinition("r1", 0, null, new RouteTarget("c1", null));
        var route2 = new RouteDefinition("r2", 1, null, new RouteTarget("c2", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route1, route2));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(c1, c2), null, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null);

        var model = config.virtualClusterModel(noOpRouterPfr()).get(0);

        assertThat(model.routing()).isInstanceOf(DynamicRouting.class);
        var dr = (DynamicRouting) model.routing();
        assertThat(dr.topLevelRouteDescriptors()).containsKeys("r1", "r2");
    }

    @Test
    void routerResolvesMultipleRoutes() {
        var c1 = new ClusterDefinition("c1", "broker1:9092", null);
        var c2 = new ClusterDefinition("c2", "broker2:9092", null);
        var route1 = new RouteDefinition("r1", 0, null, new RouteTarget("c1", null));
        var route2 = new RouteDefinition("r2", 1, null, new RouteTarget("c2", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route1, route2));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(c1, c2), null, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null);

        var model = config.virtualClusterModel(noOpRouterPfr()).get(0);

        assertThat(((DynamicRouting) model.routing()).topLevelRouteDescriptors()).hasSize(2).containsKeys("r1", "r2");
    }

    @Test
    void routerResolvesPerRouteFilters() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var filterDefs = List.of(new NamedFilterDefinition("f1", "Type1", null));
        var route = new RouteDefinition("r1", 0, List.of("f1"), new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(cluster), filterDefs, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null);

        var model = config.virtualClusterModel(noOpRouterPfr()).get(0);

        RouteDescriptor rd = ((DynamicRouting) model.routing()).topLevelRouteDescriptors().get("r1");
        assertThat(rd.filters()).hasSize(1);
        assertThat(rd.filters().get(0).name()).isEqualTo("f1");
    }

    @Test
    void virtualClusterWithoutRouterHasDirectRouting() {
        var config = config(List.of(SIMPLE_VC));

        var model = config.virtualClusterModel(null).get(0);

        assertThat(model.routing()).isInstanceOf(DirectRouting.class);
    }

    @Test
    void getMicrometerReturnsEmptyListWhenNull() {
        var config = config(List.of(SIMPLE_VC));

        assertThat(config.getMicrometer()).isEmpty();
    }

    @Test
    void getMicrometerReturnsConfiguredValue() {
        var micrometer = List.of(new MicrometerDefinition("JmxMeterRegistry", null));
        var config = new Configuration(null, CLUSTER_DEFINITION_LIST, null, null, null, List.of(SIMPLE_VC), micrometer, false, Optional.empty(), null);

        assertThat(config.getMicrometer()).isEqualTo(micrometer);
    }

    @Test
    void isUseIoUringReturnsConfiguredValue() {
        var config = new Configuration(null, CLUSTER_DEFINITION_LIST, null, null, null, List.of(SIMPLE_VC), null, true, Optional.empty(), null);

        assertThat(config.isUseIoUring()).isTrue();
    }

    @Test
    void shouldRejectFilterInRouteNotDefinedInFilterDefinitions() {
        var routerTarget = new ClusterDefinition("c1", "broker:9092", null);
        var filterDefs = List.of(new NamedFilterDefinition("f1", "Type1", null));
        var route = new RouteDefinition("r", 0, List.of("undefined-filter"), new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));

        var clusterDefinitions = List.of(CLUSTER_DEFINITION, routerTarget);
        var vcs = List.of(SIMPLE_VC);
        var routers = List.of(router);
        var empty = Optional.<Map<String, Object>> empty();

        assertThatThrownBy(() -> new Configuration(null, clusterDefinitions, filterDefs, null, routers,
                vcs, null, false, empty, null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("references filters not defined")
                .hasMessageContaining("undefined-filter");
    }

    @Test
    void shouldAcceptFilterUsedInRouteAsUsed() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var filterDefs = List.of(new NamedFilterDefinition("f1", "Type1", null));
        var route = new RouteDefinition("r", 0, List.of("f1"), new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));

        assertThatCode(() -> new Configuration(null, List.of(CLUSTER_DEFINITION, cluster), filterDefs, null, List.of(router),
                List.of(SIMPLE_VC), null, false, Optional.empty(), null))
                .doesNotThrowAnyException();
    }

    @Test
    void virtualClusterModelByNameWithRouter() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("r1", 0, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(cluster), null, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null);

        var model = config.virtualClusterModel(noOpRouterPfr(), "demo");

        assertThat(model.routing()).isInstanceOf(DynamicRouting.class);
        var dr = (DynamicRouting) model.routing();
        assertThat(dr.routerName()).isEqualTo("myrouter");
        assertThat(dr.topLevelRouteDescriptors()).containsKey("r1");
    }

    @Test
    void virtualClusterModelByNameThrowsForUnknown() {
        var config = config(List.of(SIMPLE_VC));

        assertThatThrownBy(() -> config.virtualClusterModel(null, "nonexistent"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nonexistent");
    }

    @Test
    void routerNameSetButNoRouterDefinitionsThrows() {
        // Given
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "missingRouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        // When / Then
        var vcs = List.of(vc);
        assertThatThrownBy(() -> new Configuration(null, null, null, null, null,
                vcs, null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("demo")
                .hasMessageContaining("missingRouter");
    }

    @Test
    void routerNameDoesNotMatchAnyDefinitionThrows() {
        // Given
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("r", 0, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("existingRouter", "Type", null, List.of(route));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "nonExistentRouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        // When / Then
        var clusters = List.of(cluster);
        var routers = List.of(router);
        var vcs = List.of(vc);
        assertThatThrownBy(() -> new Configuration(null, clusters, null, null, routers,
                vcs, null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("demo")
                .hasMessageContaining("nonExistentRouter");
    }

    @Test
    void shouldRejectNoVirtualClusters() {
        assertThatThrownBy(() -> new Configuration(null, null, null, null, null, List.of(), null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("At least one virtual cluster");
    }

    @Test
    void shouldRejectGatewaysSharingPortWithDifferingProxyProtocolModes() {
        // Given
        var gwForbidden = new VirtualClusterGateway("gw-forbidden",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), null); // null → FORBIDDEN
        var gwRequired = new VirtualClusterGateway("gw-required",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), new ProxyProtocolConfig(ProxyProtocolMode.REQUIRED));
        var vc1 = new VirtualCluster("vc1", CLUSTER_TARGET, List.of(gwForbidden), false, false, null);
        var vc2 = new VirtualCluster("vc2", CLUSTER_TARGET, List.of(gwRequired), false, false, null);
        var vcs = List.of(vc1, vc2);

        // When / Then
        assertThatThrownBy(() -> config(vcs))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(
                        "Gateway 'gw-required' in virtual cluster 'vc2' on port 9192 has proxyProtocol mode REQUIRED "
                                + "but gateway 'gw-forbidden' in virtual cluster 'vc1' on the same port uses FORBIDDEN");
    }

    @Test
    void shouldRejectGatewaysInSameVirtualClusterSharingPortWithDifferingProxyProtocolModes() {
        // Given
        var gwForbidden = new VirtualClusterGateway("gw-forbidden",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), null); // null → FORBIDDEN
        var gwRequired = new VirtualClusterGateway("gw-required",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), new ProxyProtocolConfig(ProxyProtocolMode.REQUIRED));
        var gws = List.of(gwForbidden, gwRequired);

        // When / Then - validation fires in VirtualCluster constructor, before config() is called
        assertThatThrownBy(() -> new VirtualCluster("vc1", CLUSTER_TARGET, gws, false, false, null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(
                        "Gateway 'gw-required' on port 9192 has proxyProtocol mode REQUIRED "
                                + "but gateway 'gw-forbidden' on the same port uses FORBIDDEN. "
                                + "All gateways in virtual cluster 'vc1' sharing a port must use the same proxyProtocol mode");
    }

    @Test
    void shouldAllowGatewaysOnPortZeroWithDifferingProxyProtocolModes() {
        // Given
        var gwForbidden = new VirtualClusterGateway("gw-forbidden",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 0), null, null, null),
                null, Optional.empty(), null); // null → FORBIDDEN
        var gwRequired = new VirtualClusterGateway("gw-required",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 0), null, null, null),
                null, Optional.empty(), new ProxyProtocolConfig(ProxyProtocolMode.REQUIRED));
        var vc1 = new VirtualCluster("vc1", CLUSTER_TARGET, List.of(gwForbidden), false, false, null);
        var vc2 = new VirtualCluster("vc2", CLUSTER_TARGET, List.of(gwRequired), false, false, null);

        // When / Then - port 0 gateways always receive their own unique OS-assigned port, so mode conflicts cannot occur
        assertThatCode(() -> config(List.of(vc1, vc2)))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldAcceptGatewaysSharingPortWithSameProxyProtocolMode() {
        // Given
        var gw1 = new VirtualClusterGateway("gw1",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), new ProxyProtocolConfig(ProxyProtocolMode.REQUIRED));
        var gw2 = new VirtualClusterGateway("gw2",
                new PortIdentifiesNodeIdentificationStrategy(
                        new HostPort("localhost", 9192), null, null, null),
                null, Optional.empty(), new ProxyProtocolConfig(ProxyProtocolMode.REQUIRED));
        var vc1 = new VirtualCluster("vc1", CLUSTER_TARGET, List.of(gw1), false, false, null);
        var vc2 = new VirtualCluster("vc2", CLUSTER_TARGET, List.of(gw2), false, false, null);

        // When / Then
        assertThatCode(() -> config(List.of(vc1, vc2)))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldRejectNullVirtualClusters() {
        assertThatThrownBy(() -> new Configuration(null, null, null, null, null, null, null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("At least one virtual cluster");
    }

    @Test
    void shouldRejectDuplicateVirtualClusterNamesCaseInsensitive() {
        var vc1 = new VirtualCluster("demo", CLUSTER_TARGET,
                List.of(simpleGateway("gw1")), false, false, null);
        var vc2 = new VirtualCluster("DEMO", CLUSTER_TARGET,
                List.of(simpleGateway("gw2")), false, false, null);

        assertThatThrownBy(() -> config(List.of(vc1, vc2)))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("duplicated");
    }

    @Test
    void shouldRejectUnknownRouterReference() {
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "nonexistent-router"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        var vcs = List.of(vc);
        assertThatThrownBy(() -> new Configuration(null, null, null, null, null,
                vcs, null, false, Optional.empty(), null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("unknown router")
                .hasMessageContaining("nonexistent-router");
    }

    @Test
    void shouldAcceptKnownRouterReference() {
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var route = new RouteDefinition("r1", 0, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(route));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        assertThatCode(() -> new Configuration(null, List.of(cluster), null, null, List.of(router),
                List.of(vc), null, false, Optional.empty(), null))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldAcceptRouteTargetingNestedRouter() {
        // Given
        var cluster = new ClusterDefinition("c1", "broker:9092", null);
        var innerRoute = new RouteDefinition("inner-r", 0, null, new RouteTarget("c1", null));
        var innerRouter = new RouterDefinition("inner", "Type", null, List.of(innerRoute));
        var outerRoute = new RouteDefinition("outer-r", 0, null, new RouteTarget(null, "inner"));
        var outerRouter = new RouterDefinition("outer", "Type", null, List.of(outerRoute));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "outer"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        // When
        var config = new Configuration(null, List.of(cluster), null, null, List.of(outerRouter, innerRouter),
                List.of(vc), null, false, Optional.empty(), null);
        var dr = (DynamicRouting) config.virtualClusterModel(noOpRouterPfr()).get(0).routing();

        // Then
        assertThat(dr.topLevelRouteDescriptors()).containsOnlyKeys("outer-r");
        assertThat(dr.topLevelRouteDescriptors().get("outer-r").targetsRouter()).isTrue();
        assertThat(dr.topLevelRouteDescriptors().get("outer-r").routerName()).isEqualTo("inner");
        assertThat(dr.allRouteDescriptors()).containsOnlyKeys("outer-r", "inner/inner-r");
        assertThat(dr.allRouteDescriptors().get("inner/inner-r").targetsCluster()).isTrue();
    }

    @Test
    void shouldAcceptMixedRouteWithNestedRouterTarget() {
        // Given
        var c1 = new ClusterDefinition("c1", "broker1:9092", null);
        var c2 = new ClusterDefinition("c2", "broker2:9092", null);
        var innerRoute = new RouteDefinition("ir", 0, null, new RouteTarget("c2", null));
        var innerRouter = new RouterDefinition("inner", "Type", null, List.of(innerRoute));
        var routeToRouter = new RouteDefinition("r1", 0, null, new RouteTarget(null, "inner"));
        var routeToCluster = new RouteDefinition("r2", 1, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(routeToRouter, routeToCluster));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);

        // When
        var config = new Configuration(null, List.of(c1, c2), null, null, List.of(router, innerRouter),
                List.of(vc), null, false, Optional.empty(), null);
        var dr = (DynamicRouting) config.virtualClusterModel(noOpRouterPfr()).get(0).routing();

        // Then
        assertThat(dr.topLevelRouteDescriptors()).containsOnlyKeys("r1", "r2");
        assertThat(dr.topLevelRouteDescriptors().get("r1").targetsRouter()).isTrue();
        assertThat(dr.topLevelRouteDescriptors().get("r1").routerName()).isEqualTo("inner");
        assertThat(dr.topLevelRouteDescriptors().get("r2").targetsCluster()).isTrue();
        assertThat(dr.allRouteDescriptors()).containsOnlyKeys("r1", "r2", "inner/ir");
        assertThat(dr.allRouteDescriptors().get("inner/ir").targetsCluster()).isTrue();
    }

    @Test
    void directRoutingWithNamedTargetClusterCarriesClusterName() {
        // Given
        var config = config(List.of(SIMPLE_VC));

        // When
        var model = config.virtualClusterModel(null).get(0);

        // Then
        assertThat(model.routing()).isInstanceOfSatisfying(DirectRouting.class,
                dr -> assertThat(dr.upstreamCluster().clusterName()).isEqualTo(CLUSTER_DEFINITION.name()));
    }

    @Test
    void directRoutingWithInlineTargetClusterHasNullClusterName() {
        // Given
        var vc = new VirtualCluster("demo", new TargetCluster("broker:9092", Optional.empty()),
                List.of(simpleGateway("gw")), false, false, null);
        var config = new Configuration(null, null, null, null, null,
                List.of(vc), null, false, Optional.empty(), null);

        // When
        var model = config.virtualClusterModel(null).get(0);

        // Then
        assertThat(model.routing()).isInstanceOfSatisfying(DirectRouting.class,
                dr -> assertThat(dr.upstreamCluster().clusterName()).isNull());
    }

    @Test
    void routerRouteClusterModelsCarryClusterNames() {
        // Given
        var c1 = new ClusterDefinition("c1", "broker1:9092", null);
        var c2 = new ClusterDefinition("c2", "broker2:9092", null);
        var innerRoute = new RouteDefinition("ir", 0, null, new RouteTarget("c2", null));
        var innerRouter = new RouterDefinition("inner", "Type", null, List.of(innerRoute));
        var routeToRouter = new RouteDefinition("r1", 0, null, new RouteTarget(null, "inner"));
        var routeToCluster = new RouteDefinition("r2", 1, null, new RouteTarget("c1", null));
        var router = new RouterDefinition("myrouter", "Type", null, List.of(routeToRouter, routeToCluster));
        var vc = new VirtualCluster("demo", null,
                new RouteTarget(null, "myrouter"),
                List.of(simpleGateway("gw")), false, false, null, null, null, null);
        var config = new Configuration(null, List.of(c1, c2), null, null, List.of(router, innerRouter),
                List.of(vc), null, false, Optional.empty(), null);

        // When
        var dr = (DynamicRouting) config.virtualClusterModel(noOpRouterPfr()).get(0).routing();

        // Then
        assertThat(dr.routeClusterModels())
                .extractingByKey("r2").extracting(UpstreamClusterModel::clusterName).isEqualTo("c1");
        assertThat(dr.routeClusterModels())
                .extractingByKey("inner/ir").extracting(UpstreamClusterModel::clusterName).isEqualTo("c2");
    }
}
