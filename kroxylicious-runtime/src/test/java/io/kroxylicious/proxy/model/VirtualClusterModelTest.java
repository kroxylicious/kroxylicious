/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.model;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.event.Level;
import org.slf4j.event.LoggingEvent;

import io.github.sambarker.logsquelcher.CapturedLogs;
import io.github.sambarker.logsquelcher.LogSquelcherExtension;
import io.github.sambarker.logsquelcher.LoggingEventAssert;
import io.netty.handler.ssl.SslContext;

import io.kroxylicious.proxy.bootstrap.RouterChainFactory;
import io.kroxylicious.proxy.bootstrap.TlsCredentialSupplierManager;
import io.kroxylicious.proxy.config.CacheConfiguration;
import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.proxy.config.PluginFactory;
import io.kroxylicious.proxy.config.PluginFactoryRegistry;
import io.kroxylicious.proxy.config.TargetCluster;
import io.kroxylicious.proxy.config.secret.InlinePassword;
import io.kroxylicious.proxy.config.tls.AllowDeny;
import io.kroxylicious.proxy.config.tls.KeyPair;
import io.kroxylicious.proxy.config.tls.KeyStore;
import io.kroxylicious.proxy.config.tls.Tls;
import io.kroxylicious.proxy.config.tls.TlsCredentialSupplierConfig;
import io.kroxylicious.proxy.config.tls.TrustStore;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.internal.filter.FlakyConfig;
import io.kroxylicious.proxy.internal.filter.FlakyFactory;
import io.kroxylicious.proxy.internal.routing.DirectRouting;
import io.kroxylicious.proxy.internal.routing.DynamicRouting;
import io.kroxylicious.proxy.internal.routing.NoUpstreamClusterForRouteException;
import io.kroxylicious.proxy.internal.routing.RouteDescriptor;
import io.kroxylicious.proxy.internal.routing.UpstreamClusterModel;
import io.kroxylicious.proxy.internal.tls.NettyKeyProvider;
import io.kroxylicious.proxy.internal.tls.TlsTestConstants;
import io.kroxylicious.proxy.internal.tls.TlsUtil;
import io.kroxylicious.proxy.internal.util.TlsTestUtils;
import io.kroxylicious.proxy.internal.util.TlsTestUtils.KeyAndCert;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.service.NodeIdentificationStrategy;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplier;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplierFactory;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplierFactoryContext;

import static io.kroxylicious.proxy.internal.tls.TlsTestConstants.JKS;
import static io.kroxylicious.proxy.internal.tls.TlsTestConstants.STOREPASS;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.assertSslContextHasCert;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.assertSslContextsHaveDifferentCerts;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.createJksFile;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.generateCertForKey;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.generateKeyAndCert;
import static io.kroxylicious.proxy.internal.util.TlsTestUtils.parseKeyPair;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@ExtendWith(LogSquelcherExtension.class)
class VirtualClusterModelTest {

    public static final String DIRECT_ROUTE_NAME = "upstream";

    record TestSupplierConfig(String value) {}

    @Plugin(configType = TestSupplierConfig.class)
    public static class TestSupplierFactory implements ServerTlsCredentialSupplierFactory<TestSupplierConfig, TestSupplierConfig> {

        @Override
        public TestSupplierConfig initialize(ServerTlsCredentialSupplierFactoryContext context, TestSupplierConfig config) throws PluginConfigurationException {
            return config;
        }

        @Override
        public ServerTlsCredentialSupplier create(ServerTlsCredentialSupplierFactoryContext context, TestSupplierConfig initializationData) {
            return mock(ServerTlsCredentialSupplier.class);
        }
    }

    private static final List<NamedFilterDefinition> EMPTY_FILTERS = List.of();

    @Test
    void usesDynamicTlsCredentialsReturnsFalseWhenDynamicRouting() {
        var routeDescriptors = Map.of("r1",
                new RouteDescriptor("r1", 0, new TargetCluster("broker:9092", Optional.empty()), null, null, List.of()));
        VirtualClusterModel model = new VirtualClusterModel("wibble",
                new DynamicRouting("some-router", routeDescriptors, mock(RouterChainFactory.class)),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.usesDynamicTlsCredentials()).isFalse();
    }

    @Test
    void usesDynamicTlsCredentialsReturnsFalseWhenNoTlsConfigured() {
        TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());

        VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.usesDynamicTlsCredentials()).isFalse();
        assertThat(model.getUpstreamClusterForRoute(DIRECT_ROUTE_NAME).tlsManager().isConfigured()).isFalse();
    }

    @Test
    void usesDynamicTlsCredentialsReturnsFalseWhenTlsHasNoCredentialSupplier() {
        TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.of(new Tls(null, null, null, null, null)));

        VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.usesDynamicTlsCredentials()).isFalse();
    }

    @Test
    void usesDynamicTlsCredentialsReturnsTrueWhenCredentialSupplierConfigured() {
        var credentialSupplierConfig = new TlsCredentialSupplierConfig("TestSupplierFactory", new TestSupplierConfig("test"));
        TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.of(new Tls(null, null, null, null, credentialSupplierConfig)));

        VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.usesDynamicTlsCredentials()).isTrue();
    }

    @Test
    void tlsCredentialSupplierManagerIsAccessibleViaRoute() {
        var credentialSupplierConfig = new TlsCredentialSupplierConfig("TestSupplierFactory", new TestSupplierConfig("test"));
        TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.of(new Tls(null, null, null, null, credentialSupplierConfig)));
        var clusterModel = UpstreamClusterModel.build(null, targetCluster, pluginFactoryRegistry());

        VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, clusterModel), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.getUpstreamClusterForRoute(DIRECT_ROUTE_NAME).tlsManager().isConfigured()).isTrue();
        assertThat(model.getUpstreamClusterForRoute(DIRECT_ROUTE_NAME).tlsManager().getSupplier()).isNotNull();
        model.close();
    }

    @Test
    void closeIsNoOpWhenTlsCredentialSupplierManagerIsUnconfigured() {
        TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);
        assertThatCode(model::close).doesNotThrowAnyException();
    }

    @Test
    void closeClosesBothFilterChainFactoryAndTlsCredentialSupplierManager() {
        // The merged close at VCM.close() must invoke close on both the FilterChainFactory and the
        // TlsCredentialSupplierManager. Observed via FlakyConfig.onClose for the filter leg and via
        // TlsCredentialSupplierManager.getSupplier throwing IllegalStateException post-close for the TLS leg.
        var onFilterClose = new AtomicInteger();
        var flakyConfig = new FlakyConfig(null, null, null, c -> {
        }, c -> onFilterClose.incrementAndGet());
        var filters = List.<NamedFilterDefinition> of(new NamedFilterDefinition("flaky", FlakyFactory.class.getName(), flakyConfig));

        var credentialSupplierConfig = new TlsCredentialSupplierConfig("TestSupplierFactory", new TestSupplierConfig("test"));
        var targetCluster = new TargetCluster("bootstrap:9092", Optional.of(new Tls(null, null, null, null, credentialSupplierConfig)));
        var clusterModel = UpstreamClusterModel.build(null, targetCluster, combinedPluginFactoryRegistry());
        var model = new VirtualClusterModel("vc1", new DirectRouting(DIRECT_ROUTE_NAME, clusterModel), false, false, filters,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), combinedPluginFactoryRegistry());

        TlsCredentialSupplierManager tlsManager = clusterModel.tlsManager();
        assertThat(tlsManager.isConfigured()).isTrue();
        assertThat(tlsManager.getSupplier()).isNotNull();
        assertThat(onFilterClose.get()).isZero();

        model.close();

        assertThat(onFilterClose.get()).as("FilterChainFactory close should fire").isEqualTo(1);
        assertThatThrownBy(tlsManager::getSupplier)
                .as("TlsCredentialSupplierManager close should fire — post-close getSupplier throws")
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void constructorPropagatesFilterInitializeFailureAsPluginConfigurationException() {
        // The contract that KafkaProxy.defaultRegistry's try-catch depends on: any filter init failure
        // during VCM construction surfaces as PluginConfigurationException, which defaultRegistry then
        // wraps as LifecycleException. If this exception type drifts, the wrap silently stops working
        // and startup error reporting regresses (the AuthzFailsClosedIT path).
        var flakyConfig = new FlakyConfig("init kaboom", null, null, c -> {
        }, c -> {
        });
        var filters = List.<NamedFilterDefinition> of(new NamedFilterDefinition("bad-filter", FlakyFactory.class.getName(), flakyConfig));
        var targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        var pfr = combinedPluginFactoryRegistry();
        var drainTimeout = Duration.ofSeconds(10);

        DirectRouting directRouting = new DirectRouting(DIRECT_ROUTE_NAME, targetCluster);
        assertThatThrownBy(() -> new VirtualClusterModel("vc1", directRouting, false, false, filters,
                CacheConfiguration.DEFAULT, null, drainTimeout, pfr))
                .isExactlyInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("Exception initializing filter factory bad-filter")
                .cause()
                .isExactlyInstanceOf(RuntimeException.class)
                .hasMessage("init kaboom");
    }

    @Test
    void dynamicRoutingVcmHasNoUpstreamSslContext() {
        var routeDescriptors = Map.of("route1",
                new RouteDescriptor("route1", 0, new TargetCluster("broker:9092", Optional.empty()), null, null, List.of()));
        var dynamicRouting = new DynamicRouting("myrouter", routeDescriptors, mock(RouterChainFactory.class));

        VirtualClusterModel model = new VirtualClusterModel("routed-vc", dynamicRouting, false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThat(model.routing()).isInstanceOf(DynamicRouting.class);
        assertThat(((DynamicRouting) model.routing()).routerName()).isEqualTo("myrouter");
        assertThat(((DynamicRouting) model.routing()).topLevelRouteDescriptors()).containsKey("route1");
        assertThatThrownBy(() -> model.getUpstreamClusterForRoute("route1")).isInstanceOf(NoUpstreamClusterForRouteException.class);
    }

    @Test
    void logVirtualClusterSummaryWorksForDynamicRouting() {
        var routeDescriptors = Map.of("route1",
                new RouteDescriptor("route1", 0, new TargetCluster("broker:9092", Optional.empty()), null, null, List.of()));
        VirtualClusterModel model = new VirtualClusterModel("routed-vc",
                new DynamicRouting("myrouter", routeDescriptors, mock(RouterChainFactory.class)),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        assertThatCode(model::logVirtualClusterSummary).doesNotThrowAnyException();
    }

    @Test
    void closeClosesRouterChainFactory() {
        // Given
        var rcf = mock(RouterChainFactory.class);
        var routeDescriptor = new RouteDescriptor("r1", 0, null, null, "nested", List.of());
        var model = new VirtualClusterModel("routed-vc",
                new DynamicRouting("r1", Map.of("r1", routeDescriptor), rcf),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When
        model.close();

        // Then: the RouterChainFactory is closed
        verify(rcf).close();
    }

    @Test
    void createRouteFiltersShouldReturnDistinctInstancesWhenTwoRoutesShareSameFilterName() {
        // Given
        var sharedFilterName = "flaky";
        var flakyConfig = new FlakyConfig(null, null, null, c -> {
        }, c -> {
        });
        var filterDef = new NamedFilterDefinition(sharedFilterName, FlakyFactory.class.getName(), flakyConfig);
        var routeA = new RouteDescriptor("route-a", 0, new TargetCluster("broker:9092", Optional.empty()), null, null, List.of(filterDef));
        var routeB = new RouteDescriptor("route-b", 1, new TargetCluster("broker:9093", Optional.empty()), null, null, List.of(filterDef));
        var model = new VirtualClusterModel("vc",
                new DynamicRouting("myrouter", Map.of("route-a", routeA, "route-b", routeB), mock(RouterChainFactory.class)),
                false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), combinedPluginFactoryRegistry());
        var filterContext = mock(io.kroxylicious.proxy.filter.FilterFactoryContext.class);

        // When
        var filtersA = model.createRouteFilters("route-a", filterContext);
        var filtersB = model.createRouteFilters("route-b", filterContext);

        // Then
        assertThat(filtersA).hasSize(1);
        assertThat(filtersB).hasSize(1);
        assertThat(filtersA.get(0).filter()).isNotSameAs(filtersB.get(0).filter());
    }

    @Test
    void createRouteFiltersShouldReturnEmptyListForRouteWithNoFilters() {
        // Given
        var route = new RouteDescriptor("route-a", 0, new TargetCluster("broker:9092", Optional.empty()), null, null, List.of());
        var model = new VirtualClusterModel("vc",
                new DynamicRouting("myrouter", Map.of("route-a", route), mock(RouterChainFactory.class)),
                false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), combinedPluginFactoryRegistry());
        var filterContext = mock(io.kroxylicious.proxy.filter.FilterFactoryContext.class);

        // When
        var filters = model.createRouteFilters("route-a", filterContext);

        // Then
        assertThat(filters).isEmpty();
    }

    @Test
    void closeStillClosesFilterChainFactoryWhenRouterChainFactoryCloseThrows() {
        // Given: a RouterChainFactory that throws on close
        var rcf = mock(RouterChainFactory.class);
        doThrow(new RuntimeException("rcf close boom")).when(rcf).close();
        var onFilterClose = new AtomicInteger();
        var flakyConfig = new FlakyConfig(null, null, null, c -> {
        }, c -> onFilterClose.incrementAndGet());
        var filters = List.<NamedFilterDefinition> of(new NamedFilterDefinition("flaky", FlakyFactory.class.getName(), flakyConfig));
        var routeDescriptor = new RouteDescriptor("r1", 0, new TargetCluster("bootstrap:9092", Optional.empty()), null, null, List.of());
        var model = new VirtualClusterModel("vc",
                new DynamicRouting("r1", Map.of("r1", routeDescriptor), rcf),
                false, false, filters,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), combinedPluginFactoryRegistry());

        // When
        assertThatThrownBy(model::close).hasMessage("rcf close boom");

        // Then: FilterChainFactory was still closed despite the exception
        assertThat(onFilterClose.get()).as("FilterChainFactory close should fire despite RCF failure").isEqualTo(1);
    }

    /**
     * PFR that dispatches on plugin class — FilterFactory routes to FlakyFactory; everything else
     * (in practice, ServerTlsCredentialSupplierFactory) routes to TestSupplierFactory. Used by tests
     * that exercise both filter and TLS legs simultaneously.
     */
    private static PluginFactoryRegistry combinedPluginFactoryRegistry() {
        return new PluginFactoryRegistry() {
            @SuppressWarnings({ "rawtypes", "unchecked" })
            @Override
            public <P> PluginFactory<P> pluginFactory(Class<P> pluginClass) {
                if (pluginClass == FilterFactory.class) {
                    return new PluginFactory() {
                        @Override
                        public Object pluginInstance(String instanceName) {
                            return new FlakyFactory();
                        }

                        @Override
                        public Class<?> configType(String instanceName) {
                            return FlakyConfig.class;
                        }

                        @Override
                        public Set<String> registeredInstanceNames() {
                            return Set.of(FlakyFactory.class.getSimpleName());
                        }
                    };
                }
                return new PluginFactory() {
                    @Override
                    public Object pluginInstance(String instanceName) {
                        return new TestSupplierFactory();
                    }

                    @Override
                    public Class<?> configType(String instanceName) {
                        return TestSupplierConfig.class;
                    }

                    @Override
                    public Set<String> registeredInstanceNames() {
                        return Set.of("TestSupplierFactory");
                    }
                };
            }
        };
    }

    // generateTlsSummary()

    @Test
    void generateTlsSummaryReturnsEmptyStringForNoTls() {
        assertThat(VirtualClusterModel.generateTlsSummary(Optional.empty())).isEmpty();
    }

    @Test
    void generateTlsSummaryIncludesTlsMarkerWhenTlsPresent() {
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(new Tls(null, null, null, null, null)));
        assertThat(summary).contains("(TLS:");
    }

    @Test
    void generateTlsSummaryIncludesAllowedCipherSuites() {
        var tls = new Tls(null, null, new AllowDeny<>(List.of("TLS_AES_256_GCM_SHA384"), null), null, null);
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Allowed Ciphers").contains("TLS_AES_256_GCM_SHA384");
    }

    @Test
    void generateTlsSummaryIncludesDeniedCipherSuites() {
        var tls = new Tls(null, null, new AllowDeny<>(null, Set.of("TLS_RSA_WITH_NULL_MD5")), null, null);
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Denied Ciphers").contains("TLS_RSA_WITH_NULL_MD5");
    }

    @Test
    void generateTlsSummaryIncludesAllowedProtocols() {
        var tls = new Tls(null, null, null, new AllowDeny<>(List.of("TLSv1.3"), null), null);
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Allowed Protocols").contains("TLSv1.3");
    }

    @Test
    void generateTlsSummaryIncludesDeniedProtocols() {
        var tls = new Tls(null, null, null, new AllowDeny<>(null, Set.of("TLSv1.1")), null);
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Denied Protocols").contains("TLSv1.1");
    }

    @Test
    void generateTlsSummaryIncludesAllowedNamedGroups() {
        var tls = new Tls(null, null, null, null, null, new AllowDeny<>(List.of("X25519MLKEM768"), null));
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Allowed Groups").contains("X25519MLKEM768");
    }

    @Test
    void generateTlsSummaryIncludesDeniedNamedGroups() {
        var tls = new Tls(null, null, null, null, null, new AllowDeny<>(null, Set.of("x25519")));
        var summary = VirtualClusterModel.generateTlsSummary(Optional.of(tls));
        assertThat(summary).contains("Denied Groups").contains("x25519");
    }

    @TempDir
    Path tempDir; // used to create a copy of existing TLS resources so that they can be replaced

    @Test
    void addGatewayAcceptsEncryptedPemKey() throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initial = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var password = "cert-password";
        final var keyFile = tempDir.resolve("server.key");
        final var certFile = tempDir.resolve("servercert.pem");
        Files.writeString(keyFile, TlsTestUtils.encryptedKeyPem(parseKeyPair(initial).getPrivate(), password));
        Files.writeString(certFile, initial.certificatePem());

        final var keyPair = new KeyPair(keyFile.toString(), certFile.toString(), new InlinePassword(password));
        final var tls = new Tls(keyPair, null, null, null, null);

        // Netty loads the encrypted key, so the configuration is valid and the gateway must build
        assertThatCode(() -> new NettyKeyProvider(keyPair).forServer().build()).doesNotThrowAnyException();

        // When / Then
        assertThatCode(() -> model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls)))
                .doesNotThrowAnyException();
        assertThat(model.gateways().get("wibbleGW").getDownstreamSslContext()).isPresent();
        model.close();
    }

    @Test
    void rotatedCertificateUpdatesGatewaySSLContext() throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initial = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var keyFile = tempDir.resolve("server.key");
        final var certFile = tempDir.resolve("servercert.pem");
        Files.writeString(keyFile, initial.privateKeyPem());
        Files.writeString(certFile, initial.certificatePem());

        final var keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final var tls = new Tls(keyPair, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        final var renewedCert = generateCertForKey(parseKeyPair(initial));
        Files.writeString(certFile, renewedCert, StandardOpenOption.TRUNCATE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context changes when certificates are rotated")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final var currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertThat(currentSSLContext).isNotEqualTo(startingSSLContext);
                    assertSslContextHasCert(currentSSLContext, renewedCert);
                });
        model.close();
    }

    @Test
    void certThenSameKeyUpdateResultsInIdenticalSSLContext() throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initial = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var keyFile = tempDir.resolve("server.key");
        final var certFile = tempDir.resolve("servercert.pem");
        Files.writeString(keyFile, initial.privateKeyPem());
        Files.writeString(certFile, initial.certificatePem());

        final var keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final var tls = new Tls(keyPair, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        final var renewedCert = generateCertForKey(parseKeyPair(initial));
        Files.writeString(certFile, renewedCert, StandardOpenOption.TRUNCATE_EXISTING);
        Awaitility.await("Gateway SSL context changes when certificates are rotated")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final var currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertThat(currentSSLContext).isNotEqualTo(startingSSLContext);
                    assertSslContextHasCert(currentSSLContext, renewedCert);
                });

        final var updatedSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        Files.writeString(keyFile, initial.privateKeyPem() + '\n', StandardOpenOption.TRUNCATE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context changes but is identical from a client perspective")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final var currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertThat(currentSSLContext).isNotEqualTo(updatedSSLContext);
                    assertSslContextHasCert(currentSSLContext, renewedCert);
                });

        model.close();
    }

    @Test
    void fullRotationCertThenKey() throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initial = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var keyFile = tempDir.resolve("server.key");
        final var certFile = tempDir.resolve("servercert.pem");
        Files.writeString(keyFile, initial.privateKeyPem());
        Files.writeString(certFile, initial.certificatePem());

        final var keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final var tls = new Tls(keyPair, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        final var rotated = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        Files.writeString(certFile, rotated.certificatePem(), StandardOpenOption.TRUNCATE_EXISTING);
        Awaitility.await("Gateway SSL context rejected and remains unchanged")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(model.gateways().get("wibbleGW").getDownstreamSslContext()).contains(startingSSLContext);
                });

        Files.writeString(keyFile, rotated.privateKeyPem() + '\n', StandardOpenOption.TRUNCATE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context updates to rotated key and cert")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final var currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertThat(currentSSLContext).isNotEqualTo(startingSSLContext);
                    assertSslContextHasCert(currentSSLContext, rotated.certificatePem());
                });

        model.close();
    }

    @Test
    void fullRotationKeyThenCert(final CapturedLogs logs) throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initial = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var keyFile = tempDir.resolve("server.key");
        final var certFile = tempDir.resolve("servercert.pem");
        Files.writeString(keyFile, initial.privateKeyPem());
        Files.writeString(certFile, initial.certificatePem());

        final var keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final var tls = new Tls(keyPair, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        final var rotated = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        Files.writeString(keyFile, rotated.privateKeyPem() + '\n', StandardOpenOption.TRUNCATE_EXISTING);
        Awaitility.await("Gateway SSL context rejected and remains unchanged")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(model.gateways().get("wibbleGW").getDownstreamSslContext()).contains(startingSSLContext);
                    final List<LoggingEvent> events = logs.logged(VirtualClusterModel.class); // extract cluster model logs
                    LoggingEventAssert.assertThat(events)
                            .anyMatch(event -> event.getLevel().equals(Level.WARN) && event.getMessage().contains("Certificate-key pair are mismatched"));
                });

        Files.writeString(certFile, rotated.certificatePem(), StandardOpenOption.TRUNCATE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context updates to rotated key and cert")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final SslContext currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertThat(currentSSLContext).isNotEqualTo(startingSSLContext);
                    assertSslContextsHaveDifferentCerts(initial.certificatePem(), rotated.certificatePem());
                });

        model.close();
    }

    @Test
    void multiEventCertificateUpdatesGatewaySSLContext(final CapturedLogs logs) throws IOException {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var currentServerCertificate = tempDir.resolve("servercert.pem");
        final var startingCertificate = Path.of(TlsTestConstants.getResourceLocationOnFilesystem("server.crt"));
        final var newCertificate = Path.of(TlsTestConstants.getResourceLocationOnFilesystem("server_crt_encrypted_key.pem"));
        Files.copy(startingCertificate, currentServerCertificate);

        final var keyPair = new KeyPair(TlsTestConstants.getResourceLocationOnFilesystem("server.key"), currentServerCertificate.toString(), null);
        final var tls = new Tls(keyPair, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        Files.write(currentServerCertificate, new byte[]{}, StandardOpenOption.TRUNCATE_EXISTING); // zero file to mimic a slow disk overwrite operation
        Awaitility.await("Gateway TLS updates when a partial write occurs")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final List<LoggingEvent> events = logs.logged(VirtualClusterModel.class); // extract cluster model logs
                    LoggingEventAssert.assertThat(events)
                            .anyMatch(event -> event.getLevel().equals(Level.WARN) && event.getMessage().contains("Certificate-key pair could not be validated"));
                    LoggingEventAssert.assertThat(events)
                            .anyMatch(event -> event.getLevel().equals(Level.WARN) && event.getMessage().contains("retaining the previous TLS configuration"));
                });
        Files.write(currentServerCertificate, Files.readAllBytes(newCertificate), StandardOpenOption.TRUNCATE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context changes when certificates are rotated")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(model.gateways().get("wibbleGW").getDownstreamSslContext().get()).isNotEqualTo(startingSSLContext));
        model.close();
    }

    @Test
    void rotatedJKSUpdatesGatewaySSLContext() throws Exception {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var initialKeyAndCert = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final var jksFile = tempDir.resolve("server.jks");
        createJksFile(jksFile, initialKeyAndCert, STOREPASS.getProvidedPassword());

        final var keyStore = new KeyStore(jksFile.toString(), STOREPASS, null, JKS);
        final var tls = new Tls(keyStore, null, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When - create a new JKS with different content for rotation
        final var renewedCert = generateCertForKey(parseKeyPair(initialKeyAndCert));
        final var rotatedKeyAndCert = new KeyAndCert(initialKeyAndCert.privateKeyPem(), renewedCert);
        final var rotatedJks = tempDir.resolve("rotated.jks");
        createJksFile(rotatedJks, rotatedKeyAndCert, STOREPASS.getProvidedPassword());
        // Atomic rename over the watched file so the watcher never observes a partial keystore. The rename stays
        // within the watched directory, so its inotify watch survives and the IN_MOVED_TO fires an ENTRY_CREATE.
        Files.move(rotatedJks, jksFile, StandardCopyOption.ATOMIC_MOVE);

        // Then
        Awaitility.await("Gateway SSL context changes when certificates are rotated")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    final var currentSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();
                    assertSslContextHasCert(currentSSLContext, renewedCert);
                    assertThat(currentSSLContext).isNotEqualTo(startingSSLContext);
                });

        model.close();
    }

    @Test
    void rotatedTrustUpdatesGatewaySSLContext() throws IOException {
        // Given
        final TargetCluster targetCluster = new TargetCluster("bootstrap:9092", Optional.empty());
        final VirtualClusterModel model = new VirtualClusterModel("wibble", new DirectRouting(DIRECT_ROUTE_NAME, targetCluster), false, false, EMPTY_FILTERS,
                CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        final var currentTrustCertificate = tempDir.resolve("trustcert.pem");
        final var startingTrust = Path.of(TlsTestConstants.getResourceLocationOnFilesystem("server.crt"));
        final var newTrust = Path.of(TlsTestConstants.getResourceLocationOnFilesystem("server_crt_encrypted_key.pem"));
        Files.copy(startingTrust, currentTrustCertificate);

        final var keyPair = new KeyPair(TlsTestConstants.getResourceLocationOnFilesystem("server.key"), TlsTestConstants.getResourceLocationOnFilesystem("server.crt"),
                null);
        final var trustOptions = new TrustStore(currentTrustCertificate.toString(), null, Tls.PEM, null);
        final var tls = new Tls(keyPair, trustOptions, null, null, null);
        model.addGateway("wibbleGW", mock(NodeIdentificationStrategy.class), Optional.of(tls));
        final var startingSSLContext = model.gateways().get("wibbleGW").getDownstreamSslContext().get();

        // When
        Files.copy(newTrust, currentTrustCertificate, StandardCopyOption.REPLACE_EXISTING);

        // Then
        Awaitility.await("Gateway SSL context changes when certificates are rotated")
                .atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(model.gateways().get("wibbleGW").getDownstreamSslContext().get()).isNotEqualTo(startingSSLContext));
        model.close();
    }

    private static PluginFactoryRegistry pluginFactoryRegistry() {
        return new PluginFactoryRegistry() {
            @SuppressWarnings({ "rawtypes", "unchecked" })
            @Override
            public <P> PluginFactory<P> pluginFactory(Class<P> pluginClass) {
                return new PluginFactory() {
                    @Override
                    public Object pluginInstance(String instanceName) {
                        return new TestSupplierFactory();
                    }

                    @Override
                    public Class<?> configType(String instanceName) {
                        return TestSupplierConfig.class;
                    }

                    @Override
                    public Set<String> registeredInstanceNames() {
                        return Set.of("TestSupplierFactory");
                    }
                };
            }
        };
    }

    @Test
    void validateCertificateKeyPair_matchingRsaKeyPairPem() throws Exception {
        // Given
        final KeyAndCert keyAndCert = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final Path keyFile = tempDir.resolve("rsa.key");
        final Path certFile = tempDir.resolve("rsa.crt");
        Files.writeString(keyFile, keyAndCert.privateKeyPem());
        Files.writeString(certFile, keyAndCert.certificatePem());

        final KeyPair keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final Tls tls = new Tls(keyPair, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When
        model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls));

        // Then
        assertThat(model.gateways().get("gateway1").getDownstreamSslContext()).isPresent();
        model.close();
    }

    @Test
    void validateCertificateKeyPair_matchingEcKeyPairPem() throws Exception {
        // Given
        final KeyAndCert keyAndCert = generateKeyAndCert(TlsTestUtils.Algorithm.EC);
        final Path keyFile = tempDir.resolve("ec.key");
        final Path certFile = tempDir.resolve("ec.crt");
        Files.writeString(keyFile, keyAndCert.privateKeyPem());
        Files.writeString(certFile, keyAndCert.certificatePem());

        final KeyPair keyPair = new KeyPair(keyFile.toString(), certFile.toString(), null);
        final Tls tls = new Tls(keyPair, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When
        model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls));

        // Then
        assertThat(model.gateways().get("gateway1").getDownstreamSslContext()).isPresent();
        model.close();
    }

    @Test
    void validateCertificateKeyPair_mismatchedRsaKeyPairThrowsException() throws Exception {
        // Given
        final KeyAndCert correctPair = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final KeyAndCert wrongPair = generateKeyAndCert(TlsTestUtils.Algorithm.RSA); // Different key

        final Path wrongKeyFile = tempDir.resolve("wrong.key");
        final Path certFile = tempDir.resolve("cert.crt");
        Files.writeString(wrongKeyFile, wrongPair.privateKeyPem());
        Files.writeString(certFile, correctPair.certificatePem());

        final KeyPair keyPair = new KeyPair(wrongKeyFile.toString(), certFile.toString(), null);
        final Tls tls = new Tls(keyPair, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When/Then
        assertThatThrownBy(() -> model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls)))
                .isInstanceOf(java.io.UncheckedIOException.class)
                .hasCauseInstanceOf(javax.net.ssl.SSLException.class)
                .hasMessageContaining("Could not validate certificate-key pair match");
    }

    @Test
    void validateCertificateKeyPair_algorithmMismatchThrowsException() throws Exception {
        // Given - EC key with RSA cert
        final KeyAndCert ecPair = generateKeyAndCert(TlsTestUtils.Algorithm.EC);
        final KeyAndCert rsaPair = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);

        final Path ecKeyFile = tempDir.resolve("ec.key");
        final Path rsaCertFile = tempDir.resolve("rsa.crt");
        Files.writeString(ecKeyFile, ecPair.privateKeyPem());
        Files.writeString(rsaCertFile, rsaPair.certificatePem());

        final KeyPair keyPair = new KeyPair(ecKeyFile.toString(), rsaCertFile.toString(), null);
        final Tls tls = new Tls(keyPair, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When/Then
        assertThatThrownBy(() -> model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls)))
                .isInstanceOf(java.io.UncheckedIOException.class)
                .hasCauseInstanceOf(javax.net.ssl.SSLException.class)
                .hasMessageContaining("Could not validate certificate-key pair match");
    }

    @Test
    void validateCertificateKeyPair_nonExistentKeyFileLogsWarning(final CapturedLogs logs) {
        // Given
        final KeyPair keyPair = new KeyPair("/non/existent/key.pem", "/non/existent/cert.pem", null);
        final Tls tls = new Tls(keyPair, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When
        assertThatThrownBy(() -> model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls)))
                .isInstanceOf(java.io.UncheckedIOException.class);

        // Then - validation warning should be logged
        final List<LoggingEvent> events = logs.logged(TlsUtil.class);
        LoggingEventAssert.assertThat(events)
                .anyMatch(event -> event.getLevel().equals(Level.WARN) &&
                        event.getMessage().contains("Certificate-key validation could not be performed"));
    }

    @Test
    void validateCertificateKeyPair_matchingPemKeyStore() throws Exception {
        // Given - Combined key and cert in single PEM file
        final KeyAndCert keyAndCert = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final Path pemFile = tempDir.resolve("combined.pem");
        Files.writeString(pemFile, keyAndCert.privateKeyPem() + keyAndCert.certificatePem());

        final KeyStore keyStore = new KeyStore(pemFile.toString(), null, null, "PEM");
        final Tls tls = new Tls(keyStore, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When
        model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls));

        // Then
        assertThat(model.gateways().get("gateway1").getDownstreamSslContext()).isPresent();
        model.close();
    }

    @Test
    void validateCertificateKeyPair_mismatchedPemKeyStoreThrowsException() throws Exception {
        // Given - Wrong key and correct cert in single PEM file
        final KeyAndCert correctPair = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);
        final KeyAndCert wrongPair = generateKeyAndCert(TlsTestUtils.Algorithm.RSA);

        final Path pemFile = tempDir.resolve("mismatched.pem");
        Files.writeString(pemFile, wrongPair.privateKeyPem() + correctPair.certificatePem());

        final KeyStore keyStore = new KeyStore(pemFile.toString(), null, null, "PEM");
        final Tls tls = new Tls(keyStore, null, null, null);

        final VirtualClusterModel model = new VirtualClusterModel("test",
                new DirectRouting(DIRECT_ROUTE_NAME, new TargetCluster("broker:9092", Optional.empty())),
                false, false, EMPTY_FILTERS, CacheConfiguration.DEFAULT, null, Duration.ofSeconds(10), null);

        // When/Then
        try {
            assertThatThrownBy(() -> model.addGateway("gateway1", mock(NodeIdentificationStrategy.class), Optional.of(tls)))
                    .isInstanceOf(java.io.UncheckedIOException.class)
                    .hasCauseInstanceOf(javax.net.ssl.SSLException.class)
                    .hasMessageContaining("Could not validate certificate-key pair match");
        }
        finally {
            model.close();
        }
    }

}
