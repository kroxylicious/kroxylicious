/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.proxy.internal.routing;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

import org.junit.jupiter.api.Test;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.util.ReferenceCountUtil;

import io.kroxylicious.proxy.bootstrap.BootstrapServerSelector;
import io.kroxylicious.proxy.bootstrap.RoundRobinBootstrapSelectionStrategy;
import io.kroxylicious.proxy.bootstrap.TlsCredentialSupplierManager;
import io.kroxylicious.proxy.config.IllegalConfigurationException;
import io.kroxylicious.proxy.config.PluginFactory;
import io.kroxylicious.proxy.config.PluginFactoryRegistry;
import io.kroxylicious.proxy.config.TargetCluster;
import io.kroxylicious.proxy.config.secret.InlinePassword;
import io.kroxylicious.proxy.config.tls.AllowDeny;
import io.kroxylicious.proxy.config.tls.ServerOptions;
import io.kroxylicious.proxy.config.tls.Tls;
import io.kroxylicious.proxy.config.tls.TlsClientAuth;
import io.kroxylicious.proxy.config.tls.TlsCredentialSupplierConfig;
import io.kroxylicious.proxy.config.tls.TrustStore;
import io.kroxylicious.proxy.internal.tls.KafkaProxyDelegatingSslContext;
import io.kroxylicious.proxy.internal.tls.TlsTestConstants;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.service.HostPort;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplier;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplierFactory;
import io.kroxylicious.proxy.tls.ServerTlsCredentialSupplierFactoryContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UpstreamClusterModelTest {

    private static final TargetCluster PLAINTEXT_CLUSTER = new TargetCluster("broker:9092", Optional.empty());
    private static final Tls TLS_NO_CREDENTIAL_SUPPLIER = new Tls(null, null, null, null, null, null);

    @Plugin(configType = Void.class)
    static class StubSupplierFactory implements ServerTlsCredentialSupplierFactory<Void, Void> {
        @Override
        public Void initialize(ServerTlsCredentialSupplierFactoryContext ctx, Void config) throws PluginConfigurationException {
            return null;
        }

        @Override
        public ServerTlsCredentialSupplier create(ServerTlsCredentialSupplierFactoryContext ctx, Void initData) {
            return mock(ServerTlsCredentialSupplier.class);
        }
    }

    private static PluginFactoryRegistry stubPfr() {
        return new PluginFactoryRegistry() {
            @SuppressWarnings({ "rawtypes", "unchecked" })
            @Override
            public <P> PluginFactory<P> pluginFactory(Class<P> pluginClass) {
                return new PluginFactory() {
                    @Override
                    public Object pluginInstance(String name) {
                        return new StubSupplierFactory();
                    }

                    @Override
                    public Class<?> configType(String name) {
                        return Void.class;
                    }

                    @Override
                    public Set<String> registeredInstanceNames() {
                        return Set.of("StubSupplierFactory");
                    }
                };
            }
        };
    }

    private static UpstreamClusterModel plaintext() {
        return new UpstreamClusterModel(null, PLAINTEXT_CLUSTER, Optional.empty(), TlsCredentialSupplierManager.unconfigured());
    }

    // tls()

    @Test
    void tlsReturnsEmptyWhenNoTlsConfigured() {
        assertThat(plaintext().tls()).isEmpty();
    }

    @Test
    void tlsReturnsTlsConfig() {
        var cluster = new TargetCluster("broker:9092", Optional.of(TLS_NO_CREDENTIAL_SUPPLIER));
        var model = new UpstreamClusterModel(null, cluster, Optional.empty(), TlsCredentialSupplierManager.unconfigured());
        assertThat(model.tls()).contains(TLS_NO_CREDENTIAL_SUPPLIER);
    }

    // bootstrapServersList()

    @Test
    void bootstrapServersListReturnsParsedList() {
        assertThat(plaintext().bootstrapServersList()).containsExactly(new io.kroxylicious.proxy.service.HostPort("broker", 9092));
    }

    @Test
    void bootstrapServersListReturnsAllServers() {
        var cluster = new TargetCluster("a:9092,b:9093", Optional.empty());
        var model = new UpstreamClusterModel(null, cluster, Optional.empty(), TlsCredentialSupplierManager.unconfigured());
        assertThat(model.bootstrapServersList()).hasSize(2);
    }

    // bootstrapServer()

    @Test
    void bootstrapServerReturnsSingleServer() {
        assertThat(plaintext().bootstrapServer()).isEqualTo(new io.kroxylicious.proxy.service.HostPort("broker", 9092));
    }

    @Test
    void bootstrapServerSelectsUsingTheConfiguredStrategy() {
        // Given
        var cluster = new TargetCluster("a:9092,b:9093", Optional.empty(), new RoundRobinBootstrapSelectionStrategy(), null);
        var model = new UpstreamClusterModel(null, cluster, Optional.empty(), TlsCredentialSupplierManager.unconfigured());

        // When
        var first = model.bootstrapServer();
        var second = model.bootstrapServer();
        var third = model.bootstrapServer();

        // Then
        assertThat(first).isEqualTo(new HostPort("a", 9092));
        assertThat(second).isEqualTo(new HostPort("b", 9093));
        assertThat(third).isEqualTo(new HostPort("a", 9092));
    }

    @Test
    void bootstrapServerDelegatesToTheGivenSelector() {
        // Given
        var expected = new HostPort("chosen", 1234);
        BootstrapServerSelector selector = servers -> expected;
        var model = new UpstreamClusterModel(null, new TargetCluster("a:9092,b:9093", Optional.empty()), Optional.empty(),
                TlsCredentialSupplierManager.unconfigured(), selector);

        // When
        var selected = model.bootstrapServer();

        // Then
        assertThat(selected).isEqualTo(expected);
    }

    @Test
    void modelsBuiltFromTheSameTargetClusterHaveIndependentSelectionState() {
        // Given
        var cluster = new TargetCluster("a:9092,b:9093", Optional.empty(), new RoundRobinBootstrapSelectionStrategy(), null);
        var first = UpstreamClusterModel.build(null, cluster, null);
        var second = UpstreamClusterModel.build(null, cluster, null);
        first.bootstrapServer();

        // When
        var selected = second.bootstrapServer();

        // Then
        assertThat(selected).isEqualTo(new HostPort("a", 9092));
    }

    @Test
    void rejectsNullSelector() {
        // Given
        var tlsManager = TlsCredentialSupplierManager.unconfigured();
        Optional<SslContext> sslContext = Optional.empty();

        // When/Then
        assertThatThrownBy(() -> new UpstreamClusterModel(null, PLAINTEXT_CLUSTER, sslContext, tlsManager, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("bootstrapServerSelector");
    }

    // usesDynamicTlsCredentials()

    @Test
    void usesDynamicTlsCredentialsReturnsFalseWhenNoTls() {
        assertThat(plaintext().usesDynamicTlsCredentials()).isFalse();
    }

    @Test
    void usesDynamicTlsCredentialsReturnsFalseWhenTlsHasNoCredentialSupplier() {
        var cluster = new TargetCluster("broker:9092", Optional.of(TLS_NO_CREDENTIAL_SUPPLIER));
        var model = new UpstreamClusterModel(null, cluster, Optional.empty(), TlsCredentialSupplierManager.unconfigured());
        assertThat(model.usesDynamicTlsCredentials()).isFalse();
    }

    @Test
    void usesDynamicTlsCredentialsReturnsTrueWhenCredentialSupplierConfigured() {
        var supplierConfig = new TlsCredentialSupplierConfig("StubSupplierFactory", null);
        var tls = new Tls(null, null, null, null, supplierConfig, null);
        var cluster = new TargetCluster("broker:9092", Optional.of(tls));
        var model = new UpstreamClusterModel(null, cluster, Optional.empty(), TlsCredentialSupplierManager.unconfigured());
        assertThat(model.usesDynamicTlsCredentials()).isTrue();
    }

    // build()

    @Test
    void buildCreatesModelWithSslContextAndUnconfiguredManagerForPlaintextCluster() {
        var model = UpstreamClusterModel.build(null, PLAINTEXT_CLUSTER, null);
        assertThat(model.upstreamSslContext()).isEmpty();
        assertThat(model.tlsManager().isConfigured()).isFalse();
    }

    @Test
    void buildCarriesClusterName() {
        var model = UpstreamClusterModel.build("my-cluster", PLAINTEXT_CLUSTER, null);
        assertThat(model.clusterName()).isEqualTo("my-cluster");
    }

    @Test
    void buildAllowsNullClusterName() {
        var model = UpstreamClusterModel.build(null, PLAINTEXT_CLUSTER, null);
        assertThat(model.clusterName()).isNull();
    }

    @Test
    void buildCreatesModelWithConfiguredManagerWhenCredentialSupplierPresent() {
        var supplierConfig = new TlsCredentialSupplierConfig("StubSupplierFactory", null);
        var cluster = new TargetCluster("broker:9092", Optional.of(new Tls(null, null, null, null, supplierConfig, null)));

        var model = UpstreamClusterModel.build(null, cluster, stubPfr());

        assertThat(model.tlsManager().isConfigured()).isTrue();
        model.close();
    }

    @Test
    void buildThrowsWhenUpstreamTlsHasServerOptions() {
        var client = TlsTestConstants.getResourceLocationOnFilesystem("client.jks");
        var downstreamTls = new Tls(null,
                new TrustStore(client, new InlinePassword("storepass"), null, new ServerOptions(TlsClientAuth.REQUIRED)),
                null, null, null, null);
        var cluster = new TargetCluster("bootstrap:9092", Optional.of(downstreamTls));

        assertThatThrownBy(() -> UpstreamClusterModel.build(null, cluster, null))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("Cannot apply trust options");
    }

    @Test
    void buildAppliesNamedGroupsToUpstreamSslContext() {
        // Given
        var namedGroups = new AllowDeny<String>(List.of("X25519MLKEM768"), null);
        var cluster = new TargetCluster("broker:9092", Optional.of(new Tls(null, null, null, null, null, namedGroups)));

        // When
        var model = UpstreamClusterModel.build(null, cluster, null);

        // Then
        assertThat(model.upstreamSslContext()).get().isInstanceOf(KafkaProxyDelegatingSslContext.class);
        var engine = model.upstreamSslContext().orElseThrow().newEngine(ByteBufAllocator.DEFAULT);
        try {
            // only the hybrid ML-KEM group is offered, with no classical fallback, so a classical-only broker cannot negotiate
            assertThat(engine.getSSLParameters().getNamedGroups()).containsExactly("X25519MLKEM768");
        }
        finally {
            ReferenceCountUtil.release(engine);
        }
    }

    @Test
    void buildWrapsNamedGroupsValidationFailureAsIllegalConfigurationException() {
        // Given
        var namedGroups = new AllowDeny<>(null, Set.of("x25519"));
        var cluster = new TargetCluster("broker:9092", Optional.of(new Tls(null, null, null, null, null, namedGroups)));
        var sslParameters = mock(SSLParameters.class);
        when(sslParameters.getNamedGroups()).thenReturn(null);
        when(sslParameters.getProtocols()).thenReturn(new String[0]);
        when(sslParameters.getCipherSuites()).thenReturn(new String[0]);
        var sslContext = mock(SSLContext.class);
        when(sslContext.getDefaultSSLParameters()).thenReturn(sslParameters);
        when(sslContext.getSupportedSSLParameters()).thenReturn(sslParameters);

        try (var mocked = mockStatic(SSLContext.class)) {
            mocked.when(SSLContext::getDefault).thenReturn(sslContext);

            // When/Then
            assertThatThrownBy(() -> UpstreamClusterModel.build(null, cluster, null))
                    .isInstanceOf(IllegalConfigurationException.class)
                    .hasMessageContaining("Upstream cluster with bootstrap servers 'broker:9092'")
                    .hasMessageContaining("does not expose its default named groups");
        }
    }

    // close()

    @Test
    void closeClosesTheTlsManager() {
        var tlsManager = mock(TlsCredentialSupplierManager.class);
        var model = new UpstreamClusterModel(null, PLAINTEXT_CLUSTER, Optional.empty(), tlsManager);
        model.close();
        verify(tlsManager).close();
    }
}
