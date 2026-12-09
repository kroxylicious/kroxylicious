/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.proxy.internal.routing;

import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

import javax.net.ssl.SSLException;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import io.kroxylicious.proxy.bootstrap.BootstrapServerSelector;
import io.kroxylicious.proxy.bootstrap.TlsCredentialSupplierManager;
import io.kroxylicious.proxy.config.IllegalConfigurationException;
import io.kroxylicious.proxy.config.PluginFactoryRegistry;
import io.kroxylicious.proxy.config.TargetCluster;
import io.kroxylicious.proxy.config.tls.Tls;
import io.kroxylicious.proxy.config.tls.TrustOptions;
import io.kroxylicious.proxy.config.tls.TrustProvider;
import io.kroxylicious.proxy.internal.tls.KafkaProxyDelegatingSslContext;
import io.kroxylicious.proxy.internal.tls.NettyKeyProvider;
import io.kroxylicious.proxy.internal.util.StableKroxyliciousLinkGenerator;
import io.kroxylicious.proxy.model.VirtualClusterModel;
import io.kroxylicious.proxy.service.HostPort;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Runtime representation of an upstream Kafka cluster, bundling its connection target with the
 * TLS resources needed to reach it and the bootstrap server selection state. Owned by the
 * {@link RoutingModel} implementation that holds it; closed via {@link #close()} when the owning
 * routing model is closed.
 * <p>
 * The bootstrap server selector is the mutable runtime counterpart of the target cluster's immutable
 * {@link TargetCluster#effectiveSelectionStrategy() selection strategy}. Each model owns its own selector,
 * so distinct upstream cluster models (even ones derived from the same cluster definition) never share
 * selection state. The selector is shared by all connections to this upstream cluster and is thread-safe.
 *
 * @param clusterName the name of the {@code clusters:} entry this model was built from, or null when the
 *                    virtual cluster uses the deprecated inline {@code targetCluster:} (which has no name)
 * @param targetCluster the connection target for the upstream cluster
 * @param upstreamSslContext the SSL context used to connect to the upstream cluster, or empty when TLS is not configured
 * @param tlsManager the manager of dynamically-supplied TLS credentials; owned and closed by this record
 * @param bootstrapServerSelector the selector used to choose a bootstrap server for each new upstream connection
 */
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
public record UpstreamClusterModel(
                                   @Nullable String clusterName,
                                   TargetCluster targetCluster,
                                   Optional<SslContext> upstreamSslContext,
                                   TlsCredentialSupplierManager tlsManager,
                                   BootstrapServerSelector bootstrapServerSelector)
        implements AutoCloseable {

    /**
     * Validates that the selector is present.
     */
    public UpstreamClusterModel {
        Objects.requireNonNull(bootstrapServerSelector, "bootstrapServerSelector");
    }

    /**
     * Creates a model with a fresh bootstrap server selector for the target cluster's
     * {@link TargetCluster#effectiveSelectionStrategy() effective selection strategy}.
     *
     * @param clusterName the name of the {@code clusters:} entry this model was built from, or null when the
     *                    virtual cluster uses the deprecated inline {@code targetCluster:} (which has no name)
     * @param targetCluster the connection target for the upstream cluster
     * @param upstreamSslContext the SSL context used to connect to the upstream cluster, or empty when TLS is not configured
     * @param tlsManager the manager of dynamically-supplied TLS credentials; owned and closed by this record
     */
    public UpstreamClusterModel(@Nullable String clusterName,
                                TargetCluster targetCluster,
                                Optional<SslContext> upstreamSslContext,
                                TlsCredentialSupplierManager tlsManager) {
        this(clusterName, targetCluster, upstreamSslContext, tlsManager, targetCluster.effectiveSelectionStrategy().newSelector());
    }

    /**
     * The TLS configuration of the target cluster.
     *
     * @return the TLS configuration, or empty when TLS is not configured
     */
    public Optional<Tls> tls() {
        return targetCluster.tls();
    }

    /**
     * The bootstrap servers of the target cluster.
     *
     * @return the bootstrap server addresses
     */
    public List<HostPort> bootstrapServersList() {
        return targetCluster.bootstrapServersList();
    }

    /**
     * Selects the bootstrap server to use for a new upstream connection, using this model's
     * {@link #bootstrapServerSelector()}. Safe to call concurrently from any thread.
     *
     * @return the selected bootstrap server address
     */
    public HostPort bootstrapServer() {
        return bootstrapServerSelector.select(bootstrapServersList());
    }

    /**
     * Whether the target cluster's TLS configuration uses a credential supplier plugin.
     *
     * @return true if TLS credentials are supplied dynamically
     */
    public boolean usesDynamicTlsCredentials() {
        return tls().map(t -> t.credentialSupplier() != null).orElse(false);
    }

    /**
     * Whether connections to the upstream cluster require TLS.
     *
     * @return true if TLS is configured for the upstream cluster
     */
    public boolean requiresTls() {
        return upstreamSslContext().isPresent();
    }

    /**
     * Builds a fully-resolved {@link UpstreamClusterModel} for the given target cluster, constructing
     * the SSL context and TLS credential supplier manager from the cluster's TLS configuration.
     *
     * @param clusterName the name of the {@code clusters:} entry this model is built from, or null when the
     *                    virtual cluster uses the deprecated inline {@code targetCluster:} (which has no name)
     * @param targetCluster the connection target for the upstream cluster
     * @param pfr the plugin factory registry used to instantiate a TLS credential supplier plugin, or null when plugins are unavailable
     * @return the upstream cluster model
     */
    public static UpstreamClusterModel build(@Nullable String clusterName, TargetCluster targetCluster, @Nullable PluginFactoryRegistry pfr) {
        var sslContext = targetCluster.tls().map(targetClusterTls -> {
            try {
                var sslContextBuilder = Optional.ofNullable(targetClusterTls.key())
                        .map(NettyKeyProvider::new).map(NettyKeyProvider::forClient)
                        .orElse(SslContextBuilder.forClient());
                VirtualClusterModel.configureCipherSuites(sslContextBuilder, targetClusterTls);
                VirtualClusterModel.configureEnabledProtocols(sslContextBuilder, targetClusterTls);
                Optional.ofNullable(targetClusterTls.trust())
                        .map(TrustProvider::trustOptions)
                        .filter(Predicate.not(TrustOptions::forClient))
                        .ifPresent(to -> {
                            throw new IllegalConfigurationException("Cannot apply trust options " + to + " to upstream (client) TLS.)");
                        });

                var contextId = "Upstream cluster with bootstrap servers '%s'".formatted(targetCluster.bootstrapServers());
                if (Objects.nonNull(targetClusterTls.namedGroups())) {
                    // validate before building the context, so a misconfiguration fails fast rather than after the cost of building
                    validateNamedGroups(targetClusterTls, contextId);
                }
                var sslCtx = VirtualClusterModel.configureTrustProvider(targetClusterTls).apply(sslContextBuilder).build();

                if (Objects.nonNull(targetClusterTls.namedGroups())) {
                    sslCtx = new KafkaProxyDelegatingSslContext(sslCtx, contextId, targetClusterTls.namedGroups());
                }

                return sslCtx;
            }
            catch (SSLException e) {
                throw new UncheckedIOException(e);
            }
        });
        TlsCredentialSupplierManager mgr = pfr != null
                ? targetCluster.tls()
                        .flatMap(t -> Optional.ofNullable(t.credentialSupplier()))
                        .map(config -> new TlsCredentialSupplierManager(pfr, config))
                        .orElse(TlsCredentialSupplierManager.unconfigured())
                : TlsCredentialSupplierManager.unconfigured();
        return new UpstreamClusterModel(clusterName, targetCluster, sslContext, mgr);
    }

    private static void validateNamedGroups(Tls targetClusterTls, String contextId) {
        try {
            targetClusterTls.validateNamedGroups();
        }
        catch (IllegalStateException e) {
            throw new IllegalConfigurationException(
                    "%s: %s See %s for details.".formatted(contextId, e.getMessage(),
                            StableKroxyliciousLinkGenerator.INSTANCE.errorLink(StableKroxyliciousLinkGenerator.CLIENT_TLS)));
        }
    }

    @Override
    public void close() {
        tlsManager.close();
    }
}
