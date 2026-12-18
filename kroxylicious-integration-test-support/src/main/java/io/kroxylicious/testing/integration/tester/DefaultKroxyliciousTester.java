/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.testing.integration.tester;

import java.io.Closeable;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.serialization.Serde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.proxy.KafkaProxy;
import io.kroxylicious.proxy.config.Configuration;
import io.kroxylicious.proxy.config.ConfigurationBuilder;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.config.VirtualCluster;
import io.kroxylicious.proxy.config.tls.Tls;
import io.kroxylicious.proxy.internal.config.Features;
import io.kroxylicious.proxy.reload.ReconfigureResult;
import io.kroxylicious.testing.integration.client.KafkaClient;

import edu.umd.cs.findbugs.annotations.Nullable;
import info.schnatterer.mobynamesgenerator.MobyNamesGenerator;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.DEFAULT_GATEWAY_NAME;

/**
 * Default implementation of {@link KroxyliciousTester}. Runs a Kroxylicious server
 * from a given configuration and manages the lifecycle of the Kafka clients handed
 * out to tests.
 */
public class DefaultKroxyliciousTester implements KroxyliciousTester {
    private AutoCloseable proxy;

    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private final Optional<KroxyliciousTesterBuilder.TrustStoreConfiguration> trustStoreConfiguration;

    // AtomicReference because reconfigure() updates this from the caller's thread while
    // client-building helpers (createTopic, producer, etc.) may read it from any thread.
    // See reconfigure(Configuration) below for the exact swap semantics (which include
    // advancing on non-exceptional results that nonetheless carry per-cluster errors).
    private final AtomicReference<Configuration> kroxyliciousConfig;

    private final Map<GatewayId, KroxyliciousClients> clients;
    private final Map<String, Set<String>> topicsPerVirtualCluster;

    private final ClientFactory clientFactory;

    private final List<Closeable> closeables = new ArrayList<>();
    private final AtomicReference<Throwable> proxyDeathCause = new AtomicReference<>();
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultKroxyliciousTester.class);

    DefaultKroxyliciousTester(ConfigurationBuilder configurationBuilder, Function<Configuration, AutoCloseable> kroxyliciousFactory, ClientFactory clientFactory,
                              @Nullable KroxyliciousTesterBuilder.TrustStoreConfiguration trustStoreConfiguration) {
        this.kroxyliciousConfig = new AtomicReference<>(configurationBuilder.build());
        LOGGER.atDebug().log("Constructing proxy");
        long startNanos = System.nanoTime();
        this.proxy = kroxyliciousFactory.apply(kroxyliciousConfig.get());
        LOGGER.atDebug()
                .addKeyValue("durationMs", Duration.ofNanos(System.nanoTime() - startNanos).toMillis())
                .log("Proxy constructed and startup initiated");
        // Death detection only applies when the factory produces a real KafkaProxy.
        // startup() was already called by the factory; this second idempotent call retrieves
        // the same shutdown future since the factory interface does not expose it directly.
        if (this.proxy instanceof KafkaProxy kp) {
            registerDeathCallback(kp.startup());
        }
        this.trustStoreConfiguration = Optional.ofNullable(trustStoreConfiguration);
        this.clients = new ConcurrentHashMap<>();
        this.clientFactory = clientFactory;
        topicsPerVirtualCluster = new ConcurrentHashMap<>();
    }

    private KroxyliciousClients clients() {
        return clients(onlyVirtualCluster(), DEFAULT_GATEWAY_NAME);
    }

    private String onlyVirtualCluster() {
        var config = kroxyliciousConfig.get();
        int numVirtualClusters = config.virtualClusters().size();
        if (numVirtualClusters == 1) {
            return config.virtualClusters().stream().map(VirtualCluster::name).findFirst().orElseThrow();
        }
        else {
            throw new AmbiguousVirtualClusterException(
                    "no default virtual cluster determined because there were multiple or no virtual clusters in kroxylicious configuration");
        }
    }

    @Override
    public Map<String, Object> clientConfiguration() {
        var vc = onlyVirtualCluster();
        return buildDefaultClientConfiguration(vc, DEFAULT_GATEWAY_NAME);
    }

    private KroxyliciousClients clients(String virtualCluster, String gateway) {
        GatewayId key = new GatewayId(virtualCluster, gateway);
        return clients.computeIfAbsent(key,
                k -> clientFactory.build(key, buildDefaultClientConfiguration(virtualCluster, gateway)));
    }

    private Map<String, Object> buildDefaultClientConfiguration(String virtualCluster, String gateway) {
        Map<String, Object> defaultClientConfig = new HashMap<>();
        defaultClientConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, getBootstrapAddress(virtualCluster, gateway));
        configureClientTls(virtualCluster, defaultClientConfig, gateway);
        return defaultClientConfig;
    }

    @Override
    public String getBootstrapAddress() {
        return getBootstrapAddress(onlyVirtualCluster(), DEFAULT_GATEWAY_NAME);
    }

    @Override
    public String getBootstrapAddress(String virtualCluster, String gateway) {
        if (proxy instanceof KafkaProxy kp) {
            return kp.getBootstrapAddress(virtualCluster, gateway).toString();
        }
        return KroxyliciousConfigUtils.bootstrapServersFor(virtualCluster, kroxyliciousConfig.get(), gateway);
    }

    private void configureClientTls(String virtualCluster, Map<String, Object> defaultClientConfig, String gateway) {
        var definedCluster = kroxyliciousConfig.get().virtualClusters().stream().filter(v -> v.name().equals(virtualCluster)).findFirst();
        definedCluster.ifPresent(cluster -> {

            var first = cluster.gateways().stream().filter(g -> g.name().equals(gateway)).findFirst();
            var vcl = first.orElseThrow(() -> new IllegalArgumentException("cluster " + virtualCluster + " does not contain gateway named " + gateway));
            final Optional<Tls> tls = vcl.tls();
            if (tls.isPresent()) {
                defaultClientConfig.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SSL.name);
                if (trustStoreConfiguration.isPresent()) {
                    final KroxyliciousTesterBuilder.TrustStoreConfiguration storeConfiguration = trustStoreConfiguration.get();
                    defaultClientConfig.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, storeConfiguration.trustStoreLocation());
                    defaultClientConfig.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, storeConfiguration.trustStorePassword());
                }
            }
        });
    }

    @Override
    public Admin admin(Map<String, Object> additionalConfig) {
        return clients().admin(additionalConfig);
    }

    @Override
    public Admin admin() {
        return clients().admin();
    }

    @Override
    public Producer<String, String> producer(Map<String, Object> additionalConfig) {
        return clients().producer(additionalConfig);
    }

    @Override
    public Producer<String, String> producer() {
        return clients().producer();
    }

    @Override
    public <U, V> Producer<U, V> producer(Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients().producer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public Consumer<String, String> consumer(Map<String, Object> additionalConfig) {
        return clients().consumer(additionalConfig);
    }

    @Override
    public Consumer<String, String> consumer() {
        return clients().consumer();
    }

    @Override
    public <U, V> Consumer<U, V> consumer(Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients().consumer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public ShareConsumer<String, String> shareConsumer(String groupName) {
        return clients().shareConsumer(Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupName));
    }

    @Override
    public ShareConsumer<String, String> shareConsumer(String groupName, String virtualCluster) {
        return shareConsumer(groupName, virtualCluster, DEFAULT_GATEWAY_NAME);
    }

    @Override
    public ShareConsumer<String, String> shareConsumer(String groupName, String virtualCluster, String gateway) {
        return clients(virtualCluster, gateway).shareConsumer(Map.of(ConsumerConfig.GROUP_ID_CONFIG, groupName));
    }

    @Override
    public ShareConsumer<String, String> shareConsumer(Map<String, Object> additionalConfig) {
        return clients().shareConsumer(additionalConfig);
    }

    @Override
    public ShareConsumer<String, String> shareConsumer(String virtualCluster, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).shareConsumer(additionalConfig);
    }

    @Override
    public <U, V> ShareConsumer<U, V> shareConsumer(Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients().shareConsumer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public <U, V> ShareConsumer<U, V> shareConsumer(String virtualCluster, Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).shareConsumer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public KafkaClient simpleTestClient() {
        return clients().simpleTestClient();
    }

    @Override
    public KafkaClient simpleTestClient(String address, boolean useTls) {
        return clients().simpleTestClient(address, useTls);
    }

    @Override
    public KafkaClient simpleTestClient(String virtualCluster) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).simpleTestClient();
    }

    @Override
    public Admin admin(String virtualCluster, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).admin(additionalConfig);
    }

    @Override
    public Admin admin(String virtualCluster, String gateway, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, gateway).admin(additionalConfig);
    }

    @Override
    public Admin admin(String virtualCluster) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).admin();
    }

    @Override
    public Admin admin(String virtualCluster, String gateway) {
        return clients(virtualCluster, gateway).admin();
    }

    @Override
    public Producer<String, String> producer(String virtualCluster, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).producer(additionalConfig);
    }

    @Override
    public Producer<String, String> producer(String virtualCluster) {
        return producer(virtualCluster, DEFAULT_GATEWAY_NAME);
    }

    @Override
    public Producer<String, String> producer(String virtualCluster, String gateway) {
        return clients(virtualCluster, gateway).producer();
    }

    @Override
    public <U, V> Producer<U, V> producer(String virtualCluster, Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).producer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public Consumer<String, String> consumer(String virtualCluster, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).consumer(additionalConfig);
    }

    @Override
    public Consumer<String, String> consumer(String virtualCluster) {
        return consumer(virtualCluster, DEFAULT_GATEWAY_NAME);
    }

    @Override
    public Consumer<String, String> consumer(String virtualCluster, String gateway) {
        return clients(virtualCluster, gateway).consumer();
    }

    @Override
    public <U, V> Consumer<U, V> consumer(String virtualCluster, Serde<U> keySerde, Serde<V> valueSerde, Map<String, Object> additionalConfig) {
        return clients(virtualCluster, DEFAULT_GATEWAY_NAME).consumer(keySerde, valueSerde, additionalConfig);
    }

    @Override
    public void restartProxy() {
        boolean hasOsAssignedPort = kroxyliciousConfig.get().virtualClusters().stream()
                .flatMap(vc -> vc.gateways().stream().map(g -> g.buildNodeIdentificationStrategy(vc.name())))
                .anyMatch(s -> s.getClusterBootstrapAddress().port() == 0);
        if (hasOsAssignedPort) {
            throw new IllegalStateException(
                    "Cannot restart a proxy that uses OS-assigned (port 0) bootstrap ports: the restarted " +
                            "proxy will bind to a different ephemeral port and existing clients will be unable to " +
                            "reconnect. Use fixed ports in the gateway configuration when restartProxy() is needed.");
        }
        try {
            proxyDeathCause.set(null); // reset before closing so the old proxy's death is not attributed to the new one
            proxy.close();
            var started = createAndStart(kroxyliciousConfig.get(), Features.defaultFeatures());
            proxy = started.proxy();
            registerDeathCallback(started.startupFuture());
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void restartProxy(ConfigurationBuilder configForRestart) {
        try {
            var config = configForRestart.build();
            proxyDeathCause.set(null); // reset before closing so the old proxy's death is not attributed to the new one
            proxy.close();
            var started = createAndStart(config, Features.defaultFeatures());
            proxy = started.proxy();
            registerDeathCallback(started.startupFuture());
            kroxyliciousConfig.set(config);
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public CompletableFuture<ReconfigureResult> reconfigure(Configuration newConfig) {
        if (!(proxy instanceof KafkaProxy kp)) {
            throw new UnsupportedOperationException(
                    "reconfigure() requires a KafkaProxy-backed tester; this tester's proxy is " + proxy.getClass().getName());
        }
        // Mirror the orchestrator's commit-on-intent semantics (see
        // ConfigurationReloadOrchestrator): advance on any non-exceptional completion,
        // INCLUDING ReconfigureResults with per-cluster errors. Tests that care whether
        // each VC came up must inspect the ReconfigureResult themselves.
        return kp.reconfigure(newConfig).thenApply(result -> {
            this.kroxyliciousConfig.set(newConfig);
            return result;
        });
    }

    @Override
    public void closeClientsFor(String virtualCluster) {
        var exceptions = new ArrayList<Exception>();
        clients.entrySet().removeIf(e -> {
            if (e.getKey().virtualCluster().equals(virtualCluster)) {
                closeCloseable(e.getValue()).ifPresent(exceptions::add);
                return true;
            }
            return false;
        });
        if (!exceptions.isEmpty()) {
            // Log each close-failure (so a stuck client doesn't hide behind the rest) and
            // surface the first as the test-visible failure. Matches the close() pattern.
            exceptions.forEach(ex -> LOGGER.error(ex.getMessage(), ex));
            throw new IllegalStateException(
                    "%d client(s) failed to close cleanly. First client close chained, others have been logged at ERROR"
                            .formatted(exceptions.size()),
                    exceptions.get(0));
        }
    }

    @Override
    public void close() {
        try {
            List<Exception> exceptions = new ArrayList<>();
            for (KroxyliciousClients c : clients.values()) {
                closeCloseable(c).ifPresent(exceptions::add);
            }
            closeables.forEach(c -> closeCloseable(c).ifPresent(exceptions::add));
            proxy.close();
            Throwable death = proxyDeathCause.get();
            if (death != null) {
                exceptions.add(new IllegalStateException("Proxy died unexpectedly during test", death));
            }
            if (!exceptions.isEmpty()) {
                // if we encountered any exceptions while closing, log them all and then throw whichever one came first.
                exceptions.forEach(e -> LOGGER.error(e.getMessage(), e));
                throw exceptions.get(0);
            }
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Optional<Exception> closeCloseable(Closeable c) {
        try {
            c.close();
            return Optional.empty();
        }
        catch (Exception e) {
            return Optional.of(e);
        }
    }

    private record StartedProxy(KafkaProxy proxy, CompletableFuture<Void> startupFuture) {}

    private static StartedProxy createAndStart(Configuration config, Features features) {
        KafkaProxy proxy = new KafkaProxy(new ServiceBasedPluginFactoryRegistry(), config, features);
        return new StartedProxy(proxy, proxy.startup());
    }

    static KafkaProxy spawnProxy(Configuration config, Features features) {
        return createAndStart(config, features).proxy();
    }

    // FutureReturnValueIgnored: the whenComplete callback both logs at ERROR and stores the
    // cause in proxyDeathCause; the derived stage carries no additional information.
    @SuppressWarnings("FutureReturnValueIgnored")
    private void registerDeathCallback(CompletableFuture<Void> startupFuture) {
        startupFuture.whenComplete((v, t) -> {
            if (t != null) {
                LOGGER.atError()
                        .setCause(t)
                        .log("Proxy startup or shutdown completed exceptionally during test");
                proxyDeathCause.compareAndSet(null, t);
            }
        });
    }

    @Override
    public Set<String> createTopics(String virtualCluster, int numberOfTopics) {
        try (Admin admin = clients(virtualCluster, DEFAULT_GATEWAY_NAME).admin()) {
            final List<NewTopic> newTopics = IntStream.range(0, numberOfTopics).mapToObj(index -> {
                final String topicName = MobyNamesGenerator.getRandomName() + "-" + index;
                return new NewTopic(topicName, (short) 1, (short) 1);
            }).toList();
            final CreateTopicsResult createTopicsResult = admin.createTopics(newTopics);
            createTopicsResult.all().get(30, TimeUnit.SECONDS);

            // TODO should this be driven by result of the createTopic call?
            final Set<String> topicNames = newTopics.stream().map(NewTopic::name).collect(Collectors.toSet());
            topicsForVirtualCluster(virtualCluster).addAll(topicNames);
            return topicNames;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to create topics on " + virtualCluster, e);
        }
        catch (TimeoutException e) {
            throw new IllegalStateException("Timed out creating topics on " + virtualCluster, e);
        }
        catch (ExecutionException e) {
            throw new IllegalStateException("Failed to create topics on " + virtualCluster, e.getCause());
        }
    }

    @Override
    public void deleteTopics(String virtualCluster) {
        try (Admin admin = clients(virtualCluster, DEFAULT_GATEWAY_NAME).admin()) {
            final Set<String> topics = topicsForVirtualCluster(virtualCluster);
            if (!topics.isEmpty()) {
                admin.deleteTopics(topics)
                        .all()
                        .get(30, TimeUnit.SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to delete topics on " + virtualCluster, e);
        }
        catch (ExecutionException e) {
            throw new IllegalStateException("Failed to delete topics on " + virtualCluster, e.getCause());
        }
        catch (TimeoutException e) {
            throw new IllegalStateException("Timed out deleting topics on " + virtualCluster, e);
        }
    }

    @Override
    public ManagementClient getManagementClient() {
        var client = Optional.ofNullable(kroxyliciousConfig.get().management())
                .map(ahc -> URI.create("http://localhost:" + ahc.getEffectivePort()))
                .map(ManagementClient::new)
                .orElseThrow(() -> new IllegalStateException("admin http interface not configured"));
        closeables.add(client);
        return client;
    }

    private Set<String> topicsForVirtualCluster(String clusterName) {
        return topicsPerVirtualCluster.computeIfAbsent(clusterName, key -> ConcurrentHashMap.newKeySet());
    }

    @FunctionalInterface
    interface ClientFactory {
        KroxyliciousClients build(GatewayId gateway, Map<String, Object> defaultClientConfig);
    }

}
