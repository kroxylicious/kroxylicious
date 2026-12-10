/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.kubernetes.operator;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.function.IntSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpServer;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.Operator;
import io.javaoperatorsdk.operator.monitoring.micrometer.MicrometerMetricsV2;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.prometheus.metrics.exporter.httpserver.MetricsHandler;

import io.kroxylicious.kubernetes.operator.informer.SharedInformerManager;
import io.kroxylicious.kubernetes.operator.management.UnsupportedHttpMethodFilter;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaprotocolfilter.KafkaProtocolFilterReconciler;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy.KafkaProxyReconciler;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxyingress.KafkaProxyIngressReconciler;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy.KafkaProxyNetworkPolicyReconciler;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaservice.KafkaServiceReconciler;
import io.kroxylicious.kubernetes.operator.reconciler.virtualkafkacluster.VirtualKafkaClusterReconciler;
import io.kroxylicious.kubernetes.operator.resolver.DependencyResolver;
import io.kroxylicious.proxy.VersionInfo;
import io.kroxylicious.proxy.service.HostPort;
import io.kroxylicious.proxy.tag.VisibleForTesting;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The {@code main} method entrypoint for the operator
 */
public class OperatorMain {

    private static final Logger LOGGER = LoggerFactory.getLogger(OperatorMain.class);
    private static final String BIND_ADDRESS_VAR_NAME = "BIND_ADDRESS";
    /**
     * Name of an environment variable specifying a comma separated list of Kubernetes namespaces that the operator will watch.
     * If the environment variable is not set, or is empty, the Operator will watch all namespaces.
     */
    static final String KROXYLICIOUS_WATCHED_NAMESPACES_VAR_NAME = "KROXYLICIOUS_WATCHED_NAMESPACES";
    /**
     * Name of an environment variable specifying the maximum reconciliation interval in seconds.
     * When set, every controller is configured to periodically reconcile each resource after this interval,
     * acting as a failsafe to catch missed events. If not set, the JOSDK default (10 hours) applies and the
     * operator relies on event-driven reconciliation.
     */
    static final String KROXYLICIOUS_OPERATOR_RESYNC_INTERVAL_SECONDS_VAR_NAME = "KROXYLICIOUS_OPERATOR_RESYNC_INTERVAL_SECONDS";
    /**
     * Name of an environment variable controlling what happens when a {@code KafkaProxy} has no
     * companion {@code KafkaProxyNetworkPolicy}. One of {@code allow-all}, {@code deny-all} or
     * {@code no-np}.
     */
    static final String KROXYLICIOUS_KPNP_ABSENT_VAR_NAME = "KROXYLICIOUS_KPNP_ABSENT";
    private static final int DEFAULT_MANAGEMENT_PORT = 8080;
    static final String HTTP_PATH_LIVEZ = "/livez";
    static final String HTTP_PATH_METRICS = "/metrics";

    /**
     * Name of the build_info metric.  Note that the {@code .info} suffix is significant
     * to Micrometer and is used to indicate an 'info' metric to it.  The metric
     * name emitted by Prometheus will be called {@code kroxylicious_operator_build_info}.
     */
    private static final String BUILD_INFO_METRIC_NAME = "kroxylicious_operator_build.info";
    /**
     * Operator build metadata resource. This intentionally does
     * not use {@code META-INF/metadata.properties}, because that resource
     * is provided by the runtime artifact and may be resolved first from
     * the classpath.
     */
    private static final String OPERATOR_METADATA_RESOURCE = "META-INF/kroxylicious/operator/metadata.properties";

    private final Operator operator;
    private final HttpServer managementServer;
    private final ControllerConfigurer controllerConfigurer;

    @Nullable
    private SharedInformerManager sharedInformerManager;

    /**
     * Constructs an OperatorMain with default configuration.
     * @throws IOException if the management HTTP server cannot be created
     */
    public OperatorMain() throws IOException {
        this(createHttpServer(), null, new ControllerConfigurer());
    }

    @VisibleForTesting
    OperatorMain(HttpServer managementServer,
                 @Nullable KubernetesClient kubeClient,
                 ControllerConfigurer controllerConfigurer) {
        Objects.requireNonNull(managementServer);
        Objects.requireNonNull(controllerConfigurer);

        configurePrometheusMetrics(managementServer);
        // Configuration overrides may be evaluated repeatedly; retain the metrics' controller state.
        var metrics = enablePrometheusMetrics();
        operator = new Operator(o -> {
            o.withMetrics(metrics);
            if (kubeClient != null) {
                o.withKubernetesClient(kubeClient);
            }
        });
        this.managementServer = managementServer;
        this.controllerConfigurer = controllerConfigurer;
    }

    @VisibleForTesting
    static VersionInfo versionInfo() {
        return VersionInfo.fromResource(OPERATOR_METADATA_RESOURCE);
    }

    /**
     * Entrypoint for the operator process.
     * @param args command-line arguments (currently unused)
     */
    public static void main(String[] args) {
        try {
            new OperatorMain().start();
        }
        catch (Exception e) {
            LOGGER.atError()
                    .setCause(e)
                    .log("Operator has thrown exception during startup. Will now exit");
            System.exit(1);
        }
    }

    /**
     * Starts the operator instance and returns once that has completed successfully.
     */
    void start() {
        operator.installShutdownHook();

        // Create SharedInformerManager to share informer caches across reconcilers
        // This reduces memory usage by preventing duplicate caches for the same resource types
        Set<String> effectiveNamespaces = Optional.ofNullable(controllerConfigurer.getWatchedNamespaces()).orElse(Set.of());
        sharedInformerManager = new SharedInformerManager(
                operator.getKubernetesClient(),
                effectiveNamespaces);

        operator.register(new KafkaProxyReconciler(Clock.systemUTC(), SecureConfigInterpolator.DEFAULT_INTERPOLATOR, controllerConfigurer.getKpnpAbsent()),
                controllerConfigurer.configurationOverrider());
        operator.register(
                new VirtualKafkaClusterReconciler(Clock.systemUTC(), DependencyResolver.create(), sharedInformerManager, SecureConfigInterpolator.DEFAULT_INTERPOLATOR),
                controllerConfigurer.configurationOverrider());
        operator.register(new KafkaProxyIngressReconciler(Clock.systemUTC()), controllerConfigurer.configurationOverrider());
        operator.register(new KafkaServiceReconciler(Clock.systemUTC(), sharedInformerManager), controllerConfigurer.configurationOverrider());
        operator.register(new KafkaProtocolFilterReconciler(Clock.systemUTC(), SecureConfigInterpolator.DEFAULT_INTERPOLATOR, sharedInformerManager),
                controllerConfigurer.configurationOverrider());
        operator.register(new KafkaProxyNetworkPolicyReconciler(Clock.systemUTC(), sharedInformerManager),
                controllerConfigurer.configurationOverrider());

        addHttpGetHandler("/", () -> 404);
        managementServer.start();
        addHttpGetHandler(HTTP_PATH_LIVEZ, this::livezStatusCode);
        operator.start();
        var versionInfo = versionInfo();
        LOGGER.atInfo()
                .addKeyValue("javaVersion", Runtime::version)
                .addKeyValue("javaVendor", () -> System.getProperty("java.vendor"))
                .addKeyValue("osName", () -> System.getProperty("os.name"))
                .addKeyValue("osVersion", () -> System.getProperty("os.version"))
                .addKeyValue("osArch", () -> System.getProperty("os.arch"))
                .log("Java platform");
        LOGGER.atInfo()
                .addKeyValue("version", versionInfo::version)
                .addKeyValue("commitId", versionInfo::commitId)
                .log("Operator started");
        versionInfoMetric(versionInfo);
    }

    private void addHttpGetHandler(String path,
                                   IntSupplier statusCodeSupplier) {
        managementServer.createContext(path, exchange -> {
            try (exchange) {
                // note while the JDK docs advise exchange.getRequestBody().transferTo(OutputStream.nullOutputStream()); we explicitly don't do that!
                // As a denial-of-service protection we don't expect anything other than GET requests so there should be no input to read.
                exchange.sendResponseHeaders(statusCodeSupplier.getAsInt(), -1);
            }
        }).getFilters().add(UnsupportedHttpMethodFilter.INSTANCE);
    }

    private int livezStatusCode() {
        int sc;
        try {
            sc = operator.getRuntimeInfo().allEventSourcesAreHealthy() ? 200 : 400;
        }
        catch (Exception e) {
            sc = 400;
            LOGGER.atError()
                    .setCause(e)
                    .log("Ignoring exception caught while getting operator health info");
        }
        (sc != 200 ? LOGGER.atWarn() : LOGGER.atDebug()).log("Responding {} to GET {}", sc, HTTP_PATH_LIVEZ);
        return sc;
    }

    void stop() {
        operator.stop();
        if (sharedInformerManager != null) {
            sharedInformerManager.stopAll();
        }
        managementServer.stop(0); // TODO maybe this should be configurable
        LOGGER.atInfo().log("Operator stopped");
    }

    private MicrometerMetricsV2 enablePrometheusMetrics() {
        return MicrometerMetricsV2.newBuilder(Metrics.globalRegistry)
                .withNamespaceAsTag()
                .build();
    }

    private void configurePrometheusMetrics(HttpServer managementServer) {
        final PrometheusMeterRegistry prometheusMeterRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        final HttpContext metricsContext = managementServer.createContext(HTTP_PATH_METRICS,
                new MetricsHandler(prometheusMeterRegistry.getPrometheusRegistry()));
        metricsContext.getFilters().add(UnsupportedHttpMethodFilter.INSTANCE);
        Metrics.globalRegistry.add(prometheusMeterRegistry);
    }

    @VisibleForTesting
    static HttpServer createHttpServer() throws IOException {
        final Properties systemProps = System.getProperties();
        if (!systemProps.containsKey("sun.net.httpserver.maxReqTime")) {
            System.setProperty("sun.net.httpserver.maxReqTime", "60");
        }

        if (!systemProps.containsKey("sun.net.httpserver.maxRspTime")) {
            System.setProperty("sun.net.httpserver.maxRspTime", "120");
        }

        return HttpServer.create(getBindAddress(), 0);
    }

    @VisibleForTesting
    static InetSocketAddress getBindAddress() {
        final Map<String, String> envVars = System.getenv();
        final String bindAddress = envVars.getOrDefault(BIND_ADDRESS_VAR_NAME, "0.0.0.0:" + DEFAULT_MANAGEMENT_PORT);
        String bindToInterface;
        int bindToPort;
        if (bindAddress.contains(":")) {
            final HostPort parse = HostPort.parse(bindAddress);
            bindToInterface = parse.host();
            bindToPort = parse.port();
        }
        else if (!bindAddress.isEmpty()) {
            LOGGER.atWarn()
                    .addKeyValue("envVar", BIND_ADDRESS_VAR_NAME)
                    .addKeyValue("defaultPort", DEFAULT_MANAGEMENT_PORT)
                    .log("Environment variable is set but does not contain ':' assuming hostname only and binding to default port");
            bindToInterface = bindAddress;
            bindToPort = DEFAULT_MANAGEMENT_PORT;
        }
        else {
            bindToInterface = "0.0.0.0";
            bindToPort = DEFAULT_MANAGEMENT_PORT;
        }

        LOGGER.atInfo()
                .addKeyValue("interface", bindToInterface)
                .addKeyValue("port", bindToPort)
                .log("Starting management server");
        return new InetSocketAddress(bindToInterface, bindToPort);
    }

    private static void versionInfoMetric(VersionInfo versionInfo) {
        Gauge.builder(BUILD_INFO_METRIC_NAME, () -> 1.0)
                .description("Reports Kroxylicious Operator version information")
                .tag("version", versionInfo.version())
                .tag("commit_id", versionInfo.commitId())
                .strongReference(true)
                .register(Metrics.globalRegistry);
    }

    @Nullable
    @VisibleForTesting
    Set<String> getWatchedNamespaces() {
        return controllerConfigurer.getWatchedNamespaces();
    }

}
