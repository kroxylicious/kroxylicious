/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.internal.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter.MeterProvider;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.BaseUnits;
import io.micrometer.core.instrument.binder.netty4.NettyAllocatorMetrics;
import io.micrometer.core.instrument.binder.netty4.NettyEventExecutorMetrics;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import io.netty.channel.EventLoopGroup;

import io.kroxylicious.proxy.VersionInfo;
import io.kroxylicious.proxy.internal.VirtualClusterLifecycleState;

import edu.umd.cs.findbugs.annotations.Nullable;

import static io.micrometer.core.instrument.Metrics.counter;
import static io.micrometer.core.instrument.Metrics.globalRegistry;

/**
 * Factory methods for the Micrometer meters emitted by the proxy, together with the label
 * (tag) names shared between them. All meters are registered with the Micrometer global registry.
 */
public class Metrics {

    // Common Labels
    /** Label identifying the virtual cluster a metric relates to. */
    public static final String VIRTUAL_CLUSTER_LABEL = "virtual_cluster";
    /** Label identifying the target cluster node id, or {@code bootstrap} for bootstrap connections. */
    public static final String NODE_ID_LABEL = "node_id";
    /** Label identifying the Kafka API key of a message. */
    public static final String API_KEY_LABEL = "api_key";
    /** Label identifying the Kafka API version of a message. */
    public static final String API_VERSION_LABEL = "api_version";
    /** Label identifying the SASL mechanism used for authentication. */
    public static final String MECHANISM_LABEL = "mechanism";
    /** Label indicating whether a message was decoded by the proxy. */
    public static final String DECODED_LABEL = "decoded";
    /** Label identifying the gateway a client connection was accepted on. */
    public static final String GATEWAY_LABEL = "gateway";
    /** Label identifying the target (upstream) cluster a connection relates to. */
    public static final String TARGET_CLUSTER_LABEL = "target_cluster";
    /** Label identifying the negotiated TLS protocol (e.g. {@code TLSv1.3}), or empty for plain-text connections. */
    public static final String TLS_PROTOCOL_LABEL = "tls_protocol";
    /** Label identifying the negotiated TLS cipher suite, or empty for plain-text connections. */
    public static final String TLS_CIPHERSUITE_LABEL = "tls_ciphersuite";
    /** Label identifying the negotiated TLS named group (e.g. {@code X25519MLKEM768}), or empty for plain-text connections. */
    public static final String TLS_NAMED_GROUP_LABEL = "tls_named_group";

    /** Value of the {@code target_cluster} label for the deprecated inline {@code targetCluster:}, which has no name. */
    public static final String UNNAMED_INLINE_TARGET_CLUSTER = "unnamed_inline";

    // Hot-reload / lifecycle labels
    /** Label identifying the outcome of an operation (e.g. {@code success}, {@code failure}). */
    public static final String OUTCOME_LABEL = "outcome";
    /** Label identifying the reconfigure operation applied to a virtual cluster ({@code add}, {@code remove}, {@code modify}). */
    public static final String OPERATION_LABEL = "operation";
    /** Label identifying a virtual cluster lifecycle state. */
    public static final String STATE_LABEL = "state";
    /** Label identifying the lifecycle state a virtual cluster transitioned from. */
    public static final String FROM_STATE_LABEL = "from";
    /** Label identifying the lifecycle state a virtual cluster transitioned to. */
    public static final String TO_STATE_LABEL = "to";

    // Base Metric Names

    private static final String CLIENT_TO_PROXY_REQUEST_BASE_METER_NAME = "kroxylicious_client_to_proxy_request";
    private static final String PROXY_TO_SERVER_REQUEST_BASE_METER_NAME = "kroxylicious_proxy_to_server_request";
    private static final String SERVER_TO_PROXY_RESPONSE_BASE_METER_NAME = "kroxylicious_server_to_proxy_response";
    private static final String PROXY_TO_CLIENT_RESPONSE_BASE_METER_NAME = "kroxylicious_proxy_to_client_response";
    private static final String CLIENT_TO_PROXY_ERROR_BASE_METER_NAME = "kroxylicious_client_to_proxy_errors";
    private static final String PROXY_TO_SERVER_ERROR_BASE_METER_NAME = "kroxylicious_proxy_to_server_errors";
    private static final String CLIENT_TO_PROXY_CONNECTION_BASE_METER_NAME = "kroxylicious_client_to_proxy_connections";
    private static final String CLIENT_TO_PROXY_DISCONNECTS_BASE_METER_NAME = "kroxylicious_client_to_proxy_disconnects";
    private static final String PROXY_TO_SERVER_CONNECTION_BASE_METER_NAME = "kroxylicious_proxy_to_server_connections";
    private static final String CLIENT_TO_PROXY_OPENED_CONNECTION_BASE_METER_NAME = "kroxylicious_client_to_proxy_opened_connections";
    private static final String PROXY_TO_SERVER_OPENED_CONNECTION_BASE_METER_NAME = "kroxylicious_proxy_to_server_opened_connections";
    private static final String KROXYLICIOUS_SERVER_TO_PROXY_READS_PAUSED_NAME = "kroxylicious_server_to_proxy_reads_paused";
    private static final String KROXYLICIOUS_CLIENT_TO_PROXY_READS_PAUSED_NAME = "kroxylicious_client_to_proxy_reads_paused";
    private static final String CLIENT_TO_PROXY_ACTIVE_CONNECTION_BASE_METER_NAME = "kroxylicious_client_to_proxy_active_connections";
    private static final String PROXY_TO_SERVER_ACTIVE_CONNECTION_BASE_METER_NAME = "kroxylicious_proxy_to_server_active_connections";
    private static final String SIZE_SUFFIX = "_size";

    // Hot-reload metric names
    private static final String RECONFIGURE_COUNTER_NAME = "kroxylicious_reconfigure_total";
    private static final String RECONFIGURE_DURATION_NAME = "kroxylicious_reconfigure_duration_seconds";
    private static final String RECONFIGURE_CLUSTERS_AFFECTED_COUNTER_NAME = "kroxylicious_reconfigure_clusters_affected_total";

    // Authentication metric names
    private static final String CLIENT_AUTH_COUNTER_NAME = "kroxylicious_client_auth_total";

    // Virtual cluster lifecycle metric names
    private static final String VIRTUAL_CLUSTER_STATE_NAME = "kroxylicious_virtual_cluster_state";
    private static final String VIRTUAL_CLUSTER_STATE_DURATION_NAME = "kroxylicious_virtual_cluster_state_duration_seconds";
    private static final String VIRTUAL_CLUSTER_TRANSITIONS_COUNTER_NAME = "kroxylicious_virtual_cluster_transitions_total";

    /**
     * Name of the build_info metric.  Note that the {@code .info} suffix is significant
     * to Micrometer and is used to indicate an 'info' metric to it.  The metric
     * name emitted by Prometheus will be called {@code kroxylicious_build_info}.
     */
    private static final String INFO_METRIC_NAME = "kroxylicious_build.info";

    /**
     * Cache for tracking the number of active connections from clients to the proxy.
     * This is used to provide metrics on the number of active connections per virtual cluster node.
     */
    private static final ConcurrentHashMap<VirtualClusterNode, AtomicInteger> CLIENT_TO_PROXY_CONNECTION_CACHE = new ConcurrentHashMap<>();

    /**
     * Cache for tracking the number of active connections from the proxy to servers.
     * This is used to provide metrics on the number of active connections per virtual cluster node.
     */
    private static final ConcurrentHashMap<VirtualClusterNode, AtomicInteger> PROXY_TO_SERVER_CONNECTION_CACHE = new ConcurrentHashMap<>();

    /**
     * Backs the {@code kroxylicious_virtual_cluster_state} state-set gauge: cluster name to
     * (state name to its 0/1 gauge value). Exactly one state per cluster reads 1 at any time.
     */
    private static final ConcurrentHashMap<String, ConcurrentHashMap<String, AtomicInteger>> VIRTUAL_CLUSTER_STATE_CACHE = new ConcurrentHashMap<>();

    private Metrics() {
        // unused
    }

    /**
     * Provides a counter of requests received by the proxy from the client.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> clientToProxyMessageCounterProvider(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(CLIENT_TO_PROXY_REQUEST_BASE_METER_NAME,
                "Count of the number of requests received by the proxy from the client.",
                clusterName, nodeId);
    }

    /**
     * Provides a distribution summary of the size, in bytes, of responses sent from the proxy to the client.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the distribution summary
     */
    public static MeterProvider<DistributionSummary> proxyToClientMessageSizeDistributionProvider(String clusterName, @Nullable Integer nodeId) {
        return buildDistributionSummaryMeterProvider(PROXY_TO_CLIENT_RESPONSE_BASE_METER_NAME,
                "Distribution of the size, in bytes, of responses sent from the proxy to the client.",
                clusterName, BaseUnits.BYTES, nodeId);
    }

    /**
     * Provides a counter of responses sent from the proxy to the client.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> proxyToClientMessageCounterProvider(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(PROXY_TO_CLIENT_RESPONSE_BASE_METER_NAME,
                "Count of the number of responses sent from the proxy to the client.", clusterName,
                nodeId);
    }

    /**
     * Provides a distribution summary of the size, in bytes, of requests received from the client.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the distribution summary
     */
    public static MeterProvider<DistributionSummary> clientToProxyMessageSizeDistributionProvider(String clusterName, @Nullable Integer nodeId) {
        return buildDistributionSummaryMeterProvider(CLIENT_TO_PROXY_REQUEST_BASE_METER_NAME,
                "Distribution of the size, in bytes, of the requests received from the client.",
                clusterName, BaseUnits.BYTES, nodeId);
    }

    /**
     * Provides a distribution summary of the size, in bytes, of responses received from the server.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the distribution summary
     */
    public static MeterProvider<DistributionSummary> serverToProxyMessageSizeDistributionProvider(String clusterName, @Nullable Integer nodeId) {
        return buildDistributionSummaryMeterProvider(SERVER_TO_PROXY_RESPONSE_BASE_METER_NAME,
                "Distribution of the size, in bytes, of responses received from the server.",
                clusterName, BaseUnits.BYTES, nodeId);
    }

    /**
     * Provides a distribution summary of the size, in bytes, of requests sent from the proxy to the server.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the distribution summary
     */
    public static MeterProvider<DistributionSummary> proxyToServerMessageSizeDistributionProvider(String clusterName, @Nullable Integer nodeId) {
        return buildDistributionSummaryMeterProvider(PROXY_TO_SERVER_REQUEST_BASE_METER_NAME,
                "Distribution of size, in bytes, of requests sent to the server",
                clusterName,
                BaseUnits.BYTES, nodeId);
    }

    /**
     * Provides a counter of responses received by the proxy from the server.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> serverToProxyMessageCounterProvider(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(SERVER_TO_PROXY_RESPONSE_BASE_METER_NAME,
                "Count of the number of responses received by the proxy from the server.",
                clusterName, nodeId);
    }

    /**
     * Provides a counter of requests sent from the proxy to the server.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> proxyToServerMessageCounterProvider(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(PROXY_TO_SERVER_REQUEST_BASE_METER_NAME,
                "Count of the number of requests sent to the server.",
                clusterName, nodeId);
    }

    /**
     * Provides a counter of connections accepted by the proxy from clients.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> clientToProxyConnectionCounter(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(CLIENT_TO_PROXY_CONNECTION_BASE_METER_NAME,
                "Deprecated: use kroxylicious_client_to_proxy_opened_connections_total instead. "
                        + "Count of the number of times a connection is accepted from the clients.",
                clusterName,
                nodeId);
    }

    /**
     * Creates a counter for tracking client to proxy disconnections by cause.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (can be null for bootstrap connections)
     * @param cause the disconnect cause label (e.g., "idle_timeout", "client_closed", "server_closed")
     * @return a meter provider for the disconnect counter
     */
    public static MeterProvider<Counter> clientToProxyDisconnectsCounter(String clusterName, @Nullable Integer nodeId, String cause) {
        return Counter
                .builder(CLIENT_TO_PROXY_DISCONNECTS_BASE_METER_NAME)
                .description("Count of client to proxy disconnections by cause.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(NODE_ID_LABEL, nodeIdToLabelValue(nodeId))
                .tag("cause", cause)
                .withRegistry(globalRegistry);
    }

    /**
     * Provides a counter of connections closed due to a downstream (client side) error.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> clientToProxyErrorCounter(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(CLIENT_TO_PROXY_ERROR_BASE_METER_NAME,
                "Count of the number of times a connection is closed due to any downstream error.",
                clusterName, nodeId);
    }

    /**
     * Provides a counter of connections made from the proxy to the server.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> proxyToServerConnectionCounter(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(PROXY_TO_SERVER_CONNECTION_BASE_METER_NAME,
                "Deprecated: use kroxylicious_proxy_to_server_opened_connections_total instead. "
                        + "Count of the number of times a connection is made to the server from the proxy.",
                clusterName,
                nodeId);
    }

    /**
     * Counter of client connections opened with the proxy, tagged by virtual cluster, gateway, and the
     * negotiated TLS parameters. For plain-text connections the three {@code tls_*} tags are empty.
     *
     * @param virtualCluster the virtual cluster name
     * @param gateway the gateway the connection was accepted on
     * @param tls the negotiated TLS parameters, or {@link NegotiatedTlsParameters#PLAINTEXT} for plain-text connections
     * @return the counter
     */
    public static Counter clientToProxyOpenedConnectionCounter(String virtualCluster, String gateway, NegotiatedTlsParameters tls) {
        return Counter.builder(CLIENT_TO_PROXY_OPENED_CONNECTION_BASE_METER_NAME)
                .description("Count of client connections established with the proxy (after the TLS handshake for TLS connections), "
                        + "labelled with the negotiated TLS parameters.")
                .tag(VIRTUAL_CLUSTER_LABEL, virtualCluster)
                .tag(GATEWAY_LABEL, gateway)
                .tag(TLS_PROTOCOL_LABEL, tls.protocol())
                .tag(TLS_CIPHERSUITE_LABEL, tls.cipherSuite())
                .tag(TLS_NAMED_GROUP_LABEL, tls.namedGroup())
                .register(globalRegistry);
    }

    /**
     * Counter of proxy connections opened with a target cluster, tagged by virtual cluster, target cluster, and
     * the negotiated TLS parameters. For plain-text connections the three {@code tls_*} tags are empty.
     *
     * @param virtualCluster the virtual cluster name
     * @param targetCluster the target cluster name, or null for the deprecated inline {@code targetCluster:}
     *                      (mapped to {@link #UNNAMED_INLINE_TARGET_CLUSTER})
     * @param tls the negotiated TLS parameters, or {@link NegotiatedTlsParameters#PLAINTEXT} for plain-text connections
     * @return the counter
     */
    public static Counter proxyToServerOpenedConnectionCounter(String virtualCluster, @Nullable String targetCluster, NegotiatedTlsParameters tls) {
        return Counter.builder(PROXY_TO_SERVER_OPENED_CONNECTION_BASE_METER_NAME)
                .description("Count of proxy connections established with target clusters (after the TLS handshake for TLS connections), "
                        + "labelled with the negotiated TLS parameters.")
                .tag(VIRTUAL_CLUSTER_LABEL, virtualCluster)
                .tag(TARGET_CLUSTER_LABEL, targetCluster != null ? targetCluster : UNNAMED_INLINE_TARGET_CLUSTER)
                .tag(TLS_PROTOCOL_LABEL, tls.protocol())
                .tag(TLS_CIPHERSUITE_LABEL, tls.cipherSuite())
                .tag(TLS_NAMED_GROUP_LABEL, tls.namedGroup())
                .register(globalRegistry);
    }

    /**
     * Provides a counter of connections closed due to an upstream (server side) error.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the counter
     */
    public static MeterProvider<Counter> proxyToServerErrorCounter(String clusterName, @Nullable Integer nodeId) {
        return buildCounterMeterProvider(PROXY_TO_SERVER_ERROR_BASE_METER_NAME,
                "Count of the number of times a connection is closed due to any upstream error.",
                clusterName, nodeId);
    }

    /**
     * Provides a timer recording how long the proxy paused reading from an upstream connection
     * because the downstream connection was unwriteable.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the timer
     */
    public static MeterProvider<Timer> serverToProxyBackpressureTimer(String clusterName, @Nullable Integer nodeId) {
        return buildTimerMeterProvider(KROXYLICIOUS_SERVER_TO_PROXY_READS_PAUSED_NAME,
                "Timer showing how long the proxy has paused reading from a upstream connection because the downstream connection is unwriteable.",
                clusterName, nodeId);
    }

    /**
     * Provides a timer recording how long the proxy paused reading from a downstream connection
     * because the upstream connection was unwriteable.
     *
     * @param clusterName the virtual cluster name
     * @param nodeId the node ID (null for bootstrap connections)
     * @return a meter provider for the timer
     */
    public static MeterProvider<Timer> clientToProxyBackpressureTimer(String clusterName, @Nullable Integer nodeId) {
        return buildTimerMeterProvider(KROXYLICIOUS_CLIENT_TO_PROXY_READS_PAUSED_NAME,
                "Timer showing how long the proxy has paused reading from a downstream connection because the upstream connection is unwriteable.",
                clusterName, nodeId);
    }

    /**
     * Obtains a token that increments the client-to-proxy active connection gauge for the given
     * node and decrements it again when the token is closed.
     *
     * @param node the virtual cluster node the connection targets
     * @return a token tracking the lifetime of one client-to-proxy connection
     */
    public static ActivationToken clientToProxyConnectionToken(VirtualClusterNode node) {
        AtomicInteger currentCounter = clientToProxyConnectionCounter(node);
        return new ActivationToken(currentCounter);
    }

    /**
     * Gets (registering on first use) the value backing the client-to-proxy active connection
     * gauge for the given node.
     *
     * @param node the virtual cluster node the connection targets
     * @return the mutable count of active client-to-proxy connections for the node
     */
    public static AtomicInteger clientToProxyConnectionCounter(VirtualClusterNode node) {
        return CLIENT_TO_PROXY_CONNECTION_CACHE.computeIfAbsent(node, n -> {
            AtomicInteger activeCount = new AtomicInteger();
            Gauge.builder(CLIENT_TO_PROXY_ACTIVE_CONNECTION_BASE_METER_NAME, activeCount, AtomicInteger::get)
                    .strongReference(true)
                    .description("Number of currently active connections from the client to the proxy.")
                    .tag(VIRTUAL_CLUSTER_LABEL, node.clusterName())
                    .tag(NODE_ID_LABEL, nodeIdToLabelValue(node.nodeId()))
                    .register(globalRegistry);
            return activeCount;
        });
    }

    /**
     * Obtains a token that increments the proxy-to-server active connection gauge for the given
     * node and decrements it again when the token is closed.
     *
     * @param node the virtual cluster node the connection targets
     * @return a token tracking the lifetime of one proxy-to-server connection
     */
    public static ActivationToken proxyToServerConnectionToken(VirtualClusterNode node) {
        AtomicInteger currentCounter = proxyToServerConnectionCounter(node);
        return new ActivationToken(currentCounter);
    }

    /**
     * Gets (registering on first use) the value backing the proxy-to-server active connection
     * gauge for the given node.
     *
     * @param node the virtual cluster node the connection targets
     * @return the mutable count of active proxy-to-server connections for the node
     */
    public static AtomicInteger proxyToServerConnectionCounter(VirtualClusterNode node) {
        return PROXY_TO_SERVER_CONNECTION_CACHE.computeIfAbsent(node, n -> {
            AtomicInteger activeCount = new AtomicInteger();
            Gauge.builder(PROXY_TO_SERVER_ACTIVE_CONNECTION_BASE_METER_NAME, activeCount, AtomicInteger::get)
                    .strongReference(true)
                    .description("Number of currently active connections from the proxy to the server.")
                    .tag(VIRTUAL_CLUSTER_LABEL, node.clusterName())
                    .tag(NODE_ID_LABEL, nodeIdToLabelValue(node.nodeId()))
                    .register(globalRegistry);
            return activeCount;
        });
    }

    /**
     * Gets a counter with the given name and tags from the global registry.
     *
     * @param counterName the counter name
     * @param tags the tags to apply to the counter
     * @return the counter
     */
    public static Counter taggedCounter(String counterName, List<Tag> tags) {
        return counter(counterName, tags);
    }

    /**
     * Creates a single-element tag list.
     *
     * @param name the tag name
     * @param value the tag value (must be non-null and non-blank)
     * @return an immutable list containing the tag
     */
    public static List<Tag> tags(String name, String value) {
        return List.of(Tag.of(name, required(value)));
    }

    /**
     * Creates a two-element tag list.
     *
     * @param name1 the first tag name
     * @param value1 the first tag value (must be non-null and non-blank)
     * @param name2 the second tag name
     * @param value2 the second tag value (must be non-null and non-blank)
     * @return an immutable list containing the tags
     */
    public static List<Tag> tags(String name1, String value1, String name2, String value2) {
        return List.of(Tag.of(name1, required(value1)), Tag.of(name2, required(value2)));
    }

    /**
     * Creates a tag list from alternating name/value pairs.
     *
     * @param tagsAndValues alternating tag names and values; values must be non-null and non-blank
     * @return an immutable list containing the tags
     * @throws IllegalArgumentException if a tag name is supplied without a value
     */
    public static List<Tag> tags(String... tagsAndValues) {
        if (tagsAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("tag name supplied without a value");
        }
        List<Tag> tagsList = new ArrayList<>();
        for (int i = 0; i < tagsAndValues.length; i += 2) {
            tagsList.add(Tag.of(tagsAndValues[i], required(tagsAndValues[i + 1])));
        }
        return List.copyOf(tagsList);
    }

    private static String required(String value) {
        if (Objects.isNull(value) || value.trim().isEmpty()) {
            throw new IllegalArgumentException("tag value supplied without a value");
        }
        return value;
    }

    private static String nodeIdToLabelValue(@Nullable Integer nodeId) {
        return Optional.ofNullable(nodeId).map(Object::toString).orElse("bootstrap");
    }

    private static MeterProvider<Counter> buildCounterMeterProvider(String meterName,
                                                                    String description,
                                                                    String clusterName,
                                                                    @Nullable Integer nodeId) {
        return Counter
                .builder(meterName)
                .description(description)
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(NODE_ID_LABEL, nodeIdToLabelValue(nodeId))
                .withRegistry(globalRegistry);
    }

    private static MeterProvider<Timer> buildTimerMeterProvider(String meterName,
                                                                String description,
                                                                String clusterName,
                                                                @Nullable Integer nodeId) {
        return Timer
                .builder(meterName)
                .description(description)
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(NODE_ID_LABEL, nodeIdToLabelValue(nodeId))
                .withRegistry(globalRegistry);
    }

    private static MeterProvider<DistributionSummary> buildDistributionSummaryMeterProvider(String meterName,
                                                                                            String description,
                                                                                            String clusterName,
                                                                                            String baseUnit,
                                                                                            @Nullable Integer nodeId) {
        var name = meterName + SIZE_SUFFIX;
        return DistributionSummary.builder(name)
                .baseUnit(baseUnit)
                .description(description)
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(NODE_ID_LABEL, nodeIdToLabelValue(nodeId))
                .withRegistry(globalRegistry);
    }

    /**
     * Exposes a <a href="https://www.robustperception.io/exposing-the-software-version-to-prometheus/">build info metric</a> describing Kroxylicious version etc.
     *
     * @param versionInfo version info
     */
    public static void versionInfoMetric(VersionInfo versionInfo) {
        Gauge.builder(INFO_METRIC_NAME, () -> 1.0)
                .description("Reports Kroxylicious version information")
                .tag("version", versionInfo.version())
                .tag("commit_id", versionInfo.commitId())
                .strongReference(true)
                .register(globalRegistry);
    }

    // --- Hot-reload ---

    /**
     * Counter of {@code reconfigure()} invocations that got past pre-flight validation, tagged
     * by {@code outcome} ({@code success}, {@code partial_failure}, {@code catastrophic}).
     * Pre-attempt rejections (concurrent / static-section change) are deliberately not counted
     * here — they surface as distinct exceptions and would otherwise pollute failure alerting.
     *
     * @param outcome the reconfigure outcome
     * @return the counter
     */
    public static Counter reconfigureCounter(String outcome) {
        return Counter.builder(RECONFIGURE_COUNTER_NAME)
                .description("Count of reconfigure() invocations by outcome.")
                .tag(OUTCOME_LABEL, outcome)
                .register(globalRegistry);
    }

    /**
     * Timer for end-to-end reconfigure duration. Percentile histogram is published because
     * reconfigures are rare events, so the extra bucket series are cheap and make the
     * distribution queryable in Prometheus.
     *
     * @return the timer
     */
    public static Timer reconfigureDurationTimer() {
        return Timer.builder(RECONFIGURE_DURATION_NAME)
                .description("End-to-end duration of a reconfigure() invocation.")
                .publishPercentileHistogram()
                .register(globalRegistry);
    }

    /**
     * Counter of per-virtual-cluster operations applied during reconfigures, tagged by
     * {@code operation} ({@code add}, {@code remove}, {@code modify}) and {@code outcome}
     * ({@code success}, {@code failure}).
     *
     * @param operation the operation applied to the virtual cluster
     * @param outcome the outcome of the operation
     * @return the counter
     */
    public static Counter reconfigureClustersAffectedCounter(String operation, String outcome) {
        return Counter.builder(RECONFIGURE_CLUSTERS_AFFECTED_COUNTER_NAME)
                .description("Count of per-virtual-cluster operations during reconfigures.")
                .tag(OPERATION_LABEL, operation)
                .tag(OUTCOME_LABEL, outcome)
                .register(globalRegistry);
    }

    // --- Authentication ---

    /**
     * Counter of client authentication outcomes, tagged by virtual cluster, SASL mechanism,
     * and {@code outcome} ({@code success}, {@code failure}).
     *
     * @param virtualCluster the virtual cluster name
     * @param mechanism the SASL mechanism name, or {@code "unknown"} if the mechanism is not known
     * @param outcome the authentication outcome
     * @return the counter
     */
    public static Counter clientAuthCounter(String virtualCluster, String mechanism, String outcome) {
        return Counter.builder(CLIENT_AUTH_COUNTER_NAME)
                .description("Count of client authentication outcomes.")
                .tag(VIRTUAL_CLUSTER_LABEL, virtualCluster)
                .tag(MECHANISM_LABEL, mechanism)
                .tag(OUTCOME_LABEL, outcome)
                .register(globalRegistry);
    }

    // --- Virtual cluster lifecycle ---

    /**
     * Updates the {@code kroxylicious_virtual_cluster_state} state-set gauge so the series for
     * {@code state} reads 1 and every other state for {@code clusterName} reads 0.
     *
     * <p>The first call for a cluster registers a gauge for every {@link VirtualClusterLifecycleState}
     * at once. This must only be invoked once the proxy is past startup (i.e. on a lifecycle
     * transition, not at lifecycle construction)
     *
     * @param clusterName the virtual cluster name
     * @param state the lifecycle state that is now active
     */
    public static void updateVirtualClusterState(String clusterName, String state) {
        var perCluster = VIRTUAL_CLUSTER_STATE_CACHE.computeIfAbsent(clusterName, Metrics::registerVirtualClusterStateGauges);
        perCluster.forEach((s, value) -> value.set(s.equals(state) ? 1 : 0));
    }

    /**
     * Registers a state-set gauge for each {@link VirtualClusterLifecycleState} permitted subtype,
     * so the labels track the sealed hierarchy automatically rather than via a duplicated constant.
     */
    private static ConcurrentHashMap<String, AtomicInteger> registerVirtualClusterStateGauges(String clusterName) {
        return Arrays.stream(VirtualClusterLifecycleState.class.getPermittedSubclasses())
                .map(subtype -> subtype.getSimpleName().toLowerCase(Locale.ROOT))
                .collect(Collectors.toMap(
                        state -> state,
                        state -> registerVirtualClusterStateGauge(clusterName, state),
                        (a, b) -> a,
                        ConcurrentHashMap::new));
    }

    private static AtomicInteger registerVirtualClusterStateGauge(String clusterName, String state) {
        AtomicInteger value = new AtomicInteger();
        Gauge.builder(VIRTUAL_CLUSTER_STATE_NAME, value, AtomicInteger::get)
                .strongReference(true)
                .description("Current lifecycle state of the virtual cluster (1 for the active state, 0 otherwise).")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(STATE_LABEL, state)
                .register(globalRegistry);
        return value;
    }

    /**
     * Timer for the time a virtual cluster spent in a given lifecycle state (recorded when it
     * leaves that state). Percentile histogram is published — lifecycle transitions are rare.
     *
     * @param clusterName the virtual cluster name
     * @param state the lifecycle state the duration was spent in
     * @return the timer
     */
    public static Timer virtualClusterStateDurationTimer(String clusterName, String state) {
        return Timer.builder(VIRTUAL_CLUSTER_STATE_DURATION_NAME)
                .description("Time a virtual cluster spent in a lifecycle state.")
                .publishPercentileHistogram()
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(STATE_LABEL, state)
                .register(globalRegistry);
    }

    /**
     * Counter of virtual cluster lifecycle state transitions, tagged by {@code from} and
     * {@code to} state.
     *
     * @param clusterName the virtual cluster name
     * @param from the lifecycle state transitioned from
     * @param to the lifecycle state transitioned to
     * @return the counter
     */
    public static Counter virtualClusterTransitionsCounter(String clusterName, String from, String to) {
        return Counter.builder(VIRTUAL_CLUSTER_TRANSITIONS_COUNTER_NAME)
                .description("Count of virtual cluster lifecycle state transitions.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(FROM_STATE_LABEL, from)
                .tag(TO_STATE_LABEL, to)
                .register(globalRegistry);
    }

    /**
     * Clears the connection and state caches. Intended for use by tests.
     */
    public static void clear() {
        CLIENT_TO_PROXY_CONNECTION_CACHE.clear();
        PROXY_TO_SERVER_CONNECTION_CACHE.clear();
        VIRTUAL_CLUSTER_STATE_CACHE.clear();
    }

    /**
     * Binds Netty event executor metrics for the given event loop groups to the global registry.
     *
     * @param eventLoopGroups the event loop groups to instrument
     */
    public static void bindNettyEventExecutorMetrics(final EventLoopGroup... eventLoopGroups) {
        for (final var eventLoopGroup : eventLoopGroups) {
            new NettyEventExecutorMetrics(eventLoopGroup).bindTo(globalRegistry);
        }
    }

    /**
     * Binds Netty allocator metrics to the global registry, if the allocator exposes them.
     *
     * @param alloc the allocator to instrument
     */
    public static void bindNettyAllocatorMetrics(final ByteBufAllocator alloc) {
        if (alloc instanceof ByteBufAllocatorMetricProvider byteBufAllocatorMetricProvider) {
            new NettyAllocatorMetrics(byteBufAllocatorMetricProvider).bindTo(globalRegistry);
        }
    }

}
