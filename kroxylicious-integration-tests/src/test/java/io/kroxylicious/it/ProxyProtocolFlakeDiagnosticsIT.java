/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.github.nettyplus.leakdetector.junit.NettyLeakDetectorExtension;
import io.github.sambarker.logsquelcher.LogSquelcherExtension;
import io.netty.handler.codec.haproxy.HAProxyMessage;

import io.kroxylicious.it.testplugins.ClientAddressRecordingFilter;
import io.kroxylicious.it.testplugins.ClientAddressRecordingFilterFactory;
import io.kroxylicious.proxy.config.ConfigurationBuilder;
import io.kroxylicious.proxy.config.ProxyProtocolMode;
import io.kroxylicious.proxy.service.HostPort;
import io.kroxylicious.testing.integration.Request;
import io.kroxylicious.testing.integration.ResponsePayload;
import io.kroxylicious.testing.integration.client.KafkaClient;
import io.kroxylicious.testing.integration.config.NamedFilterDefinitionBuilder;
import io.kroxylicious.testing.integration.tester.MockServerKroxyliciousTester;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.DEFAULT_CLUSTER_DEF_NAME;
import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.DEFAULT_CLUSTER_TARGET;
import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.OS_ASSIGNED_BOOTSTRAP;
import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.baseConfigurationBuilder;
import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.defaultPortIdentifiesNodeGatewayBuilder;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.mockKafkaKroxyliciousTester;
import static io.netty.handler.codec.haproxy.HAProxyCommand.PROXY;
import static io.netty.handler.codec.haproxy.HAProxyProtocolVersion.V1;
import static io.netty.handler.codec.haproxy.HAProxyProtocolVersion.V2;
import static io.netty.handler.codec.haproxy.HAProxyProxiedProtocol.TCP4;
import static io.netty.handler.codec.haproxy.HAProxyProxiedProtocol.TCP6;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * TEMPORARY diagnostic IT for the intermittent {@link ProxyProtocolIT} timeout failures
 * (see issue #5348 and the failures on PRs #5455/#5451). DO NOT MERGE.
 * <p>
 * Runs the plain-channel REQUIRED-mode scenarios that have been seen timing out, repeatedly,
 * so that each CI run gives many attempts at reproducing the flake. On failure it reports:
 * </p>
 * <ul>
 * <li>whether the mock broker ever received the ApiVersions request (localises a lost request
 * versus a lost response),</li>
 * <li>the state of the test client's channel and outstanding correlations,</li>
 * <li>the filter observation (for the client-address variant),</li>
 * <li>a stack dump of the proxy/client/mock event-loop threads (detects a stalled or deadlocked
 * event loop).</li>
 * </ul>
 * <p>
 * {@code @BeforeAll} temporarily raises the {@code io.kroxylicious.proxy} Log4j level to DEBUG
 * for this class; the {@code LogSquelcherExtension} captures those events and replays them into
 * the build output only when a test fails.
 * </p>
 * <p>
 * The number of iterations defaults to 40 and can be overridden with
 * {@code -DproxyProtocolFlake.iterations=N}; the assertion timeout defaults to 5000 ms and can
 * be overridden with {@code -DproxyProtocolFlake.timeoutMillis=N}.
 * </p>
 */
@ExtendWith(NettyLeakDetectorExtension.class)
@ExtendWith(LogSquelcherExtension.class)
class ProxyProtocolFlakeDiagnosticsIT {

    /**
     * TEMPORARY: enables proxy DEBUG logging for this class only, so LogSquelcher captures it.
     * The captured events are replayed into the build output only if a test fails.
     */
    @BeforeAll
    static void enableProxyDebugLogging() {
        Configurator.setLevel("io.kroxylicious.proxy", Level.DEBUG);
    }

    @AfterAll
    static void restoreProxyLogging() {
        Configurator.setLevel("io.kroxylicious.proxy", Level.WARN);
    }

    private static final int ITERATIONS = Integer.getInteger("proxyProtocolFlake.iterations", 40);
    private static final long TIMEOUT_MILLIS = Long.getLong("proxyProtocolFlake.timeoutMillis", 5000);
    // TEMPORARY: causes the mock broker to accept but never answer the ApiVersions request,
    // validating that the diagnostics capture a real timeout. Defaults to off.
    private static final boolean DROP_MOCK_RESPONSE = Boolean.getBoolean("proxyProtocolFlake.dropMockResponse");

    static Stream<Integer> iterations() {
        return IntStream.rangeClosed(1, ITERATIONS).boxed();
    }

    @SuppressWarnings("checkstyle:RegexpSinglelineJava") // progress line for CI logs
    @ParameterizedTest(name = "iteration {0}")
    @MethodSource("iterations")
    void repeatProxyProtocolScenarios(int iteration) {
        System.out.println("[flake-diag] iteration " + iteration + "/" + ITERATIONS);

        // The scenario reported in #5348.
        withProxyHeaderSucceeds(iteration, "requiredMode_plainChannel_withProxyHeader_succeeds v1-proxy-tcp4",
                () -> new HAProxyMessage(V1, PROXY, TCP4, "192.168.1.100", "127.0.0.1", 54321, 9092));

        // The scenario that timed out in run 46347114621 / job 141625061716.
        exposesProxySourceAsClientAddress(iteration,
                "requiredMode_plainChannel_exposesProxySourceAsClientAddress v2-proxy-tcp6",
                () -> new HAProxyMessage(V2, PROXY, TCP6, "2001:db8::1", "2001:db8::2", 54321, 9092),
                "flake-diag-v6");

        // Control: the sibling parameter of the failing scenario.
        exposesProxySourceAsClientAddress(iteration,
                "requiredMode_plainChannel_exposesProxySourceAsClientAddress v2-proxy-tcp4",
                () -> new HAProxyMessage(V2, PROXY, TCP4, "192.168.1.100", "127.0.0.1", 54321, 9092),
                "flake-diag-v4");
    }

    private static void withProxyHeaderSucceeds(int iteration, String scenario, Supplier<HAProxyMessage> messageSupplier) {
        long startNanos = System.nanoTime();
        try (var tester = mockKafkaKroxyliciousTester(bootstrap -> plainConfig(bootstrap, ProxyProtocolMode.REQUIRED))) {
            if (DROP_MOCK_RESPONSE) {
                tester.dropWhen(org.hamcrest.Matchers.any(Request.class));
            }
            else {
                tester.addMockResponseForApiKey(new ResponsePayload(ApiKeys.API_VERSIONS,
                        ApiVersionsRequestData.HIGHEST_SUPPORTED_VERSION, new ApiVersionsResponseData()));
            }
            var bootstrap = HostPort.parse(tester.getBootstrapAddress());
            try (var client = KafkaClient.withProxyProtocol(bootstrap.host(), bootstrap.port(), messageSupplier.get())) {
                try {
                    assertThat(client.get(apiVersionsRequest())).succeedsWithin(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                }
                catch (Throwable t) {
                    throw diagnostics(scenario, iteration, startNanos, tester, client, null, t);
                }
            }
            tester.assertAllMockInteractionsInvoked();
        }
    }

    private static void exposesProxySourceAsClientAddress(int iteration, String scenario,
                                                          Supplier<HAProxyMessage> messageSupplier,
                                                          String recorderId) {
        long startNanos = System.nanoTime();
        ClientAddressRecordingFilter.reset(recorderId);
        var recordingFilter = new NamedFilterDefinitionBuilder("client-address-recorder",
                ClientAddressRecordingFilterFactory.class.getName())
                .withConfig("recorderId", recorderId)
                .build();
        try (var tester = mockKafkaKroxyliciousTester(bootstrap -> plainConfig(bootstrap, ProxyProtocolMode.REQUIRED)
                .addToFilterDefinitions(recordingFilter)
                .addToDefaultFilters(recordingFilter.name()))) {
            if (DROP_MOCK_RESPONSE) {
                tester.dropWhen(org.hamcrest.Matchers.any(Request.class));
            }
            else {
                tester.addMockResponseForApiKey(new ResponsePayload(ApiKeys.API_VERSIONS,
                        ApiVersionsRequestData.HIGHEST_SUPPORTED_VERSION, new ApiVersionsResponseData()));
            }
            var bootstrap = HostPort.parse(tester.getBootstrapAddress());
            try (var client = KafkaClient.withProxyProtocol(bootstrap.host(), bootstrap.port(), messageSupplier.get())) {
                try {
                    assertThat(client.get(apiVersionsRequest())).succeedsWithin(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                }
                catch (Throwable t) {
                    throw diagnostics(scenario, iteration, startNanos, tester, client, recorderId, t);
                }
            }
            try {
                tester.assertAllMockInteractionsInvoked();
                var observation = ClientAddressRecordingFilter.observationFor(recorderId);
                assertThat(observation).isNotNull();
            }
            catch (Throwable t) {
                throw diagnostics(scenario, iteration, startNanos, tester, null, recorderId, t);
            }
        }
    }

    private static AssertionError diagnostics(String scenario, int iteration, long startNanos,
                                              MockServerKroxyliciousTester tester,
                                              KafkaClient client,
                                              String recorderId,
                                              Throwable cause) {
        var report = new StringBuilder(2048);
        report.append(System.lineSeparator())
                .append("=== PROXY PROTOCOL FLAKE DIAGNOSTICS ===").append(System.lineSeparator())
                .append("scenario=").append(scenario).append(System.lineSeparator())
                .append("iteration=").append(iteration).append(System.lineSeparator())
                .append("elapsedMs=").append(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)).append(System.lineSeparator())
                .append("bootstrapAddress=").append(tester.getBootstrapAddress()).append(System.lineSeparator())
                .append("mockReceivedRequests=").append(tester.getReceivedRequestCount()).append(System.lineSeparator())
                .append("mockReceivedApiVersions=").append(tester.getRequestsForApiKey(ApiKeys.API_VERSIONS).size()).append(System.lineSeparator());
        if (client != null) {
            report.append("client=").append(client.diagnostics()).append(System.lineSeparator());
        }
        if (recorderId != null) {
            report.append("filterObservation=").append(ClientAddressRecordingFilter.observationFor(recorderId)).append(System.lineSeparator());
        }
        report.append("eventLoopThreads:").append(System.lineSeparator())
                .append(threadDump())
                .append("=== END PROXY PROTOCOL FLAKE DIAGNOSTICS ===");
        return new AssertionError(report.toString(), cause);
    }

    private static String threadDump() {
        var relevant = Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> isRelevantThread(entry.getKey()))
                .sorted(Comparator.comparing(entry -> entry.getKey().getName()))
                .toList();
        var busy = relevant.stream()
                .filter(entry -> !isIdleInSelector(entry.getValue()))
                .toList();
        if (busy.isEmpty()) {
            return relevant.isEmpty()
                    ? "(no matching event-loop/client/mock threads)"
                    : "all " + relevant.size() + " matching event-loop/client/mock threads are idle in a selector wait";
        }
        return busy.stream()
                .limit(20)
                .map(entry -> "\"" + entry.getKey().getName() + "\" state=" + entry.getKey().getState()
                        + System.lineSeparator()
                        + Arrays.stream(entry.getValue())
                                .limit(20)
                                .map(frame -> "\tat " + frame)
                                .collect(Collectors.joining(System.lineSeparator())))
                .collect(Collectors.joining(System.lineSeparator()));
    }

    private static boolean isIdleInSelector(StackTraceElement[] stack) {
        if (stack.length == 0) {
            return false;
        }
        var top = stack[0].getMethodName();
        return top.equals("epollWait0")
                || top.equals("epollWait")
                || top.equals("kevent0")
                || top.equals("kevent")
                || top.equals("poll0")
                || top.equals("poll")
                || top.equals("select0")
                || top.equals("select")
                || top.equals("io_uring_enter");
    }

    private static boolean isRelevantThread(Thread thread) {
        var name = thread.getName().toLowerCase(Locale.ROOT);
        return name.contains("eventloop")
                || name.contains("nio")
                || name.contains("epoll")
                || name.contains("kqueue")
                || name.contains("kroxylicious")
                || name.contains("kafka")
                || name.contains("mock")
                || name.contains("netty");
    }

    private static Request apiVersionsRequest() {
        return new Request(ApiKeys.API_VERSIONS, ApiVersionsRequestData.HIGHEST_SUPPORTED_VERSION,
                "flake-diag-client", new ApiVersionsRequestData());
    }

    private static ConfigurationBuilder plainConfig(String bootstrap, ProxyProtocolMode mode) {
        // @formatter:off
        return baseConfigurationBuilder()
                .addNewClusterDefinition()
                    .withName(DEFAULT_CLUSTER_DEF_NAME)
                    .withBootstrapServers(bootstrap)
                .endClusterDefinition()
                .addNewVirtualCluster()
                    .withName("demo")
                    .withTarget(DEFAULT_CLUSTER_TARGET)
                    .addToGateways(defaultPortIdentifiesNodeGatewayBuilder(OS_ASSIGNED_BOOTSTRAP)
                            .withNewProxyProtocol()
                                .withMode(mode)
                            .endProxyProtocol()
                            .build())
                .endVirtualCluster();
        // @formatter:on
    }
}
