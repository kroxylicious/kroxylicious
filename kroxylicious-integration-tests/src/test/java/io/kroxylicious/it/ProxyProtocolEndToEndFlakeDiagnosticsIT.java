/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;

import io.github.nettyplus.leakdetector.junit.NettyLeakDetectorExtension;
import io.github.sambarker.logsquelcher.LogSquelcherExtension;

/**
 * TEMPORARY diagnostic IT for the intermittent {@link ProxyProtocolEndToEndIT} timeout failures
 * (the Envoy-injected variant mentioned in #5348). DO NOT MERGE.
 * <p>
 * Calls the real test method repeatedly, so each CI run gives many attempts at reproducing the
 * flake. {@code @BeforeAll} raises {@code io.kroxylicious.proxy} to DEBUG and the Envoy log
 * consumer's logger to INFO for this class only; {@code LogSquelcherExtension} captures those
 * events and replays them into the build output only when an invocation fails.
 * </p>
 * <p>
 * Iterations default to 10 and can be overridden with
 * {@code -DproxyProtocolEndToEndFlake.iterations=N}.
 * </p>
 */
@ExtendWith(NettyLeakDetectorExtension.class)
@ExtendWith(LogSquelcherExtension.class)
@EnabledIf(value = "isDockerAvailable", disabledReason = "docker unavailable")
class ProxyProtocolEndToEndFlakeDiagnosticsIT {

    private static final int ITERATIONS = Integer.getInteger("proxyProtocolEndToEndFlake.iterations", 10);

    static boolean isDockerAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }

    @BeforeAll
    static void enableDiagnosticLogging() {
        Configurator.setLevel("io.kroxylicious.proxy", Level.DEBUG);
        Configurator.setLevel(ProxyProtocolEndToEndIT.class, Level.INFO);
    }

    @AfterAll
    static void restoreDiagnosticLogging() {
        Configurator.setLevel("io.kroxylicious.proxy", Level.WARN);
        Configurator.setLevel(ProxyProtocolEndToEndIT.class, Level.WARN);
    }

    static Stream<Integer> iterations() {
        return IntStream.rangeClosed(1, ITERATIONS).boxed();
    }

    @SuppressWarnings("checkstyle:RegexpSinglelineJava") // progress line for CI logs
    @ParameterizedTest(name = "iteration {0}")
    @MethodSource("iterations")
    void repeatEnvoyScenario(int iteration) {
        System.out.println("[flake-diag-e2e] iteration " + iteration + "/" + ITERATIONS);
        new ProxyProtocolEndToEndIT().envoyInjectedProxyProtocolHeaderExposesClientAddress();
    }
}
