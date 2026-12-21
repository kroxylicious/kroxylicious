/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.common.message.ListGroupsRequestData;
import org.apache.kafka.common.message.ListGroupsResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.github.nettyplus.leakdetector.junit.NettyLeakDetectorExtension;

import io.kroxylicious.it.net.IntegrationTestInetAddressResolverProvider;
import io.kroxylicious.it.testplugins.router.ConnectionNodeForwardingRouterFactory;
import io.kroxylicious.proxy.config.ClusterDefinition;
import io.kroxylicious.proxy.config.ConfigurationBuilder;
import io.kroxylicious.proxy.config.RouteDefinition;
import io.kroxylicious.proxy.config.RouteTarget;
import io.kroxylicious.proxy.config.RouterDefinition;
import io.kroxylicious.proxy.config.VirtualClusterBuilder;
import io.kroxylicious.proxy.internal.config.Feature;
import io.kroxylicious.proxy.internal.config.Features;
import io.kroxylicious.testing.integration.Request;
import io.kroxylicious.testing.integration.tester.KroxyliciousTesters;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.common.KeytoolCertificateGenerator;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.baseConfigurationBuilder;
import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.defaultSniHostIdentifiesNodeGatewayBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A dynamic-routing proxy that has not yet seen any METADATA response (fresh pod, or a hot reload
 * that built a new routing topology) must not leave a client unanswered when its very first
 * request is addressed to a specific broker, as a consumer's heartbeat or JOIN_GROUP to its group
 * coordinator is. Such a client reconnects straight to the broker's port and never sends METADATA.
 */
@ExtendWith(KafkaClusterExtension.class)
@ExtendWith(NettyLeakDetectorExtension.class)
class DynamicRoutingColdStartIT {

    private static final Features ROUTING_ENABLED = Features.builder().enable(Feature.ROUTING).build();
    private static final String ROUTE_NAME = "default-route";
    private static final String ROUTER_NAME = "connection-node-forwarding";
    private static final String TARGET_CLUSTER_NAME = "backing";
    private static final String SNI_BASE_ADDRESS = IntegrationTestInetAddressResolverProvider.generateFullyQualifiedDomainName("cold");
    private static final String BOOTSTRAP_ADDRESS = "bootstrap." + SNI_BASE_ADDRESS + ":9192";
    private static final String BROKER_ADDRESS_PATTERN = "broker-$(nodeId)." + SNI_BASE_ADDRESS;
    private static final String NODE_0_ADDRESS = "broker-0." + SNI_BASE_ADDRESS + ":9192";
    private static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(5);
    private static final int MAX_ATTEMPTS = 3;

    @Test
    void shouldAnswerNodeAddressedRequestOnColdProxyWithoutPriorMetadata(KafkaCluster cluster) throws Exception {
        // Given: a dynamic route, an SNI-host-identifies-node gateway, and a proxy that no client has sent METADATA through
        var config = sniDynamicConfig(cluster);

        try (var tester = KroxyliciousTesters.newBuilder(config).setFeatures(ROUTING_ENABLED).createDefaultKroxyliciousTester()) {

            // When: the very first request on the node-0 SNI host is not METADATA. The proxy may either answer it, or
            // close the connection so the client reconnects (as EagerMetadataLearner does for direct routing).
            // It must not leave the request unanswered forever.
            ListGroupsResponseData answer = null;
            var failures = new ArrayList<String>();
            for (int attempt = 0; attempt < MAX_ATTEMPTS && answer == null; attempt++) {
                try (var client = tester.simpleTestClient(NODE_0_ADDRESS, true)) {
                    var future = client.get(new Request(ApiKeys.LIST_GROUPS, (short) 4, "cold-start", new ListGroupsRequestData()))
                            .toCompletableFuture();
                    try {
                        answer = (ListGroupsResponseData) future.get(ATTEMPT_TIMEOUT.toSeconds(), TimeUnit.SECONDS).payload().message();
                    }
                    catch (Exception e) {
                        // timed out, or the proxy closed the connection: reconnect and retry
                        failures.add("attempt " + attempt + ": " + e);
                    }
                }
            }

            // Then
            assertThat(answer)
                    .as("a node-addressed request on a cold dynamic-routing proxy must be answered within %d connection attempts; failures: %s",
                            MAX_ATTEMPTS, failures)
                    .isNotNull();
            assertThat(answer.errorCode()).isEqualTo(Errors.NONE.code());
        }
    }

    private ConfigurationBuilder sniDynamicConfig(KafkaCluster cluster) throws Exception {
        var certificates = new KeytoolCertificateGenerator();
        certificates.generateSelfSignedCertificateEntry("test@kroxylicious.io", "*." + SNI_BASE_ADDRESS, "KI", "kroxylicious.io", null, null, "US");

        var clusterDef = new ClusterDefinition(TARGET_CLUSTER_NAME, cluster.getBootstrapServers(), null);
        var route = new RouteDefinition(ROUTE_NAME, 0, List.of(), new RouteTarget(TARGET_CLUSTER_NAME, null));
        var routerDef = new RouterDefinition(ROUTER_NAME, ConnectionNodeForwardingRouterFactory.class.getName(),
                new ConnectionNodeForwardingRouterFactory.Config(ROUTE_NAME), List.of(route));
        var vc = new VirtualClusterBuilder()
                .withName("demo")
                .withTarget(new RouteTarget(null, ROUTER_NAME))
                .addToGateways(defaultSniHostIdentifiesNodeGatewayBuilder(BOOTSTRAP_ADDRESS, BROKER_ADDRESS_PATTERN)
                        .withNewTls()
                        .withNewKeyStoreKey()
                        .withStoreFile(certificates.getKeyStoreLocation())
                        .withNewInlinePasswordStoreProvider(certificates.getPassword())
                        .endKeyStoreKey()
                        .endTls()
                        .build())
                .build();
        return baseConfigurationBuilder()
                .addToClusterDefinitions(clusterDef)
                .addToRouterDefinitions(routerDef)
                .addToVirtualClusters(vc);
    }
}
