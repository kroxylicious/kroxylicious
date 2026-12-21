/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it.testplugins.router;

import io.kroxylicious.kafka.common.protocol.ApiKeys;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.router.Router;
import io.kroxylicious.proxy.router.RouterContext;
import io.kroxylicious.proxy.router.RouterFactory;
import io.kroxylicious.proxy.router.RouterFactoryContext;

/**
 * A test router, with no static routes, that forwards broker-specific requests to the virtual node the
 * client connection is addressed to ({@link RouterContext#virtualNode()}), falling back to any node of
 * the route on a bootstrap connection. This mirrors how a production dynamic router forwards
 * broker-specific requests (heartbeats, join-group, ...) to the node the client connected to.
 * METADATA is cluster-wide, so it goes to any node: that is also how the out-of-band METADATA that the
 * proxy itself issues to learn the topology gets answered when the addressed node is not yet known.
 */
@Plugin(configType = ConnectionNodeForwardingRouterFactory.Config.class)
public class ConnectionNodeForwardingRouterFactory
        implements RouterFactory<ConnectionNodeForwardingRouterFactory.Config, ConnectionNodeForwardingRouterFactory.Config> {

    public record Config(String route) {}

    @Override
    public Config initialize(RouterFactoryContext context, Config config) {
        return config;
    }

    @Override
    public Router createRouter(RouterFactoryContext context, Config config) {
        return (apiKey, apiVersion, header, request, ctx) -> {
            var node = apiKey == ApiKeys.METADATA
                    ? ctx.anyNode(config.route())
                    : ctx.virtualNode().orElseGet(() -> ctx.anyNode(config.route()));
            return ctx.sendRequest(node, header, request)
                    .thenCompose(body -> ctx.respondWith(body).completed());
        };
    }
}
