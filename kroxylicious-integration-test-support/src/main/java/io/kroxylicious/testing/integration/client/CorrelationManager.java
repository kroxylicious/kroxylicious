/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.testing.integration.client;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.common.protocol.ApiKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tracks api version for requests
 */
public class CorrelationManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorrelationManager.class);

    final Map<Integer, Correlation> brokerRequests = new HashMap<>();

    /**
     * Creates an empty CorrelationManager
     */
    public CorrelationManager() {
        // explicit default constructor for javadoc
    }

    /**
     * Allocate and return a correlation id for an outgoing request to the broker.
     *
     * @param apiKey The API key.
     * @param apiVersion The API version.
     * @param correlationId The request's correlation id.
     * @param responseFuture The future to complete with the response
     * @param responseApiVersion The API version with which the response will be decoded.
     */
    public void putBrokerRequest(short apiKey,
                                 short apiVersion,
                                 int correlationId, CompletableFuture<SequencedResponse> responseFuture, short responseApiVersion) {
        Correlation existing = this.brokerRequests.put(correlationId, new Correlation(apiKey, apiVersion, responseFuture, responseApiVersion));
        if (existing != null) {
            LOGGER.atError()
                    .addKeyValue("upstreamCorrelationId", correlationId)
                    .log("Duplicate correlation");
        }
    }

    /**
     * Find (and remove) the Correlation for an incoming response from the broker
     * @param correlationId The correlation id in the response.
     * @return the correlation
     */
    public Correlation getBrokerCorrelation(int correlationId) {
        return brokerRequests.remove(correlationId);
    }

    /**
     * Fails all pending correlations, completing their response futures exceptionally.
     * Invoked when the channel closes before the outstanding responses have been received.
     */
    public void onChannelClose() {
        List<Integer> pending = brokerRequests.keySet().stream().toList();
        for (Integer correlation : pending) {
            Correlation corr = brokerRequests.get(correlation);
            if (corr.responseFuture != null) {
                corr.responseFuture.completeExceptionally(new RuntimeException("channel closed before response received!"));
            }
        }
    }

    /**
     * TEMPORARY diagnostic accessor for the PROXY protocol flake investigation.
     *
     * @return the number of requests still awaiting a response
     */
    int pendingCount() {
        return brokerRequests.size();
    }

    /**
     * A record for which responses should be decoded, together with their
     * API key and version.
     *
     * @param apiKey the API key of the request
     * @param apiVersion the API version of the request
     * @param responseFuture the future to complete with the response
     * @param responseApiVersion the API version with which the response will be decoded
     */
    public record Correlation(short apiKey,
                              short apiVersion,
                              CompletableFuture<SequencedResponse> responseFuture,
                              short responseApiVersion) {

        @Override
        public String toString() {
            return "Correlation(" +
                    "apiKey=" + ApiKeys.forId(apiKey) +
                    ", apiVersion=" + apiVersion +
                    ", responseApiVersion=" + responseApiVersion +
                    ')';
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Correlation that)) {
                return false;
            }
            return apiKey == that.apiKey && apiVersion == that.apiVersion && responseApiVersion == that.responseApiVersion;
        }

        @Override
        public int hashCode() {
            return Objects.hash(apiKey, apiVersion, responseApiVersion);
        }

    }
}
