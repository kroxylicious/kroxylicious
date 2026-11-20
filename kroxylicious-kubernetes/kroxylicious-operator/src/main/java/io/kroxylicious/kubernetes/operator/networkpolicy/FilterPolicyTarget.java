/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Optional;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

/**
 * A {@link PolicyTarget} for a {@code KafkaProtocolFilter}.
 *
 * @param filter the referenced filter
 */
public record FilterPolicyTarget(KafkaProtocolFilter filter) implements PolicyTarget<KafkaProtocolFilter> {

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        // Validation of the declared ingress/egress rules is added when generation is implemented.
        return Optional.empty();
    }
}
