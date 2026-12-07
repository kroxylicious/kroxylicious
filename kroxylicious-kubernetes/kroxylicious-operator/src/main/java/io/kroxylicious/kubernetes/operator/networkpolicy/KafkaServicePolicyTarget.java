/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Optional;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;

/**
 * A {@link PolicyTarget} for a {@code KafkaService}. The two variants correspond to the two ways a
 * service can describe its brokers: by referencing a Strimzi {@code Kafka}, or by listing bootstrap
 * servers directly.
 */
public sealed interface KafkaServicePolicyTarget extends PolicyTarget<KafkaService>
        permits KafkaServicePolicyTarget.StrimziKafkaServiceTarget,
        KafkaServicePolicyTarget.BootstrapKafkaServiceTarget {

    /**
     * Creates the appropriate target for the given service.
     *
     * @param kafkaService the service
     * @return a Strimzi or bootstrap-servers target
     */
    static KafkaServicePolicyTarget forService(KafkaService kafkaService) {
        if (kafkaService.getSpec() != null && kafkaService.getSpec().getStrimziKafkaRef() != null) {
            return new StrimziKafkaServiceTarget(kafkaService);
        }
        return new BootstrapKafkaServiceTarget(kafkaService);
    }

    /**
     * @return the referenced service
     */
    KafkaService service();

    /**
     * A service backed by a Strimzi {@code Kafka}. The operator derives the egress rule from the
     * Strimzi resources, so {@code allowEgress} is not accepted for this variant.
     */
    record StrimziKafkaServiceTarget(KafkaService service) implements KafkaServicePolicyTarget {

        /**
         * Creates a target for a Strimzi-backed service.
         *
         * @param service the service
         * @throws IllegalArgumentException if the service does not use {@code spec.strimziKafkaRef}
         */
        public StrimziKafkaServiceTarget {
            if (service.getSpec() == null || service.getSpec().getStrimziKafkaRef() == null) {
                throw new IllegalArgumentException("service does not use spec.strimziKafkaRef");
            }
        }

        @Override
        public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
            // Validation of the Strimzi-specific rules is added when generation is implemented.
            return Optional.empty();
        }
    }

    /**
     * A service whose brokers are listed as bootstrap servers. The declared {@code allowEgress}
     * rules are copied verbatim into the generated policy.
     */
    record BootstrapKafkaServiceTarget(KafkaService service) implements KafkaServicePolicyTarget {

        /**
         * Creates a target for a bootstrap-servers service.
         *
         * @param service the service
         * @throws IllegalArgumentException if the service uses {@code spec.strimziKafkaRef}
         */
        public BootstrapKafkaServiceTarget {
            if (service.getSpec() != null && service.getSpec().getStrimziKafkaRef() != null) {
                throw new IllegalArgumentException("service uses spec.strimziKafkaRef");
            }
        }

        @Override
        public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
            // Validation of the declared egress rules is added when generation is implemented.
            return Optional.empty();
        }
    }
}
