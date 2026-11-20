/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.time.Clock;
import java.util.List;
import java.util.Optional;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProtocolFilters;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProxyIngresses;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaServices;
import io.kroxylicious.kubernetes.operator.Annotations;
import io.kroxylicious.kubernetes.operator.ResourceState;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.StatusFactory;
import io.kroxylicious.kubernetes.operator.checksum.MetadataChecksumGenerator;

class KafkaProxyNetworkPolicyStatusFactory extends StatusFactory<KafkaProxyNetworkPolicy> {

    KafkaProxyNetworkPolicyStatusFactory(Clock clock) {
        super(clock);
    }

    KafkaProxyNetworkPolicy policyStatusPatch(KafkaProxyNetworkPolicy observedPolicy,
                                              ResourceState condition,
                                              List<KafkaProxyIngresses> kafkaProxyIngresses,
                                              List<KafkaServices> kafkaServices,
                                              List<KafkaProtocolFilters> kafkaProtocolFilters,
                                              String checksum) {

        List<Condition> conds = ResourceState.newConditions(
                Optional.ofNullable(observedPolicy.getStatus()).map(KafkaProxyNetworkPolicyStatus::getConditions).orElse(List.of()),
                condition);

        // @formatter:off
        var metadataBuilder = new KafkaProxyNetworkPolicyBuilder()
                .withNewMetadata()
                    .withUid(ResourcesUtil.uid(observedPolicy))
                    .withName(ResourcesUtil.name(observedPolicy))
                    .withNamespace(ResourcesUtil.namespace(observedPolicy));
        if (!checksum.isBlank()) {
            // In practice this condition means that the existing annotation will be left alone.
            Annotations.annotateWithReferentChecksum(metadataBuilder, checksum);
        }
        return metadataBuilder
                .endMetadata()
                .withNewStatus()
                    .withObservedGeneration(ResourcesUtil.generation(observedPolicy))
                    .withConditions(conds)
                    .withKafkaProxyIngresses(kafkaProxyIngresses)
                    .withKafkaServices(kafkaServices)
                    .withKafkaProtocolFilters(kafkaProtocolFilters)
                .endStatus()
                .build();
        // @formatter:on
    }

    private KafkaProxyNetworkPolicy policyStatusPatch(KafkaProxyNetworkPolicy observedPolicy,
                                                      Condition condition,
                                                      String checksum) {
        KafkaProxyNetworkPolicyStatus existingStatus = observedPolicy.getStatus();
        List<KafkaProxyIngresses> ingresses = existingStatus == null ? List.of() : Optional.ofNullable(existingStatus.getKafkaProxyIngresses()).orElse(List.of());
        List<KafkaServices> services = existingStatus == null ? List.of() : Optional.ofNullable(existingStatus.getKafkaServices()).orElse(List.of());
        List<KafkaProtocolFilters> filters = existingStatus == null ? List.of() : Optional.ofNullable(existingStatus.getKafkaProtocolFilters()).orElse(List.of());
        return policyStatusPatch(observedPolicy, ResourceState.of(condition), ingresses, services, filters, checksum);
    }

    @Override
    public KafkaProxyNetworkPolicy newUnknownConditionStatusPatch(KafkaProxyNetworkPolicy observedPolicy,
                                                                  Condition.Type type,
                                                                  Exception e) {
        Condition unknownCondition = newUnknownCondition(observedPolicy, type, e);
        return policyStatusPatch(observedPolicy, unknownCondition, MetadataChecksumGenerator.NO_CHECKSUM_SPECIFIED);
    }

    @Override
    public KafkaProxyNetworkPolicy newFalseConditionStatusPatch(KafkaProxyNetworkPolicy observedPolicy,
                                                                Condition.Type type,
                                                                String reason,
                                                                String message) {
        Condition falseCondition = newFalseCondition(observedPolicy, type, reason, message);
        return policyStatusPatch(observedPolicy, falseCondition, MetadataChecksumGenerator.NO_CHECKSUM_SPECIFIED);
    }

    @Override
    public KafkaProxyNetworkPolicy newTrueConditionStatusPatch(KafkaProxyNetworkPolicy observedPolicy,
                                                               Condition.Type type,
                                                               String checksum) {
        Condition trueCondition = newTrueCondition(observedPolicy, type);
        return policyStatusPatch(observedPolicy, trueCondition, checksum);
    }
}
