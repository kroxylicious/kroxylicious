/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.Objects;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.HasMetadata;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A {@link PolicyTarget} representing an error case. This includes situations such as:
 * <ul>
 * <li>a reference that cannot be found</li>
 * <li>a target which is present, but does not resolve to the policy's proxy</li>
 * <li>a target which is present, but is incompatible with the declared rules in some other way</li>
 * </ul>
 *
 * @param resolvedRefsReason the {@code ResolvedRefs} reason, or {@code null} if references are resolved
 * @param resolvedRefsMessage the {@code ResolvedRefs} message
 * @param acceptedReason the {@code Accepted} reason, or {@code null} if there is no acceptance issue
 * @param acceptedMessage the {@code Accepted} message
 * @param <T> the type of target
 */
public record ErrorPolicyTarget<T extends HasMetadata>(
                                                       @Nullable String resolvedRefsReason,
                                                       @Nullable String resolvedRefsMessage,
                                                       @Nullable String acceptedReason,
                                                       @Nullable String acceptedMessage)
        implements PolicyTarget<T> {

    /**
     * Creates a target whose references are not resolved. Acceptance is reported as {@code Invalid},
     * since the resolution failure prevents the target from being acceptable.
     *
     * @param resolvedRefsReason the {@code ResolvedRefs} reason
     * @param resolvedRefsMessage the {@code ResolvedRefs} message
     * @param <T> the type of target
     * @return a target representing the unresolved reference
     */
    public static <T extends HasMetadata> ErrorPolicyTarget<T> unresolvedRefs(String resolvedRefsReason,
                                                                              String resolvedRefsMessage) {
        return new ErrorPolicyTarget<>(
                Objects.requireNonNull(resolvedRefsReason), Objects.requireNonNull(resolvedRefsMessage),
                Condition.REASON_INVALID,
                "Other conditions prevent the resource being acceptable.");

    }

    /**
     * Creates a target whose references are resolved, but whose rules are not accepted.
     *
     * @param acceptedReason the {@code Accepted} reason
     * @param acceptedMessage the {@code Accepted} message
     * @param <T> the type of target
     * @return a target representing the validation failure
     */
    public static <T extends HasMetadata> ErrorPolicyTarget<T> notAccepted(String acceptedReason,
                                                                           String acceptedMessage) {
        return new ErrorPolicyTarget<>(
                null, null,
                Objects.requireNonNull(acceptedReason), Objects.requireNonNull(acceptedMessage));
    }

    @Override
    public Optional<ReasonMessage> validateRefsResolved(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        if (resolvedRefsReason != null) {
            return Optional.of(new ReasonMessage(resolvedRefsReason, Objects.requireNonNull(resolvedRefsMessage)));
        }
        return Optional.empty();
    }

    @Override
    public Optional<ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        if (acceptedReason != null) {
            return Optional.of(new ReasonMessage(acceptedReason, Objects.requireNonNull(acceptedMessage)));
        }
        return Optional.empty();
    }
}
