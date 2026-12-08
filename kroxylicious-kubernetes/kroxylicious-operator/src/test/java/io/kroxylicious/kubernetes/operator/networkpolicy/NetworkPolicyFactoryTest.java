/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NetworkPolicyFactoryTest {

    @Test
    void allowAllIngressRulesWithPortsUsesTheGivenPorts() {
        // When
        List<NetworkPolicyIngressRule> rules = NetworkPolicyFactory.allowAllIngressRules(List.of(9094, 9095));

        // Then
        assertThat(rules).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).isNullOrEmpty();
            assertThat(rule.getPorts()).extracting(port -> port.getPort().getIntVal()).containsExactly(9094, 9095);
            assertThat(rule.getPorts()).allSatisfy(port -> assertThat(port.getProtocol()).isEqualTo("TCP"));
        });
    }

    @Test
    void allowAllIngressRulesWithPortsRejectsEmptyPorts() {
        // When / Then
        assertThatThrownBy(() -> NetworkPolicyFactory.allowAllIngressRules(List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one port");
    }

    @Test
    void allowAllIngressRulesWithoutPortsAllowsAllPorts() {
        // When
        List<NetworkPolicyIngressRule> rules = NetworkPolicyFactory.allowAllIngressRules();

        // Then
        assertThat(rules).singleElement().satisfies(rule -> {
            assertThat(rule.getFrom()).isNullOrEmpty();
            assertThat(rule.getPorts()).isNullOrEmpty();
        });
    }
}
