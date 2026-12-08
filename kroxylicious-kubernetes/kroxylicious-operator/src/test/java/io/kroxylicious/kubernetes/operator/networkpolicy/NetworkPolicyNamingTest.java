/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;

import static org.assertj.core.api.Assertions.assertThat;

class NetworkPolicyNamingTest {

    private static final String LONG_NAME = "l".repeat(300);

    @Test
    void shouldNameProxyPolicies() {
        // Given
        var proxy = new KafkaProxyBuilder().withNewMetadata().withName("my-proxy").endMetadata().build();

        // Then
        assertThat(NetworkPolicyNaming.proxyIngressPolicyName(proxy)).isEqualTo("kafkaproxy-ingress.my-proxy");
        assertThat(NetworkPolicyNaming.proxyEgressPolicyName(proxy)).isEqualTo("kafkaproxy-egress.my-proxy");
    }

    @Test
    void shouldNameIngressPolicy() {
        // Given
        var ingress = new KafkaProxyIngressBuilder().withNewMetadata().withName("my-ingress").endMetadata().build();

        // Then
        assertThat(NetworkPolicyNaming.ingressPolicyName(ingress)).isEqualTo("kafkaproxyingress-ingress.my-ingress");
    }

    @Test
    void shouldNameServicePolicyWithProxyQualification() {
        // Then
        assertThat(NetworkPolicyNaming.serviceEgressPolicyName("my-proxy", "my-service"))
                .isEqualTo("kafkaservice-egress.my-proxy.my-service");
    }

    @Test
    void shouldNameFilterPoliciesWithProxyQualification() {
        // Then
        assertThat(NetworkPolicyNaming.filterIngressPolicyName("my-proxy", "my-filter"))
                .isEqualTo("kafkaprotocolfilter-ingress.my-proxy.my-filter");
        assertThat(NetworkPolicyNaming.filterEgressPolicyName("my-proxy", "my-filter"))
                .isEqualTo("kafkaprotocolfilter-egress.my-proxy.my-filter");
    }

    @Test
    void shouldPreserveDotsInNames() {
        // Then
        assertThat(NetworkPolicyNaming.serviceEgressPolicyName("my.proxy", "my.service"))
                .isEqualTo("kafkaservice-egress.my.proxy.my.service");
    }

    @Test
    void shouldNotTruncateShortNames() {
        // Then
        assertThat(NetworkPolicyNaming.ingressPolicyName(ingressNamed("short"))).isEqualTo("kafkaproxyingress-ingress.short");
    }

    @Test
    void shouldTruncateOnlyTheResourceName() {
        // Given
        var prefix = "kafkaproxyingress-ingress.";

        // When
        String name = NetworkPolicyNaming.ingressPolicyName(ingressNamed(LONG_NAME));

        // Then
        assertThat(name)
                .hasSize(NetworkPolicyNaming.MAX_NAME_LENGTH)
                .startsWith(prefix);
        String truncatedPart = name.substring(prefix.length(), name.length() - 9);
        assertThat(truncatedPart).isEqualTo(LONG_NAME.substring(0, truncatedPart.length()));
        assertThat(name.charAt(name.length() - 9)).isEqualTo('-');
        assertThat(name.substring(name.length() - 8)).matches("[0-9a-f]{8}");
    }

    @Test
    void shouldTruncateOnlyTheServiceName() {
        // Given
        String proxyName = "my-proxy";

        // When
        String name = NetworkPolicyNaming.serviceEgressPolicyName(proxyName, LONG_NAME);

        // Then
        assertThat(name)
                .hasSize(NetworkPolicyNaming.MAX_NAME_LENGTH)
                .startsWith("kafkaservice-egress." + proxyName + ".");
        assertThat(name.substring(name.length() - 9, name.length() - 8)).isEqualTo("-");
        assertThat(name.substring(name.length() - 8)).matches("[0-9a-f]{8}");
    }

    @Test
    void shouldHashStably() {
        // Then
        assertThat(NetworkPolicyNaming.ingressPolicyName(ingressNamed(LONG_NAME)))
                .isEqualTo(NetworkPolicyNaming.ingressPolicyName(ingressNamed(LONG_NAME)));
    }

    @Test
    void shouldHashDifferentNamesDifferently() {
        // Then
        assertThat(NetworkPolicyNaming.ingressPolicyName(ingressNamed(LONG_NAME)))
                .isNotEqualTo(NetworkPolicyNaming.ingressPolicyName(ingressNamed("x" + LONG_NAME)));
    }

    @Test
    void shouldTruncateNamesWhichExactlyFitByOneCharacter() {
        // Given
        String nameFittingExactly = "n".repeat(253 - "kafkaproxyingress-ingress.".length());

        // When
        String policyName = NetworkPolicyNaming.ingressPolicyName(ingressNamed(nameFittingExactly));

        // Then
        assertThat(policyName).isEqualTo("kafkaproxyingress-ingress." + nameFittingExactly);

        // And given a name one character longer
        String nameTooLong = "n".repeat(nameFittingExactly.length() + 1);

        // When
        policyName = NetworkPolicyNaming.ingressPolicyName(ingressNamed(nameTooLong));

        // Then
        assertThat(policyName).hasSize(NetworkPolicyNaming.MAX_NAME_LENGTH);
    }

    private static io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress ingressNamed(String name) {
        return new KafkaProxyIngressBuilder().withNewMetadata().withName(name).endMetadata().build();
    }
}
