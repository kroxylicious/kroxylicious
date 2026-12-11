/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BrokerAddressPatternUtilsTest {

    @Test
    void shouldReportUnreplacedTokenAsProgrammingError() {
        // Given
        String pattern = "$(virtualClusterName)-broker-$(nodeId).kafka.example.com";

        // When / Then
        assertThatThrownBy(() -> BrokerAddressPatternUtils.validateBrokerAddressPattern(pattern, "cluster", pattern))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unreplaced token");
    }
}
