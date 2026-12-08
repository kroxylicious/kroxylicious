/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.model.networking;

import java.util.Optional;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.ContainerPort;
import io.fabric8.kubernetes.api.model.ContainerPortBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ClusterIngressNetworkingModelTest {

    @Test
    void ingressPortsMergesDeduplicatesAndSortsIdentifyingAndSharedPorts() {
        // Given
        ClusterIngressNetworkingModel model = mock(ClusterIngressNetworkingModel.class, CALLS_REAL_METHODS);
        when(model.identifyingProxyContainerPorts()).thenReturn(Stream.of(containerPort(3), containerPort(1), containerPort(3)));
        when(model.sharedSniContainerPort()).thenReturn(Optional.of(new SharedSniContainerPort(2, "sni")));

        // When / Then
        assertThat(model.ingressPorts()).containsExactly(1, 2, 3);
    }

    private static ContainerPort containerPort(int port) {
        return new ContainerPortBuilder().withContainerPort(port).build();
    }
}
