/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests.resources.operator;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReleasedOperatorManifestTest {

    @Test
    void shouldUseManifestOverrideWhenProvided(@TempDir Path tempDir) throws IOException {
        // Given
        Path override = Files.writeString(tempDir.resolve("custom-install.yaml"), "kind: Namespace");

        // When
        Path resolved = ReleasedOperatorManifest.resolve("0.1.0", override.toString(), tempDir.resolve("downloads"));

        // Then
        assertThat(resolved).isEqualTo(override);
    }

    @Test
    void shouldRejectMissingManifestOverride(@TempDir Path tempDir) {
        // Given
        Path missing = tempDir.resolve("missing.yaml");

        // When/Then
        assertThatThrownBy(() -> ReleasedOperatorManifest.resolve("0.1.0", missing.toString(), tempDir))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(missing.toString());
    }

    @Test
    void shouldReusePreviouslyDownloadedManifest(@TempDir Path tempDir) throws IOException {
        // Given
        Path cached = Files.writeString(tempDir.resolve("kroxylicious-operator-0.1.0-install.yaml"), "kind: Namespace");

        // When
        Path resolved = ReleasedOperatorManifest.resolve("0.1.0", "", tempDir);

        // Then
        assertThat(resolved).isEqualTo(cached);
    }

    @ParameterizedTest
    @CsvSource({
            "quay.io/kroxylicious/operator:0.26.0@sha256:b5e925cc99d10daceeed2087f47d22e9eb6aec8f19dcdc7f1c01e15250322211, 0.26.0",
            "quay.io/kroxylicious/operator:0.25.1, 0.25.1",
            "localhost:5000/kroxylicious/operator:1.2.3, 1.2.3"
    })
    void shouldExtractReleaseVersionFromImageTag(String image, String expectedVersion) {
        // When
        String version = ReleasedOperatorManifest.versionOf(image);

        // Then
        assertThat(version).isEqualTo(expectedVersion);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "quay.io/kroxylicious/operator:0.27.0-SNAPSHOT",
            "quay.io/kroxylicious/operator:latest",
            "quay.io/kroxylicious/operator@sha256:b5e925cc99d10daceeed2087f47d22e9eb6aec8f19dcdc7f1c01e15250322211",
            "localhost:5000/kroxylicious/operator"
    })
    void shouldRejectImageNotTaggedWithReleaseVersion(String image) {
        // When/Then
        assertThatThrownBy(() -> ReleasedOperatorManifest.versionOf(image))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(image);
    }
}
