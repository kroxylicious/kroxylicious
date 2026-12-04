/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class Log4j2LevelOverridingExtensionTest {

    private static final String LOGGER_A = "io.kroxylicious.it.Log4j2LevelOverridingExtensionTest.loggerA";
    private static final String LOGGER_B = "io.kroxylicious.it.Log4j2LevelOverridingExtensionTest.loggerB";

    @Test
    void beforeAllRaisesConfiguredLoggersToGivenLevel() {
        // Given
        Configurator.setLevel(LOGGER_A, Level.WARN);
        Configurator.setLevel(LOGGER_B, Level.INFO);
        var extension = new Log4j2LevelOverridingExtension(Level.TRACE, LOGGER_A, LOGGER_B);

        // When
        extension.beforeAll(null);

        // Then
        assertThat(LogManager.getLogger(LOGGER_A).getLevel()).isEqualTo(Level.TRACE);
        assertThat(LogManager.getLogger(LOGGER_B).getLevel()).isEqualTo(Level.TRACE);
    }

    @Test
    void afterAllRestoresEachLoggersPreviousLevel() {
        // Given
        Configurator.setLevel(LOGGER_A, Level.WARN);
        Configurator.setLevel(LOGGER_B, Level.INFO);
        var extension = new Log4j2LevelOverridingExtension(Level.TRACE, LOGGER_A, LOGGER_B);
        extension.beforeAll(null);

        // When
        extension.afterAll(null);

        // Then
        assertThat(LogManager.getLogger(LOGGER_A).getLevel()).isEqualTo(Level.WARN);
        assertThat(LogManager.getLogger(LOGGER_B).getLevel()).isEqualTo(Level.INFO);
    }
}
