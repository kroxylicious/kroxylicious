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

    private static final String LOGGER_A = "com.example.loggerA";
    private static final String LOGGER_B = "com.example.loggerB";
    private static final String GRANDPARENT_LOGGER = "com.example.hierarchy";
    private static final String PARENT_LOGGER = GRANDPARENT_LOGGER + ".parent";
    private static final String CHILD_LOGGER = PARENT_LOGGER + ".child";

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

    @Test
    void afterAllRestoresInheritanceForLoggerThatHadNoOwnConfigBeforehand() {
        // Given
        Configurator.setLevel(GRANDPARENT_LOGGER, Level.WARN);
        var extension = new Log4j2LevelOverridingExtension(Level.TRACE, CHILD_LOGGER);
        extension.beforeAll(null);
        extension.afterAll(null);

        // When
        Configurator.setLevel(GRANDPARENT_LOGGER, Level.ERROR);

        // Then
        assertThat(LogManager.getLogger(CHILD_LOGGER).getLevel()).isEqualTo(Level.ERROR);
    }
}
