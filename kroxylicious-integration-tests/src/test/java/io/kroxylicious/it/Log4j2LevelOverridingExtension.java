/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import java.util.ArrayList;
import java.util.List;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Temporarily raises the given loggers to a given level, via Log4j2's {@link Configurator}, for the
 * duration of a test class. Combined with {@code LogSquelcherExtension}, the extra detail is captured
 * but only emitted if a test in the class actually fails, so it stays out of normal CI output.
 * <p>
 * Register as a static field so the raised level spans the whole class:
 * <pre>{@code
 * @RegisterExtension
 * static final Log4j2LevelOverridingExtension LEVEL_OVERRIDE = new Log4j2LevelOverridingExtension(
 *         Level.TRACE,
 *         "io.kroxylicious.proxy.internal",
 *         "io.kroxylicious.testing.integration.client");
 * }</pre>
 */
class Log4j2LevelOverridingExtension implements BeforeAllCallback, AfterAllCallback {

    private final Level level;
    private final List<String> loggerNames;
    private final List<Runnable> cleanupActions = new ArrayList<>();

    Log4j2LevelOverridingExtension(Level level, String... loggerNames) {
        this.level = level;
        this.loggerNames = List.of(loggerNames);
    }

    @Override
    public void beforeAll(ExtensionContext context) {
        LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = loggerContext.getConfiguration();
        loggerNames.forEach(name -> {
            boolean hadOwnConfigEntry = configuration.getLoggerConfig(name).getName().equals(name);
            if (hadOwnConfigEntry) {
                Level previousLevel = LogManager.getLogger(name).getLevel();
                cleanupActions.add(() -> Configurator.setLevel(name, previousLevel));
            }
            else {
                // Configurator.setLevel(name, level) below will create a config entry for a logger that
                // doesn't have one of its own today. Remove it afterwards, rather than merely restoring
                // its level, so the logger goes back to inheriting from its parent.
                cleanupActions.add(() -> {
                    configuration.removeLogger(name);
                    loggerContext.updateLoggers();
                });
            }
            Configurator.setLevel(name, level);
        });
    }

    @Override
    public void afterAll(ExtensionContext context) {
        cleanupActions.forEach(Runnable::run);
    }
}
