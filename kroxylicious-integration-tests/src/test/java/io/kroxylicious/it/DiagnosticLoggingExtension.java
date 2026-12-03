/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.it;

import java.util.List;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Temporarily raises logging for the client-connection-setup code path to TRACE for the duration of
 * the annotated test class. Combined with {@code LogSquelcherExtension}, the extra detail is captured
 * but only emitted if a test in the class actually fails, so it stays out of normal CI output.
 * <p>
 * Intended as a diagnostic aid for the sporadic PROXY protocol connection-setup flake tracked at
 * <a href="https://github.com/kroxylicious/kroxylicious/issues/5348">#5348</a>.
 */
class DiagnosticLoggingExtension implements BeforeAllCallback, AfterAllCallback {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(DiagnosticLoggingExtension.class);

    private static final List<String> LOGGERS = List.of(
            "io.kroxylicious.proxy.internal",
            "io.kroxylicious.testing.integration.client");

    @Override
    public void beforeAll(ExtensionContext context) {
        var store = context.getStore(NAMESPACE);
        LOGGERS.forEach(name -> {
            store.put(name, LogManager.getLogger(name).getLevel());
            Configurator.setLevel(name, Level.TRACE);
        });
    }

    @Override
    public void afterAll(ExtensionContext context) {
        var store = context.getStore(NAMESPACE);
        LOGGERS.forEach(name -> {
            var previousLevel = store.get(name, Level.class);
            if (previousLevel != null) {
                Configurator.setLevel(name, previousLevel);
            }
        });
    }
}
