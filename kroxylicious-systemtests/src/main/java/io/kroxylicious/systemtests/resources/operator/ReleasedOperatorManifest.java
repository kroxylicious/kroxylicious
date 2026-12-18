/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests.resources.operator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import edu.umd.cs.findbugs.annotations.NonNull;

/**
 * Locates the all-in-one install manifest of a released Kroxylicious Operator version.
 * <p>
 * Uses an explicitly provided local file when given, otherwise downloads the
 * {@code kroxylicious-operator-<version>-install.yaml} asset attached to the GitHub release
 * into the build directory. Downloaded files are reused by subsequent runs.
 */
public final class ReleasedOperatorManifest {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReleasedOperatorManifest.class);
    private static final Duration TIMEOUT = Duration.ofMinutes(2);
    private static final Pattern IMAGE_RELEASE_TAG = Pattern.compile("^[^@]+:(\\d+\\.\\d+\\.\\d+)(@sha256:[a-f0-9]{64})?$");

    private ReleasedOperatorManifest() {
    }

    /**
     * Resolves the install manifest for the given released version.
     *
     * @param version released operator version, e.g. {@code 0.26.0}
     * @param manifestOverride path to a local all-in-one manifest; when blank the release asset is downloaded
     * @param downloadDir directory the release asset is downloaded into
     * @return path to the all-in-one install manifest
     */
    public static Path resolve(@NonNull String version, String manifestOverride, @NonNull Path downloadDir) {
        Objects.requireNonNull(version);
        Objects.requireNonNull(downloadDir);
        if (manifestOverride != null && !manifestOverride.isBlank()) {
            Path override = Path.of(manifestOverride);
            if (!Files.isRegularFile(override)) {
                throw new IllegalStateException("Operator upgrade manifest " + override + " does not exist or is not a file");
            }
            return override;
        }

        Path target = downloadDir.resolve("kroxylicious-operator-" + version + "-install.yaml");
        if (Files.isRegularFile(target)) {
            LOGGER.atInfo().addKeyValue("path", target).log("Reusing previously downloaded operator manifest");
            return target;
        }
        download(URI.create("https://github.com/kroxylicious/kroxylicious/releases/download/v%1$s/kroxylicious-operator-%1$s-install.yaml".formatted(version)),
                target);
        return target;
    }

    /**
     * Extracts the release version from the tag of an operator image reference.
     *
     * @param image image reference, e.g. {@code quay.io/kroxylicious/operator:0.26.0@sha256:...}
     * @return the release version, e.g. {@code 0.26.0}
     */
    public static String versionOf(@NonNull String image) {
        Matcher m = IMAGE_RELEASE_TAG.matcher(Objects.requireNonNull(image));
        if (!m.matches()) {
            throw new IllegalArgumentException("Image " + image + " is not tagged with a release version (expected <repository>:X.Y.Z[@sha256:<digest>])");
        }
        return m.group(1);
    }

    private static void download(URI uri, Path target) {
        LOGGER.atInfo().addKeyValue("requestUrl", uri).addKeyValue("path", target).log("Downloading released operator manifest");
        Path parent = target.toAbsolutePath().getParent();
        if (parent == null) {
            throw new IllegalArgumentException("Operator manifest target " + target + " has no parent directory");
        }
        try (HttpClient client = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(TIMEOUT)
                .build()) {
            Files.createDirectories(parent);
            Path tmp = Files.createTempFile(parent, "operator-manifest", ".yaml.tmp");
            try {
                HttpRequest request = HttpRequest.newBuilder(uri).timeout(TIMEOUT).GET().build();
                HttpResponse<Path> response = client.send(request, HttpResponse.BodyHandlers.ofFile(tmp));
                if (response.statusCode() != 200) {
                    throw new IllegalStateException("Failed to download operator manifest from " + uri + ", HTTP status " + response.statusCode());
                }
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            }
            finally {
                Files.deleteIfExists(tmp);
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to download operator manifest from " + uri, e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while downloading operator manifest from " + uri, e);
        }
    }
}
