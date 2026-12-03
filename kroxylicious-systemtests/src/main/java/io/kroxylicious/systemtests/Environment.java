/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Properties;

import io.skodjob.kubetest4j.enums.InstallType;
import io.skodjob.kubetest4j.environment.TestEnvironmentVariables;

import io.kroxylicious.systemtests.resources.operator.AllInOneYamlManifestProvider;
import io.kroxylicious.systemtests.resources.operator.DirectoryManifestProvider;
import io.kroxylicious.systemtests.resources.operator.ManifestProvider;

/**
 * The type Environment.
 */
public class Environment {

    private Environment() {
    }

    private static final TestEnvironmentVariables ENVIRONMENT_VARIABLES = new TestEnvironmentVariables();

    // ---------------------------------------
    // Env variables initialization
    // ---------------------------------------
    private static final String INSTALL_TYPE_ENV = "CLUSTER_OPERATOR_INSTALL_TYPE";
    public static final InstallType INSTALL_TYPE = ENVIRONMENT_VARIABLES.getOrDefault(INSTALL_TYPE_ENV, InstallType::fromString, InstallType.Yaml);

    /**
     * Env. variables names
     */
    private static final String KAFKA_VERSION_ENV = "KAFKA_VERSION";
    private static final String KROXYLICIOUS_OPERATOR_IMAGE_ENV = "KROXYLICIOUS_OPERATOR_IMAGE_NAME";
    private static final String KROXYLICIOUS_OPERATOR_ORG_ENV = "KROXYLICIOUS_OPERATOR_ORG";
    private static final String KROXYLICIOUS_OPERATOR_REGISTRY_ENV = "KROXYLICIOUS_OPERATOR_REGISTRY";
    private static final String KROXYLICIOUS_OPERATOR_VERSION_ENV = "KROXYLICIOUS_OPERATOR_VERSION";
    public static final String SKIP_TEARDOWN_ENV = "SKIP_TEARDOWN";
    private static final String CONTAINER_CONFIG_PATH_ENV = "CONTAINER_CONFIG_PATH";
    private static final String SKIP_STRIMZI_INSTALL_ENV = "SKIP_STRIMZI_INSTALL";
    private static final String KAFKA_CLIENT_ENV = "KAFKA_CLIENT";
    private static final String STRIMZI_VERSION_ENV = "STRIMZI_VERSION";
    private static final String STRIMZI_NAMESPACE_ENV = "STRIMZI_NAMESPACE";
    private static final String CLUSTER_DUMP_DIR_ENV = "CLUSTER_DUMP_DIR";
    private static final String AWS_ACCESS_KEY_ID_ENV = "AWS_ACCESS_KEY_ID";
    private static final String AWS_SECRET_ACCESS_KEY_ENV = "AWS_SECRET_ACCESS_KEY";
    private static final String USE_CLOUD_KMS_ENV = "USE_CLOUD_KMS";
    private static final String AWS_KROXYLICIOUS_ACCESS_KEY_ID_ENV = "AWS_KROXYLICIOUS_ACCESS_KEY_ID";
    private static final String AWS_KROXYLICIOUS_SECRET_ACCESS_KEY_ENV = "AWS_KROXYLICIOUS_SECRET_ACCESS_KEY";
    private static final String AWS_REGION_ENV = "AWS_REGION";
    private static final String AZURE_TENANT_ID_ENV = "AZURE_TENANT_ID";
    private static final String AZURE_CLIENT_ID_ENV = "AZURE_CLIENT_ID";
    private static final String AZURE_CLIENT_SECRET_ENV = "AZURE_CLIENT_SECRET";
    private static final String AZURE_KEY_VAULT_NAME_ENV = "AZURE_KEY_VAULT_NAME";
    private static final String KROXYLICIOUS_OPERATOR_BUNDLE_IMAGE_ENV = "KROXYLICIOUS_OPERATOR_BUNDLE_IMAGE";
    private static final String TEST_CLIENTS_IMAGE_ENV = "TEST_CLIENTS_IMAGE";
    private static final String TEST_CLIENTS_JOSE4J_IMAGE_ENV = "TEST_CLIENTS_JOSE4J_IMAGE";
    private static final String OLM_OPERATOR_CHANNEL_ENV = "OLM_OPERATOR_CHANNEL";
    private static final String CATALOG_SOURCE_NAME_ENV = "CATALOG_SOURCE_NAME";
    private static final String CATALOG_NAMESPACE_ENV = "CATALOG_NAMESPACE";
    private static final String KROXYLICIOUS_OLM_DEPLOYMENT_NAME_ENV = "KROXYLICIOUS_OLM_DEPLOYMENT_NAME";
    private static final String SYNC_RESOURCES_DELETION_ENV = "SYNC_RESOURCES_DELETION";
    private static final String TEST_CLIENTS_PULL_SECRET_ENV = "TEST_CLIENTS_PULL_SECRET";
    private static final String ARCHITECTURE_ENV = "ARCHITECTURE";
    private static final String KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE_ENV = "KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE";
    private static final String KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE_ENV = "KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE";
    private static final String KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST_ENV = "KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST";
    private static final String KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE_ENV = "KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE";
    private static final String CURL_IMAGE_ENV = "CURL_IMAGE";

    /**
     * The kafka version default value
     */
    private static final String KAFKA_VERSION_DEFAULT;

    static {
        KAFKA_VERSION_DEFAULT = determineKafkaVersion();
    }

    /**
     * The kroxy version default value
     */
    private static final String KROXYLICIOUS_VERSION_DEFAULT;

    static {
        KROXYLICIOUS_VERSION_DEFAULT = determineKroxyliciousVersion();
    }

    /**
     * The kafka version default value
     */
    private static final String STRIMZI_VERSION_DEFAULT;

    static {
        STRIMZI_VERSION_DEFAULT = determineStrimziVersion();
    }

    /**
     * The default value for skipping the teardown locally.
     */
    private static final boolean SKIP_TEARDOWN_DEFAULT = false;
    private static final String CONTAINER_CONFIG_PATH_DEFAULT = System.getProperty("user.home") + "/.docker/config.json";
    private static final boolean SKIP_STRIMZI_INSTALL_DEFAULT = false;
    private static final String KAFKA_CLIENT_DEFAULT = "strimzi_test_client";
    private static final String USER_DIR = System.getProperty("user.dir");
    private static final String CLUSTER_DUMP_DIR_DEFAULT = USER_DIR + "/target/logs/";
    public static final String AWS_ACCESS_KEY_ID_DEFAULT = "test";
    private static final String AWS_SECRET_ACCESS_KEY_DEFAULT = "test";
    private static final String USE_CLOUD_KMS_DEFAULT = "false";
    public static final String AWS_KROXYLICIOUS_ACCESS_KEY_ID_DEFAULT = AWS_ACCESS_KEY_ID_DEFAULT;
    private static final String AWS_KROXYLICIOUS_SECRET_ACCESS_KEY_DEFAULT = AWS_SECRET_ACCESS_KEY_DEFAULT;
    public static final String AWS_REGION_DEFAULT = "us-east-2";
    private static final String AZURE_KEY_VAULT_NAME_DEFAULT = "kroxylicious-key-vault";
    private static final String TEST_CLIENTS_IMAGE_DEFAULT = "quay.io/strimzi-test-clients/test-clients:0.15.0-kafka-" + KAFKA_VERSION_DEFAULT;
    /**
     * Latest released operator image, the starting point of the operator upgrade tests. Kept up to date by Renovate.
     */
    private static final String KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE_DEFAULT = "quay.io/kroxylicious/operator:0.26.0@sha256:b5e925cc99d10daceeed2087f47d22e9eb6aec8f19dcdc7f1c01e15250322211";
    /**
     * Image holding only {@code /jose4j.jar}, built by the jose4j.yaml GitHub workflow. It is mounted as an image
     * volume onto the classpath of the JVM test client by tests using OAUTHBEARER, because Kafka 4.1+ clients eagerly
     * load jose4j during OAUTHBEARER login but kafka-clients doesn't declare it as a runtime dependency (KAFKA-20184)
     * and the upstream Strimzi test-clients image doesn't bundle it. Kept up to date by Renovate as new image tags are
     * published.
     */
    private static final String TEST_CLIENTS_JOSE4J_IMAGE_DEFAULT = "quay.io/kroxylicious/jose4j:0.9.7@sha256:8f7bcc7a5b4bd6b9c1995d09e971f02887484f2ba446b9b481b42a64a57d5121";
    private static final String OLM_OPERATOR_CHANNEL_DEFAULT = "alpha";
    private static final String CATALOG_SOURCE_NAME_DEFAULT = "kroxylicious-source";
    private static final String KROXYLICIOUS_OLM_DEPLOYMENT_NAME_DEFAULT = "kroxylicious-operator";
    private static final String CATALOG_NAMESPACE_DEFAULT = "openshift-marketplace";
    private static final boolean SYNC_RESOURCES_DELETION_DEFAULT = false;
    private static final String ARCHITECTURE_DEFAULT = System.getProperty("os.arch");
    private static final String KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE_DEFAULT = USER_DIR + "/target/kroxylicious-operator/install";
    private static final String KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE_DEFAULT = USER_DIR + "/target/kroxylicious-admission/install";
    public static final String CURL_IMAGE_DEFAULT = Constants.DOCKER_REGISTRY_GCR_MIRROR
            + "/curlimages/curl:8.23.0@sha256:3fb7e13e5d179a845c97d78204f3f1064d1907037f26a3ebf91710571151fd93";

    public static final String KAFKA_VERSION = ENVIRONMENT_VARIABLES.getOrDefault(KAFKA_VERSION_ENV, KAFKA_VERSION_DEFAULT);
    public static final String KROXYLICIOUS_OPERATOR_VERSION = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_VERSION_ENV, KROXYLICIOUS_VERSION_DEFAULT);

    /**
     * The url where kroxylicious image lives to be downloaded.
     */
    private static final String KROXYLICIOUS_OPERATOR_IMAGE_REPO_DEFAULT = "quay.io/kroxylicious/operator";

    /**
     * SKIP_TEARDOWN env variable assignment.
     */
    public static final boolean SKIP_TEARDOWN = ENVIRONMENT_VARIABLES.getOrDefault(SKIP_TEARDOWN_ENV, Boolean::parseBoolean, SKIP_TEARDOWN_DEFAULT);
    public static final String KROXYLICIOUS_OPERATOR_IMAGE_DEFAULT = KROXYLICIOUS_OPERATOR_IMAGE_REPO_DEFAULT.split("/", -1)[2];

    /**
     * Source of the operator manifest. This can either be an all-in-one yaml file, or a directory containing many yaml files.
     */
    public static final String KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE_ENV,
            KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE_DEFAULT);
    /**
     * Source of the admission manifest. This can either be an all-in-one yaml file, or a directory containing many yaml files.
     */
    public static final String KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE_ENV,
            KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE_DEFAULT);
    /**
     * Released operator image that the upgrade tests install before upgrading to the version under test. Its tag
     * identifies the release whose install manifest is used.
     */
    public static final String KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE_ENV,
            KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE_DEFAULT);
    /**
     * Optional all-in-one yaml file of the operator version the upgrade tests start from. When empty, the
     * {@code kroxylicious-operator-<version>-install.yaml} asset of the GitHub release matching the tag of
     * {@link #KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE} is downloaded.
     */
    public static final String KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST_ENV, "");
    public static final String KROXYLICIOUS_OPERATOR_ORG_DEFAULT = KROXYLICIOUS_OPERATOR_IMAGE_REPO_DEFAULT.split("/", -1)[1];
    public static final String KROXYLICIOUS_OPERATOR_REGISTRY_DEFAULT = KROXYLICIOUS_OPERATOR_IMAGE_REPO_DEFAULT.split("/", -1)[0];

    public static final String CONTAINER_CONFIG_PATH = ENVIRONMENT_VARIABLES.getOrDefault(CONTAINER_CONFIG_PATH_ENV, CONTAINER_CONFIG_PATH_DEFAULT);

    public static final boolean SKIP_STRIMZI_INSTALL = ENVIRONMENT_VARIABLES.getOrDefault(SKIP_STRIMZI_INSTALL_ENV, Boolean::parseBoolean, SKIP_STRIMZI_INSTALL_DEFAULT);

    public static final String KAFKA_CLIENT = ENVIRONMENT_VARIABLES.getOrDefault(KAFKA_CLIENT_ENV, KAFKA_CLIENT_DEFAULT);

    public static final String STRIMZI_VERSION = ENVIRONMENT_VARIABLES.getOrDefault(STRIMZI_VERSION_ENV, STRIMZI_VERSION_DEFAULT);

    public static final String CLUSTER_DUMP_DIR = ENVIRONMENT_VARIABLES.getOrDefault(CLUSTER_DUMP_DIR_ENV, CLUSTER_DUMP_DIR_DEFAULT);

    public static final String STRIMZI_NAMESPACE = ENVIRONMENT_VARIABLES.getOrDefault(STRIMZI_NAMESPACE_ENV, Constants.KAFKA_DEFAULT_NAMESPACE);

    public static final String AWS_ACCESS_KEY_ID = ENVIRONMENT_VARIABLES.getOrDefault(AWS_ACCESS_KEY_ID_ENV, AWS_ACCESS_KEY_ID_DEFAULT);

    public static final String AWS_SECRET_ACCESS_KEY = ENVIRONMENT_VARIABLES.getOrDefault(AWS_SECRET_ACCESS_KEY_ENV, AWS_SECRET_ACCESS_KEY_DEFAULT);

    public static final String USE_CLOUD_KMS = ENVIRONMENT_VARIABLES.getOrDefault(USE_CLOUD_KMS_ENV, USE_CLOUD_KMS_DEFAULT);

    public static final String AWS_KROXYLICIOUS_ACCESS_KEY_ID = ENVIRONMENT_VARIABLES.getOrDefault(AWS_KROXYLICIOUS_ACCESS_KEY_ID_ENV,
            AWS_KROXYLICIOUS_ACCESS_KEY_ID_DEFAULT);

    public static final String AWS_KROXYLICIOUS_SECRET_ACCESS_KEY = ENVIRONMENT_VARIABLES.getOrDefault(AWS_KROXYLICIOUS_SECRET_ACCESS_KEY_ENV,
            AWS_KROXYLICIOUS_SECRET_ACCESS_KEY_DEFAULT);

    public static final String AWS_REGION = ENVIRONMENT_VARIABLES.getOrDefault(AWS_REGION_ENV, AWS_REGION_DEFAULT);

    public static final String AZURE_TENANT_ID = ENVIRONMENT_VARIABLES.getOrDefault(AZURE_TENANT_ID_ENV, "");
    public static final String AZURE_CLIENT_ID = ENVIRONMENT_VARIABLES.getOrDefault(AZURE_CLIENT_ID_ENV, "");
    public static final String AZURE_CLIENT_SECRET = ENVIRONMENT_VARIABLES.getOrDefault(AZURE_CLIENT_SECRET_ENV, "");
    public static final String AZURE_KEY_VAULT_NAME = ENVIRONMENT_VARIABLES.getOrDefault(AZURE_KEY_VAULT_NAME_ENV, AZURE_KEY_VAULT_NAME_DEFAULT);

    public static final String KROXYLICIOUS_OPERATOR_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_IMAGE_ENV, KROXYLICIOUS_OPERATOR_IMAGE_DEFAULT);
    public static final String KROXYLICIOUS_OPERATOR_ORG = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_ORG_ENV, KROXYLICIOUS_OPERATOR_ORG_DEFAULT);
    public static final String KROXYLICIOUS_OPERATOR_REGISTRY = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_REGISTRY_ENV,
            KROXYLICIOUS_OPERATOR_REGISTRY_DEFAULT);
    public static final String KROXYLICIOUS_OPERATOR_BUNDLE_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OPERATOR_BUNDLE_IMAGE_ENV, "");

    public static final String TEST_CLIENTS_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(TEST_CLIENTS_IMAGE_ENV, TEST_CLIENTS_IMAGE_DEFAULT);
    public static final String TEST_CLIENTS_JOSE4J_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(TEST_CLIENTS_JOSE4J_IMAGE_ENV, TEST_CLIENTS_JOSE4J_IMAGE_DEFAULT);
    public static final String TEST_CLIENTS_PULL_SECRET = ENVIRONMENT_VARIABLES.getOrDefault(TEST_CLIENTS_PULL_SECRET_ENV, "");
    public static final String OLM_OPERATOR_CHANNEL = ENVIRONMENT_VARIABLES.getOrDefault(OLM_OPERATOR_CHANNEL_ENV, OLM_OPERATOR_CHANNEL_DEFAULT);
    public static final String CATALOG_SOURCE_NAME = ENVIRONMENT_VARIABLES.getOrDefault(CATALOG_SOURCE_NAME_ENV, CATALOG_SOURCE_NAME_DEFAULT);
    public static final String CATALOG_NAMESPACE = ENVIRONMENT_VARIABLES.getOrDefault(CATALOG_NAMESPACE_ENV, CATALOG_NAMESPACE_DEFAULT);
    public static final String KROXYLICIOUS_OLM_DEPLOYMENT_NAME = ENVIRONMENT_VARIABLES.getOrDefault(KROXYLICIOUS_OLM_DEPLOYMENT_NAME_ENV,
            KROXYLICIOUS_OLM_DEPLOYMENT_NAME_DEFAULT);
    public static final boolean SYNC_RESOURCES_DELETION = ENVIRONMENT_VARIABLES.getOrDefault(SYNC_RESOURCES_DELETION_ENV, Boolean::parseBoolean,
            SYNC_RESOURCES_DELETION_DEFAULT);
    public static final String ARCHITECTURE = ENVIRONMENT_VARIABLES.getOrDefault(ARCHITECTURE_ENV, ARCHITECTURE_DEFAULT);
    public static final String CURL_IMAGE = ENVIRONMENT_VARIABLES.getOrDefault(CURL_IMAGE_ENV, CURL_IMAGE_DEFAULT);

    private static String readMetadataProperty(String property) {
        var p = new Properties();
        var metadataProps = "/metadata.properties";
        try (var stream = Environment.class.getResourceAsStream(metadataProps)) {
            Objects.requireNonNull(stream, metadataProps + " is not present on the classpath");
            p.load(stream);
            String version = p.getProperty(property);
            if (version == null) {
                throw new IllegalStateException(property + " key absent in " + metadataProps);
            }
            else if (version.startsWith("$")) {
                throw new IllegalStateException(
                        "likely unexpanded property reference found in '" + version + "', check Maven filtering configuration of resource " + metadataProps);
            }
            return version;
        }
        catch (IOException e) {
            throw new UncheckedIOException("error while streaming " + metadataProps, e);
        }
    }

    private static String determineKroxyliciousVersion() {
        return readMetadataProperty("kroxylicious.version");
    }

    private static String determineKafkaVersion() {
        return readMetadataProperty("kafka.version");
    }

    private static String determineStrimziVersion() {
        return readMetadataProperty("strimzi.version");
    }

    public static ManifestProvider createOperatorManifestProvider() {
        return getManifestProvider(Path.of(KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE));
    }

    public static ManifestProvider createAdmissionManifestProvider() {
        return getManifestProvider(Path.of(KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE));
    }

    private static ManifestProvider getManifestProvider(Path source) {
        var file = source.toFile();
        if (file.exists() && file.isFile() && file.getName().endsWith(".yaml")) {
            return new AllInOneYamlManifestProvider(source);
        }
        else if (file.exists() && file.isDirectory()) {
            return new DirectoryManifestProvider(source);
        }
        else {
            throw new IllegalStateException("Unexpected manifest source file %s. The source may not exist or be of an unsuitable type".formatted(file));
        }
    }
}
