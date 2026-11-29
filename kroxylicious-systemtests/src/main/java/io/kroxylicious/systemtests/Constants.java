/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests;

import java.time.Duration;

/**
 * The interface Constants.
 */
public final class Constants {

    private Constants() {
    }

    /**
     * The deployment name for kroxylicous
     */
    public static final String KROXYLICIOUS_OPERATOR_DEPLOYMENT_NAME = "kroxylicious-operator";
    public static final String KROXYLICIOUS_OPERATOR_NAMESPACE = "kroxylicious-operator";
    public static final String KROXYLICIOUS_NAMESPACE = "kroxylicious";
    public static final String KROXYLICIOUS_PROXY_SIMPLE_NAME = "simple";
    public static final String KROXYLICIOUS_INGRESS_CLUSTER_IP = "cluster-ip";
    public static final String KROXYLICIOUS_INGRESS_LOAD_BALANCER = "load-balancer";
    public static final String KROXYLICIOUS_ENCRYPTION_FILTER_NAME = "encryption";
    public static final String KROXYLICIOUS_AUTHORIZATION_FILTER_NAME = "authorization";
    public static final String KROXYLICIOUS_SASL_INSPECTOR_FILTER_NAME = "sasl-inspector";
    public static final String KROXYLICIOUS_ENTITY_ISOLATION_FILTER_NAME = "entity-isolation";
    public static final String KROXYLICIOUS_SASL_TERMINATION_FILTER_NAME = "sasl-termination";
    public static final String KROXYLICIOUS_TLS_CLIENT_CA_CERT = "my-cluster-clients-ca-cert";
    public static final String KROXYLICIOUS_TLS_CA_NAME = "ca.pem";
    public static final String KROXYLICIOUS_OPERATOR_SUBSCRIPTION_NAME = Environment.KROXYLICIOUS_OLM_DEPLOYMENT_NAME + "-v" + Environment.KROXYLICIOUS_OPERATOR_VERSION
            + "-sub";
    public static final String KROXYLICIOUS_ADMIN_USER = "admin";

    /**
     * Strimzi cluster operator deployment name
     */
    public static final String STRIMZI_DEPLOYMENT_NAME = "strimzi-cluster-operator";

    /**
     * The default namespace used for kubernetes deployment
     */
    public static final String KAFKA_DEFAULT_NAMESPACE = "kafka";

    /**
     * The cert-manager namespace for kubernetes deployment
     */
    public static final String CERT_MANAGER_NAMESPACE = "cert-manager";

    /**
     * API versions of Strimzi CustomResources
     */
    public static final String KAFKA_API_VERSION_V1 = "kafka.strimzi.io/v1";

    /**
     * Listener names for Kafka cluster
     */
    public static final String PLAIN_LISTENER_NAME = "plain";
    public static final String ANONYMOUS_LISTENER_NAME = "anonymous";
    public static final String TLS_LISTENER_NAME = "tls";

    public static final String CONSUMER_GROUP_NAME = "my-group";

    /**
     * Strimzi related labels and annotations
     */
    public static final String STRIMZI_DOMAIN = "strimzi.io/";
    /**
     * Strimzi cluster label
     */
    public static final String STRIMZI_CLUSTER_LABEL = STRIMZI_DOMAIN + "cluster";

    /**
     * Global timeout
     */
    public static final Duration GLOBAL_TIMEOUT = Duration.ofMinutes(5);

    /**
     * Poll intervals
     */
    public static final Duration POLL_INTERVAL_FOR_RESOURCE_READINESS = Duration.ofSeconds(2);
    public static final Duration POLL_INTERVAL_FOR_RESOURCE_DELETION = Duration.ofSeconds(1);
    public static final Duration GLOBAL_POLL_INTERVAL = Duration.ofSeconds(1);
    public static final Duration RECONCILIATION_INTERVAL = Duration.ofSeconds(30);
    public static final Duration GLOBAL_POLL_INTERVAL_MEDIUM = Duration.ofSeconds(10);
    public static final Duration GLOBAL_STATUS_TIMEOUT = Duration.ofMinutes(3);

    /**
     * Kubernetes related constants
     */
    public static final String DEPLOYMENT = "Deployment";
    public static final String DEPLOYMENT_TYPE = "deployment-type";
    public static final String CONFIG_MAP = "ConfigMap";
    public static final String JOB = "Job";
    public static final String NAMESPACE = "Namespace";
    public static final String SECRET = "Secret";
    public static final String SERVICE = "Service";
    public static final String STRIMZI_KAFKA_KIND = "Kafka";
    public static final String STRIMZI_KAFKA_NODE_POOL_KIND = "KafkaNodePool";
    public static final String KROXYLICIOUS_KAFKA_PROTOCOL_FILTER_KIND = "KafkaProtocolFilter";
    public static final String KROXYLICIOUS_KAFKA_PROXY_KIND = "KafkaProxy";
    public static final String KROXYLICIOUS_KAFKA_PROXY_INGRESS_KIND = "KafkaProxyIngress";
    public static final String KROXYLICIOUS_KAFKA_SERVICE_KIND = "KafkaService";
    public static final String KROXYLICIOUS_VIRTUAL_KAFKA_CLUSTER_KIND = "VirtualKafkaCluster";

    /**
     * Kubernetes recommended labels (see https://kubernetes.io/docs/concepts/overview/working-with-objects/common-labels/)
     */
    public static final String APP_KUBERNETES_IO_NAME_LABEL = "app.kubernetes.io/name";
    public static final String APP_KUBERNETES_IO_COMPONENT_LABEL = "app.kubernetes.io/component";
    public static final String KROXYLICIOUS_APP_NAME = "kroxylicious";
    public static final String PROXY_COMPONENT = "proxy";

    /**
     * Admission webhook related constants
     */
    public static final String ADMISSION_NAMESPACE = "kroxylicious-webhook";
    public static final String ADMISSION_DEPLOYMENT_NAME = "kroxylicious-webhook";
    public static final String ADMISSION_SERVICE_NAME = "kroxylicious-webhook";
    public static final String ADMISSION_REGISTRATION_NAME = "kroxylicious-sidecar-injector";
    public static final String ADMISSION_TLS_ISSUER_NAME = "kroxylicious-webhook-selfsigned";
    public static final String ADMISSION_TLS_CERT_NAME = "kroxylicious-webhook-cert";

    /**
     * Service type names.
     */
    public static final String LOAD_BALANCER_TYPE = "LoadBalancer";
    public static final String NODE_PORT_TYPE = "NodePort";
    public static final String CLUSTER_IP_TYPE = "ClusterIP";

    /**
     * Test clients image url
     */
    public static final String KCAT_CLIENT_IMAGE = "quay.io/kroxylicious/kcat:1.7.1@sha256:8f16a5fed099931ce1122420b7473efe467ff9841d53680b99db25dd1723d711";
    public static final String PYTHON_CLIENT_IMAGE = "quay.io/kroxylicious/python-kafka-test-client:0.1.3-2.16.0@sha256:aafc0f7c67a60dbf1c2f822c3c4ad72e39339ab03a9680c0cf1a5a4d9c4b92db";
    public static final String KAF_CLIENT_IMAGE = "quay.io/kroxylicious/kaf:v0.2.14@sha256:15c80235aa959e4811b3642e52b53e315bb7515355b236a78c9aba683d87fdc3";

    /**
     * the kubernetes labels used to identify the test kafka clients pods
     */
    public static final String KAFKA_CONSUMER_CLIENT_LABEL = "kafka-consumer-client";
    public static final String KAFKA_PRODUCER_CLIENT_LABEL = "kafka-producer-client";
    public static final String KAFKA_ADMIN_CLIENT_LABEL = "admin-client-cli";
    public static final String KAF_CLIENT_CONFIG_NAME = "kaf-client-config";

    /**
     * Image pull policies
     */
    public static final String PULL_IMAGE_IF_NOT_PRESENT = "IfNotPresent";
    public static final String PULL_IMAGE_ALWAYS = "Always";

    /**
     * Restart policies
     */
    public static final String RESTART_POLICY_ON_FAILURE = "OnFailure";
    public static final String RESTART_POLICY_NEVER = "Never";

    /**
     * Scraper pod labels
     */
    public static final String SCRAPER_LABEL_KEY = "user-test-app";
    public static final String SCRAPER_LABEL_VALUE = "scraper";
    public static final String SCRAPER_NAME = "Scraper";

    /**
     * Path the all the installation files
     */
    public static final String OPERATOR_INSTALL_CRD_GLOB = "*.CustomResourceDefinition.*.yaml";
    public static final String OPERATOR_INSTALL_DEPLOYMENT_GLOB = "*.Deployment.*.yaml";

    /**
     * Auxiliary variables for storing data across our tests
     */
    public static final String DOCKER_REGISTRY_GCR_MIRROR = "mirror.gcr.io";

    /**
     * Architectures
     */
    public static final String ARCHITECTURE_X86 = "x86_64";
    public static final String ARCHITECTURE_AMD64 = "amd64";

    /**
     * Certificates names
     */
    public static final String KEYSTORE_SECRET_NAME = "keystore";
    public static final String TRUSTSTORE_SECRET_NAME = "truststore";
    public static final String KEYSTORE_FILE_NAME = KEYSTORE_SECRET_NAME + ".jks";
    public static final String TRUSTSTORE_FILE_NAME = TRUSTSTORE_SECRET_NAME + ".jks";
    public static final String CREDENTIALS_TEMP_DIR = "/opt/kroxylicious/secure/secret/";
    public static final String KEYSTORE_TEMP_DIR = CREDENTIALS_TEMP_DIR + KEYSTORE_SECRET_NAME + "/";
    public static final String TRUSTSTORE_TEMP_DIR = CREDENTIALS_TEMP_DIR + TRUSTSTORE_SECRET_NAME + "/";
    public static final String KAF_CONFIG_TEMP_DIR = "/tmp/.kaf/";
    public static final String KAF_CONFIG_FILE_NAME = "config";
    /**
     * Directory inside test client containers where extra classpath jars are mounted.
     */
    public static final String TEST_CLIENTS_EXTRA_LIBS_DIR = "/opt/extra-libs";

    /*
     * Kroxylicious annotations
     */
    public static final String CHECKSUM_ANNOTATION = "kroxylicious.io/referent-checksum";

    /*
     * Azure Key Vault. Fixed for any standard public-cloud Azure tenant; these only ever change for a
     * sovereign cloud, so they are constants rather than environment variables.
     */
    public static final String AZURE_KEY_VAULT_HOST = "vault.azure.net";
    public static final String AZURE_OAUTH_ENDPOINT = "https://login.microsoftonline.com";
    public static final String AZURE_KEY_VAULT_SCOPE = "https://vault.azure.net/.default";
}
