/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.fabric8.certmanager.api.model.v1.Certificate;
import io.fabric8.certmanager.api.model.v1.CertificateBuilder;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.LoadBalancerStatus;
import io.fabric8.kubernetes.api.model.Node;
import io.fabric8.kubernetes.api.model.NodeSpec;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceStatus;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.systemtests.installation.kroxylicious.CertManager;
import io.kroxylicious.systemtests.installation.kroxylicious.KroxyliciousOperator;
import io.kroxylicious.systemtests.steps.KroxyliciousSteps;
import io.kroxylicious.systemtests.templates.strimzi.KafkaNodePoolTemplates;
import io.kroxylicious.systemtests.templates.strimzi.KafkaTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousFilterTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaClusterRefTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaProxyIngressTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaProxyTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousVirtualKafkaClusterTemplates;
import io.kroxylicious.systemtests.utils.DeploymentUtils;

import edu.umd.cs.findbugs.annotations.NonNull;

import static io.kroxylicious.systemtests.TestTags.OPERATOR;
import static io.kroxylicious.systemtests.k8s.KubeClusterResource.kubeClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end system test that verifies PROXY protocol support on an AWS NLB LoadBalancer ingress.
 *
 * <p>The test deploys a {@code KafkaProxyIngress} with {@code loadBalancer.proxyProtocol.mode: REQUIRED}
 * and the AWS annotation {@code service.beta.kubernetes.io/aws-load-balancer-proxy-protocol: "*"}.
 * It then verifies that the proxy's {@code ProtocolLoggerFilter} reports a {@code clientAddress}
 * (populated from the PROXY v2 header injected by the NLB) that differs from the {@code peerAddress}
 * (the NLB hop), proving the PROXY protocol header was injected and parsed correctly.
 *
 * <p>DNS wildcard workaround: AWS NLB hostnames do not support wildcard DNS.
 * The test resolves the NLB hostname to its IP and uses <a href="https://nip.io">nip.io</a>
 * ({@code <anything>.<ip>.nip.io} resolves to {@code <ip>}) so that the bootstrap address and all
 * per-broker addresses route to the same NLB without needing wildcard AWS DNS.
 *
 * <p>This test skips automatically on non-AWS clusters (kind, minikube, etc.) by checking that
 * at least one node has an {@code aws://} provider ID.
 *
 * <p>Prerequisites: issue
 * <a href="https://github.com/kroxylicious/kroxylicious/issues/5461">#5461</a>
 * (port name length) must be fixed before this test can pass.
 */
@Tag(OPERATOR)
class ProxyProtocolAwsST extends AbstractSystemTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(ProxyProtocolAwsST.class);

    private static final String CLUSTER_NAME = "pp-aws";
    private static final int KAFKA_REPLICAS = 1;
    private static final String TOPIC_NAME = "proxy-protocol-test";
    private static final String MESSAGE = "hello-proxy-protocol";
    private static final String PROTOCOL_LOGGER_FILTER_NAME = "protocol-logger";
    private static final String CERT_SECRET_NAME = "server-certificate";
    private static final String PROTOCOL_LOGGER_CLASS = "io.kroxylicious.filter.protocollogger.ProtocolLoggerFilter";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static KroxyliciousOperator kroxyliciousOperator;
    private static CertManager certManager;

    @BeforeAll
    void setupBefore() {
        assumeThat(isAwsCluster())
                .as("At least one node must have an aws:// providerID for the AWS NLB PROXY protocol test")
                .isTrue();

        resourceManager.createOrUpdateResourceFromBuilderWithWait(
                KafkaNodePoolTemplates.poolWithDualRoleAndPersistentStorage(Constants.KAFKA_DEFAULT_NAMESPACE, CLUSTER_NAME, KAFKA_REPLICAS),
                KafkaTemplates.defaultKafka(Constants.KAFKA_DEFAULT_NAMESPACE, CLUSTER_NAME, KAFKA_REPLICAS));

        kroxyliciousOperator = new KroxyliciousOperator(Constants.KROXYLICIOUS_OPERATOR_NAMESPACE);
        kroxyliciousOperator.deploy();

        certManager = new CertManager();
        certManager.deploy();
    }

    @AfterAll
    void globalTeardown() {
        if (kroxyliciousOperator != null) {
            kroxyliciousOperator.delete();
        }
        if (certManager != null) {
            certManager.delete();
        }
    }

    @Test
    void proxyProtocolHeaderSurfacesClientIp(String namespace) throws UnknownHostException {

        // ── Phase 1: create all resources with placeholder addresses ──────────────────────────
        // The operator requires VirtualKafkaCluster to exist before it creates the LB Service,
        // so all CRs are deployed now with placeholder hostnames. The Certificate is also created
        // now so its Secret exists when the operator first reconciles the VKC.

        var issuer = certManager.issuer(namespace);
        var certificate = certManager.certFor(namespace, "placeholder.invalid", "placeholder.invalid");
        resourceManager.createOrUpdateResourceFromBuilderWithWait(issuer, certificate);

        var protocolFilter = KroxyliciousFilterTemplates
                .kroxyliciousProtocolLoggerFilter(namespace, PROTOCOL_LOGGER_FILTER_NAME);
        var kafkaProxy = KroxyliciousKafkaProxyTemplates.defaultKafkaProxyCR(KAFKA_REPLICAS);
        var kafkaService = KroxyliciousKafkaClusterRefTemplates.defaultKafkaClusterRefCR(CLUSTER_NAME);
        var ingress = KroxyliciousKafkaProxyIngressTemplates
                .loadBalancerWithProxyProtocolAndAwsAnnotation(
                        "placeholder.invalid",
                        "broker-$(nodeId).placeholder.invalid");

        // Filters are attached to the VirtualKafkaCluster, not the KafkaProxy.
        // VirtualKafkaCluster also references the "server-certificate" Secret for TLS.
        var virtualCluster = KroxyliciousVirtualKafkaClusterTemplates
                .virtualKafkaClusterWithFilterCR(CLUSTER_NAME, Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER,
                        List.of(PROTOCOL_LOGGER_FILTER_NAME))
                .editSpec()
                    .editIngress(0)
                        .withNewTls()
                            .withNewCertificateRef()
                                .withName(CERT_SECRET_NAME)
                                .withKind("Secret")
                            .endCertificateRef()
                        .endTls()
                    .endIngress()
                .endSpec();

        resourceManager.createOrUpdateResourceFromBuilderWithWait(
                protocolFilter, kafkaProxy, kafkaService, ingress, virtualCluster);

        // Enable structured JSON logging and DEBUG level on the proxy Deployment so
        // ProtocolLoggerFilter output is parseable from pod logs.
        patchProxyDeploymentForJsonLogging(namespace, Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME);

        // ── Phase 2: resolve NLB hostname, derive nip.io addresses, update resources ──────────
        // AWS NLB hostnames do not support wildcard DNS. We resolve the NLB hostname to its IP
        // and use nip.io: <anything>.<ip>.nip.io resolves to <ip>, giving resolvable addresses
        // for both bootstrap and all per-broker connections without wildcard AWS DNS.

        String nlbHostname = awaitNlbHostname(namespace, Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER);
        String nlbIp = InetAddress.getByName(nlbHostname).getHostAddress();
        String nipIoBase = nlbIp + ".nip.io";
        LOGGER.info("NLB hostname {} resolved to {}; using nip.io base {}", nlbHostname, nlbIp, nipIoBase);

        // Update Certificate CR with real nip.io dnsNames; cert-manager reissues into the same Secret.
        // Wildcard *.<nipIoBase> covers both the bootstrap and all per-broker addresses.
        kubeClient().getClient()
                .resources(Certificate.class)
                .inNamespace(namespace)
                .withName(CERT_SECRET_NAME)
                .edit(cert -> new CertificateBuilder(cert)
                        .editSpec()
                            .withCommonName(nipIoBase)
                            .withDnsNames(nipIoBase, "*." + nipIoBase)
                        .endSpec()
                        .build());

        await().atMost(Duration.ofMinutes(2))
                .until(() -> kubeClient().getClient()
                        .resources(Certificate.class)
                        .inNamespace(namespace)
                        .withName(CERT_SECRET_NAME)
                        .get()
                        .getStatus()
                        .getConditions()
                        .stream()
                        .anyMatch(c -> "Ready".equals(c.getType()) && "True".equals(c.getStatus())));

        // Patch KafkaProxyIngress with real nip.io addresses; operator reconciles VKC status.
        var freshIngress = kubeClient().getClient()
                .resources(KafkaProxyIngress.class)
                .inNamespace(namespace)
                .withName(Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER)
                .get();
        kubeClient().getClient()
                .resources(KafkaProxyIngress.class)
                .inNamespace(namespace)
                .withName(Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER)
                .edit(ignored -> new KafkaProxyIngressBuilder(freshIngress)
                        .editSpec()
                            .editLoadBalancer()
                                .withBootstrapAddress(nipIoBase)
                                .withAdvertisedBrokerAddressPattern("broker-$(nodeId)." + nipIoBase)
                            .endLoadBalancer()
                        .endSpec()
                        .build());

        // The operator detects the updated Secret (reissued cert) and triggers a Deployment rollout.
        awaitDnsResolution(nipIoBase);
        DeploymentUtils.waitForDeploymentReady(namespace, Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME);

        // ── Phase 3: send a message and verify PROXY protocol header was parsed ───────────────
        // The cert's SANs now include nipIoBase and *.<nipIoBase>, so hostname verification passes.

        // Port 9083 is the default client-facing port for LoadBalancer ingress.
        List<EnvVar> tlsEnvVars = KroxyliciousSteps.clientTlsEnvVars(CERT_SECRET_NAME);
        KroxyliciousSteps.produceMessages(namespace, TOPIC_NAME, nipIoBase + ":9083", MESSAGE, 1, tlsEnvVars);

        List<JsonNode> requestHeaders = getRequestHeaders(namespace);

        assertThat(requestHeaders)
                .as("ProtocolLoggerFilter must have logged at least one request header")
                .isNotEmpty();

        var jsonNode = requestHeaders.get(0);
        String clientAddress = jsonNode.path("clientAddress").asText();
        String peerAddress = jsonNode.path("peerAddress").asText();

        assertThat(clientAddress)
                .as("clientAddress (from PROXY v2 header) must be non-empty")
                .isNotEmpty()
                .as("clientAddress (real client IP from PROXY header) must differ from peerAddress (NLB hop)")
                .isNotEqualTo(peerAddress);
    }

    @NonNull
    private List<JsonNode> getRequestHeaders(String namespace) {
        String podName = KroxyliciousSteps.getProxyPods(namespace)
                .get(0).getMetadata().getName();
        String rawLogs = kubeClient(namespace).logsInSpecificNamespace(namespace, podName);

        return rawLogs.lines()
                .filter(line -> line.startsWith("{"))
                .map(line -> {
                    try {
                        return OBJECT_MAPPER.readTree(line);
                    }
                    catch (JsonProcessingException e) {
                        return null;
                    }
                })
                .filter(Objects::nonNull)
                .filter(n -> PROTOCOL_LOGGER_CLASS.equals(n.path("logger_name").asText()))
                .filter(n -> "request".equals(n.path("mdc").path("direction").asText()))
                .map(n -> {
                    try {
                        return OBJECT_MAPPER.readTree(n.path("message").asText()).path("header");
                    }
                    catch (JsonProcessingException e) {
                        return null;
                    }
                })
                .filter(Objects::nonNull)
                .toList();
    }

    private static boolean isAwsCluster() {
        return kubeClient().getClient().nodes().list().getItems().stream()
                .map(Node::getSpec)
                .filter(Objects::nonNull)
                .map(NodeSpec::getProviderID)
                .filter(Objects::nonNull)
                .anyMatch(id -> id.startsWith("aws://"));
    }

    private static void patchProxyDeploymentForJsonLogging(String namespace, String deploymentName) {
        await().atMost(Duration.ofMinutes(2))
                .until(() -> kubeClient().getClient().apps().deployments()
                        .inNamespace(namespace).withName(deploymentName).get() != null);

        Deployment current = kubeClient().getClient().apps().deployments()
                .inNamespace(namespace).withName(deploymentName).get();

        Deployment modified = new DeploymentBuilder(current)
                .editSpec().editTemplate().editSpec().editFirstContainer()
                    .addAllToEnv(List.of(
                            new EnvVarBuilder()
                                    .withName("KROXYLICIOUS_LOG_FORMAT").withValue("json").build(),
                            new EnvVarBuilder()
                                    .withName("KROXYLICIOUS_APP_LOG_LEVEL").withValue("DEBUG").build()))
                .endContainer().endSpec().endTemplate().endSpec()
                .build();

        kubeClient().getClient().apps().deployments()
                .inNamespace(namespace).withName(deploymentName)
                .edit(ignored -> modified);

        DeploymentUtils.waitForDeploymentReady(namespace, deploymentName);
    }

    private static String awaitNlbHostname(String namespace, String serviceName) {
        return await()
                .atMost(Duration.ofMinutes(5))
                .pollInterval(Duration.ofSeconds(15))
                .until(
                        () -> Optional.ofNullable(kubeClient().getClient().services()
                                .inNamespace(namespace).withName(serviceName).get())
                                .map(Service::getStatus)
                                .map(ServiceStatus::getLoadBalancer)
                                .map(LoadBalancerStatus::getIngress)
                                .filter(list -> !list.isEmpty())
                                .map(list -> list.get(0).getHostname())
                                .filter(h -> h != null && !h.isBlank()),
                        Optional::isPresent)
                .orElseThrow();
    }

    private static void awaitDnsResolution(String hostname) {
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(10))
                .until(() -> {
                    try {
                        InetAddress.getByName(hostname);
                        return true;
                    }
                    catch (UnknownHostException e) {
                        return false;
                    }
                });
    }
}
