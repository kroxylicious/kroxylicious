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

import org.awaitility.core.ConditionTimeoutException;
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
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.systemtests.installation.kroxylicious.CertManager;
import io.kroxylicious.systemtests.installation.kroxylicious.KroxyliciousOperator;
import io.kroxylicious.systemtests.steps.KroxyliciousSteps;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousFilterTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaClusterRefTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaProxyIngressTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousKafkaProxyTemplates;
import io.kroxylicious.systemtests.templates.kroxylicious.KroxyliciousVirtualKafkaClusterTemplates;
import io.kroxylicious.systemtests.templates.strimzi.KafkaNodePoolTemplates;
import io.kroxylicious.systemtests.templates.strimzi.KafkaTemplates;
import io.kroxylicious.systemtests.utils.DeploymentUtils;

import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;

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
 * <p><strong>Requirements to actually run this test:</strong>
 * <ul>
 *     <li>An AWS cluster with a working AWS Load Balancer Controller able to provision an NLB for
 *     a {@code LoadBalancer} Service.</li>
 *     <li>If the provisioned NLB is internal, the test runner itself needs network access to resolve
 *     its {@code internal-*.elb.*} hostname - e.g. a bastion, VPN, or a runner inside the cluster's VPC.
 *     An internet-facing NLB has no such requirement.</li>
 * </ul>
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
    void proxyProtocolHeaderSurfacesClientIp(String namespace) {
        String checksumBeforeNlbUpdate = createResourcesWithPlaceholderAddresses(namespace);
        String virtualClusterNipIoBase = updateResourcesWithRealNlbAddresses(namespace, checksumBeforeNlbUpdate);
        verifyProxyProtocolHeaderInjected(namespace, virtualClusterNipIoBase);
    }

    /**
     * Phase 1: creates all resources with placeholder addresses. The operator requires the
     * VirtualKafkaCluster to exist before it creates the LB Service, so all CRs are deployed now
     * with placeholder hostnames. The Certificate is also created now so its Secret exists when
     * the operator first reconciles the VKC.
     *
     * @return the proxy Deployment's referent-checksum annotation value as it stands once this
     *         phase's resources are up, to be compared against later once the real NLB addresses
     *         have been applied
     */
    private String createResourcesWithPlaceholderAddresses(String namespace) {
        var issuer = certManager.issuer(namespace);
        var certificate = certManager.certFor(namespace, CLUSTER_NAME + ".placeholder.invalid", CLUSTER_NAME + ".placeholder.invalid");
        resourceManager.createOrUpdateResourceFromBuilderWithWait(issuer, certificate);

        var protocolFilter = KroxyliciousFilterTemplates
                .kroxyliciousProtocolLoggerFilter(namespace, PROTOCOL_LOGGER_FILTER_NAME);
        // @formatter:off
        var kafkaProxy = KroxyliciousKafkaProxyTemplates.defaultKafkaProxyCR(KAFKA_REPLICAS)
                .editMetadata()
                    .withNamespace(namespace)
                .endMetadata();
        var kafkaService = KroxyliciousKafkaClusterRefTemplates.defaultKafkaClusterRefCR(CLUSTER_NAME)
                .editMetadata()
                    .withNamespace(namespace)
                .endMetadata();
        var ingress = KroxyliciousKafkaProxyIngressTemplates
                .loadBalancerWithProxyProtocolAndAwsAnnotation(
                        "$(virtualClusterName).placeholder.invalid",
                        "broker-$(nodeId).$(virtualClusterName).placeholder.invalid")
                .editMetadata()
                    .withNamespace(namespace)
                .endMetadata();

        // Filters are attached to the VirtualKafkaCluster, not the KafkaProxy.
        // VirtualKafkaCluster also references the "server-certificate" Secret for TLS.
        var virtualCluster = KroxyliciousVirtualKafkaClusterTemplates
                .virtualKafkaClusterWithFilterCR(CLUSTER_NAME, Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER,
                        List.of(PROTOCOL_LOGGER_FILTER_NAME))
                .editMetadata()
                    .withNamespace(namespace)
                .endMetadata()
                .editSpec()
                    .editFirstIngress()
                        .withNewTls()
                            .withNewCertificateRef()
                                .withName(CERT_SECRET_NAME)
                                .withKind("Secret")
                            .endCertificateRef()
                        .endTls()
                    .endIngress()
                .endSpec();
        // @formatter:on

        resourceManager.createOrUpdateResourceFromBuilderWithWait(
                protocolFilter, kafkaProxy, kafkaService, ingress, virtualCluster);

        // Enable structured JSON logging and DEBUG level on the proxy Deployment so
        // ProtocolLoggerFilter output is parseable from pod logs.
        patchProxyDeploymentForJsonLogging(namespace, Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME);

        return proxyDeploymentChecksum(namespace);
    }

    /**
     * Phase 2: resolves the NLB hostname, derives nip.io addresses from it, and updates the
     * Certificate and KafkaProxyIngress created in phase 1 to use them. AWS NLB hostnames do not
     * support wildcard DNS, so we resolve the NLB hostname to its IP and use
     * <a href="https://nip.io">nip.io</a> ({@code <anything>.<ip>.nip.io} resolves to {@code <ip>})
     * to get resolvable addresses for both the bootstrap and all per-broker connections.
     *
     * @return the virtual-cluster-qualified nip.io base address, e.g. {@code pp-aws.<ip>.nip.io}
     */
    private String updateResourcesWithRealNlbAddresses(String namespace, String checksumBeforeNlbUpdate) {
        String nlbHostname = awaitNlbHostname(namespace, Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER);
        // The Service status can report the NLB hostname before it is actually resolvable
        // (DNS propagation lag), so wait for it to resolve before using its IP.
        String nlbIp = awaitDnsResolution(nlbHostname).getHostAddress();
        String nipIoBase = nlbIp + ".nip.io";
        // The ingress addresses below interpolate $(virtualClusterName), so the addresses the client
        // actually sees are namespaced under the cluster name, e.g. "pp-aws.<ip>.nip.io". The
        // Certificate's SANs must name that explicitly: a bare "*.<nipIoBase>" wildcard only covers
        // one label and would not match "broker-0.pp-aws.<ip>.nip.io".
        String virtualClusterNipIoBase = CLUSTER_NAME + "." + nipIoBase;
        LOGGER.info("NLB hostname {} resolved to {}; using nip.io base {}", nlbHostname, nlbIp, virtualClusterNipIoBase);

        Certificate updatedCertificate = updateCertificateDnsNames(namespace, virtualClusterNipIoBase);
        updateIngressAddresses(namespace, nipIoBase);

        // The operator folds the reissued Secret and the new ingress addresses into the
        // VirtualKafkaCluster's referent-checksum (VirtualKafkaClusterReconciler#appendSecretsFromCertificateRefs
        // covers both), which flows into the proxy Deployment's pod-template checksum annotation and
        // triggers a rollout. But the Certificate update and the ingress update are two independent
        // triggers, and cert-manager's reissue of the Secret can lag behind the ingress reconcile -
        // producing two separate checksum changes/rollouts. Waiting for only the first change risks
        // producing against a pod that is still rolling or still has the old certificate, so wait for
        // cert-manager to report the reissued certificate material is actually ready, then confirm the
        // checksum has settled on one value, before declaring the rollout complete.
        awaitCertificateReady(namespace, updatedCertificate.getMetadata().getGeneration());

        String checksumAfterNlbUpdate = await().atMost(Duration.ofMinutes(3))
                .pollInterval(Duration.ofSeconds(5))
                .until(() -> proxyDeploymentChecksum(namespace), checksum -> !Objects.equals(checksum, checksumBeforeNlbUpdate));
        await().atMost(Duration.ofSeconds(30))
                .pollDelay(Duration.ofSeconds(15))
                .pollInterval(Duration.ofSeconds(5))
                .until(() -> proxyDeploymentChecksum(namespace), checksum -> Objects.equals(checksum, checksumAfterNlbUpdate));

        DeploymentUtils.waitForDeploymentReady(namespace, Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME);

        return virtualClusterNipIoBase;
    }

    /**
     * Waits until cert-manager reports the Certificate's {@code Ready} condition as {@code True} with
     * an {@code observedGeneration} at or past {@code requiredGeneration}, confirming the reissued
     * certificate material (matching the spec update that produced that generation) is actually ready
     * in the Secret, rather than racing an in-progress reissuance.
     */
    private static void awaitCertificateReady(String namespace, long requiredGeneration) {
        await().atMost(Duration.ofMinutes(2))
                .pollInterval(Duration.ofSeconds(5))
                .until(() -> kubeClient().getClient()
                        .resources(Certificate.class)
                        .inNamespace(namespace)
                        .withName(CERT_SECRET_NAME)
                        .get()
                        .getStatus(),
                        status -> status != null && status.getConditions().stream()
                                .anyMatch(condition -> "Ready".equals(condition.getType())
                                        && "True".equals(condition.getStatus())
                                        && condition.getObservedGeneration() != null
                                        && condition.getObservedGeneration() >= requiredGeneration));
    }

    /**
     * Updates the Certificate CR with real nip.io dnsNames; cert-manager reissues into the same
     * Secret. Wildcard {@code *.<base>} covers both the bootstrap and all per-broker addresses.
     *
     * @return the updated Certificate, as returned by the API server
     */
    private static Certificate updateCertificateDnsNames(String namespace, String base) {
        // @formatter:off
        return kubeClient().getClient()
                .resources(Certificate.class)
                .inNamespace(namespace)
                .withName(CERT_SECRET_NAME)
                .edit(cert -> new CertificateBuilder(cert)
                        .editSpec()
                            .withCommonName(base)
                            .withDnsNames(base, "*." + base)
                        .endSpec()
                        .build());
        // @formatter:on
    }

    /**
     * Patches the KafkaProxyIngress with real nip.io addresses; the operator reconciles the VKC
     * status from there.
     */
    private static void updateIngressAddresses(String namespace, String nipIoBase) {
        var freshIngress = kubeClient().getClient()
                .resources(KafkaProxyIngress.class)
                .inNamespace(namespace)
                .withName(Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER)
                .get();
        // @formatter:off
        kubeClient().getClient()
                .resources(KafkaProxyIngress.class)
                .inNamespace(namespace)
                .withName(Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER)
                .edit(ignored -> new KafkaProxyIngressBuilder(freshIngress)
                        .editSpec()
                            .editLoadBalancer()
                                .withBootstrapAddress("$(virtualClusterName)." + nipIoBase)
                                .withAdvertisedBrokerAddressPattern("broker-$(nodeId).$(virtualClusterName)." + nipIoBase)
                            .endLoadBalancer()
                        .endSpec()
                        .build());
        // @formatter:on
    }

    /**
     * Phase 3: sends a message and verifies the PROXY protocol header was parsed. The cert's SANs
     * now include {@code virtualClusterNipIoBase} and {@code *.<virtualClusterNipIoBase>}, so
     * hostname verification passes against the $(virtualClusterName)-qualified bootstrap address.
     */
    private void verifyProxyProtocolHeaderInjected(String namespace, String virtualClusterNipIoBase) {
        // Port 9083 is the default client-facing port for LoadBalancer ingress.
        List<EnvVar> tlsEnvVars = KroxyliciousSteps.clientTlsEnvVars(CERT_SECRET_NAME);
        // NOTE: we take the on-cluster/containerized approach to producing messages for consistency of approach with the other STs.
        // In a real production use-case, the producer would be off-cluster, after all, that's the whole reason you'd use a LB in the first place.
        KroxyliciousSteps.produceMessages(namespace, TOPIC_NAME, virtualClusterNipIoBase + ":9083", MESSAGE, 1, tlsEnvVars);

        List<JsonNode> requestHeaders = getRequestHeaders(namespace);

        assertThat(requestHeaders)
                .as("ProtocolLoggerFilter must have logged at least one request header")
                .isNotEmpty();

        var jsonNode = requestHeaders.get(0);
        String clientAddress = jsonNode.path("clientAddress").asText();
        String peerAddress = jsonNode.path("peerAddress").asText();

        assertThat(peerAddress)
                .as("peerAddress (the NLB hop) must be non-empty")
                .isNotEmpty();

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

        // Build the modified Deployment from whatever edit() fetches immediately before patching,
        // not from an earlier, separately-fetched snapshot - otherwise a concurrent operator
        // reconcile landing between the two reads would be silently overwritten by this patch.
        // @formatter:off
        kubeClient().getClient().apps().deployments()
                .inNamespace(namespace).withName(deploymentName)
                .edit(current -> new DeploymentBuilder(current)
                        .editSpec().editTemplate().editSpec().editFirstContainer()
                            .addAllToEnv(List.of(
                                    new EnvVarBuilder()
                                            .withName("KROXYLICIOUS_LOG_FORMAT").withValue("json").build(),
                                    new EnvVarBuilder()
                                            .withName("KROXYLICIOUS_APP_LOG_LEVEL").withValue("DEBUG").build()))
                            .endContainer().endSpec().endTemplate().endSpec()
                        .build());
        // @formatter:on

        DeploymentUtils.waitForDeploymentReady(namespace, deploymentName);
    }

    private static String awaitNlbHostname(String namespace, String serviceName) {
        try {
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
        catch (ConditionTimeoutException e) {
            // isAwsCluster() only checks node providerIDs, which says nothing about whether a working
            // AWS Load Balancer Controller is actually installed and able to provision an NLB. Report
            // that explicitly rather than a bare timeout, so a missing/broken controller is obvious
            // from the failure rather than requiring separate investigation.
            throw new IllegalStateException(
                    ("Timed out waiting for Service '%s' in namespace '%s' to be assigned an NLB hostname. This usually means "
                            + "the AWS Load Balancer Controller is missing or failing to provision an ingress address.")
                            .formatted(serviceName, namespace),
                    e);
        }
    }

    /**
     * Resolves the NLB hostname to an IP address from within the test JVM. This requires the test
     * runner itself to have network access to the NLB: for an internet-facing NLB this is no extra
     * requirement, but for an internal NLB {@code internal-*.elb.*} hostnames only resolve from
     * inside the VPC - this test must then be run from a host with VPC connectivity.
     */
    private static InetAddress awaitDnsResolution(String hostname) {
        try {
            return await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(10))
                    .until(() -> {
                        try {
                            return Optional.of(InetAddress.getByName(hostname));
                        }
                        catch (UnknownHostException e) {
                            return Optional.<InetAddress> empty();
                        }
                    }, Optional::isPresent)
                    .orElseThrow();
        }
        catch (ConditionTimeoutException e) {
            throw new IllegalStateException(
                    ("Timed out resolving NLB hostname '%s' from the test runner. If this is an internal NLB "
                            + "(internal-*.elb.*), it only resolves from inside the NLB's VPC - run this test from a "
                            + "host with VPC connectivity (e.g. a bastion or VPN) rather than from an arbitrary network.")
                            .formatted(hostname),
                    e);
        }
    }

    @Nullable
    private static String proxyDeploymentChecksum(String namespace) {
        return kubeClient().getClient().apps().deployments()
                .inNamespace(namespace)
                .withName(Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME)
                .get()
                .getSpec()
                .getTemplate()
                .getMetadata()
                .getAnnotations()
                .get(Constants.CHECKSUM_ANNOTATION);
    }
}
