/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.fabric8.kubernetes.api.model.Pod;
import io.skodjob.kubetest4j.enums.InstallType;
import io.skodjob.kubetest4j.resources.KubeResourceManager;

import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.systemtests.clients.records.ConsumerRecord;
import io.kroxylicious.systemtests.installation.kroxylicious.Kroxylicious;
import io.kroxylicious.systemtests.installation.kroxylicious.KroxyliciousBuilder;
import io.kroxylicious.systemtests.resources.operator.AllInOneYamlManifestProvider;
import io.kroxylicious.systemtests.resources.operator.KroxyliciousOperatorYamlInstaller;
import io.kroxylicious.systemtests.resources.operator.ReleasedOperatorManifest;
import io.kroxylicious.systemtests.steps.KafkaSteps;
import io.kroxylicious.systemtests.steps.KroxyliciousSteps;
import io.kroxylicious.systemtests.templates.strimzi.KafkaNodePoolTemplates;
import io.kroxylicious.systemtests.templates.strimzi.KafkaTemplates;
import io.kroxylicious.systemtests.utils.DeploymentUtils;

import static io.kroxylicious.systemtests.TestTags.OPERATOR;
import static io.kroxylicious.systemtests.TestTags.UPGRADE;
import static io.kroxylicious.systemtests.k8s.KubeClusterResource.kubeClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

/**
 * Verifies that the Kroxylicious Operator can be upgraded in place from a previously released version
 * to the version under test, and that an existing proxy keeps working across the upgrade.
 * <p>
 * The operator upgraded from is the latest released image, pinned in {@code Environment} and kept up to date by Renovate
 * (overridable with {@code KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE}). The install manifest of that release is downloaded
 * from its GitHub release unless {@code KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST} points to a local file.
 */
@Tag(OPERATOR)
@Tag(UPGRADE)
class OperatorUpgradeST extends AbstractSystemTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(OperatorUpgradeST.class);
    private static final String CLUSTER_NAME = "upgrade-cluster";
    private static final String MESSAGE_BEFORE_UPGRADE = "message-before-operator-upgrade";
    private static final String MESSAGE_DURING_UPGRADE = "message-during-operator-upgrade";
    private static final String MESSAGE_AFTER_UPGRADE = "message-after-operator-upgrade";
    private static final Duration ROLLOUT_TIMEOUT = Duration.ofMinutes(5);
    private static final Duration CONSUME_TIMEOUT = Duration.ofMinutes(2);
    private static final String OPERATOR_NAMESPACE = Constants.KROXYLICIOUS_OPERATOR_NAMESPACE;
    private static final String OPERATOR_DEPLOYMENT = Constants.KROXYLICIOUS_OPERATOR_DEPLOYMENT_NAME;
    private static final String PROXY_DEPLOYMENT = Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME;

    private String fromVersion;
    private Path previousVersionManifest;
    private KroxyliciousOperatorYamlInstaller previousOperator;
    private KroxyliciousOperatorYamlInstaller upgradedOperator;

    @BeforeAll
    void setupBeforeUpgradeTest() {
        assumeThat(Environment.INSTALL_TYPE)
                .describedAs("Operator upgrade test only supports YAML installation")
                .isNotEqualTo(InstallType.Olm);
        fromVersion = ReleasedOperatorManifest.versionOf(Environment.KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE);
        assumeThat(fromVersion)
                .describedAs("Version to upgrade from must differ from the version under test")
                .isNotEqualTo(Environment.KROXYLICIOUS_OPERATOR_VERSION);

        previousVersionManifest = ReleasedOperatorManifest.resolve(fromVersion, Environment.KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST, Path.of("target"));

        resourceManager.createOrUpdateResourceFromBuilderWithWait(
                KafkaNodePoolTemplates.poolWithDualRoleAndPersistentStorage(Constants.KAFKA_DEFAULT_NAMESPACE, CLUSTER_NAME, 1),
                KafkaTemplates.defaultKafka(Constants.KAFKA_DEFAULT_NAMESPACE, CLUSTER_NAME, 1));
    }

    /**
     * Tests install the operator themselves (starting from the previous version), so remove it (CRDs, RBAC,
     * deployment) after every test to give the next one a clean starting point regardless of execution order.
     */
    @AfterEach
    void removeOperator() {
        if (Environment.SKIP_TEARDOWN) {
            return;
        }
        if (previousOperator != null || upgradedOperator != null) {
            LOGGER.atInfo().addKeyValue("namespace", OPERATOR_NAMESPACE).log("Removing operator installed by the test");
            KubeResourceManager.get().deleteResources(false);
        }
        previousOperator = null;
        upgradedOperator = null;
    }

    @Test
    void shouldKeepProxyWorkingAfterOperatorUpgrade(String namespace) {
        // Given
        Kroxylicious kroxylicious = deployPreviousOperatorWithProxy(namespace);
        String bootstrap = kroxylicious.getBootstrap(namespace, CLUSTER_NAME);
        KafkaSteps.createTopic(namespace, topicName, bootstrap, 1, 1, CompressionType.NONE);
        KroxyliciousSteps.produceMessages(namespace, topicName, bootstrap, MESSAGE_BEFORE_UPGRADE, CompressionType.NONE, 1);
        String previousOperatorImage = operatorDeploymentImage();
        String previousProxyImage = proxyDeploymentImage(namespace);

        // When
        LOGGER.atInfo().addKeyValue("fromVersion", fromVersion)
                .addKeyValue("toVersion", Environment.KROXYLICIOUS_OPERATOR_VERSION)
                .log("Upgrading operator");
        upgradedOperator = new KroxyliciousOperatorYamlInstaller(OPERATOR_NAMESPACE, Map.of());
        upgradedOperator.install();
        DeploymentUtils.waitForDeploymentRolledOut(OPERATOR_NAMESPACE, OPERATOR_DEPLOYMENT, ROLLOUT_TIMEOUT);

        // Then
        KroxyliciousSteps.produceMessages(namespace, topicName, bootstrap, MESSAGE_DURING_UPGRADE, CompressionType.NONE, 1);
        String upgradedOperatorImage = operatorDeploymentImage();
        assertThat(upgradedOperatorImage)
                .describedAs("Operator deployment should reference the upgraded image")
                .isNotEqualTo(previousOperatorImage);
        assertOperatorPodsRunImage(upgradedOperatorImage);

        await().alias("proxy deployment reconciled by upgraded operator")
                .atMost(ROLLOUT_TIMEOUT)
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(proxyDeploymentImage(namespace))
                        .describedAs("Upgraded operator should reconcile the existing proxy onto its own proxy image")
                        .isNotEqualTo(previousProxyImage));
        DeploymentUtils.waitForDeploymentRolledOut(namespace, PROXY_DEPLOYMENT, ROLLOUT_TIMEOUT);

        KroxyliciousSteps.produceMessages(namespace, topicName, bootstrap, MESSAGE_AFTER_UPGRADE, CompressionType.NONE, 1);

        List<ConsumerRecord> records = KroxyliciousSteps.consumeMessages(namespace, topicName, bootstrap, 3, CONSUME_TIMEOUT, Map.of(),
                "after-upgrade-group");
        assertThat(records)
                .describedAs("Proxy managed by the upgraded operator should serve messages produced before, during and after the upgrade")
                .hasSize(3)
                .anySatisfy(r -> assertThat(r.getPayload()).contains(MESSAGE_BEFORE_UPGRADE))
                .anySatisfy(r -> assertThat(r.getPayload()).contains(MESSAGE_DURING_UPGRADE))
                .anySatisfy(r -> assertThat(r.getPayload()).contains(MESSAGE_AFTER_UPGRADE));
    }

    private Kroxylicious deployPreviousOperatorWithProxy(String namespace) {
        LOGGER.atInfo().addKeyValue("image", Environment.KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE)
                .log("Installing previous operator version");
        previousOperator = new KroxyliciousOperatorYamlInstaller(OPERATOR_NAMESPACE, Map.of(),
                new AllInOneYamlManifestProvider(previousVersionManifest), Environment.KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE);
        previousOperator.install();
        DeploymentUtils.waitForDeploymentRolledOut(OPERATOR_NAMESPACE, OPERATOR_DEPLOYMENT, ROLLOUT_TIMEOUT);

        Kroxylicious kroxylicious = KroxyliciousBuilder.singleNodeBaseBuilder(namespace, CLUSTER_NAME, 1).build();
        kroxylicious.createOrUpdateResources();
        DeploymentUtils.waitForDeploymentRolledOut(namespace, PROXY_DEPLOYMENT, ROLLOUT_TIMEOUT);
        return kroxylicious;
    }

    private static String operatorDeploymentImage() {
        return kubeClient().getDeployment(OPERATOR_NAMESPACE, OPERATOR_DEPLOYMENT)
                .getSpec().getTemplate().getSpec().getContainers().get(0).getImage();
    }

    private static String proxyDeploymentImage(String namespace) {
        return kubeClient().getDeployment(namespace, PROXY_DEPLOYMENT)
                .getSpec().getTemplate().getSpec().getContainers().get(0).getImage();
    }

    private static void assertOperatorPodsRunImage(String expectedImage) {
        List<Pod> operatorPods = kubeClient().listPodsByPrefixInName(OPERATOR_NAMESPACE, OPERATOR_DEPLOYMENT).stream()
                .filter(pod -> pod.getMetadata().getDeletionTimestamp() == null)
                .toList();
        assertThat(operatorPods)
                .describedAs("Operator pods should run image %s", expectedImage)
                .isNotEmpty()
                .allSatisfy(pod -> assertThat(pod.getSpec().getContainers().get(0).getImage()).isEqualTo(expectedImage));
    }
}
