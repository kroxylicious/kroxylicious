/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.systemtests.templates.kroxylicious;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngressBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxyingressspec.loadbalancer.ProxyProtocol;
import io.kroxylicious.systemtests.Constants;

import static io.kroxylicious.kubernetes.api.common.Protocol.TCP;

public class KroxyliciousKafkaProxyIngressTemplates {

    private KroxyliciousKafkaProxyIngressTemplates() {
    }

    /**
     * Kafka proxy ingress with LoadBalancer, PROXY protocol REQUIRED, and the AWS NLB annotation
     * that enables PROXY v2 header injection by the NLB.
     *
     * @param bootstrapAddress the bootstrap address (hostname without port)
     * @param advertisedBrokerAddressPattern the per-broker address pattern; must contain {@code $(nodeId)}
     * @return the Kafka proxy ingress builder
     */
    public static KafkaProxyIngressBuilder loadBalancerWithProxyProtocolAndAwsAnnotation(
                                                                                         String bootstrapAddress, String advertisedBrokerAddressPattern) {
        // @formatter:off
        return new KafkaProxyIngressBuilder()
                .withNewMetadata()
                    .withName(Constants.KROXYLICIOUS_INGRESS_LOAD_BALANCER)
                .endMetadata()
                .withNewSpec()
                    .withNewInfrastructure()
                        .addToAnnotations(
                            "service.beta.kubernetes.io/aws-load-balancer-proxy-protocol", "*")
                    .endInfrastructure()
                    .withNewLoadBalancer()
                        .withBootstrapAddress(bootstrapAddress)
                        .withAdvertisedBrokerAddressPattern(advertisedBrokerAddressPattern)
                        .withNewProxyProtocol()
                            .withMode(ProxyProtocol.Mode.REQUIRED)
                        .endProxyProtocol()
                    .endLoadBalancer()
                    .withNewProxyRef()
                        .withName(Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME)
                    .endProxyRef()
                .endSpec();
        // @formatter:on
    }

    /**
     * Kafka proxy ingress cluster IP CR.
     *
     * @return the Kafka proxy ingress builder
     */
    public static KafkaProxyIngressBuilder kafkaProxyIngressClusterIpCR() {
        // @formatter:off
        return new KafkaProxyIngressBuilder()
                .withNewMetadata()
                    .withName(Constants.KROXYLICIOUS_INGRESS_CLUSTER_IP)
                .endMetadata()
                .withNewSpec()
                    .withNewClusterIP()
                        .withProtocol(TCP)
                    .endClusterIP()
                    .withNewProxyRef()
                        .withName(Constants.KROXYLICIOUS_PROXY_SIMPLE_NAME)
                    .endProxyRef()
                .endSpec();
        // @formatter:on
    }
}
