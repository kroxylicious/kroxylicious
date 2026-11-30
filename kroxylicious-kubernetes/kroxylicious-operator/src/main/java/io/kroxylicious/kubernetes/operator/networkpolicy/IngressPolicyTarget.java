/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;

/**
 * A {@link PolicyTarget} representing one mechanism by which a {@code KafkaProxyIngress} exposes
 * the proxy.
 */
public sealed interface IngressPolicyTarget extends PolicyTarget<KafkaProxyIngress>
        permits ClusterIpIngressPolicyTarget, LoadBalancerIngressPolicyTarget, OpenShiftRouteIngressPolicyTarget {

    /**
     * @return the referenced ingress
     */
    KafkaProxyIngress ingress();
}
