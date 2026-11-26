/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyEgressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyEgressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRule;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyIngressRuleBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPort;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPortBuilder;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.processing.dependent.BulkDependentResource;
import io.javaoperatorsdk.operator.processing.dependent.kubernetes.BooleanWithUndefined;
import io.javaoperatorsdk.operator.processing.dependent.kubernetes.CRUDKubernetesDependentResource;
import io.javaoperatorsdk.operator.processing.dependent.kubernetes.KubernetesDependent;

import io.kroxylicious.kubernetes.api.common.LocalRef;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProtocolFilters;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxyIngresses;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaServices;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.OperatorLoggingKeys;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.model.ProxyModel;
import io.kroxylicious.kubernetes.operator.model.networking.ClusterIngressNetworkingModel;
import io.kroxylicious.kubernetes.operator.model.networking.ProxyNetworkingModel;
import io.kroxylicious.kubernetes.operator.networkpolicy.IngressPolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyConstants;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyFactory;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyInputHash;
import io.kroxylicious.kubernetes.operator.networkpolicy.NetworkPolicyNaming;
import io.kroxylicious.kubernetes.operator.networkpolicy.OpenShiftRouteIngressPolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.PolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.PolicyTargets;
import io.kroxylicious.kubernetes.operator.resolver.ClusterResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.ResolutionResult;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.namespace;
import static io.kroxylicious.kubernetes.operator.ResourcesUtil.toByNameMap;

/**
 * Generates the Kubernetes {@code NetworkPolicy} resources implied by a {@code KafkaProxy}, its
 * attached targets and, when present, its effective {@code KafkaProxyNetworkPolicy}.
 * <p>
 * The proxy model, not the policy, is the source of truth for <em>which</em> targets exist. Each
 * target is then matched against the policy's declared entry. A target with no entry (or a proxy
 * with no policy at all) falls back to the configured default; a gap for one target never prevents
 * another target's policy from being generated.
 * <p>
 * This dependent resource deliberately does not use JOSDK's owner-reference association: policies
 * for declared entries belong to the target resource, not the proxy (see PR 9). The proxy-name
 * label is what ties every generated policy back to the proxy.
 */
@KubernetesDependent(useSSA = BooleanWithUndefined.TRUE)
public class NetworkPolicyDependentResource
        extends CRUDKubernetesDependentResource<NetworkPolicy, KafkaProxy>
        implements BulkDependentResource<NetworkPolicy, KafkaProxy, String> {

    private static final Logger LOGGER = LoggerFactory.getLogger(NetworkPolicyDependentResource.class);

    /** Event source name used for the proxy's generated {@code NetworkPolicy} resources. */
    public static final String EVENT_SOURCE_NAME = "networkPolicies";

    private static final String NAMESPACE_NAME_LABEL = "kubernetes.io/metadata.name";

    /**
     * A generated {@code NetworkPolicy} together with the target it was generated for.
     *
     * @param kind the kind of the target CR, or {@code KafkaProxy} for proxy-level policies
     * @param name the name of the target CR
     * @param resource the generated policy
     */
    public record PlannedNetworkPolicy(String kind, String name, NetworkPolicy resource) {}

    /**
     * Constructs the dependent resource for managing generated {@code NetworkPolicy} resources.
     */
    public NetworkPolicyDependentResource() {
        super(NetworkPolicy.class);
    }

    @Override
    protected boolean addOwnerReference() {
        // Owner references are set explicitly on each desired policy: fallback policies are owned
        // by the proxy, declared-entry policies by their target. Letting JOSDK add the proxy as an
        // owner would let one proxy garbage-collect a policy shared with another proxy.
        return false;
    }

    /**
     * Plans the {@code NetworkPolicy} resources for the given proxy without applying them.
     *
     * @param primary the proxy
     * @param context the reconciliation context
     * @return the planned policies, or an empty list when generation is disabled
     */
    static List<PlannedNetworkPolicy> planPolicies(KafkaProxy primary, Context<KafkaProxy> context) {
        KafkaProxyContext kafkaProxyContext = KafkaProxyContext.proxyContext(context);
        KpnpAbsencePolicy kpnpAbsent = kafkaProxyContext.kpnpAbsent();
        Optional<KafkaProxyNetworkPolicy> policy = Optional.ofNullable(kafkaProxyContext.policy());

        if (policy.isEmpty() && kpnpAbsent == KpnpAbsencePolicy.NO_NP) {
            LOGGER.atInfo()
                    .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(primary))
                    .addKeyValue(OperatorLoggingKeys.NAME, ResourcesUtil.name(primary))
                    .log("NetworkPolicy generation is disabled, generating no policies");
            return List.of();
        }

        ProxyModel model = kafkaProxyContext.model();
        List<ClusterResolutionResult> validClusters = model.clustersWithValidNetworking().stream()
                .filter(result -> !kafkaProxyContext.isBroken(result.cluster()))
                .toList();
        Set<String> validClusterNames = validClusters.stream()
                .map(ClusterResolutionResult::cluster)
                .map(ResourcesUtil::name)
                .collect(Collectors.toSet());

        Map<String, List<ClusterIngressNetworkingModel>> ingressModelsByName = ingressModelsByName(model, validClusterNames);
        Map<String, KafkaService> servicesByName = servicesByName(validClusters);
        Map<String, KafkaProtocolFilter> filtersByName = filtersByName(validClusters);
        Set<String> reachableServiceNames = validClusters.stream()
                .map(result -> result.serviceResolutionResult().reference())
                .map(LocalRef::getName)
                .collect(Collectors.toSet());
        Set<String> reachableFilterNames = validClusters.stream()
                .flatMap(result -> result.filterResolutionResults().stream())
                .map(ResolutionResult::reference)
                .map(LocalRef::getName)
                .collect(Collectors.toSet());

        Set<VirtualKafkaCluster> proxyClusters = context.getSecondaryResources(VirtualKafkaCluster.class);
        List<HasMetadata> targets = new ArrayList<>();
        ingressModelsByName.values().stream()
                .map(models -> models.getFirst().ingress())
                .forEach(targets::add);
        targets.addAll(servicesByName.values());
        targets.addAll(filtersByName.values());

        String inputHash = NetworkPolicyInputHash.compute(primary, policy, kpnpAbsent, proxyClusters, targets);

        boolean openShiftRoutesSupported = supportsOpenShiftRoutes(context);
        List<PlannedNetworkPolicy> result = new ArrayList<>();
        addProxyPolicies(primary, policy, kpnpAbsent, context, inputHash, result);
        addIngressPolicies(primary, policy, kpnpAbsent, inputHash, ingressModelsByName, openShiftRoutesSupported, result);
        addServicePolicies(primary, policy, kpnpAbsent, inputHash, servicesByName, reachableServiceNames, result);
        addFilterPolicies(primary, policy, kpnpAbsent, inputHash, filtersByName, reachableFilterNames, result);
        return result;
    }

    private static void addProxyPolicies(KafkaProxy primary,
                                         Optional<KafkaProxyNetworkPolicy> policy,
                                         KpnpAbsencePolicy kpnpAbsent,
                                         Context<KafkaProxy> context,
                                         String inputHash,
                                         List<PlannedNetworkPolicy> result) {
        final NetworkPolicyConstants.PolicyOrigin origin;
        final List<NetworkPolicyIngressRule> ingressRules;
        final List<NetworkPolicyEgressRule> egressRules;
        if (policy.isPresent()) {
            origin = NetworkPolicyConstants.PolicyOrigin.USER_SPECIFIED;
            ingressRules = metricsIngressRules(policy.get());
            egressRules = dnsEgressRules(policy.get(), context);
        }
        else if (kpnpAbsent == KpnpAbsencePolicy.ALLOW_ALL) {
            origin = NetworkPolicyConstants.PolicyOrigin.DEFAULT_ALLOW_ALL;
            ingressRules = NetworkPolicyFactory.allowAllIngressRules();
            egressRules = NetworkPolicyFactory.allowAllEgressRules();
        }
        else {
            origin = NetworkPolicyConstants.PolicyOrigin.DEFAULT_DENY_ALL;
            ingressRules = List.of();
            egressRules = List.of();
        }

        String ingressName = NetworkPolicyNaming.proxyIngressPolicyName(primary);
        result.add(new PlannedNetworkPolicy("KafkaProxy", ResourcesUtil.name(primary),
                NetworkPolicyFactory.ingressPolicy(primary, ingressName, primary, origin, inputHash, ingressRules)));
        String egressName = NetworkPolicyNaming.proxyEgressPolicyName(primary);
        result.add(new PlannedNetworkPolicy("KafkaProxy", ResourcesUtil.name(primary),
                NetworkPolicyFactory.egressPolicy(primary, egressName, primary, origin, inputHash, egressRules)));
    }

    private static void addIngressPolicies(KafkaProxy primary,
                                           Optional<KafkaProxyNetworkPolicy> policy,
                                           KpnpAbsencePolicy kpnpAbsent,
                                           String inputHash,
                                           Map<String, List<ClusterIngressNetworkingModel>> ingressModelsByName,
                                           boolean openShiftRoutesSupported,
                                           List<PlannedNetworkPolicy> result) {
        ingressModelsByName.values().stream()
                .sorted(Comparator.comparing(models -> ResourcesUtil.name(models.getFirst().ingress())))
                .forEach(models -> {
                    KafkaProxyIngress ingress = models.getFirst().ingress();
                    List<Integer> ports = models.stream()
                            .flatMapToInt(ClusterIngressNetworkingModel::ingressPorts)
                            .distinct()
                            .sorted()
                            .boxed()
                            .toList();

                    Optional<KafkaProxyIngresses> entry = policy.flatMap(p -> PolicyTargets.findEntry(p, ingress));
                    if (entry.isPresent()) {
                        Optional<PolicyTarget<KafkaProxyIngress>> target = declaredIngressTarget(policy.get(), ingress, openShiftRoutesSupported);
                        if (target.isPresent() && target.get() instanceof IngressPolicyTarget ingressTarget) {
                            // Generation and validation share one decision: a valid entry is the
                            // only source of declared rules. An empty rule list denies ingress.
                            Optional<List<NetworkPolicyIngressRule>> rules = ingressTarget.ingressRules(policy.get(), ports);
                            if (rules.isPresent()) {
                                result.add(new PlannedNetworkPolicy("KafkaProxyIngress", ResourcesUtil.name(ingress),
                                        NetworkPolicyFactory.ingressPolicy(primary,
                                                NetworkPolicyNaming.ingressPolicyName(ingress),
                                                ingress,
                                                NetworkPolicyConstants.PolicyOrigin.USER_SPECIFIED,
                                                inputHash,
                                                rules.get())));
                                return;
                            }
                        }
                        // A valid entry whose mechanism does not generate a policy yet must not
                        // silently acquire the fallback either. Invalid entries fall through to
                        // the default rather than generating rules which failed validation.
                        if (target.isPresent()) {
                            return;
                        }
                    }
                    // An invalid entry falls back to the default rather than generating a
                    // policy from rules which failed validation.

                    PolicyRules<NetworkPolicyIngressRule> resolved = resolveRules(policy, kpnpAbsent, true,
                            () -> NetworkPolicyFactory.allowAllIngressRules(ports));
                    result.add(new PlannedNetworkPolicy("KafkaProxyIngress", ResourcesUtil.name(ingress),
                            NetworkPolicyFactory.ingressPolicy(primary, NetworkPolicyNaming.ingressPolicyName(ingress), primary, resolved.origin(), inputHash,
                                    resolved.rules())));
                });
    }

    private static void addServicePolicies(KafkaProxy primary,
                                           Optional<KafkaProxyNetworkPolicy> policy,
                                           KpnpAbsencePolicy kpnpAbsent,
                                           String inputHash,
                                           Map<String, KafkaService> servicesByName,
                                           Set<String> reachableServiceNames,
                                           List<PlannedNetworkPolicy> result) {
        servicesByName.values().stream()
                .sorted(Comparator.comparing(ResourcesUtil::name))
                .forEach(service -> {
                    Optional<KafkaServices> entry = policy.flatMap(p -> PolicyTargets.findEntry(p, service));
                    if (entry.isPresent() && declaredServiceEntryIsValid(policy.get(), service, reachableServiceNames)) {
                        // TODO(pr-6): generate the egress rules declared for this service.
                        return;
                    }

                    PolicyRules<NetworkPolicyEgressRule> resolved = resolveRules(policy, kpnpAbsent, false,
                            NetworkPolicyFactory::allowAllTcpEgressRules);
                    result.add(new PlannedNetworkPolicy("KafkaService", ResourcesUtil.name(service),
                            NetworkPolicyFactory.egressPolicy(primary,
                                    NetworkPolicyNaming.serviceEgressPolicyName(ResourcesUtil.name(primary), ResourcesUtil.name(service)),
                                    primary, resolved.origin(), inputHash, resolved.rules())));
                });
    }

    private static void addFilterPolicies(KafkaProxy primary,
                                          Optional<KafkaProxyNetworkPolicy> policy,
                                          KpnpAbsencePolicy kpnpAbsent,
                                          String inputHash,
                                          Map<String, KafkaProtocolFilter> filtersByName,
                                          Set<String> reachableFilterNames,
                                          List<PlannedNetworkPolicy> result) {
        filtersByName.values().stream()
                .sorted(Comparator.comparing(ResourcesUtil::name))
                .forEach(filter -> {
                    Optional<KafkaProtocolFilters> entry = policy.flatMap(p -> PolicyTargets.findEntry(p, filter));
                    if (entry.isPresent() && declaredFilterEntryIsValid(policy.get(), filter, reachableFilterNames)) {
                        // TODO(pr-7): generate the ingress and egress rules declared for this filter.
                        return;
                    }

                    // A filter has an ingress and an egress direction, so its fallback uses the
                    // matching default: spec.defaultIngress for ingress and spec.defaultEgress for
                    // egress. Both are derived from the same KPNP, so a gap in the filter's entry
                    // never affects other targets.
                    PolicyRules<NetworkPolicyIngressRule> ingressRules = resolveRules(policy, kpnpAbsent, true,
                            NetworkPolicyFactory::allowAllIngressRules);
                    PolicyRules<NetworkPolicyEgressRule> egressRules = resolveRules(policy, kpnpAbsent, false,
                            NetworkPolicyFactory::allowAllEgressRules);
                    result.add(new PlannedNetworkPolicy("KafkaProtocolFilter", ResourcesUtil.name(filter),
                            NetworkPolicyFactory.ingressPolicy(primary,
                                    NetworkPolicyNaming.filterIngressPolicyName(ResourcesUtil.name(primary), ResourcesUtil.name(filter)),
                                    primary, ingressRules.origin(), inputHash, ingressRules.rules())));
                    result.add(new PlannedNetworkPolicy("KafkaProtocolFilter", ResourcesUtil.name(filter),
                            NetworkPolicyFactory.egressPolicy(primary,
                                    NetworkPolicyNaming.filterEgressPolicyName(ResourcesUtil.name(primary), ResourcesUtil.name(filter)),
                                    primary, egressRules.origin(), inputHash, egressRules.rules())));
                });
    }

    private static Optional<PolicyTarget<KafkaProxyIngress>> declaredIngressTarget(KafkaProxyNetworkPolicy policy,
                                                                                   KafkaProxyIngress ingress,
                                                                                   boolean openShiftRoutesSupported) {
        PolicyTarget<KafkaProxyIngress> target = PolicyTargets.targetForIngress(ingress, proxyRefName(policy), "spec.kafkaProxyIngresses",
                openShiftRoutesSupported);
        if (target.validateRefsResolved(policy).isPresent()) {
            return Optional.empty();
        }
        if (target.validateAccepted(policy).isEmpty()
                || target instanceof IngressPolicyTarget ingressTarget && ingressTarget.generatesPolicyDespiteInvalid(policy)) {
            return Optional.of(target);
        }
        return Optional.empty();
    }

    private static boolean declaredServiceEntryIsValid(KafkaProxyNetworkPolicy policy, KafkaService service, Set<String> reachableServiceNames) {
        // TODO(pr-6): service resolution/exhaustiveness happens in the KPNP reconciler. Here the
        // only mechanism-specific validation that exists today is the Strimzi/bootstrap split.
        PolicyTarget<KafkaService> target = PolicyTargets.targetForService(service, reachableServiceNames, proxyRefName(policy), "spec.kafkaServices");
        return target.validateRefsResolved(policy).isEmpty() && target.validateAccepted(policy).isEmpty();
    }

    private static boolean declaredFilterEntryIsValid(KafkaProxyNetworkPolicy policy, KafkaProtocolFilter filter, Set<String> reachableFilterNames) {
        PolicyTarget<KafkaProtocolFilter> target = PolicyTargets.targetForFilter(filter, reachableFilterNames, proxyRefName(policy), "spec.kafkaProtocolFilters");
        return target.validateRefsResolved(policy).isEmpty() && target.validateAccepted(policy).isEmpty();
    }

    private static String proxyRefName(KafkaProxyNetworkPolicy policy) {
        return Optional.ofNullable(policy.getSpec())
                .map(KafkaProxyNetworkPolicySpec::getKafkaProxy)
                .map(io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxy::getProxyRef)
                .map(LocalRef::getName)
                .orElse("");
    }

    private static boolean defaultAllows(Optional<KafkaProxyNetworkPolicy> policy,
                                         KpnpAbsencePolicy kpnpAbsent,
                                         boolean ingress) {
        if (policy.isEmpty()) {
            return kpnpAbsent == KpnpAbsencePolicy.ALLOW_ALL;
        }
        KafkaProxyNetworkPolicySpec spec = policy.get().getSpec();
        if (spec == null) {
            // A policy without a spec cannot declare a default; fail closed.
            return false;
        }
        if (ingress) {
            return KafkaProxyNetworkPolicySpec.DefaultIngress.ALLOWALL.equals(spec.getDefaultIngress());
        }
        return KafkaProxyNetworkPolicySpec.DefaultEgress.ALLOWALL.equals(spec.getDefaultEgress());
    }

    private static NetworkPolicyConstants.PolicyOrigin origin(boolean allow) {
        return allow ? NetworkPolicyConstants.PolicyOrigin.DEFAULT_ALLOW_ALL : NetworkPolicyConstants.PolicyOrigin.DEFAULT_DENY_ALL;
    }

    /** Fallback rules together with the {@link NetworkPolicyConstants.PolicyOrigin} that produced them. */
    private record PolicyRules<T>(NetworkPolicyConstants.PolicyOrigin origin, List<T> rules) {}

    /**
     * Resolves the fallback (non-declared) rules for a target: the allow flag is derived from the
     * policy defaults or the configured absent-policy, the origin from that flag, and the rules are
     * either the supplied allow rules or empty (deny).
     */
    private static <T> PolicyRules<T> resolveRules(Optional<KafkaProxyNetworkPolicy> policy,
                                                   KpnpAbsencePolicy kpnpAbsent,
                                                   boolean ingress,
                                                   Supplier<List<T>> allowRulesFactory) {
        boolean allow = defaultAllows(policy, kpnpAbsent, ingress);
        return new PolicyRules<>(origin(allow), allow ? allowRulesFactory.get() : List.of());
    }

    private static List<NetworkPolicyIngressRule> metricsIngressRules(KafkaProxyNetworkPolicy policy) {
        List<NetworkPolicyIngressRule> declared = Optional.ofNullable(policy.getSpec())
                .map(KafkaProxyNetworkPolicySpec::getKafkaProxy)
                .map(io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxy::getAllowIngressForMetrics)
                .orElse(List.of());
        return declared.stream()
                .map(rule -> new NetworkPolicyIngressRuleBuilder()
                        .withFrom(rule.getFrom())
                        .withPorts(new NetworkPolicyPortBuilder()
                                .withProtocol("TCP")
                                .withPort(new IntOrString(ProxyDeploymentDependentResource.MANAGEMENT_PORT))
                                .build())
                        .build())
                .toList();
    }

    private static List<NetworkPolicyEgressRule> dnsEgressRules(KafkaProxyNetworkPolicy policy, Context<KafkaProxy> context) {
        boolean allowDns = Optional.ofNullable(policy.getSpec())
                .map(KafkaProxyNetworkPolicySpec::getKafkaProxy)
                .map(io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxy::getAllowEgressToClusterDns)
                .orElse(false);
        if (!allowDns) {
            return List.of();
        }
        NetworkPolicyEgressRule rule;
        if (supportsOpenShiftRoutes(context)) {
            rule = new NetworkPolicyEgressRuleBuilder()
                    .addNewTo()
                    .withNewNamespaceSelector()
                    .withMatchLabels(Map.of(NAMESPACE_NAME_LABEL, "openshift-dns"))
                    .endNamespaceSelector()
                    .withNewPodSelector()
                    .withMatchLabels(Map.of("dns.operator.openshift.io/daemonset-dns", "default"))
                    .endPodSelector()
                    .endTo()
                    .withPorts(dnsPorts())
                    .build();
        }
        else {
            rule = new NetworkPolicyEgressRuleBuilder()
                    .addNewTo()
                    .withNewNamespaceSelector()
                    .withMatchLabels(Map.of(NAMESPACE_NAME_LABEL, "kube-system"))
                    .endNamespaceSelector()
                    .withNewPodSelector()
                    .withMatchLabels(Map.of("k8s-app", "kube-dns"))
                    .endPodSelector()
                    .endTo()
                    .addNewTo()
                    .withNewNamespaceSelector()
                    .withMatchLabels(Map.of(NAMESPACE_NAME_LABEL, "kube-system"))
                    .endNamespaceSelector()
                    .withNewPodSelector()
                    .withMatchLabels(Map.of("k8s-app", "node-local-dns"))
                    .endPodSelector()
                    .endTo()
                    .withPorts(dnsPorts())
                    .build();
        }
        return List.of(rule);
    }

    private static List<NetworkPolicyPort> dnsPorts() {
        return List.of(
                new NetworkPolicyPortBuilder().withProtocol("UDP").withPort(new IntOrString(53)).build(),
                new NetworkPolicyPortBuilder().withProtocol("TCP").withPort(new IntOrString(53)).build());
    }

    private static boolean supportsOpenShiftRoutes(Context<KafkaProxy> context) {
        try {
            return OpenShiftRouteIngressPolicyTarget.isSupported(context.getClient());
        }
        catch (RuntimeException e) {
            LOGGER.atDebug()
                    .setCause(e)
                    .log("Could not determine whether OpenShift Routes are supported, assuming not");
            return false;
        }
    }

    private static Map<String, List<ClusterIngressNetworkingModel>> ingressModelsByName(ProxyModel model, Set<String> validClusterNames) {
        return model.networkingModel().clusterNetworkingModels().stream()
                .filter(clusterModel -> validClusterNames.contains(ResourcesUtil.name(clusterModel.cluster())))
                .flatMap(clusterModel -> clusterModel.clusterIngressNetworkingModelResults().stream())
                .map(ProxyNetworkingModel.ClusterIngressNetworkingModelResult::clusterIngressNetworkingModel)
                .collect(Collectors.groupingBy(ingressModel -> ResourcesUtil.name(ingressModel.ingress()), TreeMap::new, Collectors.toList()));
    }

    private static Map<String, KafkaService> servicesByName(List<ClusterResolutionResult> validClusters) {
        return validClusters.stream()
                .map(result -> result.serviceResolutionResult().maybeReferentResource())
                .flatMap(Optional::stream)
                .collect(Collectors.toMap(ResourcesUtil::name, Function.identity(), (first, second) -> first, TreeMap::new));
    }

    private static Map<String, KafkaProtocolFilter> filtersByName(List<ClusterResolutionResult> validClusters) {
        return validClusters.stream()
                .flatMap(result -> result.filterResolutionResults().stream())
                .map(ResolutionResult::maybeReferentResource)
                .flatMap(Optional::stream)
                .collect(Collectors.toMap(ResourcesUtil::name, Function.identity(), (first, second) -> first, TreeMap::new));
    }

    @Override
    public Map<String, NetworkPolicy> desiredResources(KafkaProxy primary, Context<KafkaProxy> context) {
        return toDesiredMap(planPolicies(primary, context));
    }

    /**
     * Builds the desired-resource map from the planned policies. A name collision between two
     * planned policies is a bug (the naming scheme qualifies shared targets by proxy name), so it
     * fails loudly rather than silently dropping one of them.
     *
     * @param plannedPolicies the planned policies
     * @return a map from {@code metadata.name} to policy
     */
    static Map<String, NetworkPolicy> toDesiredMap(List<PlannedNetworkPolicy> plannedPolicies) {
        Map<String, NetworkPolicy> result = new LinkedHashMap<>();
        for (PlannedNetworkPolicy planned : plannedPolicies) {
            String policyName = ResourcesUtil.name(planned.resource());
            NetworkPolicy previous = result.put(policyName, planned.resource());
            if (previous != null) {
                throw new IllegalStateException("Two generated NetworkPolicies share the name '%s'; this is a bug".formatted(policyName));
            }
        }
        return result;
    }

    @Override
    public Map<String, NetworkPolicy> getSecondaryResources(KafkaProxy primary, Context<KafkaProxy> context) {
        Set<NetworkPolicy> secondaryResources = context.eventSourceRetriever()
                .getEventSourceFor(NetworkPolicy.class, EVENT_SOURCE_NAME)
                .getSecondaryResources(primary);
        return secondaryResources.stream().collect(toByNameMap());
    }

    @Override
    public void deleteTargetResource(KafkaProxy primary, NetworkPolicy resource, String key, Context<KafkaProxy> context) {
        context.getClient().resource(resource).delete();
    }
}
