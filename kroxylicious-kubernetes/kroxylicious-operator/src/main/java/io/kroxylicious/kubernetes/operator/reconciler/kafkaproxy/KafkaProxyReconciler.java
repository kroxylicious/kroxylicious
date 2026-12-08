/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxy;

import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentStatus;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.client.ResourceNotFoundException;
import io.javaoperatorsdk.operator.OperatorException;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ContextInitializer;
import io.javaoperatorsdk.operator.api.reconciler.ErrorStatusUpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.Workflow;
import io.javaoperatorsdk.operator.api.reconciler.dependent.Dependent;
import io.javaoperatorsdk.operator.processing.event.source.EventSource;

import io.kroxylicious.kubernetes.api.common.CertificateRef;
import io.kroxylicious.kubernetes.api.common.CipherSuites;
import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.common.LocalRef;
import io.kroxylicious.kubernetes.api.common.Protocols;
import io.kroxylicious.kubernetes.api.common.ProxyRef;
import io.kroxylicious.kubernetes.api.common.TrustAnchorRef;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilterSpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxySpec;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaServiceStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.TlsSubjectBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.Tls.TlsClientAuthentication;
import io.kroxylicious.kubernetes.operator.DeploymentReadyCondition;
import io.kroxylicious.kubernetes.operator.KpnpAbsencePolicy;
import io.kroxylicious.kubernetes.operator.OperatorLoggingKeys;
import io.kroxylicious.kubernetes.operator.ResourceState;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.SecureConfigInterpolator;
import io.kroxylicious.kubernetes.operator.StaleReferentStatusException;
import io.kroxylicious.kubernetes.operator.StatusFactory;
import io.kroxylicious.kubernetes.operator.checkers.AbsentSpecDeprecationChecker;
import io.kroxylicious.kubernetes.operator.checkers.DeprecationCheckContext;
import io.kroxylicious.kubernetes.operator.checkers.DeprecationChecker;
import io.kroxylicious.kubernetes.operator.eventsource.EventSourceBuilder;
import io.kroxylicious.kubernetes.operator.eventsource.Ref;
import io.kroxylicious.kubernetes.operator.eventsource.Relationship;
import io.kroxylicious.kubernetes.operator.model.ProxyModel;
import io.kroxylicious.kubernetes.operator.model.ProxyModelBuilder;
import io.kroxylicious.kubernetes.operator.model.networking.ClusterIngressNetworkingModel;
import io.kroxylicious.kubernetes.operator.model.networking.ProxyNetworkingModel;
import io.kroxylicious.kubernetes.operator.networkpolicy.EffectiveKafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.operator.reconciler.kafkaproxyingress.IsOpenshiftRouteSupportedActivationCondition;
import io.kroxylicious.kubernetes.operator.reconciler.virtualkafkacluster.VirtualKafkaClusterReconciler;
import io.kroxylicious.kubernetes.operator.resolver.ClusterResolutionResult;
import io.kroxylicious.kubernetes.operator.resolver.ResolutionResult;
import io.kroxylicious.proxy.config.ClusterDefinition;
import io.kroxylicious.proxy.config.Configuration;
import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.proxy.config.NodeIdentificationStrategyFactory;
import io.kroxylicious.proxy.config.PortIdentifiesNodeIdentificationStrategy;
import io.kroxylicious.proxy.config.ProxyProtocolConfig;
import io.kroxylicious.proxy.config.RouteTarget;
import io.kroxylicious.proxy.config.SniHostIdentifiesNodeIdentificationStrategy;
import io.kroxylicious.proxy.config.TargetCluster;
import io.kroxylicious.proxy.config.TransportSubjectBuilderConfig;
import io.kroxylicious.proxy.config.VirtualCluster;
import io.kroxylicious.proxy.config.VirtualClusterGateway;
import io.kroxylicious.proxy.config.admin.EndpointsConfiguration;
import io.kroxylicious.proxy.config.admin.ManagementConfiguration;
import io.kroxylicious.proxy.config.admin.PrometheusMetricsConfig;
import io.kroxylicious.proxy.config.tls.AllowDeny;
import io.kroxylicious.proxy.config.tls.KeyPair;
import io.kroxylicious.proxy.config.tls.KeyProvider;
import io.kroxylicious.proxy.config.tls.ServerOptions;
import io.kroxylicious.proxy.config.tls.Tls;
import io.kroxylicious.proxy.config.tls.TlsClientAuth;
import io.kroxylicious.proxy.config.tls.TrustProvider;
import io.kroxylicious.proxy.config.tls.TrustStore;

import edu.umd.cs.findbugs.annotations.Nullable;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;
import static io.kroxylicious.kubernetes.operator.ResourcesUtil.namespace;

/**
 * Reconciles KafkaProxy custom resources by generating proxy configuration, managing deployments, and updating status conditions.
 */
// @formatter:off
@Workflow(dependents = {
        @Dependent(
                name = KafkaProxyReconciler.CONFIG_STATE_DEP,
                type = ProxyConfigStateDependentResource.class
        ),
        @Dependent(
                name = KafkaProxyReconciler.CONFIG_DEP,
                reconcilePrecondition = ProxyConfigReconcilePrecondition.class,
                dependsOn = { KafkaProxyReconciler.CONFIG_STATE_DEP },
                type = ProxyConfigDependentResource.class
        ),
        @Dependent(
                name = KafkaProxyReconciler.DEPLOYMENT_DEP,
                type = ProxyDeploymentDependentResource.class,
                dependsOn = { KafkaProxyReconciler.CONFIG_DEP },
                readyPostcondition = DeploymentReadyCondition.class
        ),
        @Dependent(
                name = KafkaProxyReconciler.CLUSTERS_DEP,
                type = ClusterServiceDependentResource.class,
                dependsOn = { KafkaProxyReconciler.DEPLOYMENT_DEP }
        ),
        @Dependent(
                name = KafkaProxyReconciler.ROUTES_DEP,
                type = ClusterRouteDependentResource.class,
                dependsOn = { KafkaProxyReconciler.CLUSTERS_DEP },
                activationCondition = IsOpenshiftRouteSupportedActivationCondition.class
        ),
        // Deliberately not dependsOn(CLUSTERS_DEP): when a proxy has no clusters the config
        // precondition is false, and JOSDK deletes the resources of dependents downstream of it.
        // Proxy-level policies must survive that transition; target policies are pruned by the
        // dependent resource itself.
        @Dependent(
                name = KafkaProxyReconciler.NETWORK_POLICIES_DEP,
                type = NetworkPolicyDependentResource.class
        )
})
// @formatter:on
public class KafkaProxyReconciler implements
        Reconciler<KafkaProxy>,
        ContextInitializer<KafkaProxy> {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProxyReconciler.class);

    static final String CONFIG_STATE_DEP = "config-state";
    static final String CONFIG_DEP = "config";
    static final String DEPLOYMENT_DEP = "deployment";
    static final String CLUSTERS_DEP = "clusters";
    static final String NETWORK_POLICIES_DEP = "network-policies";
    /** Event source name for the {@code KafkaProxyNetworkPolicy} resources targeting the proxy. */
    static final String KPNP_EVENT_SOURCE_NAME = "kafkaProxyNetworkPolicies";
    private static final String SECRET_PLURAL = "secrets";
    private static final String CONFIGMAP_PLURAL = "configmaps";
    static final String ROUTES_DEP = "routes";
    private static final Path MOUNTS_BASE_DIR = Path.of("/opt/kroxylicious/");
    private static final Path TARGET_CLUSTER_MOUNTS_BASE = MOUNTS_BASE_DIR.resolve("target-cluster");
    private static final Path CLIENT_CERTS_BASE_DIR = TARGET_CLUSTER_MOUNTS_BASE.resolve("client-certs");
    private static final Path CLIENT_TRUSTED_CERTS_BASE_DIR = TARGET_CLUSTER_MOUNTS_BASE.resolve("trusted-certs");
    private static final Path VIRTUAL_CLUSTER_MOUNTS_BASE = MOUNTS_BASE_DIR.resolve("virtual-cluster");
    private static final Path SERVER_CERTS_BASE_DIR = VIRTUAL_CLUSTER_MOUNTS_BASE.resolve("server-certs");
    private static final Path SERVER_TRUSTED_CERTS_BASE_DIR = VIRTUAL_CLUSTER_MOUNTS_BASE.resolve("trusted-certs");

    private static final List<DeprecationChecker<KafkaProxySpec, KafkaProxyStatus, KafkaProxy, StatusFactory<KafkaProxy>>> DEPRECATION_CHECKERS = List.of(
            new AbsentSpecDeprecationChecker());

    private final Clock clock;
    private final SecureConfigInterpolator secureConfigInterpolator;
    private final KafkaProxyStatusFactory statusFactory;
    private final KpnpAbsencePolicy kpnpAbsent;

    /**
     * Constructs a reconciler for KafkaProxy resources, using the development default for
     * {@code KROXYLICIOUS_KPNP_ABSENT}.
     *
     * @param clock the clock used for condition timestamps
     * @param secureConfigInterpolator the interpolator for resolving secure config template expressions
     */
    public KafkaProxyReconciler(Clock clock, SecureConfigInterpolator secureConfigInterpolator) {
        this(clock, secureConfigInterpolator, KpnpAbsencePolicy.NO_NP);
    }

    /**
     * Constructs a reconciler for KafkaProxy resources.
     *
     * @param clock the clock used for condition timestamps
     * @param secureConfigInterpolator the interpolator for resolving secure config template expressions
     * @param kpnpAbsent the policy to apply when a proxy has no {@code KafkaProxyNetworkPolicy}
     */
    public KafkaProxyReconciler(Clock clock, SecureConfigInterpolator secureConfigInterpolator, KpnpAbsencePolicy kpnpAbsent) {
        this.statusFactory = new KafkaProxyStatusFactory(Objects.requireNonNull(clock));
        this.clock = clock;
        this.secureConfigInterpolator = secureConfigInterpolator;
        this.kpnpAbsent = Objects.requireNonNull(kpnpAbsent);
    }

    /**
     * Creates a new status factory for KafkaProxy resources.
     *
     * @param clock the clock used for condition timestamps
     * @return a new status factory instance
     */
    public static StatusFactory<KafkaProxy> newStatusFactory(Clock clock) {
        return new KafkaProxyStatusFactory(clock);
    }

    @Override
    public void initContext(
                            KafkaProxy proxy,
                            Context<KafkaProxy> context) {
        ProxyModelBuilder proxyModelBuilder = ProxyModelBuilder.contextBuilder();
        ProxyModel model = proxyModelBuilder.build(proxy, context);
        boolean hasClusters = !model.clustersWithValidNetworking().isEmpty();
        ConfigurationFragment<Configuration> fragment = null;
        if (hasClusters) {
            fragment = generateProxyConfig(model, proxy);
        }
        KafkaProxyNetworkPolicy effectivePolicy = EffectiveKafkaProxyNetworkPolicy
                .select(context.getSecondaryResources(KafkaProxyNetworkPolicy.class))
                .orElse(null);
        KafkaProxyContext.init(context,
                effectivePolicy,
                kpnpAbsent,
                VirtualKafkaClusterReconciler.newStatusFactory(clock),
                model,
                fragment);
    }

    private ConfigurationFragment<Configuration> generateProxyConfig(ProxyModel model, KafkaProxy proxy) {

        var allFilterDefinitions = buildFilterDefinitions(model);
        Map<String, ConfigurationFragment<NamedFilterDefinition>> namedDefinitions = allFilterDefinitions.stream()
                .collect(Collectors.toMap(
                        cf -> cf.fragment().name(),
                        Function.identity()));

        var eligibleClusters = eligibleClusters(namedDefinitions.keySet(), model);

        var clusterDefinitionFragments = buildClusterDefinitions(eligibleClusters);
        var virtualClusterFragments = eligibleClusters.stream()
                .map(cluster -> buildVirtualCluster(cluster, model.networkingModel(), secureConfigInterpolator))
                .toList();

        List<ClusterDefinition> clusterDefinitions = clusterDefinitionFragments.stream()
                .map(ConfigurationFragment::fragment)
                .toList();

        List<VirtualCluster> virtualClusters = virtualClusterFragments.stream()
                .map(ConfigurationFragment::fragment)
                .toList();

        List<NamedFilterDefinition> referencedFilters = virtualClusters.stream()
                .flatMap(vc -> Optional.ofNullable(vc.filters()).stream().flatMap(Collection::stream))
                .distinct()
                .map(filterName -> namedDefinitions.get(filterName).fragment()).toList();

        var allFragments = Stream.of(allFilterDefinitions, clusterDefinitionFragments, virtualClusterFragments).flatMap(Collection::stream).toList();

        var allVolumes = allFragments.stream()
                .flatMap(fd -> fd.volumes().stream())
                .collect(Collectors.toCollection(() -> new TreeSet<>(Comparator.comparing(Volume::getName).reversed())));

        var allMounts = allFragments.stream()
                .flatMap(fd -> fd.mounts().stream())
                .collect(Collectors.toCollection(() -> new TreeSet<>(Comparator.comparing(VolumeMount::getMountPath).reversed())));

        return new ConfigurationFragment<>(
                new Configuration(
                        new ManagementConfiguration(null, null, new EndpointsConfiguration(new PrometheusMetricsConfig())),
                        clusterDefinitions,
                        referencedFilters,
                        null, // no defaultFilters <= each of the virtualClusters specifies its own
                        null, // no router definitions
                        virtualClusters,
                        List.of(),
                        false,
                        // micrometer
                        Optional.empty(),
                        NetworkDefinitionBuilder.build(proxy)),
                allVolumes,
                allMounts);
    }

    /**
     * The clusters which will appear in the proxy configuration, being those with valid networking whose
     * filters all built successfully.
     *
     * @param successfullyBuiltFilterNames names of the filter definitions which built successfully
     * @param model the proxy model
     * @return the clusters to be included in the proxy configuration
     */
    private static List<ClusterResolutionResult> eligibleClusters(Set<String> successfullyBuiltFilterNames, ProxyModel model) {
        return model.clustersWithValidNetworking().stream()
                .filter(cluster -> cluster.filterResolutionResults().stream().allMatch(
                        filterResult -> successfullyBuiltFilterNames.contains(filterDefinitionName(filterResult.reference()))))
                .toList();
    }

    /**
     * Builds one cluster definition per distinct {@code KafkaService} targeted by the given clusters, so that
     * virtual clusters sharing a {@code KafkaService} share a single definition.
     *
     * @param clusters the clusters to be included in the proxy configuration
     * @return cluster definition fragments, ordered by definition name
     */
    private static List<ConfigurationFragment<ClusterDefinition>> buildClusterDefinitions(List<ClusterResolutionResult> clusters) {
        return clusters.stream()
                .collect(Collectors.toMap(KafkaProxyReconciler::clusterDefinitionName,
                        cluster -> cluster.serviceResolutionResult().referentResource(),
                        (a, b) -> a,
                        TreeMap::new))
                .entrySet().stream()
                .map(entry -> buildClusterDefinition(entry.getKey(), entry.getValue()))
                .toList();
    }

    private static ConfigurationFragment<ClusterDefinition> buildClusterDefinition(String name, KafkaService kafkaService) {
        return buildTargetCluster(kafkaService)
                .map(targetCluster -> new ClusterDefinition(name,
                        targetCluster.bootstrapServers(),
                        targetCluster.tls().orElse(null),
                        targetCluster.selectionStrategy(),
                        targetCluster.connectTimeout()));
    }

    private List<ConfigurationFragment<NamedFilterDefinition>> buildFilterDefinitions(ProxyModel model) {
        List<ConfigurationFragment<NamedFilterDefinition>> filterDefinitions = new ArrayList<>();
        Set<NamedFilterDefinition> uniqueValues = new HashSet<>();
        for (ClusterResolutionResult cluster : model.clustersWithValidNetworking()) {
            for (ConfigurationFragment<NamedFilterDefinition> namedFilterDefinitionAndFiles : filterDefinitions(cluster)) {
                if (uniqueValues.add(namedFilterDefinitionAndFiles.fragment())) {
                    filterDefinitions.add(namedFilterDefinitionAndFiles);
                }
            }
        }
        filterDefinitions.sort(Comparator.comparing(cf -> cf.fragment().name()));
        return filterDefinitions;
    }

    private static List<String> filterNamesForCluster(ClusterResolutionResult cluster) {
        return cluster.filterResolutionResults().stream()
                .map(ResolutionResult::reference)
                .map(KafkaProxyReconciler::filterDefinitionName)
                .toList();
    }

    private static String filterDefinitionName(LocalRef<?> filterCrRef) {
        return filterCrRef.getName() + "." + filterCrRef.getKind() + "." + filterCrRef.getGroup();
    }

    private List<ConfigurationFragment<NamedFilterDefinition>> filterDefinitions(ClusterResolutionResult cluster) {

        return cluster.filterResolutionResults().stream()
                .map(ResolutionResult::referentResource)
                .map(filterCr -> {
                    String filterDefinitionName = filterDefinitionName(ResourcesUtil.toLocalRef(filterCr));
                    var spec = filterCr.getSpec();
                    String type = spec.getType();
                    SecureConfigInterpolator.InterpolationResult interpolationResult = interpolateConfig(spec);
                    return new ConfigurationFragment<>(new NamedFilterDefinition(filterDefinitionName, type, interpolationResult.config()),
                            interpolationResult.volumes(),
                            interpolationResult.mounts());

                }).toList();
    }

    private SecureConfigInterpolator.InterpolationResult interpolateConfig(KafkaProtocolFilterSpec spec) {
        Object configTemplate = Objects.requireNonNull(spec.getConfigTemplate(), "ConfigTemplate is required in the KafkaProtocolFilterSpec");
        return secureConfigInterpolator.interpolate(configTemplate);
    }

    private static ConfigurationFragment<VirtualCluster> buildVirtualCluster(ClusterResolutionResult cluster,
                                                                             ProxyNetworkingModel ingressModel,
                                                                             SecureConfigInterpolator secureConfigInterpolator) {

        ProxyNetworkingModel.ClusterNetworkingModel clusterNetworkingModel = ingressModel.clusterIngressModel(cluster.cluster()).orElseThrow();
        var gatewayFragments = ConfigurationFragment.reduce(clusterNetworkingModel.clusterIngressNetworkingModelResults().stream()
                .map(ProxyNetworkingModel.ClusterIngressNetworkingModelResult::clusterIngressNetworkingModel)
                .map(KafkaProxyReconciler::buildVirtualClusterGateway).toList());

        return ConfigurationFragment.combine(gatewayFragments, buildSubjectBuilder(cluster.cluster(), secureConfigInterpolator),
                (gateways, sbConfig) -> new VirtualCluster(
                        name(cluster.cluster()),
                        null,
                        new RouteTarget(clusterDefinitionName(cluster), null),
                        gateways,
                        false,
                        false,
                        filterNamesForCluster(cluster),
                        sbConfig.orElse(null),
                        null,
                        null));
    }

    private static ConfigurationFragment<Optional<TransportSubjectBuilderConfig>> buildSubjectBuilder(
                                                                                                      VirtualKafkaCluster cluster,
                                                                                                      SecureConfigInterpolator secureConfigInterpolator) {
        TlsSubjectBuilder tlsSubjectBuilder = cluster.getSpec().getTlsSubjectBuilder();
        if (tlsSubjectBuilder == null) {
            return ConfigurationFragment.empty();
        }
        var configTemplateObj = tlsSubjectBuilder.getConfigTemplate();
        Object configForInterpolation = (configTemplateObj != null) ? configTemplateObj.getAdditionalProperties() : null;
        SecureConfigInterpolator.InterpolationResult interpolationResult = secureConfigInterpolator.interpolate(configForInterpolation);
        return new ConfigurationFragment<>(
                Optional.of(new TransportSubjectBuilderConfig(tlsSubjectBuilder.getType(), interpolationResult.config())),
                interpolationResult.volumes(),
                interpolationResult.mounts());
    }

    /**
     * The name of the cluster definition for the {@code KafkaService} targeted by the given cluster. Cluster
     * definitions are deduplicated, so virtual clusters targeting the same {@code KafkaService} share one
     * definition. That is safe because {@link ClusterDefinition#toTargetCluster()} gives each reference its
     * own bootstrap selection strategy.
     *
     * @param cluster the cluster resolution result
     * @return the name of the cluster definition the virtual cluster should target
     */
    private static String clusterDefinitionName(ClusterResolutionResult cluster) {
        return name(cluster.serviceResolutionResult().referentResource());
    }

    /**
     * Builds a virtual cluster gateway configuration fragment from the given networking model.
     *
     * @param gateway the cluster ingress networking model to build the gateway from
     * @return a configuration fragment containing the virtual cluster gateway
     */
    public static ConfigurationFragment<VirtualClusterGateway> buildVirtualClusterGateway(ClusterIngressNetworkingModel gateway) {

        var tlsConfigFragment = gateway.downstreamTls()
                .map(KafkaProxyReconciler::buildTlsFragment)
                .orElse(ConfigurationFragment.empty());

        var volumes = tlsConfigFragment.volumes();
        var mounts = tlsConfigFragment.mounts();

        PortIdentifiesNodeIdentificationStrategy portIdentifiesNode = null;
        SniHostIdentifiesNodeIdentificationStrategy sniHostIdentifiesNode = null;
        NodeIdentificationStrategyFactory nodeIdentificationStrategy = gateway.nodeIdentificationStrategy();
        if (nodeIdentificationStrategy instanceof PortIdentifiesNodeIdentificationStrategy port) {
            portIdentifiesNode = port;
        }
        else if (nodeIdentificationStrategy instanceof SniHostIdentifiesNodeIdentificationStrategy sniHost) {
            sniHostIdentifiesNode = sniHost;
        }
        else {
            throw new IllegalStateException("Unsupported node identification strategy: " + nodeIdentificationStrategy);
        }

        ProxyProtocolConfig proxyProtocolConfig = buildProxyProtocolConfig(gateway);

        return new ConfigurationFragment<>(new VirtualClusterGateway(name(gateway.ingress()),
                portIdentifiesNode,
                sniHostIdentifiesNode,
                tlsConfigFragment.fragment(),
                proxyProtocolConfig), volumes, mounts);
    }

    @Nullable
    private static ProxyProtocolConfig buildProxyProtocolConfig(ClusterIngressNetworkingModel gateway) {
        return gateway.proxyProtocolMode().map(ProxyProtocolConfig::new).orElse(null);
    }

    private static ConfigurationFragment<Optional<Tls>> buildTlsFragment(io.kroxylicious.kubernetes.api.v1alpha1.virtualkafkaclusterspec.ingresses.Tls ingressTls) {
        return ConfigurationFragment.combine(
                buildKeyProvider(ingressTls.getCertificateRef(), SERVER_CERTS_BASE_DIR),
                buildTrustProvider(true, ingressTls.getTrustAnchorRef(), ingressTls.getTlsClientAuthentication(), SERVER_TRUSTED_CERTS_BASE_DIR),
                (keyProviderOpt, trustProvider) -> Optional.of(
                        new Tls(keyProviderOpt.orElse(null),
                                trustProvider.orElse(null),
                                buildCipherSuites(ingressTls.getCipherSuites()).orElse(null),
                                buildProtocols(ingressTls.getProtocols()).orElse(null))));
    }

    private static ConfigurationFragment<TargetCluster> buildTargetCluster(KafkaService kafkaServiceRef) {
        return buildTargetClusterTls(kafkaServiceRef)
                .map(tls -> {
                    if (kafkaServiceRef.getStatus().getBootstrapServers() != null) {
                        return new TargetCluster(kafkaServiceRef.getStatus().getBootstrapServers(), tls);
                    }
                    else {
                        throw new ResourceNotFoundException("Bootstrap server address not found");
                    }
                });
    }

    private static ConfigurationFragment<Optional<Tls>> buildTargetClusterTls(KafkaService kafkaServiceRef) {
        // Read TLS configuration exclusively from status (reconciled state)
        var statusTls = Optional.ofNullable(kafkaServiceRef.getStatus())
                .map(KafkaServiceStatus::getTls);

        if (statusTls.isEmpty()) {
            return ConfigurationFragment.empty();
        }

        var tls = statusTls.get();

        // Build key provider from status certificateRef (if present)
        ConfigurationFragment<Optional<KeyProvider>> keyProviderFragment = Optional.ofNullable(tls.getCertificateRef())
                .map(ref -> buildKeyProvider(ref, CLIENT_CERTS_BASE_DIR))
                .orElse(ConfigurationFragment.empty());

        // Build trust provider from status trustAnchorRef (if present)
        ConfigurationFragment<Optional<TrustProvider>> trustProviderFragment = Optional.ofNullable(tls.getTrustAnchorRef())
                .map(ref -> buildTrustProvider(false, ref, null, CLIENT_TRUSTED_CERTS_BASE_DIR))
                .orElse(ConfigurationFragment.empty());

        // Combine fragments
        return ConfigurationFragment.combine(
                keyProviderFragment,
                trustProviderFragment,
                (keyProviderOpt, trustProviderOpt) -> {
                    // Only create Tls if at least one component is present
                    if (keyProviderOpt.isEmpty() && trustProviderOpt.isEmpty()) {
                        return Optional.empty();
                    }

                    // Extract cipher suites and protocols from status TLS
                    AllowDeny<String> cipherSuites = buildCipherSuites(tls.getCipherSuites()).orElse(null);
                    AllowDeny<String> protocols = buildProtocols(tls.getProtocols()).orElse(null);

                    return Optional.of(new Tls(
                            keyProviderOpt.orElse(null),
                            trustProviderOpt.orElse(null),
                            cipherSuites,
                            protocols));
                });
    }

    private static ConfigurationFragment<Optional<KeyProvider>> buildKeyProvider(@Nullable CertificateRef certificateRef, Path parent) {
        return Optional.ofNullable(certificateRef)
                .filter(ResourcesUtil::isSecret)
                .map(ref -> {
                    var volume = new VolumeBuilder()
                            .withName(ResourcesUtil.volumeName("", SECRET_PLURAL, ref.getName()))
                            .withNewSecret()
                            .withSecretName(ref.getName())
                            .endSecret()
                            .build();
                    Path mountPath = parent.resolve(ref.getName());
                    var mount = new VolumeMountBuilder()
                            .withName(ResourcesUtil.volumeName("", SECRET_PLURAL, ref.getName()))
                            .withMountPath(mountPath.toString())
                            .withReadOnly(true)
                            .build();
                    var keyPath = mountPath.resolve("tls.key");
                    var crtPath = mountPath.resolve("tls.crt");
                    return new ConfigurationFragment<>(
                            Optional.<KeyProvider> of(new KeyPair(keyPath.toString(), crtPath.toString(), null)),
                            Set.of(volume),
                            Set.of(mount));
                }).orElse(ConfigurationFragment.empty());
    }

    /**
     * Builds TrustProvider configuration from a TrustAnchorRef.
     *
     * @param forServer true for server-side TLS, false for client-side
     * @param trustAnchorRef trust anchor reference (nullable - returns empty if null)
     * @param clientAuthentication TLS client auth settings (server-side only)
     * @param parent base path for volume mounts
     * @return configuration fragment with TrustProvider, or empty if trustAnchorRef is null
     */
    private static ConfigurationFragment<Optional<TrustProvider>> buildTrustProvider(
                                                                                     boolean forServer,
                                                                                     @Nullable TrustAnchorRef trustAnchorRef,
                                                                                     @Nullable TlsClientAuthentication clientAuthentication,
                                                                                     Path parent) {

        if (trustAnchorRef == null) {
            return ConfigurationFragment.empty();
        }

        // Defensive validation
        if (trustAnchorRef.getRef() == null || trustAnchorRef.getRef().getName() == null) {
            return ConfigurationFragment.empty();
        }

        // Derive resource type and store type from TrustAnchorRef
        boolean isSecret = trustAnchorRef.getRef().getKind() != null
                && ResourcesUtil.isSecret(trustAnchorRef.getRef());
        String storeType = (trustAnchorRef.getStoreType() != null)
                ? trustAnchorRef.getStoreType()
                : ResourcesUtil.deriveStoreTypeFromKeySuffix(trustAnchorRef);

        // Build volume
        String volType = isSecret ? SECRET_PLURAL : CONFIGMAP_PLURAL;
        String volName = ResourcesUtil.volumeName("", volType, trustAnchorRef.getRef().getName());

        var vol = new VolumeBuilder().withName(volName);
        if (isSecret) {
            vol.withNewSecret().withSecretName(trustAnchorRef.getRef().getName()).endSecret();
        }
        else {
            vol.withNewConfigMap().withName(trustAnchorRef.getRef().getName()).endConfigMap();
        }

        // Build volume mount
        Path mountPath = parent.resolve(trustAnchorRef.getRef().getName());
        var mount = new VolumeMountBuilder()
                .withName(volName)
                .withMountPath(mountPath.toString())
                .withReadOnly(true)
                .build();

        // Build TrustProvider
        TrustProvider trust = new TrustStore(
                mountPath.resolve(trustAnchorRef.getKey()).toString(),
                null,
                storeType,
                forServer ? buildTlsServerOptions(clientAuthentication) : null);

        return new ConfigurationFragment<>(Optional.of(trust), Set.of(vol.build()), Set.of(mount));
    }

    /**
     * The happy path, where all the dependent resources expressed a desired state.
     */
    @Override
    public UpdateControl<KafkaProxy> reconcile(KafkaProxy primary,
                                               Context<KafkaProxy> context) {
        Integer readyReplicas = context.getSecondaryResource(Deployment.class, DEPLOYMENT_DEP)
                .map(Deployment::getStatus)
                .map(DeploymentStatus::getReadyReplicas)
                .orElse(0);

        // Need to be explicit with the type here to stop SonarQube from complaining
        DeprecationCheckContext<KafkaProxySpec, KafkaProxyStatus, KafkaProxy, StatusFactory<KafkaProxy>> deprecationCheckContext = new DeprecationCheckContext<>(primary,
                statusFactory);
        DEPRECATION_CHECKERS.forEach(checker -> checker.check(deprecationCheckContext));

        var newConditions = new ArrayList<>(deprecationCheckContext.conditions());
        var existingConditionsWithoutOutdatedDeprecations = removeOutdatedDeprecations(primary, newConditions);

        newConditions.add(statusFactory.newTrueCondition(primary, Condition.Type.Ready));
        var update = statusFactory.kafkaProxyStatusPatch(primary, existingConditionsWithoutOutdatedDeprecations, ResourceState.fromList(newConditions), readyReplicas);
        var uc = UpdateControl.patchStatus(update);
        if (LOGGER.isInfoEnabled()) {
            LOGGER.atInfo()
                    .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(primary))
                    .addKeyValue(OperatorLoggingKeys.NAME, name(primary))
                    .log("Completed reconciliation");
        }
        return uc;
    }

    private List<Condition> removeOutdatedDeprecations(KafkaProxy primary, List<Condition> newConditions) {
        var existingConditions = new ArrayList<>(Optional.ofNullable(primary.getStatus())
                .map(KafkaProxyStatus::getConditions)
                .orElse(List.of()));

        // If existingConditions and newConditions both contain the same DeprecationWarning, keep it and let
        // statusFactory.kafkaProxyStatusPatch handle replacement (it preserves lastTransitionTime).
        // If existingConditions contains an outdated DeprecationWarning (not in newConditions), remove it so
        // statusFactory.kafkaProxyStatusPatch does not include it in the status.
        existingConditions.removeIf(existingCondition -> {
            Predicate<Condition> isDeprecationWarning = c -> c.getType().equals(Condition.Type.DeprecationWarning);
            Predicate<Condition> hasSameMessage = c -> c.getMessage().equals(existingCondition.getMessage());

            return isDeprecationWarning.test(existingCondition)
                    && newConditions.stream().noneMatch(isDeprecationWarning.and(hasSameMessage));
        });

        return existingConditions;
    }

    /**
     * The unhappy path, where some dependent resource threw an exception
     */
    @Override
    public ErrorStatusUpdateControl<KafkaProxy> updateErrorStatus(KafkaProxy proxy,
                                                                  Context<KafkaProxy> context,
                                                                  Exception e) {
        if (e instanceof StaleReferentStatusException || e instanceof OperatorException && e.getCause() instanceof StaleReferentStatusException) {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.atDebug()
                        .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(proxy))
                        .addKeyValue(OperatorLoggingKeys.NAME, name(proxy))
                        .setCause(e)
                        .log("Completed reconciliation with stale referent");
            }
            return ErrorStatusUpdateControl.noStatusUpdate();
        }
        var uc = ErrorStatusUpdateControl.patchStatus(statusFactory.newUnknownConditionStatusPatch(proxy, Condition.Type.Ready, e));
        if (LOGGER.isInfoEnabled()) {
            LOGGER.atInfo()
                    .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(proxy))
                    .addKeyValue(OperatorLoggingKeys.NAME, name(proxy))
                    .addKeyValue(OperatorLoggingKeys.ERROR, e.toString())
                    .log("Completed reconciliation with error");
        }
        return uc;

    }

    @Override
    public List<EventSource<?, KafkaProxy>> prepareEventSources(EventSourceContext<KafkaProxy> context) {
        // How a VirtualKafkaCluster references a proxy; reused directly and as the tail of the transitive
        // filter/service relationships below.
        Relationship<KafkaProxy, VirtualKafkaCluster> vkcToProxy = Ref.toPrimary(vkc -> vkc.getSpec().getProxyRef());
        return List.of(
                // filter <- VirtualKafkaCluster.filterRefs; VirtualKafkaCluster -> proxy
                EventSourceBuilder.forSecondary(context, KafkaProtocolFilter.class)
                        .withName("filters")
                        .withRelationship(Ref.toPrimaryVia(VirtualKafkaCluster.class, Ref.refersToAny(vkc -> vkc.getSpec().getFilterRefs()), vkcToProxy))
                        .build(),
                EventSourceBuilder.forSecondary(context, VirtualKafkaCluster.class)
                        .withName("virtualkafkaclusters")
                        .withRelationship(vkcToProxy)
                        .build(),
                // KafkaService <- VirtualKafkaCluster.targetKafkaServiceRef; VirtualKafkaCluster -> proxy
                EventSourceBuilder.forSecondary(context, KafkaService.class)
                        .withName("kafkaservices")
                        .withRelationship(Ref.toPrimaryVia(VirtualKafkaCluster.class, Ref.refersTo(vkc -> vkc.getSpec().getTargetKafkaServiceRef()), vkcToProxy))
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProxyIngress.class)
                        .withName("ingresses")
                        .withRelationship(Ref.toPrimary(ingress -> ingress.getSpec().getProxyRef()))
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProxyNetworkPolicy.class)
                        .withName(KPNP_EVENT_SOURCE_NAME)
                        .withRelationship(Ref.toPrimary(KafkaProxyReconciler::policyProxyRef))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, NetworkPolicy.class)
                        .withName(NetworkPolicyDependentResource.EVENT_SOURCE_NAME)
                        .withMappers(NetworkPolicyEventSourceMappers.networkPoliciesOfProxy(context),
                                NetworkPolicyEventSourceMappers.networkPolicyToProxy(context))
                        .build());
    }

    /**
     * Extracts the {@code KafkaProxy} reference from a {@code KafkaProxyNetworkPolicy}, tolerating
     * a missing spec (the schema requires the nested fields, but the API server admits an absent
     * spec, so the mappers must not assume it is present).
     *
     * @param kpnp the policy
     * @return its {@code spec.kafkaProxy.proxyRef}, or {@code null} when absent
     */
    @Nullable
    static ProxyRef policyProxyRef(KafkaProxyNetworkPolicy kpnp) {
        return Optional.ofNullable(kpnp.getSpec())
                .map(KafkaProxyNetworkPolicySpec::getKafkaProxy)
                .map(io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxy::getProxyRef)
                .orElse(null);
    }

    private static Optional<AllowDeny<String>> buildProtocols(@Nullable Protocols protocols) {
        return Optional.ofNullable(protocols)
                .map(p -> new AllowDeny<>(p.getAllow(), new HashSet<>(p.getDeny())));
    }

    private static Optional<AllowDeny<String>> buildCipherSuites(@Nullable CipherSuites cipherSuites) {
        return Optional.ofNullable(cipherSuites)
                .map(c -> new AllowDeny<>(c.getAllow(), new HashSet<>(c.getDeny())));
    }

    private static ServerOptions buildTlsServerOptions(@Nullable TlsClientAuthentication clientAuthentication) {
        var knownNames = Arrays.stream(TlsClientAuth.values())
                .map(TlsClientAuth::name)
                .collect(Collectors.toSet());

        var clientAuth = Optional.ofNullable(clientAuthentication)
                .map(TlsClientAuthentication::getValue)
                .filter(knownNames::contains)
                .map(TlsClientAuth::valueOf)
                .orElse(TlsClientAuth.REQUIRED);
        return new ServerOptions(clientAuth);
    }

}
