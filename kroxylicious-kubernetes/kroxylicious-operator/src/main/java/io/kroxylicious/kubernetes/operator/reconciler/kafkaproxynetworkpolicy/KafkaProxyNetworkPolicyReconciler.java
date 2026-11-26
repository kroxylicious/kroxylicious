/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.reconciler.kafkaproxynetworkpolicy;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ErrorStatusUpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import io.javaoperatorsdk.operator.processing.event.source.EventSource;

import io.kroxylicious.kubernetes.api.common.Condition;
import io.kroxylicious.kubernetes.api.common.FilterRef;
import io.kroxylicious.kubernetes.api.common.IngressRef;
import io.kroxylicious.kubernetes.api.common.KafkaServiceRef;
import io.kroxylicious.kubernetes.api.common.LocalRef;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProtocolFilter;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyIngress;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaProxyNetworkPolicyStatus;
import io.kroxylicious.kubernetes.api.v1alpha1.KafkaService;
import io.kroxylicious.kubernetes.api.v1alpha1.VirtualKafkaCluster;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProtocolFilters;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaProxyIngresses;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicyspec.KafkaServices;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProxyIngressesBuilder;
import io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaServicesBuilder;
import io.kroxylicious.kubernetes.operator.OperatorLoggingKeys;
import io.kroxylicious.kubernetes.operator.ResourceState;
import io.kroxylicious.kubernetes.operator.ResourcesUtil;
import io.kroxylicious.kubernetes.operator.StatusFactory;
import io.kroxylicious.kubernetes.operator.checksum.MetadataChecksumGenerator;
import io.kroxylicious.kubernetes.operator.eventsource.EventSourceBuilder;
import io.kroxylicious.kubernetes.operator.eventsource.Ref;
import io.kroxylicious.kubernetes.operator.informer.SharedInformerManager;
import io.kroxylicious.kubernetes.operator.networkpolicy.EffectiveKafkaProxyNetworkPolicy;
import io.kroxylicious.kubernetes.operator.networkpolicy.ErrorPolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.OpenShiftRouteIngressPolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.PolicyTarget;
import io.kroxylicious.kubernetes.operator.networkpolicy.PolicyTargets;

import static io.kroxylicious.kubernetes.operator.ResourcesUtil.name;
import static io.kroxylicious.kubernetes.operator.ResourcesUtil.namespace;

/**
 * Reconciles a {@link KafkaProxyNetworkPolicy} resource.
 * <p>
 * This reconciler is responsible for resolving the resources referenced by a policy, validating the
 * rules declared for them, reporting whether every target attached to the proxy has an entry in the
 * policy (exhaustiveness), and resolving the "at most one policy per proxy" conflict. It does not
 * create {@code NetworkPolicy} resources: generation is performed by the {@code KafkaProxy}
 * reconciler.
 * <p>
 * The reconciler reports:
 * <ul>
 *     <li>a roll-up {@link Condition.Type#ResolvedRefs} condition, false when the proxy or any
 *     referenced resource cannot be found, has not resolved its own references, or does not resolve
 *     to this policy's proxy;</li>
 *     <li>a roll-up {@link Condition.Type#Accepted} condition, false when the policy is not the
 *     effective policy for its proxy, declares a duplicate target, declares rules that are invalid
 *     for the target's mechanism, or omits a target attached to the proxy;</li>
 *     <li>the same {@code ResolvedRefs}/{@code Accepted} conditions per declared ingress, service
 *     and filter entry, in spec order.</li>
 * </ul>
 */
public class KafkaProxyNetworkPolicyReconciler implements Reconciler<KafkaProxyNetworkPolicy> {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProxyNetworkPolicyReconciler.class);
    private static final String UNKNOWN_REF_NAME = "<unknown>";
    private static final String KAFKA_PROXY_INGRESS_KIND = "KafkaProxyIngress";
    private static final String KAFKA_SERVICE_KIND = "KafkaService";
    private static final String KAFKA_PROTOCOL_FILTER_KIND = "KafkaProtocolFilter";

    /** Event source name for the {@code KafkaProxy} named by {@code spec.kafkaProxy.proxyRef}. */
    static final String PROXY_EVENT_SOURCE_NAME = "proxy";
    /** Event source name for the {@code KafkaProxyIngress}es declared by the policy. */
    static final String INGRESS_EVENT_SOURCE_NAME = "ingresses";
    /** Event source name for the {@code KafkaService}s declared by the policy. */
    static final String SERVICE_EVENT_SOURCE_NAME = "services";
    /** Event source name for the {@code KafkaProtocolFilter}s declared by the policy. */
    static final String FILTER_EVENT_SOURCE_NAME = "filters";
    /** Event source name for every {@code KafkaProxyIngress} attached to the policy's proxy. */
    static final String ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME = "allIngressesOfProxy";
    /** Event source name for the {@code VirtualKafkaCluster}s referencing the policy's proxy. */
    static final String VIRTUAL_KAFKA_CLUSTERS_EVENT_SOURCE_NAME = "virtualKafkaClusters";
    /** Event source name for every {@code KafkaService} reachable via the proxy's clusters. */
    static final String ALL_PROXY_SERVICES_EVENT_SOURCE_NAME = "allServicesOfProxy";
    /** Event source name for every {@code KafkaProtocolFilter} reachable via the proxy's clusters. */
    static final String ALL_PROXY_FILTERS_EVENT_SOURCE_NAME = "allFiltersOfProxy";
    /** Event source name for every {@code KafkaProxyNetworkPolicy} targeting the same proxy. */
    static final String POLICIES_EVENT_SOURCE_NAME = "policies";

    private record EntryResult<T extends HasMetadata>(String refName, PolicyTarget<T> target) {

        Optional<PolicyTarget.ReasonMessage> validateAccepted(KafkaProxyNetworkPolicy policy) {
            return target.validateAccepted(policy);
        }
    }

    private final KafkaProxyNetworkPolicyStatusFactory statusFactory;
    private final SharedInformerManager sharedInformerManager;

    /**
     * Constructs a reconciler for {@code KafkaProxyNetworkPolicy} resources.
     *
     * @param clock the clock used for condition timestamps
     * @param sharedInformerManager the shared informer manager used for secondary event sources
     */
    public KafkaProxyNetworkPolicyReconciler(Clock clock, SharedInformerManager sharedInformerManager) {
        this.statusFactory = new KafkaProxyNetworkPolicyStatusFactory(Objects.requireNonNull(clock));
        this.sharedInformerManager = Objects.requireNonNull(sharedInformerManager);
    }

    /**
     * Creates a new status factory for {@code KafkaProxyNetworkPolicy} resources.
     *
     * @param clock the clock used for condition timestamps
     * @return a new status factory instance
     */
    public static StatusFactory<KafkaProxyNetworkPolicy> newStatusFactory(Clock clock) {
        return new KafkaProxyNetworkPolicyStatusFactory(clock);
    }

    @Override
    public List<EventSource<?, KafkaProxyNetworkPolicy>> prepareEventSources(EventSourceContext<KafkaProxyNetworkPolicy> context) {
        return List.of(
                EventSourceBuilder.forSecondary(context, KafkaProxy.class)
                        .withName(PROXY_EVENT_SOURCE_NAME)
                        .withRelationship(Ref.toSecondary(KafkaProxyNetworkPolicyReconciler::proxyRef))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProxyIngress.class)
                        .withName(INGRESS_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withRelationship(Ref.toSecondaries(KafkaProxyNetworkPolicyReconciler::ingressRefs))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaService.class)
                        .withName(SERVICE_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withRelationship(Ref.toSecondaries(KafkaProxyNetworkPolicyReconciler::serviceRefs))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProtocolFilter.class)
                        .withName(FILTER_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withRelationship(Ref.toSecondaries(KafkaProxyNetworkPolicyReconciler::filterRefs))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProxyIngress.class)
                        .withName(ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withMappers(KafkaProxyNetworkPolicyEventSourceMappers.allIngressesOfProxy(context),
                                KafkaProxyNetworkPolicyEventSourceMappers.allIngressesOfProxyToKpnps(context))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, VirtualKafkaCluster.class)
                        .withName(VIRTUAL_KAFKA_CLUSTERS_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withMappers(KafkaProxyNetworkPolicyEventSourceMappers.virtualKafkaClustersOfProxy(context),
                                KafkaProxyNetworkPolicyEventSourceMappers.virtualKafkaClustersOfProxyToKpnps(context))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaService.class)
                        .withName(ALL_PROXY_SERVICES_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withMappers(KafkaProxyNetworkPolicyEventSourceMappers.allServicesOfProxy(context),
                                KafkaProxyNetworkPolicyEventSourceMappers.allServicesOfProxyToKpnps(context))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProtocolFilter.class)
                        .withName(ALL_PROXY_FILTERS_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withMappers(KafkaProxyNetworkPolicyEventSourceMappers.allFiltersOfProxy(context),
                                KafkaProxyNetworkPolicyEventSourceMappers.allFiltersOfProxyToKpnps(context))
                        .withoutFreshStatus()
                        .build(),
                EventSourceBuilder.forSecondary(context, KafkaProxyNetworkPolicy.class)
                        .withName(POLICIES_EVENT_SOURCE_NAME)
                        .withSharedInformer(sharedInformerManager)
                        .withMappers(KafkaProxyNetworkPolicyEventSourceMappers.policiesForSameProxy(context),
                                KafkaProxyNetworkPolicyEventSourceMappers.policiesForSameProxyToKpnps(context))
                        .withoutFreshStatus()
                        .build());
    }

    @Override
    public UpdateControl<KafkaProxyNetworkPolicy> reconcile(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                            Context<KafkaProxyNetworkPolicy> context) {
        String proxyName = KafkaProxyNetworkPolicyEventSourceMappers.proxyName(kafkaProxyNetworkPolicy);
        Optional<KafkaProxy> proxyOpt = context.getSecondaryResource(KafkaProxy.class, PROXY_EVENT_SOURCE_NAME);

        List<VirtualKafkaCluster> clusters = context.getSecondaryResourcesAsStream(VirtualKafkaCluster.class, VIRTUAL_KAFKA_CLUSTERS_EVENT_SOURCE_NAME)
                .toList();
        Set<String> reachableServiceNames = clusters.stream()
                .map(cluster -> cluster.getSpec().getTargetKafkaServiceRef())
                .filter(Objects::nonNull)
                .map(LocalRef::getName)
                .collect(Collectors.toSet());
        Set<String> reachableFilterNames = clusters.stream()
                .flatMap(cluster -> Optional.ofNullable(cluster.getSpec().getFilterRefs()).orElse(List.of()).stream())
                .map(FilterRef::getName)
                .collect(Collectors.toSet());

        boolean openShiftRoutesSupported = openShiftRoutesSupported(context);
        List<EntryResult<KafkaProxyIngress>> ingressResults = resolveEntries(
                context, KafkaProxyIngress.class, INGRESS_EVENT_SOURCE_NAME,
                new EntryList<>(ingressEntries(kafkaProxyNetworkPolicy), KafkaProxyIngresses::getIngressRef,
                        "kafkaProxyIngresses", "ingressRef", KAFKA_PROXY_INGRESS_KIND),
                (ingress, path) -> PolicyTargets.targetForIngress(ingress, proxyName, path, openShiftRoutesSupported));
        List<EntryResult<KafkaService>> serviceResults = resolveEntries(
                context, KafkaService.class, SERVICE_EVENT_SOURCE_NAME,
                new EntryList<>(serviceEntries(kafkaProxyNetworkPolicy), KafkaServices::getServiceRef,
                        "kafkaServices", "serviceRef", KAFKA_SERVICE_KIND),
                (service, path) -> PolicyTargets.targetForService(service, reachableServiceNames, proxyName, path));
        List<EntryResult<KafkaProtocolFilter>> filterResults = resolveEntries(
                context, KafkaProtocolFilter.class, FILTER_EVENT_SOURCE_NAME,
                new EntryList<>(filterEntries(kafkaProxyNetworkPolicy), KafkaProtocolFilters::getFilterRef,
                        "kafkaProtocolFilters", "filterRef", KAFKA_PROTOCOL_FILTER_KIND),
                (filter, path) -> PolicyTargets.targetForFilter(filter, reachableFilterNames, proxyName, path));

        Optional<String> conflictingPolicyName = conflictingPolicyName(kafkaProxyNetworkPolicy, context);
        DuplicateTargets duplicates = duplicateTargets(kafkaProxyNetworkPolicy);
        Optional<String> duplicateEntry = duplicateEntryMessage(duplicates);
        List<String> missingTargets = missingTargets(context, ingressResults, serviceResults, filterResults);
        List<String> fallbackAliasConflicts = fallbackAliasConflicts(kafkaProxyNetworkPolicy, context, openShiftRoutesSupported);

        Condition resolvedRefs = resolvedRefsCondition(kafkaProxyNetworkPolicy, proxyOpt, ingressResults, serviceResults, filterResults);
        List<EntryResult<?>> allEntryResults = allResults(ingressResults, serviceResults, filterResults).toList();
        Condition accepted = acceptedCondition(kafkaProxyNetworkPolicy, resolvedRefs, conflictingPolicyName, duplicateEntry, allEntryResults, missingTargets,
                fallbackAliasConflicts);

        var ingressStatuses = buildIngressStatuses(kafkaProxyNetworkPolicy, proxyOpt, ingressResults, duplicates.ingressNames());
        var serviceStatuses = buildServiceStatuses(kafkaProxyNetworkPolicy, proxyOpt, serviceResults, duplicates.serviceNames());
        var filterStatuses = buildFilterStatuses(kafkaProxyNetworkPolicy, proxyOpt, filterResults, duplicates.filterNames());

        var update = statusFactory.policyStatusPatch(kafkaProxyNetworkPolicy,
                ResourceState.fromList(List.of(resolvedRefs, accepted)),
                ingressStatuses, serviceStatuses, filterStatuses,
                MetadataChecksumGenerator.NO_CHECKSUM_SPECIFIED);

        UpdateControl<KafkaProxyNetworkPolicy> updateControl;
        if (Condition.Status.TRUE.equals(resolvedRefs.getStatus()) && Condition.Status.TRUE.equals(accepted.getStatus())) {
            updateControl = UpdateControl.patchResourceAndStatus(update);
        }
        else {
            updateControl = UpdateControl.patchStatus(update);
        }

        if (LOGGER.isInfoEnabled()) {
            LOGGER.atInfo()
                    .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(kafkaProxyNetworkPolicy))
                    .addKeyValue(OperatorLoggingKeys.NAME, name(kafkaProxyNetworkPolicy))
                    .log("Completed reconciliation");
        }

        return updateControl;
    }

    private record EntryList<E>(List<E> entries,
                                Function<E, LocalRef<?>> refAccessor,
                                String listName,
                                String refFieldName,
                                String kind) {}

    private static <T extends HasMetadata, E> List<EntryResult<T>> resolveEntries(Context<KafkaProxyNetworkPolicy> context,
                                                                                  Class<T> resourceType,
                                                                                  String eventSourceName,
                                                                                  EntryList<E> entryList,
                                                                                  BiFunction<T, String, PolicyTarget<T>> targetFactory) {
        Map<String, T> resolvedByName = context
                .getSecondaryResourcesAsStream(resourceType, eventSourceName)
                .collect(ResourcesUtil.toByNameMap());
        List<EntryResult<T>> result = new ArrayList<>();
        for (int i = 0; i < entryList.entries().size(); i++) {
            E entry = entryList.entries().get(i);
            String refName = entryRefName(entryList.refAccessor().apply(entry));
            String path = "spec.%s[%d].%s.name".formatted(entryList.listName(), i, entryList.refFieldName());
            T resource = UNKNOWN_REF_NAME.equals(refName) ? null : resolvedByName.get(refName);
            PolicyTarget<T> target = resource == null
                    ? ErrorPolicyTarget.unresolvedRefs(Condition.REASON_REFS_NOT_FOUND,
                            "The %s '%s' referenced by %s was not found".formatted(entryList.kind(), refName, path))
                    : targetFactory.apply(resource, path);
            result.add(new EntryResult<>(refName, target));
        }
        return result;
    }

    private static String proxyMissingMessage(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return "KafkaProxy '%s' for spec.kafkaProxy.proxyRef.name not found"
                .formatted(KafkaProxyNetworkPolicyEventSourceMappers.proxyName(kafkaProxyNetworkPolicy));
    }

    private Condition resolvedRefsCondition(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                            Optional<KafkaProxy> proxyOpt,
                                            List<EntryResult<KafkaProxyIngress>> ingressResults,
                                            List<EntryResult<KafkaService>> serviceResults,
                                            List<EntryResult<KafkaProtocolFilter>> filterResults) {
        if (proxyOpt.isEmpty()) {
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs,
                    Condition.REASON_REFS_NOT_FOUND, proxyMissingMessage(kafkaProxyNetworkPolicy));
        }
        return allResults(ingressResults, serviceResults, filterResults)
                .map(result -> result.target().validateRefsResolved(kafkaProxyNetworkPolicy))
                .flatMap(Optional::stream)
                .findFirst()
                .map(issue -> statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs, issue.reason(), issue.message()))
                .orElseGet(() -> statusFactory.newTrueCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs));
    }

    private Condition acceptedCondition(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                        Condition resolvedRefs,
                                        Optional<String> conflictingPolicyName,
                                        Optional<String> duplicateEntry,
                                        List<EntryResult<?>> allResults,
                                        List<String> missingTargets,
                                        List<String> fallbackAliasConflicts) {
        if (conflictingPolicyName.isPresent()) {
            String proxyName = KafkaProxyNetworkPolicyEventSourceMappers.proxyName(kafkaProxyNetworkPolicy);
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_CONFLICTING,
                    "KafkaProxyNetworkPolicy '%s' is the effective policy for KafkaProxy '%s'".formatted(conflictingPolicyName.get(), proxyName));
        }
        if (!Condition.Status.TRUE.equals(resolvedRefs.getStatus())) {
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_INVALID,
                    "Other conditions prevent the resource being acceptable.");
        }
        if (duplicateEntry.isPresent()) {
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_INVALID, duplicateEntry.get());
        }
        Optional<PolicyTarget.ReasonMessage> targetIssue = allResults.stream()
                .map(result -> result.validateAccepted(kafkaProxyNetworkPolicy))
                .flatMap(Optional::stream)
                .findFirst();
        if (targetIssue.isPresent()) {
            PolicyTarget.ReasonMessage issue = targetIssue.get();
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted, issue.reason(), issue.message());
        }
        if (!missingTargets.isEmpty()) {
            String message = incompleteMessage(missingTargets);
            if (!fallbackAliasConflicts.isEmpty()) {
                message += ". " + String.join(" ", fallbackAliasConflicts);
            }
            return statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_INCOMPLETE, message);
        }
        return statusFactory.newTrueCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted);
    }

    private Optional<String> conflictingPolicyName(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                   Context<KafkaProxyNetworkPolicy> context) {
        String proxyName = KafkaProxyNetworkPolicyEventSourceMappers.proxyName(kafkaProxyNetworkPolicy);
        if (proxyName == null) {
            return Optional.empty();
        }
        Map<String, KafkaProxyNetworkPolicy> policiesByName = new TreeMap<>();
        context.getSecondaryResourcesAsStream(KafkaProxyNetworkPolicy.class, POLICIES_EVENT_SOURCE_NAME)
                .filter(policy -> Objects.equals(proxyName, KafkaProxyNetworkPolicyEventSourceMappers.proxyName(policy)))
                .forEach(policy -> policiesByName.putIfAbsent(name(policy), policy));
        policiesByName.putIfAbsent(name(kafkaProxyNetworkPolicy), kafkaProxyNetworkPolicy);
        KafkaProxyNetworkPolicy effective = EffectiveKafkaProxyNetworkPolicy.select(policiesByName.values())
                .orElse(kafkaProxyNetworkPolicy);
        if (name(effective).equals(name(kafkaProxyNetworkPolicy))) {
            return Optional.empty();
        }
        return Optional.of(name(effective));
    }

    private static String entryRefName(LocalRef<?> ref) {
        return ref == null || ref.getName() == null ? UNKNOWN_REF_NAME : ref.getName();
    }

    private record DuplicateTargets(Set<String> ingressNames, Set<String> serviceNames, Set<String> filterNames) {

        Optional<String> firstIngressName() {
            return first(ingressNames);
        }

        Optional<String> firstServiceName() {
            return first(serviceNames);
        }

        Optional<String> firstFilterName() {
            return first(filterNames);
        }

        private static Optional<String> first(Set<String> names) {
            return names.stream().sorted().findFirst();
        }
    }

    private static DuplicateTargets duplicateTargets(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return new DuplicateTargets(
                duplicateNames(ingressEntries(kafkaProxyNetworkPolicy).stream()
                        .map(KafkaProxyIngresses::getIngressRef)
                        .filter(Objects::nonNull)
                        .map(IngressRef::getName)
                        .toList()),
                duplicateNames(serviceEntries(kafkaProxyNetworkPolicy).stream()
                        .map(KafkaServices::getServiceRef)
                        .filter(Objects::nonNull)
                        .map(KafkaServiceRef::getName)
                        .toList()),
                duplicateNames(filterEntries(kafkaProxyNetworkPolicy).stream()
                        .map(KafkaProtocolFilters::getFilterRef)
                        .filter(Objects::nonNull)
                        .map(FilterRef::getName)
                        .toList()));
    }

    private static Optional<String> duplicateEntryMessage(DuplicateTargets duplicates) {
        return duplicates.firstIngressName()
                .map("spec.kafkaProxyIngresses contains more than one entry for KafkaProxyIngress '%s'"::formatted)
                .or(() -> duplicates.firstServiceName()
                        .map("spec.kafkaServices contains more than one entry for KafkaService '%s'"::formatted))
                .or(() -> duplicates.firstFilterName()
                        .map("spec.kafkaProtocolFilters contains more than one entry for KafkaProtocolFilter '%s'"::formatted));
    }

    private static Set<String> duplicateNames(List<String> names) {
        Set<String> seen = new LinkedHashSet<>();
        Set<String> duplicates = new LinkedHashSet<>();
        names.stream().filter(Objects::nonNull).forEach(name -> {
            if (!seen.add(name)) {
                duplicates.add(name);
            }
        });
        return duplicates;
    }

    private static Stream<EntryResult<?>> allResults(List<EntryResult<KafkaProxyIngress>> ingressResults,
                                                     List<EntryResult<KafkaService>> serviceResults,
                                                     List<EntryResult<KafkaProtocolFilter>> filterResults) {
        return Stream.concat(Stream.concat(ingressResults.stream(), serviceResults.stream()), filterResults.stream())
                .map(result -> (EntryResult<?>) result);
    }

    private static List<String> missingTargets(Context<KafkaProxyNetworkPolicy> context,
                                               List<EntryResult<KafkaProxyIngress>> ingressResults,
                                               List<EntryResult<KafkaService>> serviceResults,
                                               List<EntryResult<KafkaProtocolFilter>> filterResults) {
        List<String> missing = new ArrayList<>();
        addMissing(missing, KAFKA_PROXY_INGRESS_KIND, declaredNames(ingressResults),
                context.getSecondaryResourcesAsStream(KafkaProxyIngress.class, ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME).map(ResourcesUtil::name).toList());
        addMissing(missing, KAFKA_SERVICE_KIND, declaredNames(serviceResults),
                context.getSecondaryResourcesAsStream(KafkaService.class, ALL_PROXY_SERVICES_EVENT_SOURCE_NAME).map(ResourcesUtil::name).toList());
        addMissing(missing, KAFKA_PROTOCOL_FILTER_KIND, declaredNames(filterResults),
                context.getSecondaryResourcesAsStream(KafkaProtocolFilter.class, ALL_PROXY_FILTERS_EVENT_SOURCE_NAME).map(ResourcesUtil::name).toList());
        missing.sort(String::compareTo);
        return missing;
    }

    private static List<String> fallbackAliasConflicts(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                       Context<KafkaProxyNetworkPolicy> context,
                                                       boolean openShiftRoutesSupported) {
        if (!openShiftRoutesSupported) {
            return List.of();
        }
        return context.getSecondaryResourcesAsStream(KafkaProxyIngress.class, ALL_PROXY_INGRESSES_EVENT_SOURCE_NAME)
                .filter(OpenShiftRouteIngressPolicyTarget::isOpenShiftRoute)
                .map(ingress -> OpenShiftRouteIngressPolicyTarget.fallbackAliasConflict(kafkaProxyNetworkPolicy, true, ingress))
                .flatMap(Optional::stream)
                .map(PolicyTarget.ReasonMessage::message)
                .sorted()
                .toList();
    }

    private static <T extends HasMetadata> Set<String> declaredNames(List<EntryResult<T>> results) {
        return results.stream().map(EntryResult::refName).filter(Objects::nonNull).collect(Collectors.toSet());
    }

    private static void addMissing(List<String> missing, String kind, Set<String> declaredNames, List<String> attachedNames) {
        attachedNames.stream()
                .distinct()
                .filter(name -> !declaredNames.contains(name))
                .map(name -> kind + " '" + name + "'")
                .forEach(missing::add);
    }

    private static String incompleteMessage(List<String> missingTargets) {
        String joined = String.join(", ", missingTargets);
        if (missingTargets.size() == 1) {
            return "%s is attached to this proxy but has no entry in this KafkaProxyNetworkPolicy".formatted(joined);
        }
        return "%s are attached to this proxy but have no entry in this KafkaProxyNetworkPolicy".formatted(joined);
    }

    private List<io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProxyIngresses> buildIngressStatuses(
                                                                                                                                 KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                                                                                 Optional<KafkaProxy> proxyOpt,
                                                                                                                                 List<EntryResult<KafkaProxyIngress>> results,
                                                                                                                                 Set<String> duplicateNames) {
        Map<String, List<Condition>> previousConditions = Optional.ofNullable(kafkaProxyNetworkPolicy.getStatus())
                .map(KafkaProxyNetworkPolicyStatus::getKafkaProxyIngresses)
                .orElse(List.of())
                .stream()
                .filter(entry -> entry.getIngressRef() != null)
                .collect(Collectors.toMap(entry -> entry.getIngressRef().getName(), entry -> Optional.ofNullable(entry.getConditions()).orElse(List.of()),
                        (first, second) -> first));
        return results.stream()
                .map(result -> new KafkaProxyIngressesBuilder()
                        .withNewIngressRef()
                        .withName(result.refName())
                        .endIngressRef()
                        .withConditions(entryConditions(kafkaProxyNetworkPolicy, proxyOpt, result, duplicateNames.contains(result.refName()),
                                KAFKA_PROXY_INGRESS_KIND, previousConditions.getOrDefault(result.refName(), List.of())))
                        .build())
                .toList();
    }

    private List<io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaServices> buildServiceStatuses(
                                                                                                                           KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                                                                           Optional<KafkaProxy> proxyOpt,
                                                                                                                           List<EntryResult<KafkaService>> results,
                                                                                                                           Set<String> duplicateNames) {
        Map<String, List<Condition>> previousConditions = Optional.ofNullable(kafkaProxyNetworkPolicy.getStatus())
                .map(KafkaProxyNetworkPolicyStatus::getKafkaServices)
                .orElse(List.of())
                .stream()
                .filter(entry -> entry.getServiceRef() != null)
                .collect(Collectors.toMap(entry -> entry.getServiceRef().getName(), entry -> Optional.ofNullable(entry.getConditions()).orElse(List.of()),
                        (first, second) -> first));
        return results.stream()
                .map(result -> new KafkaServicesBuilder()
                        .withNewServiceRef()
                        .withName(result.refName())
                        .endServiceRef()
                        .withConditions(entryConditions(kafkaProxyNetworkPolicy, proxyOpt, result, duplicateNames.contains(result.refName()),
                                KAFKA_SERVICE_KIND, previousConditions.getOrDefault(result.refName(), List.of())))
                        .build())
                .toList();
    }

    private List<io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProtocolFilters> buildFilterStatuses(
                                                                                                                                 KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                                                                                 Optional<KafkaProxy> proxyOpt,
                                                                                                                                 List<EntryResult<KafkaProtocolFilter>> results,
                                                                                                                                 Set<String> duplicateNames) {
        Map<String, List<Condition>> previousConditions = Optional.ofNullable(kafkaProxyNetworkPolicy.getStatus())
                .map(KafkaProxyNetworkPolicyStatus::getKafkaProtocolFilters)
                .orElse(List.of())
                .stream()
                .filter(entry -> entry.getFilterRef() != null)
                .collect(Collectors.toMap(entry -> entry.getFilterRef().getName(), entry -> Optional.ofNullable(entry.getConditions()).orElse(List.of()),
                        (first, second) -> first));
        return results.stream()
                .map(result -> new io.kroxylicious.kubernetes.api.v1alpha1.kafkaproxynetworkpolicystatus.KafkaProtocolFiltersBuilder()
                        .withNewFilterRef()
                        .withName(result.refName())
                        .endFilterRef()
                        .withConditions(entryConditions(kafkaProxyNetworkPolicy, proxyOpt, result, duplicateNames.contains(result.refName()),
                                KAFKA_PROTOCOL_FILTER_KIND, previousConditions.getOrDefault(result.refName(), List.of())))
                        .build())
                .toList();
    }

    private List<Condition> entryConditions(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                            Optional<KafkaProxy> proxyOpt,
                                            EntryResult<?> result,
                                            boolean duplicate,
                                            String kind,
                                            List<Condition> previousConditions) {
        List<Condition> newConditions = new ArrayList<>();
        if (proxyOpt.isEmpty()) {
            newConditions.add(statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs,
                    Condition.REASON_REFS_NOT_FOUND, proxyMissingMessage(kafkaProxyNetworkPolicy)));
            newConditions.add(statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_INVALID, "Other conditions prevent the resource being acceptable."));
            return ResourceState.newConditions(previousConditions, ResourceState.fromList(newConditions));
        }
        newConditions.add(result.target().validateRefsResolved(kafkaProxyNetworkPolicy)
                .map(issue -> statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs, issue.reason(), issue.message()))
                .orElseGet(() -> statusFactory.newTrueCondition(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs)));
        if (duplicate) {
            newConditions.add(statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted,
                    Condition.REASON_INVALID,
                    "spec contains more than one entry for %s '%s'".formatted(kind, result.refName())));
        }
        else {
            newConditions.add(result.target().validateAccepted(kafkaProxyNetworkPolicy)
                    .map(issue -> statusFactory.newFalseCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted, issue.reason(), issue.message()))
                    .orElseGet(() -> statusFactory.newTrueCondition(kafkaProxyNetworkPolicy, Condition.Type.Accepted)));
        }
        return ResourceState.newConditions(previousConditions, ResourceState.fromList(newConditions));
    }

    private static List<KafkaProxyIngresses> ingressEntries(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                .map(spec -> spec.getKafkaProxyIngresses())
                .orElse(List.of());
    }

    private static List<KafkaServices> serviceEntries(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                .map(spec -> spec.getKafkaServices())
                .orElse(List.of());
    }

    private static List<KafkaProtocolFilters> filterEntries(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                .map(spec -> spec.getKafkaProtocolFilters())
                .orElse(List.of());
    }

    private static boolean openShiftRoutesSupported(Context<?> context) {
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

    private static Optional<LocalRef<KafkaProxy>> proxyRef(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return Optional.ofNullable(kafkaProxyNetworkPolicy.getSpec())
                .map(spec -> spec.getKafkaProxy())
                .map(proxy -> (LocalRef<KafkaProxy>) proxy.getProxyRef());
    }

    private static Collection<IngressRef> ingressRefs(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return ingressEntries(kafkaProxyNetworkPolicy).stream()
                .map(KafkaProxyIngresses::getIngressRef)
                .filter(Objects::nonNull)
                .toList();
    }

    private static Collection<KafkaServiceRef> serviceRefs(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return serviceEntries(kafkaProxyNetworkPolicy).stream()
                .map(KafkaServices::getServiceRef)
                .filter(Objects::nonNull)
                .toList();
    }

    private static Collection<FilterRef> filterRefs(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy) {
        return filterEntries(kafkaProxyNetworkPolicy).stream()
                .map(KafkaProtocolFilters::getFilterRef)
                .filter(Objects::nonNull)
                .toList();
    }

    @Override
    public ErrorStatusUpdateControl<KafkaProxyNetworkPolicy> updateErrorStatus(KafkaProxyNetworkPolicy kafkaProxyNetworkPolicy,
                                                                               Context<KafkaProxyNetworkPolicy> context,
                                                                               Exception e) {
        ErrorStatusUpdateControl<KafkaProxyNetworkPolicy> uc = ErrorStatusUpdateControl
                .patchStatus(statusFactory.newUnknownConditionStatusPatch(kafkaProxyNetworkPolicy, Condition.Type.ResolvedRefs, e));
        if (LOGGER.isInfoEnabled()) {
            LOGGER.atInfo()
                    .addKeyValue(OperatorLoggingKeys.NAMESPACE, namespace(kafkaProxyNetworkPolicy))
                    .addKeyValue(OperatorLoggingKeys.NAME, name(kafkaProxyNetworkPolicy))
                    .addKeyValue(OperatorLoggingKeys.ERROR, e.toString())
                    .log("Completed reconciliation with error");
        }
        return uc;
    }
}
