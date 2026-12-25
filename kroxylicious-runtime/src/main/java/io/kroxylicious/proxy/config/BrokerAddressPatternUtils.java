/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.proxy.config;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.netty.util.NetUtil;

import edu.umd.cs.findbugs.annotations.Nullable;

final class BrokerAddressPatternUtils {
    static final String LITERAL_NODE_ID = "$(nodeId)";
    static final String LITERAL_VIRTUAL_CLUSTER_NAME = "$(virtualClusterName)";
    static final String BOOTSTRAP_ADDRESS_SETTING = "bootstrapAddress";
    static final String ADVERTISED_BROKER_ADDRESS_PATTERN_SETTING = "advertisedBrokerAddressPattern";
    static final String LITERAL_UNRESOLVED_ROUTE_HOST = "$(unresolvedRouteHost)";
    private static final Pattern LITERAL_NODE_ID_PATTERN = Pattern.compile(Pattern.quote(LITERAL_NODE_ID));
    private static final Pattern PORT_SPECIFIER_RE = Pattern.compile("^(.*):(0|[1-9]\\d*)$");
    private static final Pattern TOKEN_RE = Pattern.compile("(\\$\\([^)]+\\))");
    static final Pattern DNS_LABEL_PATTERN = Pattern.compile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", Pattern.CASE_INSENSITIVE);
    private static final int MAX_LABEL_LENGTH = 63;
    private static final int MAX_HOSTNAME_LENGTH = 253;

    private BrokerAddressPatternUtils() {
    }

    private static Set<String> extractTokens(String stringWithTokens) {
        var tokenMatcher = TOKEN_RE.matcher(stringWithTokens);
        var tokens = new TreeSet<String>();
        while (tokenMatcher.find()) {
            var token = tokenMatcher.group(1);
            tokens.add(token);
        }
        return tokens;

    }

    static void validateStringContainsOnlyExpectedTokens(String stringWithPossibleTokens,
                                                         Set<String> allowedTokens,
                                                         Consumer<String> disallowedTokenConsumer) {
        Objects.requireNonNull(stringWithPossibleTokens);
        Objects.requireNonNull(allowedTokens);
        Objects.requireNonNull(disallowedTokenConsumer);
        var tokens = extractTokens(stringWithPossibleTokens);
        tokens.removeAll(allowedTokens);
        tokens.forEach(disallowedTokenConsumer);
    }

    static void validateStringContainsRequiredTokens(String stringWithTokens,
                                                     Set<String> requiredTokens,
                                                     Consumer<String> requiredTokenAbsentConsumer) {
        Objects.requireNonNull(stringWithTokens);
        Objects.requireNonNull(requiredTokens);
        Objects.requireNonNull(requiredTokenAbsentConsumer);

        var tokens = extractTokens(stringWithTokens);
        var requiredTokensCopy = new TreeSet<>(requiredTokens);
        requiredTokensCopy.removeAll(tokens);

        if (!requiredTokensCopy.isEmpty()) {
            requiredTokensCopy.forEach(requiredTokenAbsentConsumer);
        }
    }

    static void validatePortSpecifier(String address, Consumer<String> portNumber) {
        var portMatcher = PORT_SPECIFIER_RE.matcher(address);
        if (portMatcher.matches()) {
            portNumber.accept(portMatcher.group(2));
        }
    }

    /**
     * Parse a string into an addressPattern and port. For example the string abcdef:8080
     * will be parsed into PatternAndPort("abcdef", Optional.of(8080)). The addressPattern
     * part is not validated, it is the raw string that comes before the port specified.
     * @param address string to parse
     * @return a PatternAndPort
     */
    static PatternAndPort parse(String address) {
        Objects.requireNonNull(address);
        var portMatcher = PORT_SPECIFIER_RE.matcher(address);
        if (portMatcher.matches()) {
            return new PatternAndPort(portMatcher.group(1), Optional.of(Integer.parseInt(portMatcher.group(2))));
        }
        else {
            return new PatternAndPort(address, Optional.empty());
        }
    }

    /**
     * Checks that {@code host} is a valid hostname (RFC 1123), IPv4 address, or bracketed IPv6 address.
     * Only the syntax is checked: no DNS lookup is made.
     *
     * @param setting the configuration property the host was generated from, for the error message
     * @param configuredValue the configured value the host was generated from, for the error message
     * @param clusterName the virtual cluster name substituted into {@code configuredValue}, or null if none was
     * @param host the host to check
     * @throws IllegalArgumentException if the host is not valid
     */
    static void validateHost(String setting, String configuredValue, @Nullable String clusterName, String host) {
        describeInvalidHost(setting, configuredValue, clusterName, host).ifPresent(message -> {
            throw new IllegalArgumentException(message);
        });
    }

    /**
     * Describes why {@code host} is not a valid hostname, IPv4 address, or bracketed IPv6 address.
     *
     * @param setting the configuration property the host was generated from
     * @param configuredValue the configured value the host was generated from
     * @param clusterName the virtual cluster name substituted into {@code configuredValue}, or null if none was
     * @param host the host to check
     * @return a message naming the setting, the configured value and the problem, or empty if the host is valid
     */
    static Optional<String> describeInvalidHost(String setting, String configuredValue, @Nullable String clusterName, String host) {
        Objects.requireNonNull(setting);
        Objects.requireNonNull(configuredValue);
        Objects.requireNonNull(host);
        return findHostProblem(host).map(problem -> "%s '%s'%s produces an invalid hostname '%s': %s".formatted(
                setting, configuredValue, substitutedClusterName(configuredValue, clusterName), host, problem));
    }

    private static String substitutedClusterName(String configuredValue, @Nullable String clusterName) {
        return clusterName != null && configuredValue.contains(LITERAL_VIRTUAL_CLUSTER_NAME) ? " (virtualClusterName='" + clusterName + "')" : "";
    }

    /**
     * Checks that an SNI {@code advertisedBrokerAddressPattern} produces a valid hostname for node id 0.
     * IP addresses are rejected because clients do not send SNI for them (RFC 6066).
     *
     * @param configuredValue the configured pattern, for the error message
     * @param clusterName the virtual cluster name substituted into {@code configuredValue}
     * @param brokerAddressPattern the pattern with every token other than {@link #LITERAL_NODE_ID} replaced
     * @throws IllegalArgumentException if the pattern produces an IP address or an invalid hostname for node id 0
     * @throws IllegalStateException if the pattern still contains a token other than {@link #LITERAL_NODE_ID}
     */
    static void validateBrokerAddressPattern(String configuredValue, String clusterName, String brokerAddressPattern) {
        String host = replaceLiteralNodeId(brokerAddressPattern, 0);
        if (TOKEN_RE.matcher(host).find()) {
            // can't happen from user config: unknown tokens are rejected earlier; guards future tokens (e.g. #4868)
            throw new IllegalStateException("unreplaced token in broker address pattern '" + brokerAddressPattern + "'");
        }
        if (NetUtil.isValidIpV4Address(host) || host.startsWith("[")) {
            throw new IllegalArgumentException("%s '%s'%s produces the IP address '%s', but SNI requires a hostname".formatted(
                    ADVERTISED_BROKER_ADDRESS_PATTERN_SETTING, configuredValue, substitutedClusterName(configuredValue, clusterName), host));
        }
        validateHost(ADVERTISED_BROKER_ADDRESS_PATTERN_SETTING, configuredValue, clusterName, host);
    }

    private static Optional<String> findHostProblem(String host) {
        if (host.startsWith("[") && host.endsWith("]")) {
            return NetUtil.isValidIpV6Address(host.substring(1, host.length() - 1)) ? Optional.empty() : Optional.of("not a valid IPv6 address");
        }
        if (NetUtil.isValidIpV4Address(host)) {
            return Optional.empty();
        }
        if (host.length() > MAX_HOSTNAME_LENGTH) {
            return Optional.of("hostname must be at most " + MAX_HOSTNAME_LENGTH + " characters long, but is " + host.length());
        }
        if (host.endsWith(".")) {
            return Optional.of("hostname must not end with a dot");
        }
        String[] labels = host.split("\\.", -1);
        for (String label : labels) {
            if (label.isEmpty()) {
                return Optional.of("hostname must not contain an empty label");
            }
            if (label.length() > MAX_LABEL_LENGTH) {
                return Optional.of("label '" + label + "' must be at most " + MAX_LABEL_LENGTH + " characters long, but is " + label.length());
            }
            if (!DNS_LABEL_PATTERN.matcher(label).matches()) {
                return Optional.of("label '" + label + "' must contain only letters, digits and hyphens, and must not start or end with a hyphen");
            }
        }
        // RFC 1123 section 2.1: the top-level label is never all digits, which also rejects malformed IPv4 such as 10.0.0.256
        if (labels[labels.length - 1].chars().allMatch(Character::isDigit)) {
            return Optional.of("not a valid IPv4 address or hostname");
        }
        return Optional.empty();
    }

    static String replaceVirtualClusterName(String toReplace, String clusterName) {
        return toReplace.replaceAll(Pattern.quote(LITERAL_VIRTUAL_CLUSTER_NAME), Matcher.quoteReplacement(clusterName));
    }

    /**
     * Represents a pattern string and optional port.
     * @param addressPattern address pattern, must not be null
     * @param port optional port, must not be null
     */
    record PatternAndPort(String addressPattern, Optional<Integer> port) {
        PatternAndPort {
            Objects.requireNonNull(addressPattern);
            Objects.requireNonNull(port);
            if (addressPattern.isEmpty()) {
                throw new IllegalArgumentException("pattern is empty");
            }
        }
    }

    static String replaceLiteralNodeId(String brokerAddressPattern, int nodeId) {
        return LITERAL_NODE_ID_PATTERN.matcher(brokerAddressPattern).replaceAll(Integer.toString(nodeId));
    }

    static String createNodeIdCapturingRegexPattern(String brokerAddressPattern, String virtualClusterName) {
        String clusterReplaced = replaceVirtualClusterName(brokerAddressPattern, virtualClusterName);
        // the -1 split limit produces an empty final item in the array if the node id replacement is at the end of the string
        var partsQuoted = Arrays.stream(clusterReplaced.split(Pattern.quote(LITERAL_NODE_ID), -1)).map(Pattern::quote);
        return partsQuoted.collect(Collectors.joining("(\\d+)"));
    }

}
