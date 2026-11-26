/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Canonicalises the whitespace-separated IP/CIDR lists used by the OpenShift Router's
 * {@code haproxy.router.openshift.io/ip_whitelist} and
 * {@code haproxy.router.openshift.io/ip_allowlist} annotations.
 * <p>
 * A bare IP is treated as a host route ({@code /32} for IPv4, {@code /128} for IPv6), IPv6
 * addresses are normalised and host bits are masked to the declared prefix length, then the
 * values are deduplicated and sorted. Canonicalising both sides of a comparison means that
 * reordered, duplicated, bare-IP and long-form IPv6 values are recognised as equivalent.
 */
public final class IpAllowlist {

    /**
     * The value written to both Route annotations when the effective policy denies all ingress.
     * <p>
     * {@code 0.0.0.0} is the IPv4 unspecified address and cannot be the source of a completed TCP
     * connection, so the Router rejects every real client. This is an undocumented Router/HAProxy
     * behaviour: an empty or whitespace-padded annotation is treated as <em>no</em> restriction,
     * so the sentinel must always be written exactly.
     */
    public static final String IP_WHITELIST_DENY_ALL = "0.0.0.0/32";

    private static final Pattern IPV4_LITERAL = Pattern.compile(
            "^((25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)\\.){3}(25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)$");

    private IpAllowlist() {
        // utility class
    }

    /**
     * Canonicalises a whitespace-separated list of IP addresses and CIDRs.
     *
     * @param value the value to canonicalise, possibly {@code null}
     * @return the sorted, deduplicated canonical values, or empty if the value contains an
     *         invalid IP/CIDR. A {@code null}, empty or whitespace-only value yields an empty list.
     */
    public static Optional<List<String>> canonicalise(@Nullable String value) {
        if (value == null || value.isBlank()) {
            return Optional.of(List.of());
        }
        List<String> result = new ArrayList<>();
        for (String token : value.trim().split("\\s+")) {
            Optional<String> canonical = canonicaliseToken(token);
            if (canonical.isEmpty()) {
                return Optional.empty();
            }
            result.add(canonical.get());
        }
        result = result.stream().distinct().sorted().toList();
        return Optional.of(result);
    }

    /**
     * Formats canonical values back into the whitespace-separated form used by the annotations.
     *
     * @param canonicalValues canonical values, as returned by {@link #canonicalise(String)}
     * @return the annotation value
     */
    public static String format(Collection<String> canonicalValues) {
        return String.join(" ", canonicalValues);
    }

    /**
     * Returns true when two annotation values denote the same set of IPs/CIDRs, regardless of
     * order, duplicates, bare-IP versus host-route forms, or IPv6 textual representation.
     *
     * @param expected the expected value
     * @param actual the declared value
     * @return true if both values are valid and denote the same set
     */
    public static boolean isSetEquivalent(@Nullable String expected, @Nullable String actual) {
        Optional<List<String>> expectedCanonical = canonicalise(expected);
        Optional<List<String>> actualCanonical = canonicalise(actual);
        return expectedCanonical.isPresent()
                && actualCanonical.isPresent()
                && expectedCanonical.get().equals(actualCanonical.get());
    }

    private static Optional<String> canonicaliseToken(String token) {
        if (token.isEmpty()) {
            return Optional.empty();
        }
        int slash = token.lastIndexOf('/');
        String addressPart = slash < 0 ? token : token.substring(0, slash);
        Optional<InetAddress> maybeAddress = parseLiteralAddress(addressPart);
        if (maybeAddress.isEmpty()) {
            return Optional.empty();
        }
        InetAddress address = maybeAddress.get();
        int maxPrefixLength = address.getAddress().length * 8;
        final int prefixLength;
        if (slash < 0) {
            prefixLength = maxPrefixLength;
        }
        else {
            try {
                prefixLength = Integer.parseInt(token.substring(slash + 1));
            }
            catch (NumberFormatException e) {
                return Optional.empty();
            }
            if (prefixLength < 0 || prefixLength > maxPrefixLength) {
                return Optional.empty();
            }
        }
        byte[] masked = maskHostBits(address.getAddress(), prefixLength);
        return Optional.of(formatAddress(masked) + "/" + prefixLength);
    }

    private static Optional<InetAddress> parseLiteralAddress(String address) {
        try {
            if (address.contains(":")) {
                InetAddress parsed = InetAddress.getByName(address);
                return parsed instanceof Inet6Address ? Optional.of(parsed) : Optional.empty();
            }
            if (IPV4_LITERAL.matcher(address).matches()) {
                InetAddress parsed = InetAddress.getByName(address);
                return parsed instanceof Inet4Address ? Optional.of(parsed) : Optional.empty();
            }
            return Optional.empty();
        }
        catch (UnknownHostException e) {
            return Optional.empty();
        }
    }

    private static byte[] maskHostBits(byte[] address, int prefixLength) {
        int hostBits = address.length * 8 - prefixLength;
        if (hostBits == 0) {
            return address.clone();
        }
        BigInteger value = new BigInteger(1, address);
        value = value.shiftRight(hostBits).shiftLeft(hostBits);
        return toFixedLengthBytes(value, address.length);
    }

    private static byte[] toFixedLengthBytes(BigInteger value, int length) {
        byte[] raw = value.toByteArray();
        byte[] result = new byte[length];
        int copy = Math.min(raw.length, length);
        System.arraycopy(raw, raw.length - copy, result, length - copy, copy);
        return result;
    }

    private static String formatAddress(byte[] address) {
        if (address.length == 4) {
            return "%d.%d.%d.%d".formatted(address[0] & 0xff, address[1] & 0xff, address[2] & 0xff, address[3] & 0xff);
        }
        return formatIpv6(address);
    }

    /**
     * Formats an IPv6 address using the longest-run {@code ::} compression from RFC 5952, so the
     * canonical form is stable across JVM versions and input spellings.
     */
    private static String formatIpv6(byte[] address) {
        int[] groups = new int[8];
        for (int i = 0; i < groups.length; i++) {
            groups[i] = ((address[2 * i] & 0xff) << 8) | (address[2 * i + 1] & 0xff);
        }

        int bestStart = -1;
        int bestLength = 0;
        for (int i = 0; i < groups.length;) {
            if (groups[i] != 0) {
                i++;
                continue;
            }
            int start = i;
            while (i < groups.length && groups[i] == 0) {
                i++;
            }
            int length = i - start;
            if (length > bestLength) {
                bestStart = start;
                bestLength = length;
            }
        }

        if (bestLength < 2) {
            return joinGroups(groups, 0, groups.length);
        }
        String before = joinGroups(groups, 0, bestStart);
        String after = joinGroups(groups, bestStart + bestLength, groups.length);
        return before + "::" + after;
    }

    private static String joinGroups(int[] groups, int from, int to) {
        StringBuilder result = new StringBuilder();
        for (int i = from; i < to; i++) {
            if (result.length() > 0) {
                result.append(':');
            }
            result.append(Integer.toHexString(groups[i]));
        }
        return result.toString();
    }
}
