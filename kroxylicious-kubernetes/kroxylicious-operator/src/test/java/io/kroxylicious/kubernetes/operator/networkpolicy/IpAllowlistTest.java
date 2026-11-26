/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.kubernetes.operator.networkpolicy;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IpAllowlistTest {

    @Test
    void shouldTreatABareIpv4AddressAsAHostRoute() {
        // When
        Optional<List<String>> canonical = IpAllowlist.canonicalise("192.0.2.7");

        // Then
        assertThat(canonical).hasValue(List.of("192.0.2.7/32"));
    }

    @Test
    void shouldTreatABareIpv6AddressAsAHostRouteAndCompressIt() {
        // When
        Optional<List<String>> canonical = IpAllowlist.canonicalise("2001:0DB8:0000:0000:0000:0000:0000:0001");

        // Then
        assertThat(canonical).hasValue(List.of("2001:db8::1/128"));
    }

    @Test
    void shouldMaskHostBitsToThePrefixLength() {
        // When
        Optional<List<String>> canonical = IpAllowlist.canonicalise("203.0.113.45/24 2001:db8:1234:5678::1/64");

        // Then
        assertThat(canonical).hasValue(List.of("2001:db8:1234:5678::/64", "203.0.113.0/24"));
    }

    @Test
    void shouldNormaliseIpv6AndDeduplicateAndSort() {
        // When
        Optional<List<String>> canonical = IpAllowlist.canonicalise("  203.0.113.0/24   198.51.100.10/32\n203.0.113.0/24 2001:db8::/32 ");

        // Then
        assertThat(canonical).hasValue(List.of("198.51.100.10/32", "2001:db8::/32", "203.0.113.0/24"));
    }

    @Test
    void shouldCanonicaliseAnEmptyValueAsAnEmptyList() {
        assertThat(IpAllowlist.canonicalise(null)).hasValue(List.of());
        assertThat(IpAllowlist.canonicalise("")).hasValue(List.of());
        assertThat(IpAllowlist.canonicalise("  \t\n ")).hasValue(List.of());
    }

    @Test
    void shouldRejectInvalidValues() {
        assertThat(IpAllowlist.canonicalise("not-an-ip")).isEmpty();
        assertThat(IpAllowlist.canonicalise("203.0.113.0/33")).isEmpty();
        assertThat(IpAllowlist.canonicalise("2001:db8::/129")).isEmpty();
        assertThat(IpAllowlist.canonicalise("203.0.113.0/24 garbage")).isEmpty();
    }

    @Test
    void shouldCompareValuesAsSets() {
        // Then
        assertThat(IpAllowlist.isSetEquivalent("203.0.113.0/24 198.51.100.10/32",
                "198.51.100.10 203.0.113.7/24")).isTrue();
        assertThat(IpAllowlist.isSetEquivalent("2001:db8::/32 203.0.113.0/24",
                "203.0.113.0/24 2001:0db8:0000:0000:0000:0000:0000:0000/32")).isTrue();
        assertThat(IpAllowlist.isSetEquivalent("203.0.113.0/24 203.0.113.0/24",
                "203.0.113.0/24")).isTrue();
    }

    @Test
    void shouldNotConsiderDifferentSetsEquivalent() {
        assertThat(IpAllowlist.isSetEquivalent("203.0.113.0/24", "203.0.114.0/24")).isFalse();
        assertThat(IpAllowlist.isSetEquivalent(IpAllowlist.IP_WHITELIST_DENY_ALL, "")).isFalse();
        assertThat(IpAllowlist.isSetEquivalent("203.0.113.0/24", "not-an-ip")).isFalse();
    }

    @Test
    void shouldTreatTheDenySentinelAsEquivalentToItself() {
        assertThat(IpAllowlist.isSetEquivalent(IpAllowlist.IP_WHITELIST_DENY_ALL, "0.0.0.0")).isTrue();
    }
}
