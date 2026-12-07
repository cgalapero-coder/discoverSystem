package com.gtech.automaticbroker.discoversystem.application;

import java.util.List;

public record DiscoveryQuery(
        String category,
        String query,
        List<String> indicators,
        List<List<String>> requiredTitleAnyGroups,
        List<List<String>> requiredAnyGroups,
        List<List<String>> requiredUrlAnyGroups) {

    public DiscoveryQuery {
        indicators = List.copyOf(indicators);
        requiredTitleAnyGroups = requiredTitleAnyGroups.stream().map(List::copyOf).toList();
        requiredAnyGroups = requiredAnyGroups.stream().map(List::copyOf).toList();
        requiredUrlAnyGroups = requiredUrlAnyGroups.stream().map(List::copyOf).toList();
    }

    public DiscoveryQuery(
            String category,
            String query,
            List<String> indicators,
            List<List<String>> requiredTitleAnyGroups,
            List<List<String>> requiredAnyGroups) {
        this(category, query, indicators, requiredTitleAnyGroups, requiredAnyGroups, List.of());
    }

    public DiscoveryQuery(String category, String query, List<String> indicators) {
        this(category, query, indicators, List.of(), List.of(), List.of());
    }
}
