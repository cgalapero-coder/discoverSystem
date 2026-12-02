package com.gtech.automaticbroker.discoversystem.application;

import java.util.List;

public record DiscoveryQuery(String category, String query, List<String> indicators) {
    public DiscoveryQuery {
        indicators = List.copyOf(indicators);
    }
}
