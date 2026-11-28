package com.gtech.automaticbroker.discoversystem.domain;

import java.util.Map;

public record DiscoveryEvidence(
        String source,
        String type,
        String value,
        String observedAt,
        Map<String, Object> metadata
) {
}
