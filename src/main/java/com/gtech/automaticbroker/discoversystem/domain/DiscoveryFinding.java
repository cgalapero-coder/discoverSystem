package com.gtech.automaticbroker.discoversystem.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public record DiscoveryFinding(
        String findingId,
        String sourceId,
        String description,
        Instant observedAt,
        Map<String, Object> evidence) {

    public DiscoveryFinding {
        Objects.requireNonNull(evidence, "evidence");
        evidence = Map.copyOf(evidence);
    }
}
