package com.gtech.automaticbroker.discoversystem.domain;

import java.util.List;
import java.util.Objects;

public record DiscoveryBatch(List<DiscoveredSource> sources, List<DiscoveryFinding> findings) {

    public DiscoveryBatch {
        Objects.requireNonNull(sources, "sources");
        Objects.requireNonNull(findings, "findings");
        sources = List.copyOf(sources);
        findings = List.copyOf(findings);
    }
}
