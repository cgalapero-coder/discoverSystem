package com.gtech.automaticbroker.discoversystem.domain;

import java.util.Objects;

public record EvaluatedFinding(DiscoveryFinding finding, boolean accepted, String rationale) {

    public EvaluatedFinding {
        Objects.requireNonNull(finding, "finding");
    }
}
