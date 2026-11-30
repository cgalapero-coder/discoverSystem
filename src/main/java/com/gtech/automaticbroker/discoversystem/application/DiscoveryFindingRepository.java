package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.EvaluatedFinding;

public interface DiscoveryFindingRepository {
    void save(EvaluatedFinding finding);
}
