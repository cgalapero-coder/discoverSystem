package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryFinding;
import com.gtech.automaticbroker.discoversystem.domain.EvaluatedFinding;

public interface DiscoveryEvaluator {
    EvaluatedFinding evaluate(DiscoveryFinding finding);
}
