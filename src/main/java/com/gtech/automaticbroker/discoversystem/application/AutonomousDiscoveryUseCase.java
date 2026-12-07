package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryRunSummary;

public interface AutonomousDiscoveryUseCase {
    DiscoveryRunSummary execute(DiscoveryCriteria criteria);
}
