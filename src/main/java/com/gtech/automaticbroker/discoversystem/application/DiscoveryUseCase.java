package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;

public interface DiscoveryUseCase {
    DiscoveryResult execute(DiscoveryTask task);
}
