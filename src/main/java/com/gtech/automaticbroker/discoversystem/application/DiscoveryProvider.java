package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryBatch;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;

public interface DiscoveryProvider {
    DiscoveryBatch discover(DiscoveryCriteria criteria);
}
