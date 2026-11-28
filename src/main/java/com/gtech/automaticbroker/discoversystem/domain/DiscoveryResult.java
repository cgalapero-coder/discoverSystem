package com.gtech.automaticbroker.discoversystem.domain;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record DiscoveryResult(
        String taskId,
        String instanceId,
        String profile,
        String status,
        String configVersion,
        List<DiscoveryEvidence> evidence,
        Map<String, Object> result,
        String errorCode,
        String errorMessage,
        Instant occurredAt
) {
}
