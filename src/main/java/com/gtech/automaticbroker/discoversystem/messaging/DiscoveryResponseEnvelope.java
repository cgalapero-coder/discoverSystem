package com.gtech.automaticbroker.discoversystem.messaging;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;

import java.time.Instant;

public record DiscoveryResponseEnvelope(
        String messageId,
        String requestId,
        String correlationId,
        String taskId,
        String instanceId,
        String profile,
        String status,
        DiscoveryResult result,
        DiscoveryError error,
        Instant occurredAt
) {
    public record DiscoveryError(String category, String code, String message) {
    }
}
