package com.gtech.automaticbroker.discoversystem.messaging;

import com.fasterxml.jackson.databind.JsonNode;

public record DiscoveryTaskEnvelope(
        String messageId,
        String correlationId,
        String taskId,
        String instanceId,
        String profile,
        JsonNode payload,
        Boolean responseRequired
) {
}
