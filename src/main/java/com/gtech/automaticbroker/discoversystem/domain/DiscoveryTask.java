package com.gtech.automaticbroker.discoversystem.domain;

import com.fasterxml.jackson.databind.JsonNode;

public record DiscoveryTask(
        String messageId,
        String correlationId,
        String taskId,
        String instanceId,
        String profile,
        JsonNode payload,
        boolean responseRequired
) {
}
