package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import com.gtech.automaticbroker.discoversystem.integration.EngineBrokerResearchClient;
import com.gtech.automaticbroker.discoversystem.integration.ManageDatabaseClient;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

@Primary
@Service
public class DiscoveryWorkflow implements DiscoveryUseCase {

    private final DiscoveryUseCase localUseCase;
    private final EngineBrokerResearchClient engineBrokerClient;
    private final ManageDatabaseClient manageDatabaseClient;
    private final DiscoverProperties discoverProperties;
    private final ObjectMapper objectMapper;

    public DiscoveryWorkflow(
            DiscoveryService localUseCase,
            EngineBrokerResearchClient engineBrokerClient,
            ManageDatabaseClient manageDatabaseClient,
            DiscoverProperties discoverProperties,
            ObjectMapper objectMapper) {
        this.localUseCase = localUseCase;
        this.engineBrokerClient = engineBrokerClient;
        this.manageDatabaseClient = manageDatabaseClient;
        this.discoverProperties = discoverProperties;
        this.objectMapper = objectMapper;
    }

    @Override
    public DiscoveryResult execute(DiscoveryTask task) {
        DiscoveryResult initial = localUseCase.execute(task);
        if (!"SUCCESS".equals(initial.status())) {
            return initial;
        }

        JsonNode payload = task.payload();
        if (!hasResearchFields(payload)) {
            return persist(task, rejected(initial, "UNSUPPORTED_RESEARCH_REQUEST",
                    "payload must provide non-blank market, instrument and objective fields"));
        }

        try {
            JsonNode research = engineBrokerClient.research(
                    task.instanceId(),
                    task.correlationId(),
                    payload.path("market").asText(),
                    payload.path("instrument").asText(),
                    payload.path("objective").asText(),
                    optionalText(payload, "userId"),
                    optionalText(payload, "userRole"));
            Map<String, Object> output = new LinkedHashMap<>(initial.result());
            output.put("engineBrokerResearch", objectMapper.convertValue(
                    research, objectMapper.getTypeFactory().constructMapType(Map.class, String.class, Object.class)));
            boolean researchSucceeded = "COMPLETED".equals(research.path("status").asText());
            DiscoveryResult completed = new DiscoveryResult(
                    initial.taskId(), initial.instanceId(), initial.profile(),
                    researchSucceeded ? "SUCCESS" : "FAILED",
                    initial.configVersion(), initial.evidence(), output,
                    researchSucceeded ? null : "ENGINEBROKER_NON_SUCCESS",
                    researchSucceeded ? null : "engineBroker returned a non-completed research status",
                    Instant.now());
            return persist(task, completed);
        } catch (EngineBrokerResearchClient.EngineBrokerException failure) {
            DiscoveryResult failed = new DiscoveryResult(
                    initial.taskId(), initial.instanceId(), initial.profile(), "FAILED",
                    initial.configVersion(), initial.evidence(), initial.result(),
                    "ENGINEBROKER_FAILED", failure.getMessage(), Instant.now());
            return persist(task, failed);
        }
    }

    private DiscoveryResult persist(DiscoveryTask task, DiscoveryResult result) {
        manageDatabaseClient.createDiscoveryResult(
                task.messageId(),
                task.correlationId(),
                task.taskId(),
                result.profile(),
                result.configVersion(),
                result);
        return result;
    }

    private DiscoveryResult rejected(DiscoveryResult initial, String code, String message) {
        return new DiscoveryResult(
                initial.taskId(), initial.instanceId(), initial.profile(), "REJECTED",
                initial.configVersion(), initial.evidence(), initial.result(), code, message, Instant.now());
    }

    private boolean hasResearchFields(JsonNode payload) {
        return payload != null && payload.isObject()
                && nonBlank(payload, "market")
                && nonBlank(payload, "instrument")
                && nonBlank(payload, "objective");
    }

    private boolean nonBlank(JsonNode payload, String field) {
        return payload.path(field).isTextual() && !payload.path(field).asText().isBlank();
    }

    private String optionalText(JsonNode payload, String field) {
        return nonBlank(payload, field) ? payload.path(field).asText() : null;
    }
}
