package com.gtech.automaticbroker.discoversystem.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.config.IntegrationProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class ManageDatabaseClient {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final DiscoverProperties discoverProperties;
    private final IntegrationProperties integrationProperties;
    private final InstanceRequestSigner signer;
    private final Map<String, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();

    public ManageDatabaseClient(
            KafkaTemplate<String, Object> kafkaTemplate,
            ObjectMapper objectMapper,
            DiscoverProperties discoverProperties,
            IntegrationProperties integrationProperties,
            InstanceRequestSigner signer) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.discoverProperties = discoverProperties;
        this.integrationProperties = integrationProperties;
        this.signer = signer;
    }

    public void acceptResponse(String rawMessage) {
        try {
            JsonNode response = objectMapper.readTree(rawMessage);
            String correlationId = text(response, "correlationId");
            CompletableFuture<JsonNode> waiting = pending.get(correlationId);
            if (waiting != null) {
                waiting.complete(response);
            }
        } catch (Exception exception) {
            throw new IllegalStateException("manageDatabase returned an invalid response envelope", exception);
        }
    }

    public JsonNode createDiscoveryResult(
            String messageId,
            String correlationId,
            String taskId,
            String profile,
            String configVersion,
            DiscoveryResult discoveryResult) {
        String status = discoveryResult.status();
        Map<String, Object> document = new java.util.LinkedHashMap<>();
        document.put("id", stableId(discoverProperties.instanceId(), taskId));
        document.put("instanceId", discoverProperties.instanceId());
        document.put("taskId", taskId);
        document.put("correlationId", correlationId);
        document.put("profile", profile);
        document.put("contractVersion", "1");
        document.put("configVersion", configVersion);
        document.put("status", status);
        document.put("errorCode", discoveryResult.errorCode());
        document.put("errorMessage", discoveryResult.errorMessage());
        document.put("result", objectMapper.convertValue(
                objectMapper.valueToTree(discoveryResult),
                objectMapper.getTypeFactory().constructMapType(Map.class, String.class, Object.class)));
        document.put("occurredAt", java.time.Instant.now().toString());

        String databaseMessageId = UUID.randomUUID().toString();
        String databaseCorrelationId = UUID.randomUUID().toString();
        Map<String, Object> payload = new java.util.LinkedHashMap<>();
        payload.put("collection", "discoveryResults");
        payload.put("instanceId", discoverProperties.instanceId());
        payload.put("document", document);
        payload.put("signature", signer.sign(
                payload, "CREATE", databaseMessageId, databaseCorrelationId, integrationProperties.instanceSigningKey()));

        CompletableFuture<JsonNode> responseFuture = new CompletableFuture<>();
        pending.put(databaseCorrelationId, responseFuture);
        try {
            Map<String, Object> envelope = Map.of(
                    "messageId", databaseMessageId,
                    "correlationId", databaseCorrelationId,
                    "operation", "CREATE",
                    "payload", payload,
                    "responseRequired", true);
            try {
                kafkaTemplate.send(
                                integrationProperties.manageDatabaseRequestTopic(),
                                discoverProperties.instanceId(),
                                envelope)
                        .get(integrationProperties.manageDatabaseSendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while sending discovery result to manageDatabase", exception);
            } catch (ExecutionException | TimeoutException exception) {
                throw new IllegalStateException("Could not send discovery result to manageDatabase", exception);
            }
            JsonNode response;
            try {
                response = responseFuture.get(
                        integrationProperties.manageDatabaseResponseTimeout().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for manageDatabase", exception);
            } catch (ExecutionException | TimeoutException exception) {
                throw new IllegalStateException("Timed out waiting for manageDatabase response", exception);
            }
            if (!databaseMessageId.equals(text(response, "requestId"))
                    || !databaseCorrelationId.equals(text(response, "correlationId"))
                    || !"CREATE".equals(text(response, "operation"))) {
                throw new IllegalStateException("manageDatabase response does not match the discovery result request");
            }
            if (!"SUCCESS".equals(text(response, "status"))) {
                throw new IllegalStateException("manageDatabase rejected the discovery result: "
                        + response.path("error").path("code").asText("UNKNOWN"));
            }
            JsonNode result = response.get("result");
            if (result == null || result.isNull() || !result.path("instanceId").asText().equals(
                    discoverProperties.instanceId())
                    || !taskId.equals(result.path("taskId").asText())
                    || !correlationId.equals(result.path("correlationId").asText())) {
                throw new IllegalStateException("manageDatabase returned a result for another instance");
            }
            return result;
        } finally {
            pending.remove(databaseCorrelationId, responseFuture);
        }
    }

    private String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalStateException("manageDatabase response is missing " + field);
        }
        return value.asText();
    }

    private String stableId(String instanceId, String taskId) {
        return UUID.nameUUIDFromBytes((instanceId + "\n" + taskId).getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .toString();
    }
}
