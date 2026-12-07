package com.gtech.automaticbroker.discoversystem.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.config.IntegrationProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.util.LinkedHashMap;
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

        Map<String, Object> payload = new java.util.LinkedHashMap<>();
        payload.put("collection", "discoveryResults");
        payload.put("instanceId", discoverProperties.instanceId());
        payload.put("document", document);
        JsonNode result = sendRequest("CREATE", payload);
        if (!discoverProperties.instanceId().equals(result.path("instanceId").asText())
                || !taskId.equals(result.path("taskId").asText())
                || !correlationId.equals(result.path("correlationId").asText())) {
            throw new IllegalStateException("manageDatabase returned a result for another discovery task");
        }
        return result;
    }

    public JsonNode upsertDiscoveredSource(ObjectNode provisionalPage) {
        String discoveredUrl = text(provisionalPage, "url");
        String canonicalUrl = SourceUrlCanonicalizer.canonicalize(discoveredUrl);
        URI uri = URI.create(canonicalUrl);
        ObjectNode discovery = provisionalPage.deepCopy();
        discovery.put("url", canonicalUrl);
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("contractVersion", "1");
        document.put("sourceKey", canonicalUrl);
        document.put("canonicalUrl", canonicalUrl);
        document.put("domain", uri.getHost().toLowerCase(java.util.Locale.ROOT));
        document.put("title", text(provisionalPage, "title"));
        document.put("discovery", objectMapper.convertValue(
                discovery,
                objectMapper.getTypeFactory().constructMapType(Map.class, String.class, Object.class)));

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("collection", "discoveredSources");
        payload.put("instanceId", discoverProperties.instanceId());
        payload.put("document", document);
        JsonNode result = sendRequest("UPSERT", payload);
        if (!canonicalUrl.equals(result.path("sourceKey").asText())
                || !canonicalUrl.equals(result.path("canonicalUrl").asText())) {
            throw new IllegalStateException("manageDatabase returned a different discovered source");
        }
        return result;
    }

    private JsonNode sendRequest(String operation, Map<String, Object> payload) {
        String messageId = UUID.randomUUID().toString();
        String correlationId = UUID.randomUUID().toString();
        payload.put("signature", signer.sign(
                payload, operation, messageId, correlationId, integrationProperties.instanceSigningKey()));
        CompletableFuture<JsonNode> responseFuture = new CompletableFuture<>();
        pending.put(correlationId, responseFuture);
        try {
            Map<String, Object> envelope = Map.of(
                    "messageId", messageId,
                    "correlationId", correlationId,
                    "operation", operation,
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
                throw new IllegalStateException("Interrupted while sending request to manageDatabase", exception);
            } catch (ExecutionException | TimeoutException exception) {
                throw new IllegalStateException("Could not send request to manageDatabase", exception);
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
            if (!messageId.equals(text(response, "requestId"))
                    || !correlationId.equals(text(response, "correlationId"))
                    || !operation.equals(text(response, "operation"))) {
                throw new IllegalStateException("manageDatabase response does not match the request");
            }
            if (!"SUCCESS".equals(text(response, "status"))) {
                throw new IllegalStateException("manageDatabase rejected the request: "
                        + response.path("error").path("code").asText("UNKNOWN"));
            }
            JsonNode result = response.get("result");
            if (result == null || result.isNull() || !result.isObject()) {
                throw new IllegalStateException("manageDatabase returned an empty result");
            }
            return result;
        } finally {
            pending.remove(correlationId, responseFuture);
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
