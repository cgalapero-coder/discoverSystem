package com.gtech.automaticbroker.discoversystem.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.IntegrationProperties;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class EngineBrokerResearchClient {

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final IntegrationProperties properties;
    private final URI researchUri;

    public EngineBrokerResearchClient(ObjectMapper objectMapper, IntegrationProperties properties) {
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(properties.engineBrokerTimeout())
                .build();
        this.researchUri = properties.engineBrokerBaseUrl().resolve("/api/v1/research");
    }

    public JsonNode research(
            String instanceId,
            String correlationId,
            String market,
            String instrument,
            String objective,
            String userId,
            String userRole) {
        Map<String, Object> requestBody = new LinkedHashMap<>();
        requestBody.put("market", market);
        requestBody.put("instrument", instrument);
        requestBody.put("objective", objective);
        if (userId != null) {
            requestBody.put("userId", userId);
        }
        if (userRole != null) {
            requestBody.put("userRole", userRole);
        }
        requestBody.put("simulation", true);

        try {
            HttpRequest request = HttpRequest.newBuilder(researchUri)
                    .timeout(properties.engineBrokerTimeout())
                    .header("Content-Type", "application/json")
                    .header("X-Instance-ID", instanceId)
                    .header("X-Correlation-ID", correlationId)
                    .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(requestBody)))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new EngineBrokerException("engineBroker returned HTTP " + response.statusCode());
            }
            JsonNode result = objectMapper.readTree(response.body());
            if (result == null || !result.isObject()
                    || !result.path("executionId").isTextual()
                    || !result.path("status").isTextual()) {
                throw new EngineBrokerException("engineBroker returned an invalid research result");
            }
            return result;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new EngineBrokerException("Interrupted while waiting for engineBroker", exception);
        } catch (IOException exception) {
            throw new EngineBrokerException("Could not communicate with engineBroker", exception);
        }
    }

    public static class EngineBrokerException extends RuntimeException {
        public EngineBrokerException(String message) {
            super(message);
        }

        public EngineBrokerException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
