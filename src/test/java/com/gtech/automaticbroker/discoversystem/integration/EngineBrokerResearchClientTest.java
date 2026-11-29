package com.gtech.automaticbroker.discoversystem.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.IntegrationProperties;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class EngineBrokerResearchClientTest {

    @Test
    void postsExistingResearchContractAndPropagatesTraceIdentifiers() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> requestBody = new AtomicReference<>();
        AtomicReference<String> instanceHeader = new AtomicReference<>();
        AtomicReference<String> correlationHeader = new AtomicReference<>();
        server.createContext("/api/v1/research", exchange -> {
            requestBody.set(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
            instanceHeader.set(exchange.getRequestHeaders().getFirst("X-Instance-ID"));
            correlationHeader.set(exchange.getRequestHeaders().getFirst("X-Correlation-ID"));
            byte[] response = "{\"executionId\":\"exec-1\",\"status\":\"COMPLETED\"}"
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EngineBrokerResearchClient client = new EngineBrokerResearchClient(
                    new ObjectMapper(), properties(server));

            var result = client.research(
                    "discover-A", "corr-1", "EU", "SAP", "Assess the source", "user-1", "analyst");

            assertThat(result.path("executionId").asText()).isEqualTo("exec-1");
            assertThat(requestBody.get()).contains(
                    "\"market\":\"EU\"", "\"instrument\":\"SAP\"", "\"simulation\":true");
            assertThat(instanceHeader.get()).isEqualTo("discover-A");
            assertThat(correlationHeader.get()).isEqualTo("corr-1");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsNonSuccessfulEngineBrokerStatus() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/research", exchange -> {
            byte[] response = "{\"error\":\"unavailable\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(503, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EngineBrokerResearchClient client = new EngineBrokerResearchClient(
                    new ObjectMapper(), properties(server));

            assertThatThrownBy(() -> client.research(
                    "discover-A", "corr-1", "EU", "SAP", "Assess the source", null, null))
                    .isInstanceOf(EngineBrokerResearchClient.EngineBrokerException.class)
                    .hasMessage("engineBroker returned HTTP 503");
        } finally {
            server.stop(0);
        }
    }

    private IntegrationProperties properties(HttpServer server) {
        return new IntegrationProperties(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                Duration.ofSeconds(2),
                "manageDatabase.requests",
                "manageDatabase.responses",
                Duration.ofSeconds(2),
                Duration.ofSeconds(2),
                "test-signing-key-with-at-least-32-bytes");
    }
}
