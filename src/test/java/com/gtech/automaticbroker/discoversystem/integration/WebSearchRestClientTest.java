package com.gtech.automaticbroker.discoversystem.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverySearchProperties;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WebSearchRestClientTest {

    private HttpServer server;
    private String responseBody;
    private int responseStatus;
    private String requestPath;
    private String requestMethod;

    @BeforeEach
    void startWebSearchStub() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/search", exchange -> {
            requestMethod = exchange.getRequestMethod();
            requestPath = exchange.getRequestURI().toString();
            byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(responseStatus, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        server.start();
        responseBody = """
                {"results":[
                  {
                    "site":"https://example.test/annual-report",
                    "reason":"Página indexada con el título: Annual report",
                    "details":"Excerpt from the indexed page.",
                    "risks":[]
                  }
                ]}
                """;
        responseStatus = 200;
    }

    @AfterEach
    void stopWebSearchStub() {
        server.stop(0);
    }

    @Test
    void callsActualWebSearchGetContractAndMapsItsResponse() {
        WebSearchRestClient client = client();

        List<PublicSearchResult> results = client.search("interest rates & inflation", 7);

        assertThat(requestPath)
                .isEqualTo("/api/v1/search?q=interest+rates+%26+inflation&limit=7");
        assertThat(requestMethod).isEqualTo("GET");
        assertThat(results).containsExactly(new PublicSearchResult(
                URI.create("https://example.test/annual-report"),
                "Página indexada con el título: Annual report",
                "Excerpt from the indexed page.",
                List.of()));
    }

    @Test
    void reportsServiceErrorsWithoutExposingResponseBody() {
        responseStatus = 503;
        responseBody = "sensitive-index-response";

        assertThatThrownBy(() -> client().search("economic news", 3))
                .isInstanceOf(WebSearchRestClient.WebSearchException.class)
                .hasMessage("webSearch returned HTTP status 503")
                .hasMessageNotContaining("sensitive-index-response");
    }

    @Test
    void rejectsResultSitesThatAreNotAbsoluteHttpUrls() {
        responseBody = """
                {"results":[{"site":"https:relative-path","reason":"","details":"","risks":[]}]}
                """;

        assertThatThrownBy(() -> client().search("economic news", 3))
                .isInstanceOf(WebSearchRestClient.WebSearchException.class)
                .hasMessage("webSearch returned a result URL that is not an absolute HTTP(S) URL");
    }

    private WebSearchRestClient client() {
        URI baseUrl = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        return new WebSearchRestClient(
                java.net.http.HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build(),
                new ObjectMapper(),
                new DiscoverySearchProperties(baseUrl, Duration.ofSeconds(2), 5));
    }
}
