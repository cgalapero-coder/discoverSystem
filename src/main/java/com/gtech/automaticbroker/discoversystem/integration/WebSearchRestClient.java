package com.gtech.automaticbroker.discoversystem.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.application.PublicSearchProvider;
import com.gtech.automaticbroker.discoversystem.config.DiscoverySearchProperties;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class WebSearchRestClient implements PublicSearchProvider {

    private static final String SEARCH_PATH = "/api/v1/search";

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final DiscoverySearchProperties properties;

    @Autowired
    public WebSearchRestClient(ObjectMapper objectMapper, DiscoverySearchProperties properties) {
        this(
                HttpClient.newBuilder().connectTimeout(properties.timeout()).build(),
                objectMapper,
                properties);
    }

    WebSearchRestClient(
            HttpClient httpClient,
            ObjectMapper objectMapper,
            DiscoverySearchProperties properties) {
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @Override
    public List<PublicSearchResult> search(
            String query,
            List<List<String>> requiredTitleAnyGroups,
            List<List<String>> requiredAnyGroups,
            List<List<String>> requiredUrlAnyGroups,
            int maxResults) {
        if (query == null || query.isBlank()) {
            throw new IllegalArgumentException("webSearch query must not be blank");
        }
        if (query.length() > 300) {
            throw new IllegalArgumentException("webSearch query must not exceed 300 characters");
        }
        if (maxResults < 1 || maxResults > 20) {
            throw new IllegalArgumentException("webSearch result limit must be between 1 and 20");
        }

        URI endpoint = endpoint(query, requiredTitleAnyGroups, requiredAnyGroups, requiredUrlAnyGroups, maxResults);
        HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(properties.timeout())
                .header("Accept", "application/json")
                .GET()
                .build();
        try {
            HttpResponse<String> response = httpClient.send(
                    request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new WebSearchException(
                        "webSearch returned HTTP status " + response.statusCode());
            }
            return parseResponse(response.body(), maxResults);
        } catch (IOException exception) {
            throw new WebSearchException("Could not read the webSearch response", exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new WebSearchException("webSearch request was interrupted", exception);
        }
    }

    private URI endpoint(
            String query, List<List<String>> requiredTitleAnyGroups,
            List<List<String>> requiredAnyGroups,
            List<List<String>> requiredUrlAnyGroups,
            int maxResults) {
        String base = properties.webSearchBaseUrl().toString().replaceAll("/+$", "");
        String encodedQuery = URLEncoder.encode(query, StandardCharsets.UTF_8);
        StringBuilder endpoint = new StringBuilder(
                base + SEARCH_PATH + "?q=" + encodedQuery + "&limit=" + maxResults);
        appendGroups(endpoint, "requiredTitleAny", requiredTitleAnyGroups);
        appendGroups(endpoint, "requiredAny", requiredAnyGroups);
        appendGroups(endpoint, "requiredUrlAny", requiredUrlAnyGroups);
        return URI.create(endpoint.toString());
    }

    private void appendGroups(StringBuilder endpoint, String parameter, List<List<String>> groups) {
        for (List<String> group : groups) {
            endpoint.append("&").append(parameter).append("=")
                    .append(URLEncoder.encode(String.join("|", group), StandardCharsets.UTF_8));
        }
    }

    private List<PublicSearchResult> parseResponse(String body, int maxResults) {
        try {
            JsonNode results = objectMapper.readTree(body).path("results");
            if (!results.isArray()) {
                throw new WebSearchException("webSearch response is missing the results array");
            }
            List<PublicSearchResult> mapped = new ArrayList<>();
            for (JsonNode result : results) {
                if (mapped.size() == maxResults) {
                    break;
                }
                String site = requiredText(result, "site");
                URI url = URI.create(site);
                if ((!"http".equalsIgnoreCase(url.getScheme())
                        && !"https".equalsIgnoreCase(url.getScheme()))
                        || url.getHost() == null) {
                    throw new WebSearchException(
                            "webSearch returned a result URL that is not an absolute HTTP(S) URL");
                }
                mapped.add(new PublicSearchResult(
                        url,
                        optionalText(result, "reason"),
                        optionalText(result, "details"),
                        stringList(result.path("risks"))));
            }
            return List.copyOf(mapped);
        } catch (IOException | IllegalArgumentException exception) {
            if (exception instanceof WebSearchException webSearchException) {
                throw webSearchException;
            }
            throw new WebSearchException("webSearch returned an invalid response", exception);
        }
    }

    private String requiredText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new WebSearchException("webSearch result is missing " + field);
        }
        return value.asText();
    }

    private String optionalText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isTextual() ? value.asText() : "";
    }

    private List<String> stringList(JsonNode node) {
        if (!node.isArray()) {
            return List.of();
        }
        List<String> values = new ArrayList<>();
        node.forEach(value -> {
            if (value.isTextual()) {
                values.add(value.asText());
            }
        });
        return List.copyOf(values);
    }

    public static class WebSearchException extends RuntimeException {
        public WebSearchException(String message) {
            super(message);
        }

        public WebSearchException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
