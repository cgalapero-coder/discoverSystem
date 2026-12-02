package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.discover.search")
public record DiscoverySearchProperties(
        @NotNull URI webSearchBaseUrl,
        @NotNull Duration timeout,
        @Min(1) @Max(20) int resultsPerQuery) {
    public DiscoverySearchProperties {
        if (webSearchBaseUrl != null
                && ((!"http".equalsIgnoreCase(webSearchBaseUrl.getScheme())
                && !"https".equalsIgnoreCase(webSearchBaseUrl.getScheme()))
                || webSearchBaseUrl.getHost() == null)) {
            throw new IllegalArgumentException(
                    "app.discover.search.web-search-base-url must be an absolute HTTP(S) URL");
        }
        if (timeout != null && (timeout.isZero() || timeout.isNegative())) {
            throw new IllegalArgumentException("app.discover.search.timeout must be positive");
        }
    }
}
