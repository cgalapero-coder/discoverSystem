package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.integration")
public record IntegrationProperties(
        @NotNull URI engineBrokerBaseUrl,
        @NotNull Duration engineBrokerTimeout,
        @NotBlank String manageDatabaseRequestTopic,
        @NotBlank String manageDatabaseResponseTopic,
        @NotNull Duration manageDatabaseSendTimeout,
        @NotNull Duration manageDatabaseResponseTimeout,
        @NotBlank String instanceSigningKey) {

    public IntegrationProperties {
        if (engineBrokerTimeout == null || engineBrokerTimeout.isZero() || engineBrokerTimeout.isNegative()
                || manageDatabaseSendTimeout == null || manageDatabaseSendTimeout.isZero()
                || manageDatabaseSendTimeout.isNegative()
                || manageDatabaseResponseTimeout == null || manageDatabaseResponseTimeout.isZero()
                || manageDatabaseResponseTimeout.isNegative()) {
            throw new IllegalArgumentException("Integration timeouts must be greater than zero");
        }
        if (engineBrokerBaseUrl != null
                && (!"http".equalsIgnoreCase(engineBrokerBaseUrl.getScheme())
                        && !"https".equalsIgnoreCase(engineBrokerBaseUrl.getScheme())
                        || engineBrokerBaseUrl.getHost() == null
                        || engineBrokerBaseUrl.getUserInfo() != null)) {
            throw new IllegalArgumentException("ENGINEBROKER_BASE_URL must be an HTTP(S) URL without credentials");
        }
        if (instanceSigningKey == null || instanceSigningKey.getBytes(java.nio.charset.StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException("DISCOVER_INSTANCE_SIGNING_KEY must contain at least 32 bytes");
        }
    }
}
