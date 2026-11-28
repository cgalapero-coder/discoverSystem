package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties("app.kafka")
public record MessagingProperties(
        @NotBlank String requestTopic,
        @NotBlank String responseTopic,
        @NotBlank String deadLetterSuffix,
        @Min(0) int maxRetries,
        @Min(1) long retryIntervalMs,
        Duration responseDeliveryTimeout
) {
}
