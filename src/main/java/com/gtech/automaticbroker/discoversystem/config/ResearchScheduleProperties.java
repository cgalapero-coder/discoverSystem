package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.discover.schedule")
public record ResearchScheduleProperties(
        @NotBlank String market,
        @NotBlank String instrument,
        @NotBlank String objective,
        @Min(1000) long fixedDelayMs) {
}
