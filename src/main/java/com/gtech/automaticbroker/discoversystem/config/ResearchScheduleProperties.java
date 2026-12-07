package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.discover.schedule")
public record ResearchScheduleProperties(@Min(1000) long fixedDelayMs) {
}
