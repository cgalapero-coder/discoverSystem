package com.gtech.automaticbroker.discoversystem.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.discover")
public record DiscoverProperties(
        @NotBlank String instanceId,
        @NotBlank String profile,
        @NotBlank String configVersion,
        @NotBlank String sourceCapability,
        int maxEvidenceItems
) {
    public DiscoverProperties {
        if (maxEvidenceItems < 1) {
            throw new IllegalArgumentException("app.discover.max-evidence-items must be greater than zero");
        }
    }
}
