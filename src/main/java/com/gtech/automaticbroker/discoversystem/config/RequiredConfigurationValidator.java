package com.gtech.automaticbroker.discoversystem.config;

import jakarta.annotation.PostConstruct;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
public class RequiredConfigurationValidator {
    private static final List<String> REQUIRED = List.of(
            "DISCOVER_INSTANCE_ID",
            "DISCOVER_PROFILE",
            "DISCOVER_CONFIG_VERSION",
            "DISCOVER_KAFKA_BOOTSTRAP_SERVERS",
            "DISCOVER_KAFKA_SECURITY_PROTOCOL",
            "DISCOVER_KAFKA_SASL_MECHANISM",
            "DISCOVER_KAFKA_USERNAME",
            "DISCOVER_KAFKA_PASSWORD",
            "DISCOVER_KAFKA_CONSUMER_GROUP",
            "DISCOVER_KAFKA_REQUEST_TOPIC",
            "DISCOVER_KAFKA_RESPONSE_TOPIC",
            "ENGINEBROKER_BASE_URL",
            "ENGINEBROKER_TIMEOUT",
            "KAFKA_REQUEST_TOPIC",
            "KAFKA_RESPONSE_TOPIC",
            "MANAGEDATABASE_SEND_TIMEOUT",
            "MANAGEDATABASE_RESPONSE_TIMEOUT",
            "DISCOVER_INSTANCE_SIGNING_KEY",
            "DISCOVER_RESEARCH_MARKET",
            "DISCOVER_RESEARCH_INSTRUMENT",
            "DISCOVER_RESEARCH_OBJECTIVE",
            "DISCOVER_SCHEDULE_FIXED_DELAY_MS"
    );

    private final Environment environment;

    public RequiredConfigurationValidator(Environment environment) {
        this.environment = environment;
    }

    @PostConstruct
    public void validate() {
        List<String> missing = new ArrayList<>();
        for (String key : REQUIRED) {
            String value = environment.getProperty(key);
            if (value == null || value.isBlank()) {
                missing.add(key);
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException(
                    "Missing required environment variables: " + String.join(", ", missing)
                            + ". Configure them before starting discoverSystem.");
        }
    }
}
