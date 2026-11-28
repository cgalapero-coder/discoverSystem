package com.gtech.automaticbroker.discoversystem.messaging;

import com.gtech.automaticbroker.discoversystem.config.MessagingProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class DiscoveryResponsePublisher {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final MessagingProperties properties;

    public DiscoveryResponsePublisher(
            KafkaTemplate<String, Object> kafkaTemplate,
            MessagingProperties properties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    public void publish(String correlationId, DiscoveryResponseEnvelope response) {
        try {
            kafkaTemplate.send(properties.responseTopic(), correlationId, response)
                    .get(properties.responseDeliveryTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to publish discovery response", exception);
        }
    }
}
