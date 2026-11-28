package com.gtech.automaticbroker.discoversystem.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.application.DiscoveryUseCase;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

@Component
public class DiscoveryRequestListener {
    private final ObjectMapper objectMapper;
    private final DiscoveryUseCase useCase;
    private final DiscoveryResponsePublisher publisher;

    public DiscoveryRequestListener(
            ObjectMapper objectMapper,
            DiscoveryUseCase useCase,
            DiscoveryResponsePublisher publisher
    ) {
        this.objectMapper = objectMapper;
        this.useCase = useCase;
        this.publisher = publisher;
    }

    @KafkaListener(topics = "${app.kafka.request-topic}")
    public void receive(
            @Payload String payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        DiscoveryTaskEnvelope envelope;
        try {
            envelope = objectMapper.readValue(payload, DiscoveryTaskEnvelope.class);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid discovery task envelope", exception);
        }
        validate(envelope);

        MDC.put("correlationId", envelope.correlationId());
        try {
            DiscoveryTask task = new DiscoveryTask(
                    envelope.messageId(),
                    envelope.correlationId(),
                    envelope.taskId(),
                    envelope.instanceId(),
                    envelope.profile(),
                    envelope.payload(),
                    Boolean.TRUE.equals(envelope.responseRequired())
            );
            DiscoveryResult result = useCase.execute(task);
            if (task.responseRequired()) {
                publisher.publish(
                        envelope.correlationId(),
                        new DiscoveryResponseEnvelope(
                                UUID.randomUUID().toString(),
                                envelope.messageId(),
                                envelope.correlationId(),
                                envelope.taskId(),
                                result.instanceId(),
                                result.profile(),
                                result.status(),
                                result,
                                "REJECTED".equals(result.status())
                                        ? new DiscoveryResponseEnvelope.DiscoveryError(
                                                "FUNCTIONAL", result.errorCode(), result.errorMessage())
                                        : null,
                                Instant.now()
                        )
                );
            }
        } finally {
            MDC.remove("correlationId");
        }
    }

    private void validate(DiscoveryTaskEnvelope envelope) {
        if (isBlank(envelope.messageId())
                || isBlank(envelope.correlationId())
                || isBlank(envelope.taskId())
                || isBlank(envelope.instanceId())
                || isBlank(envelope.profile())
                || envelope.responseRequired() == null) {
            throw new IllegalArgumentException("Discovery task envelope has missing required fields");
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
