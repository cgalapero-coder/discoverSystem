package com.gtech.automaticbroker.discoversystem.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.application.DiscoveryUseCase;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DiscoveryRequestListenerTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void publishesResponseOnlyWhenRequested() throws Exception {
        DiscoveryUseCase useCase = mock(DiscoveryUseCase.class);
        DiscoveryResponsePublisher publisher = mock(DiscoveryResponsePublisher.class);
        DiscoveryRequestListener listener = new DiscoveryRequestListener(mapper, useCase, publisher);

        when(useCase.execute(any())).thenReturn(new DiscoveryResult(
                "task-1", "discover-A", "profile-A", "SUCCESS", "v1",
                List.of(), Map.of(), null, null, Instant.now()));

        listener.receive(
                mapper.writeValueAsString(new DiscoveryTaskEnvelope(
                        "message-1", "correlation-1", "task-1",
                        "discover-A", "profile-A",
                        mapper.readTree("{\"control\":\"check\"}"), true)),
                "discoverSystem.requests", 0, 1);

        verify(publisher).publish(org.mockito.ArgumentMatchers.eq("correlation-1"),
                any(DiscoveryResponseEnvelope.class));
    }

    @Test
    void rejectsEnvelopeWithMissingRequiredField() {
        DiscoveryUseCase useCase = mock(DiscoveryUseCase.class);
        DiscoveryResponsePublisher publisher = mock(DiscoveryResponsePublisher.class);
        DiscoveryRequestListener listener = new DiscoveryRequestListener(mapper, useCase, publisher);

        assertThatThrownBy(() -> listener.receive(
                "{\"messageId\":\"m\",\"correlationId\":\"c\",\"taskId\":\"t\",\"instanceId\":\"\",\"profile\":\"p\",\"payload\":{},\"responseRequired\":true}",
                "discoverSystem.requests", 0, 1))
                .isInstanceOf(IllegalArgumentException.class);

        verify(useCase, never()).execute(any());
        verify(publisher, never()).publish(any(), any());
    }
}
