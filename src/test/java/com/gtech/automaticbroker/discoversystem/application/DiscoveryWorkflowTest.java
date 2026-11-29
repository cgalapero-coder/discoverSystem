package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import com.gtech.automaticbroker.discoversystem.integration.EngineBrokerResearchClient;
import com.gtech.automaticbroker.discoversystem.integration.ManageDatabaseClient;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DiscoveryWorkflowTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final DiscoverProperties discoverProperties =
            new DiscoverProperties("discover-A", "profile-A", "v1", "controlled", 100);
    private final DiscoveryService localUseCase = mock(DiscoveryService.class);
    private final EngineBrokerResearchClient engineBroker = mock(EngineBrokerResearchClient.class);
    private final ManageDatabaseClient manageDatabase = mock(ManageDatabaseClient.class);
    private final DiscoveryWorkflow workflow = new DiscoveryWorkflow(
            localUseCase,
            engineBroker,
            manageDatabase,
            discoverProperties,
            mapper);

    @Test
    void mapsExplicitTaskToEngineBrokerAndPersistsCorrelatedResult() throws Exception {
        DiscoveryTask task = task(mapper.readTree("""
                {"market":"EU","instrument":"SAP","objective":"Evaluate source"}
                """));
        when(localUseCase.execute(task)).thenReturn(controlledResult());
        when(engineBroker.research(
                "discover-A", "correlation-1", "EU", "SAP", "Evaluate source", null, null))
                .thenReturn(mapper.readTree("""
                        {"executionId":"execution-1","status":"COMPLETED"}
                        """));

        DiscoveryResult result = workflow.execute(task);

        assertThat(result.status()).isEqualTo("SUCCESS");
        assertThat(result.result()).containsKey("engineBrokerResearch");
        org.mockito.ArgumentCaptor<DiscoveryResult> persisted =
                org.mockito.ArgumentCaptor.forClass(DiscoveryResult.class);
        verify(manageDatabase).createDiscoveryResult(
                eq("message-1"), eq("correlation-1"), eq("task-1"), eq("profile-A"), eq("v1"), persisted.capture());
        assertThat(persisted.getValue().status()).isEqualTo("SUCCESS");
    }

    @Test
    void recordsUnmappableTaskAsFunctionalRejectionWithoutCallingEngineBroker() throws Exception {
        DiscoveryTask task = task(mapper.readTree("{\"control\":\"check\"}"));
        when(localUseCase.execute(task)).thenReturn(controlledResult());

        DiscoveryResult result = workflow.execute(task);

        assertThat(result.status()).isEqualTo("REJECTED");
        assertThat(result.errorCode()).isEqualTo("UNSUPPORTED_RESEARCH_REQUEST");
        verify(manageDatabase).createDiscoveryResult(
                eq("message-1"), eq("correlation-1"), eq("task-1"), eq("profile-A"), eq("v1"),
                org.mockito.ArgumentMatchers.argThat(saved ->
                        saved.status().equals("REJECTED")
                                && saved.errorCode().equals("UNSUPPORTED_RESEARCH_REQUEST")));
    }

    @Test
    void recordsEngineBrokerFailureAndPreservesFailureStatus() throws Exception {
        DiscoveryTask task = task(mapper.readTree("""
                {"market":"EU","instrument":"SAP","objective":"Evaluate source"}
                """));
        when(localUseCase.execute(task)).thenReturn(controlledResult());
        when(engineBroker.research(any(), any(), any(), any(), any(), any(), any()))
                .thenThrow(new EngineBrokerResearchClient.EngineBrokerException("engineBroker timed out"));

        DiscoveryResult result = workflow.execute(task);

        assertThat(result.status()).isEqualTo("FAILED");
        assertThat(result.errorCode()).isEqualTo("ENGINEBROKER_FAILED");
        verify(manageDatabase).createDiscoveryResult(
                eq("message-1"), eq("correlation-1"), eq("task-1"), eq("profile-A"), eq("v1"),
                org.mockito.ArgumentMatchers.argThat(saved ->
                        saved.status().equals("FAILED")
                                && saved.errorCode().equals("ENGINEBROKER_FAILED")));
    }

    private DiscoveryTask task(com.fasterxml.jackson.databind.JsonNode payload) {
        return new DiscoveryTask(
                "message-1", "correlation-1", "task-1",
                "discover-A", "profile-A", payload, true);
    }

    private DiscoveryResult controlledResult() {
        return new DiscoveryResult(
                "task-1", "discover-A", "profile-A", "SUCCESS", "v1",
                List.of(), Map.of("processed", true, "externalSourceUsed", false), null, null, Instant.now());
    }
}
