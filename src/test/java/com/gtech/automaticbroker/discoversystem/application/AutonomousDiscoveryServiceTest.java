package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryBatch;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryFinding;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryRunSummary;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveredSource;
import com.gtech.automaticbroker.discoversystem.domain.EvaluatedFinding;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AutonomousDiscoveryServiceTest {

    private final DiscoveryCriteria criteria = new DiscoveryCriteria("EU", "SAP", "Find sources");

    @Test
    void failsClearlyWhenNoDiscoveryProviderIsConfigured() {
        AutonomousDiscoveryService service = new AutonomousDiscoveryService(List.of(), List.of(), List.of());

        assertThatThrownBy(() -> service.execute(criteria))
                .isInstanceOf(AutonomousDiscoveryService.DiscoveryPipelineNotConfiguredException.class)
                .hasMessage("No discovery provider is configured");
    }

    @Test
    void evaluatesFindingsAndPersistsOnlyAcceptedOnes() {
        DiscoveryProvider provider = mock(DiscoveryProvider.class);
        DiscoveryEvaluator evaluator = mock(DiscoveryEvaluator.class);
        DiscoveryFindingRepository repository = mock(DiscoveryFindingRepository.class);
        DiscoveredSource source = new DiscoveredSource(
                "provider-1", "source-1", "Source", URI.create("https://example.test/source"));
        DiscoveryFinding finding = new DiscoveryFinding(
                "finding-1", "source-1", "Potential finding", Instant.parse("2026-01-01T00:00:00Z"),
                Map.of("evidence", "local-test"));
        DiscoveryFinding rejectedFinding = new DiscoveryFinding(
                "finding-2", "source-1", "Rejected finding", Instant.parse("2026-01-01T00:00:00Z"),
                Map.of("evidence", "local-test"));
        EvaluatedFinding accepted = new EvaluatedFinding(finding, true, "accepted by test evaluator");
        EvaluatedFinding rejected = new EvaluatedFinding(rejectedFinding, false, "rejected by test evaluator");
        when(provider.discover(criteria)).thenReturn(
                new DiscoveryBatch(List.of(source), List.of(finding, rejectedFinding)));
        when(evaluator.evaluate(finding)).thenReturn(accepted);
        when(evaluator.evaluate(rejectedFinding)).thenReturn(rejected);

        AutonomousDiscoveryService service = new AutonomousDiscoveryService(
                List.of(provider), List.of(evaluator), List.of(repository));

        DiscoveryRunSummary summary = service.execute(criteria);

        assertThat(summary).isEqualTo(new DiscoveryRunSummary(1, 2, 1));
        verify(repository).save(accepted);
        org.mockito.Mockito.verifyNoMoreInteractions(repository);
    }
}
