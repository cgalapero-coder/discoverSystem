package com.gtech.automaticbroker.discoversystem.application;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.gtech.automaticbroker.discoversystem.config.ResearchScheduleProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryRunSummary;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class DiscoverySchedulerTest {

    @Test
    void invokesAutonomousUseCaseWithConfiguredCriteria() {
        AutonomousDiscoveryUseCase autonomousDiscovery = mock(AutonomousDiscoveryUseCase.class);
        org.mockito.Mockito.when(autonomousDiscovery.execute(org.mockito.ArgumentMatchers.any()))
                .thenReturn(new DiscoveryRunSummary(1, 2, 1));
        DiscoveryScheduler scheduler = new DiscoveryScheduler(
                autonomousDiscovery,
                new ResearchScheduleProperties("EU", "SAP", "Configured objective", 60_000));

        scheduler.runScheduledDiscovery();

        verify(autonomousDiscovery).execute(argThat(criteria ->
                criteria.equals(new DiscoveryCriteria("EU", "SAP", "Configured objective"))));
    }

    @Test
    void logsUnconfiguredPipelineAsSkipped(CapturedOutput output) {
        AutonomousDiscoveryUseCase autonomousDiscovery = mock(AutonomousDiscoveryUseCase.class);
        when(autonomousDiscovery.execute(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new AutonomousDiscoveryService.DiscoveryPipelineNotConfiguredException(
                        "No discovery provider is configured"));
        DiscoveryScheduler scheduler = new DiscoveryScheduler(
                autonomousDiscovery,
                new ResearchScheduleProperties("EU", "SAP", "Configured objective", 60_000));

        scheduler.runScheduledDiscovery();

        org.assertj.core.api.Assertions.assertThat(output)
                .contains("Scheduled discovery skipped: No discovery provider is configured")
                .doesNotContain("Scheduled discovery completed");
    }

    @Test
    void logsRuntimeFailureWithoutReportingSuccessfulDiscovery(CapturedOutput output) {
        AutonomousDiscoveryUseCase autonomousDiscovery = mock(AutonomousDiscoveryUseCase.class);
        when(autonomousDiscovery.execute(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new IllegalStateException("provider unavailable"));
        DiscoveryScheduler scheduler = new DiscoveryScheduler(
                autonomousDiscovery,
                new ResearchScheduleProperties("EU", "SAP", "Configured objective", 60_000));

        scheduler.runScheduledDiscovery();

        org.assertj.core.api.Assertions.assertThat(output)
                .contains("Scheduled discovery failed errorType=IllegalStateException")
                .doesNotContain("Scheduled discovery completed");
    }
}
