package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.config.ResearchScheduleProperties;
import org.junit.jupiter.api.Test;

class DiscoverySchedulerTest {

    @Test
    void buildsScheduledTaskFromConfiguredProfileValues() {
        DiscoveryUseCase workflow = mock(DiscoveryUseCase.class);
        DiscoveryPropertiesFixture fixture = new DiscoveryPropertiesFixture();
        DiscoveryScheduler scheduler = new DiscoveryScheduler(
                workflow,
                fixture.discover,
                fixture.schedule,
                new ObjectMapper());

        scheduler.runScheduledDiscovery();

        verify(workflow).execute(argThat(task ->
                task.instanceId().equals("discover-A")
                        && task.profile().equals("profile-A")
                        && task.payload().path("market").asText().equals("EU")
                        && task.payload().path("instrument").asText().equals("SAP")
                        && task.payload().path("objective").asText().equals("Configured objective")
                        && !task.responseRequired()
                        && task.taskId() != null
                        && task.correlationId() != null));
    }

    private static class DiscoveryPropertiesFixture {
        private final DiscoverProperties discover =
                new DiscoverProperties("discover-A", "profile-A", "v1", "controlled", 100);
        private final ResearchScheduleProperties schedule =
                new ResearchScheduleProperties("EU", "SAP", "Configured objective", 60_000);
    }
}
