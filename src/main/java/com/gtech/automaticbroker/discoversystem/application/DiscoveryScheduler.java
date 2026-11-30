package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.config.ResearchScheduleProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryRunSummary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class DiscoveryScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(DiscoveryScheduler.class);

    private final AutonomousDiscoveryUseCase autonomousDiscovery;
    private final ResearchScheduleProperties scheduleProperties;

    public DiscoveryScheduler(
            AutonomousDiscoveryUseCase autonomousDiscovery,
            ResearchScheduleProperties scheduleProperties) {
        this.autonomousDiscovery = autonomousDiscovery;
        this.scheduleProperties = scheduleProperties;
    }

    @Scheduled(
            fixedDelayString = "${app.discover.schedule.fixed-delay-ms}",
            initialDelayString = "${app.discover.schedule.fixed-delay-ms}")
    public void runScheduledDiscovery() {
        try {
            DiscoveryRunSummary summary = autonomousDiscovery.execute(new DiscoveryCriteria(
                    scheduleProperties.market(),
                    scheduleProperties.instrument(),
                    scheduleProperties.objective()));
            LOGGER.info("Scheduled discovery completed sourcesFound={} findingsEvaluated={} findingsAccepted={}",
                    summary.sourcesFound(), summary.findingsEvaluated(), summary.findingsAccepted());
        } catch (AutonomousDiscoveryService.DiscoveryPipelineNotConfiguredException exception) {
            LOGGER.warn("Scheduled discovery skipped: {}", exception.getMessage());
        } catch (RuntimeException exception) {
            LOGGER.error("Scheduled discovery failed errorType={}",
                    exception.getClass().getSimpleName(), exception);
        }
    }
}
