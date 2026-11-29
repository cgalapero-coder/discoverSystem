package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.config.ResearchScheduleProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class DiscoveryScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(DiscoveryScheduler.class);

    private final DiscoveryUseCase workflow;
    private final DiscoverProperties discoverProperties;
    private final ResearchScheduleProperties scheduleProperties;
    private final ObjectMapper objectMapper;

    public DiscoveryScheduler(
            DiscoveryUseCase workflow,
            DiscoverProperties discoverProperties,
            ResearchScheduleProperties scheduleProperties,
            ObjectMapper objectMapper) {
        this.workflow = workflow;
        this.discoverProperties = discoverProperties;
        this.scheduleProperties = scheduleProperties;
        this.objectMapper = objectMapper;
    }

    @Scheduled(
            fixedDelayString = "${app.discover.schedule.fixed-delay-ms}",
            initialDelayString = "${app.discover.schedule.fixed-delay-ms}")
    public void runScheduledDiscovery() {
        String taskId = UUID.randomUUID().toString();
        DiscoveryTask task = new DiscoveryTask(
                UUID.randomUUID().toString(),
                UUID.randomUUID().toString(),
                taskId,
                discoverProperties.instanceId(),
                discoverProperties.profile(),
                objectMapper.createObjectNode()
                        .put("market", scheduleProperties.market())
                        .put("instrument", scheduleProperties.instrument())
                        .put("objective", scheduleProperties.objective()),
                false);
        try {
            workflow.execute(task);
        } catch (RuntimeException exception) {
            LOGGER.error("Scheduled discovery failed instanceId={} taskId={} errorType={}",
                    task.instanceId(), task.taskId(), exception.getClass().getSimpleName(), exception);
        }
    }
}
