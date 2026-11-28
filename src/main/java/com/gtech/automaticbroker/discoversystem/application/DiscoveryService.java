package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryEvidence;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryResult;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@Service
public class DiscoveryService implements DiscoveryUseCase {
    private final DiscoverProperties properties;

    public DiscoveryService(DiscoverProperties properties) {
        this.properties = properties;
    }

    @Override
    public DiscoveryResult execute(DiscoveryTask task) {
        if (!Objects.equals(properties.instanceId(), task.instanceId())) {
            return rejected(task, "INSTANCE_MISMATCH",
                    "The task instanceId does not match this discovery instance");
        }
        if (!Objects.equals(properties.profile(), task.profile())) {
            return rejected(task, "PROFILE_MISMATCH",
                    "The task profile does not match this discovery instance");
        }
        if (task.payload() == null || task.payload().isNull()) {
            return rejected(task, "INVALID_TASK", "payload is required");
        }

        List<DiscoveryEvidence> evidence = List.of(
                new DiscoveryEvidence(
                        "controlled-capability",
                        "control",
                        "NO_EXTERNAL_SOURCE",
                        Instant.now().toString(),
                        Map.of("capability", properties.sourceCapability())
                )
        );
        return new DiscoveryResult(
                task.taskId(),
                properties.instanceId(),
                properties.profile(),
                "SUCCESS",
                properties.configVersion(),
                evidence,
                Map.of("processed", true, "externalSourceUsed", false),
                null,
                null,
                Instant.now()
        );
    }

    private DiscoveryResult rejected(DiscoveryTask task, String code, String message) {
        return new DiscoveryResult(
                task.taskId(),
                properties.instanceId(),
                properties.profile(),
                "REJECTED",
                properties.configVersion(),
                List.of(),
                Map.of(),
                code,
                message,
                Instant.now()
        );
    }
}
