package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverProperties;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryTask;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DiscoveryServiceTest {
    private final DiscoverProperties properties = new DiscoverProperties(
            "discover-A", "profile-A", "v1", "controlled", 100);
    private final DiscoveryService service = new DiscoveryService(properties);
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void processesTaskForAuthorizedInstanceAndProfile() throws Exception {
        DiscoveryTask task = new DiscoveryTask(
                "message-1", "correlation-1", "task-1",
                "discover-A", "profile-A",
                mapper.readTree("{\"control\":\"check\"}"), true);

        var result = service.execute(task);

        assertThat(result.status()).isEqualTo("SUCCESS");
        assertThat(result.instanceId()).isEqualTo("discover-A");
        assertThat(result.profile()).isEqualTo("profile-A");
        assertThat(result.configVersion()).isEqualTo("v1");
        assertThat(result.result()).containsEntry("externalSourceUsed", false);
    }

    @Test
    void rejectsTaskForAnotherInstance() throws Exception {
        DiscoveryTask task = new DiscoveryTask(
                "message-1", "correlation-1", "task-1",
                "discover-B", "profile-A",
                mapper.readTree("{\"control\":\"check\"}"), true);

        var result = service.execute(task);

        assertThat(result.status()).isEqualTo("REJECTED");
        assertThat(result.errorCode()).isEqualTo("INSTANCE_MISMATCH");
    }

    @Test
    void rejectsTaskForAnotherProfile() throws Exception {
        DiscoveryTask task = new DiscoveryTask(
                "message-1", "correlation-1", "task-1",
                "discover-A", "profile-B",
                mapper.readTree("{\"control\":\"check\"}"), true);

        var result = service.execute(task);

        assertThat(result.status()).isEqualTo("REJECTED");
        assertThat(result.errorCode()).isEqualTo("PROFILE_MISMATCH");
    }
}
