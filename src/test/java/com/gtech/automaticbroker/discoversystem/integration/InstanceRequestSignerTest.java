package com.gtech.automaticbroker.discoversystem.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class InstanceRequestSignerTest {

    @Test
    void signsStableCanonicalRequestContents() {
        InstanceRequestSigner signer = new InstanceRequestSigner(new ObjectMapper());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("collection", "discoveryResults");
        payload.put("instanceId", "discover-A");
        payload.put("document", Map.of(
                "taskId", "task-1",
                "result", Map.of("processed", true)));

        assertThat(signer.sign(payload, "CREATE", "message-1", "correlation-1",
                "test-signing-key-with-at-least-32-bytes"))
                .isEqualTo("xmiP-hgBV8lR-vYfIaP4_235cXc8BRqUvfYBkgP4uSo");
    }
}
