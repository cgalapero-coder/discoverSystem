package com.gtech.automaticbroker.discoversystem.messaging;

import com.gtech.automaticbroker.discoversystem.integration.ManageDatabaseClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ManageDatabaseResponseListener {

    private final ManageDatabaseClient manageDatabaseClient;

    public ManageDatabaseResponseListener(ManageDatabaseClient manageDatabaseClient) {
        this.manageDatabaseClient = manageDatabaseClient;
    }

    @KafkaListener(topics = "${app.integration.manage-database-response-topic}")
    public void receive(String rawMessage) {
        manageDatabaseClient.acceptResponse(rawMessage);
    }
}
