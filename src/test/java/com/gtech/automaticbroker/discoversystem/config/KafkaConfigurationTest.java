package com.gtech.automaticbroker.discoversystem.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

class KafkaConfigurationTest {

    @Test
    void customProducerFactoryInheritsSpringKafkaSecurityProperties() {
        KafkaProperties properties = new KafkaProperties();
        properties.setBootstrapServers(List.of("localhost:9092"));
        properties.getProperties().put("security.protocol", "SASL_PLAINTEXT");
        properties.getProperties().put("sasl.mechanism", "PLAIN");
        properties.getProperties().put("sasl.jaas.config", "test-jaas-config");

        DefaultKafkaProducerFactory<String, Object> producerFactory =
                new KafkaConfiguration().kafkaProducerFactory(properties);

        assertThat(producerFactory.getConfigurationProperties())
                .containsEntry("security.protocol", "SASL_PLAINTEXT")
                .containsEntry("sasl.mechanism", "PLAIN")
                .containsEntry("sasl.jaas.config", "test-jaas-config");
    }
}
