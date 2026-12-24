package cl.ApacheKafka.Proyecto.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import cl.ApacheKafka.Proyecto.kafka.MessageEvent;

class KafkaConfigTest {

    @Test
    void configuresAcknowledgedProducerProperties() {
        KafkaProperties properties = new KafkaProperties();
        properties.setBootstrapServers(List.of("localhost:9092"));
        properties.getProducer().setAcks("all");
        properties.getProducer().getProperties().put("delivery.timeout.ms", "10000");

        DefaultKafkaProducerFactory<String, MessageEvent> producerFactory =
                (DefaultKafkaProducerFactory<String, MessageEvent>) new KafkaConfig()
                        .producerFactory(properties);

        assertThat(producerFactory.getConfigurationProperties())
                .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                .containsEntry("delivery.timeout.ms", "10000");
    }
}
