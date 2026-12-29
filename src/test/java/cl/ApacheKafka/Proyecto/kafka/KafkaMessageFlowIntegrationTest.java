package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.topic-name=integration-topic",
        "app.kafka.consumer-group=integration-consumer-group",
        "spring.kafka.consumer.group-id=integration-consumer-group",
        "spring.datasource.url=jdbc:h2:mem:integration;DB_CLOSE_DELAY=-1"
})
@EmbeddedKafka(partitions = 1, topics = "integration-topic")
@DirtiesContext
class KafkaMessageFlowIntegrationTest {

    @Autowired
    private MessageKafkaProducer producer;

    @Autowired
    private IMessageRepository repository;

    @Test
    void publishesConsumesAndPersistsMessage() {
        producer.send(new MessageEvent("integration-message")).join();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(repository.findAll())
                    .extracting(MessageEntity::getContent)
                    .contains("integration-message");
        });
    }

    @Test
    void redeliveryOfIdentifiedEventPersistsOneRow() {
        UUID eventId = UUID.randomUUID();
        producer.send(new MessageEvent(eventId, "identified-redelivery")).join();
        producer.send(new MessageEvent(eventId, "identified-redelivery")).join();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(repository.findAll())
                    .filteredOn(message -> eventId.equals(message.getEventId()))
                    .hasSize(1);
        });
    }
}
