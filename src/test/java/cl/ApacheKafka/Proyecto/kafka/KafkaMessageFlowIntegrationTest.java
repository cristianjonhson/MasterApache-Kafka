package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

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

    @Value("${spring.embedded.kafka.brokers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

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
        SendResult<String, MessageEvent> first = producer
                .send(new MessageEvent(eventId, "identified-redelivery")).join();
        SendResult<String, MessageEvent> second = producer
                .send(new MessageEvent(eventId, "identified-redelivery")).join();

        TopicPartition topicPartition = new TopicPartition(
                second.getRecordMetadata().topic(), second.getRecordMetadata().partition());
        long secondOffset = second.getRecordMetadata().offset();

        assertThat(first.getRecordMetadata().partition())
                .isEqualTo(second.getRecordMetadata().partition());

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            OffsetAndMetadata committed = committedOffset(topicPartition);
            assertThat(committed).isNotNull();
            assertThat(committed.offset()).isGreaterThan(secondOffset);
            assertThat(repository.findAll())
                    .filteredOn(message -> eventId.equals(message.getEventId()))
                    .hasSize(1);
        });
    }

    private OffsetAndMetadata committedOffset(TopicPartition topicPartition) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(properties)) {
            return consumer.committed(Set.of(topicPartition), Duration.ofSeconds(5)).get(topicPartition);
        }
    }
}
