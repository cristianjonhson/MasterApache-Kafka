package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.dao.CannotAcquireLockException;

import cl.ApacheKafka.Proyecto.service.MessageService;
import cl.ApacheKafka.Proyecto.dto.MessageEntity;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.topic-name=retry-dlt-topic",
        "app.kafka.dlt-topic=retry-dlt-topic.DLT",
        "app.kafka.consumer-group=retry-dlt-consumer-group",
        "spring.kafka.consumer.group-id=retry-dlt-consumer-group",
        "app.kafka.retry.initial-interval=100ms",
        "app.kafka.dlt-publication-timeout=500ms",
        "spring.datasource.url=jdbc:h2:mem:retry-dlt;DB_CLOSE_DELAY=-1"
})
@EmbeddedKafka(partitions = 1, topics = {"retry-dlt-topic", "retry-dlt-topic.DLT"})
@DirtiesContext
class KafkaRetryDltIntegrationTest {

    private static final String SOURCE_TOPIC = "retry-dlt-topic";
    private static final String DLT_TOPIC = "retry-dlt-topic.DLT";
    private static final String GROUP = "retry-dlt-consumer-group";

    @Autowired
    private MessageKafkaProducer producer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Value("${spring.embedded.kafka.brokers}")
    private String bootstrapServers;

    @MockBean
    private MessageService messageService;

    @Test
    void retriesTransientFailureTwiceThenCommitsWithoutDlt() throws Exception {
        AtomicInteger deliveries = new AtomicInteger();
        UUID eventId = UUID.randomUUID();
        doAnswer(invocation -> {
            int attempt = deliveries.incrementAndGet();
            if (attempt < 3) {
                throw new CannotAcquireLockException("temporary database lock");
            }
            return saved(invocation.getArgument(0));
        }).when(messageService).saveMessage(org.mockito.ArgumentMatchers.any(MessageEvent.class));

        long offset = producer.send(new MessageEvent(eventId, "transient")).join()
                .getRecordMetadata().offset();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(deliveries.get()).isEqualTo(3));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(committedOffset(new TopicPartition(SOURCE_TOPIC, 0)))
                        .satisfies(committed -> {
                            assertThat(committed).isNotNull();
                            assertThat(committed.offset()).isGreaterThan(offset);
                        }));

        try (Consumer<String, MessageEvent> consumer = dltConsumer("retry-dlt-no-message")) {
            assertThat(consumer.poll(Duration.ofMillis(500))).isEmpty();
        }
    }

    @Test
    void sendsPermanentConflictToDltAndCommitsOnlyAfterDltRecordExists() throws Exception {
        AtomicInteger deliveries = new AtomicInteger();
        UUID eventId = UUID.randomUUID();
        doAnswer(invocation -> {
            deliveries.incrementAndGet();
            throw new MessageService.EventIdConflictException(eventId);
        }).when(messageService).saveMessage(org.mockito.ArgumentMatchers.any(MessageEvent.class));

        long offset = producer.send(new MessageEvent(eventId, "conflicting")).join()
                .getRecordMetadata().offset();

        ConsumerRecord<String, MessageEvent> dltRecord;
        try (Consumer<String, MessageEvent> consumer = dltConsumer("retry-dlt-reader")) {
            dltRecord = KafkaTestUtils.getSingleRecord(consumer, DLT_TOPIC, Duration.ofSeconds(10));
        }

        assertThat(deliveries).hasValue(1);
        assertThat(dltRecord.value()).isEqualTo(new MessageEvent(eventId, "conflicting"));
        assertThat(dltRecord.headers().lastHeader("kafka_dlt-original-topic")).isNotNull();
        assertThat(dltRecord.headers().lastHeader("kafka_dlt-original-partition")).isNotNull();
        assertThat(dltRecord.headers().lastHeader("kafka_dlt-original-offset")).isNotNull();
        assertThat(dltRecord.headers().lastHeader("kafka_dlt-exception-fqcn")).isNotNull();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(committedOffset(new TopicPartition(SOURCE_TOPIC, 0)))
                        .satisfies(committed -> {
                            assertThat(committed).isNotNull();
                            assertThat(committed.offset()).isGreaterThan(offset);
                        }));
    }

    private MessageEntity saved(MessageEvent event) {
        MessageEntity entity = new MessageEntity();
        entity.setEventId(event.eventId());
        entity.setContent(event.content());
        return entity;
    }

    private Consumer<String, MessageEvent> dltConsumer(String group) {
        Map<String, Object> properties = KafkaTestUtils.consumerProps(
                group, "false", embeddedKafka);
        properties.put(JsonDeserializer.TRUSTED_PACKAGES, "cl.ApacheKafka.Proyecto.kafka");
        properties.put(JsonDeserializer.VALUE_DEFAULT_TYPE, MessageEvent.class.getName());
        org.springframework.kafka.core.DefaultKafkaConsumerFactory<String, MessageEvent> factory =
                new org.springframework.kafka.core.DefaultKafkaConsumerFactory<>(
                        properties, new StringDeserializer(), new JsonDeserializer<>(MessageEvent.class, false));
        Consumer<String, MessageEvent> consumer = factory.createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, DLT_TOPIC);
        return consumer;
    }

    private OffsetAndMetadata committedOffset(TopicPartition topicPartition) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(properties)) {
            return consumer.committed(Set.of(topicPartition), Duration.ofSeconds(5)).get(topicPartition);
        }
    }
}
