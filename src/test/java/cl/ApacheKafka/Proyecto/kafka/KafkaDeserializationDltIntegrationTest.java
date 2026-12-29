package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import cl.ApacheKafka.Proyecto.service.MessageService;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.topic-name=deserialization-topic",
        "app.kafka.dlt-topic=deserialization-topic.DLT",
        "app.kafka.deserialization-dlt-topic=deserialization-topic.DESERIALIZATION.DLT",
        "app.kafka.consumer-group=deserialization-consumer-group",
        "spring.kafka.consumer.group-id=deserialization-consumer-group",
        "app.kafka.retry.initial-interval=50ms",
        "app.kafka.dlt-publication-timeout=1s",
        "spring.datasource.url=jdbc:h2:mem:deserialization-dlt;DB_CLOSE_DELAY=-1"
})
@EmbeddedKafka(partitions = 1, topics = {
        "deserialization-topic",
        "deserialization-topic.DLT",
        "deserialization-topic.DESERIALIZATION.DLT"
})
@DirtiesContext
@TestMethodOrder(OrderAnnotation.class)
class KafkaDeserializationDltIntegrationTest {

    private static final String SOURCE_TOPIC = "deserialization-topic";
    private static final String DESERIALIZATION_DLT = "deserialization-topic.DESERIALIZATION.DLT";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Value("${spring.embedded.kafka.brokers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

    @MockBean
    private MessageService messageService;

    @Test
    @Order(1)
    void sendsInvalidValuesToRawDltWithOriginalBytesAndMetadata() throws Exception {
        try (Consumer<String, byte[]> dltConsumer = rawConsumer("invalid-value-reader", DESERIALIZATION_DLT, true)) {
            List<byte[]> invalidValues = List.of(
                    "{".getBytes(StandardCharsets.UTF_8),
                    "{\"content\":{\"nested\":true}}".getBytes(StandardCharsets.UTF_8),
                    "{\"eventId\":\"not-a-uuid\",\"content\":\"bad uuid\"}".getBytes(StandardCharsets.UTF_8),
                    "historical plain text".getBytes(StandardCharsets.UTF_8));

            List<RecordMetadata> sourceMetadata = invalidValues.stream()
                    .map(value -> send("invalid-key", value))
                    .toList();

            List<ConsumerRecord<String, byte[]>> dltRecords = pollRecords(dltConsumer, invalidValues.size());
            assertThat(dltRecords).hasSize(invalidValues.size());

            for (int index = 0; index < invalidValues.size(); index++) {
                byte[] expected = invalidValues.get(index);
                RecordMetadata source = sourceMetadata.get(index);
                ConsumerRecord<String, byte[]> dltRecord = dltRecords.stream()
                        .filter(candidate -> Arrays.equals(candidate.value(), expected))
                        .findFirst()
                        .orElseThrow();

                assertThat(dltRecord.value()).isEqualTo(expected);
                assertThat(headerText(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(SOURCE_TOPIC);
                assertThat(headerInt(dltRecord, KafkaHeaders.DLT_ORIGINAL_PARTITION)).isEqualTo(source.partition());
                assertThat(headerLong(dltRecord, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isEqualTo(source.offset());
            }

            RecordMetadata validMetadata = send("valid-key",
                    "{\"content\":\"after invalid values\"}".getBytes(StandardCharsets.UTF_8));
            verify(messageService, timeout(TimeUnit.SECONDS.toMillis(10)))
                    .saveMessage(new MessageEvent("after invalid values"));
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).untilAsserted(() -> {
                OffsetAndMetadata committed = committedOffset(new TopicPartition(SOURCE_TOPIC, 0));
                assertThat(committed).isNotNull();
                assertThat(committed.offset()).isGreaterThan(validMetadata.offset());
            });
        }
    }

    @Test
    @Order(2)
    void ignoresTombstonesWithoutPersistenceAndContinuesWithNextValidValue() throws Exception {
        try (Consumer<String, byte[]> dltConsumer = rawConsumer("tombstone-reader", DESERIALIZATION_DLT, false)) {
            send("tombstone-key", null);
            send(null, null);
            send("valid-key", "{\"content\":\"after tombstone\"}".getBytes(StandardCharsets.UTF_8));

            verify(messageService, timeout(TimeUnit.SECONDS.toMillis(10)))
                    .saveMessage(new MessageEvent("after tombstone"));
            org.mockito.Mockito.verifyNoMoreInteractions(messageService);
            assertThat(dltConsumer.poll(java.time.Duration.ofSeconds(1))).isEmpty();
        }
    }

    private RecordMetadata send(String key, byte[] value) {
        Properties properties = new Properties();
        properties.putAll(KafkaTestUtils.producerProps(embeddedKafka));
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            return producer.send(new ProducerRecord<>(SOURCE_TOPIC, 0, key, value)).get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Could not publish test record", exception);
        }
    }

    private Consumer<String, byte[]> rawConsumer(String group, String topic, boolean fromBeginning) {
        Map<String, Object> properties = KafkaTestUtils.consumerProps(group, "false", embeddedKafka);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(properties);
        TopicPartition partition = new TopicPartition(topic, 0);
        consumer.assign(Set.of(partition));
        consumer.poll(java.time.Duration.ofMillis(100));
        if (fromBeginning) {
            consumer.seekToBeginning(Set.of(partition));
        } else {
            consumer.seekToEnd(Set.of(partition));
        }
        return consumer;
    }

    private List<ConsumerRecord<String, byte[]>> pollRecords(
            Consumer<String, byte[]> consumer, int expected) {
        java.util.ArrayList<ConsumerRecord<String, byte[]>> records = new java.util.ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (records.size() < expected && System.nanoTime() < deadline) {
            consumer.poll(java.time.Duration.ofMillis(100)).forEach(records::add);
        }
        return records;
    }

    private String headerText(ConsumerRecord<?, ?> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private long headerLong(ConsumerRecord<?, ?> record, String name) {
        return ByteBuffer.wrap(record.headers().lastHeader(name).value()).getLong();
    }

    private int headerInt(ConsumerRecord<?, ?> record, String name) {
        return ByteBuffer.wrap(record.headers().lastHeader(name).value()).getInt();
    }

    private OffsetAndMetadata committedOffset(TopicPartition topicPartition) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(properties)) {
            return consumer.committed(Set.of(topicPartition), java.time.Duration.ofSeconds(5)).get(topicPartition);
        }
    }
}
