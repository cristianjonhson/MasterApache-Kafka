package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import cl.ApacheKafka.Proyecto.service.MessageService;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.topic-name=deserialization-failure-topic",
        "app.kafka.dlt-topic=deserialization-failure-topic.DLT",
        "app.kafka.deserialization-dlt-topic=deserialization-failure-topic.DESERIALIZATION.DLT",
        "app.kafka.consumer-group=deserialization-failure-group",
        "spring.kafka.consumer.group-id=deserialization-failure-group",
        "spring.datasource.url=jdbc:h2:mem:deserialization-failure;DB_CLOSE_DELAY=-1"
})
@EmbeddedKafka(partitions = 1, topics = {
        "deserialization-failure-topic",
        "deserialization-failure-topic.DLT",
        "deserialization-failure-topic.DESERIALIZATION.DLT"
})
@DirtiesContext
class KafkaDeserializationDltFailureIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Value("${spring.embedded.kafka.brokers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

    @MockBean
    private MessageService messageService;

    @MockBean
    private DeadLetterPublishingRecoverer deadLetterPublishingRecoverer;

    @Test
    void stopsAndDoesNotCommitWhenDeserializationDltRecoveryFails() throws Exception {
        CountDownLatch recoveryAttempt = new CountDownLatch(1);
        doAnswer(invocation -> {
            recoveryAttempt.countDown();
            throw new IllegalStateException("deserialization DLT unavailable");
        }).when(deadLetterPublishingRecoverer).accept(any(), any(), any());

        Properties properties = new Properties();
        properties.putAll(KafkaTestUtils.producerProps(embeddedKafka));
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        long failedOffset;
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            failedOffset = producer.send(new ProducerRecord<>(
                    "deserialization-failure-topic", 0, "key",
                    "not-json".getBytes(StandardCharsets.UTF_8))).get(10, TimeUnit.SECONDS)
                    .offset();
        }

        assertThat(recoveryAttempt.await(10, TimeUnit.SECONDS)).isTrue();
        MessageListenerContainer container = listenerRegistry.getListenerContainer("message-kafka-consumer");
        assertThat(container).isNotNull();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(container.isRunning()).isFalse());

        OffsetAndMetadata committed = committedOffset(new TopicPartition("deserialization-failure-topic", 0));
        assertThat(committed == null || committed.offset() <= failedOffset).isTrue();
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
