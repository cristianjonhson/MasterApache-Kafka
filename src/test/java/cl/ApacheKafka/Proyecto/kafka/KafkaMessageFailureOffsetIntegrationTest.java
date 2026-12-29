package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import java.time.Duration;
import java.util.Set;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.test.annotation.DirtiesContext;

import cl.ApacheKafka.Proyecto.service.MessageService;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.consumer.enable-auto-commit=false",
        "spring.kafka.listener.ack-mode=record",
        "app.kafka.topic-name=failure-topic",
        "app.kafka.consumer-group=failure-consumer-group",
        "spring.kafka.consumer.group-id=failure-consumer-group",
        "spring.datasource.url=jdbc:h2:mem:failure;DB_CLOSE_DELAY=-1"
})
@EmbeddedKafka(partitions = 1, topics = "failure-topic")
@DirtiesContext
class KafkaMessageFailureOffsetIntegrationTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaMessageFailureOffsetIntegrationTest.class);

    @Autowired
    private MessageKafkaProducer producer;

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
    void stopsAutomaticallyAndDoesNotCommitOffsetWhenDltRecoveryFails() throws Exception {
        CountDownLatch persistenceFailure = new CountDownLatch(1);
        CountDownLatch dltRecoveryFailure = new CountDownLatch(1);
        doAnswer(invocation -> {
            persistenceFailure.countDown();
            throw new IllegalStateException("controlled persistence failure");
        }).when(messageService).saveMessage(any(MessageEvent.class));
        doAnswer(invocation -> {
            dltRecoveryFailure.countDown();
            throw new IllegalStateException("DLT unavailable");
        }).when(deadLetterPublishingRecoverer).accept(any(), any(), any());

        SendResult<String, MessageEvent> result = producer.send(new MessageEvent("failure-message")).join();
        long failedOffset = result.getRecordMetadata().offset();
        TopicPartition topicPartition = new TopicPartition(
                result.getRecordMetadata().topic(), result.getRecordMetadata().partition());

        assertThat(persistenceFailure.await(10, TimeUnit.SECONDS))
                .as("the listener must observe the controlled persistence failure")
                .isTrue();
        assertThat(dltRecoveryFailure.await(10, TimeUnit.SECONDS))
                .as("the DLT recoverer must be invoked and fail")
                .isTrue();

        MessageListenerContainer container = listenerRegistry.getListenerContainer("message-kafka-consumer");
        assertThat(container).isNotNull();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(container.isRunning())
                .as("the listener container must stop automatically after DLT recovery fails")
                .isFalse());

        OffsetAndMetadata committedOffset = committedOffset(topicPartition);

        LOGGER.info("Failed Kafka record offset={}, observed committed offset={}", failedOffset, committedOffset);

        assertThat(committedOffset == null || committedOffset.offset() <= failedOffset)
                .as("a failed record must not advance the consumer group offset")
                .isTrue();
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
