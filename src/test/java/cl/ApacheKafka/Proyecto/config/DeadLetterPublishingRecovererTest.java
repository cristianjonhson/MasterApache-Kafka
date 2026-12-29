package cl.ApacheKafka.Proyecto.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import cl.ApacheKafka.Proyecto.kafka.MessageEvent;

class DeadLetterPublishingRecovererTest {

    @Test
    void propagatesDltSendFailureInsteadOfReportingRecovery() {
         KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        CompletableFuture failed = new CompletableFuture();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(template.send(any(ProducerRecord.class))).thenReturn(failed);

        DeadLetterPublishingRecoverer recoverer = new KafkaConfig()
                .deadLetterPublishingRecoverer(template, "test-topic.DLT", "test-topic.DESERIALIZATION.DLT",
                        Duration.ofSeconds(1));

        assertThatThrownBy(() -> recoverer.accept(
                new ConsumerRecord<>("test-topic", 0, 12L,
                        "key", new MessageEvent(UUID.randomUUID(), "payload")),
                null, new IllegalStateException("persistence failed")))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void propagatesDltSendTimeoutInsteadOfReportingRecovery() {
         KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

        DeadLetterPublishingRecoverer recoverer = new KafkaConfig()
                .deadLetterPublishingRecoverer(template, "test-topic.DLT", "test-topic.DESERIALIZATION.DLT",
                        Duration.ofMillis(20));

        assertThatThrownBy(() -> recoverer.accept(
                new ConsumerRecord<>("test-topic", 0, 12L,
                        "key", new MessageEvent(UUID.randomUUID(), "payload")),
                null, new IllegalStateException("persistence failed")))
                .isInstanceOf(RuntimeException.class);
    }
}
