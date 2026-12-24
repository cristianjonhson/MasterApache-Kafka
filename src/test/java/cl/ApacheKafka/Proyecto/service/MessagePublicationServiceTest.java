package cl.ApacheKafka.Proyecto.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.SendResult;

import cl.ApacheKafka.Proyecto.api.PublishMessageRequest;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.kafka.MessageKafkaProducer;

class MessagePublicationServiceTest {

    @Test
    void returnsKafkaMetadataAfterPublicationIsAcknowledged() throws Exception {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        SendResult<String, MessageEvent> sendResult = sendResult("test-topic", 2, 7);
        when(producer.send(new MessageEvent("hello")))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        MessagePublicationService service = new MessagePublicationService(producer, Duration.ofSeconds(10));

        MessagePublicationService.PublicationResult result = service
                .publish(new PublishMessageRequest("hello"))
                .get();

        assertThat(result.topic()).isEqualTo("test-topic");
        assertThat(result.partition()).isEqualTo(2);
        assertThat(result.offset()).isEqualTo(7);
    }

    @Test
    void mapsAsynchronousProducerFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        CompletableFuture<SendResult<String, MessageEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(producer.send(new MessageEvent("hello"))).thenReturn(failed);

        MessagePublicationService service = new MessagePublicationService(producer, Duration.ofSeconds(10));

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(MessagePublicationService.PublicationFailedException.class);
    }

    @Test
    void mapsSynchronousProducerFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        when(producer.send(new MessageEvent("hello"))).thenThrow(new IllegalStateException("broker unavailable"));

        MessagePublicationService service = new MessagePublicationService(producer, Duration.ofSeconds(10));

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(MessagePublicationService.PublicationFailedException.class);
    }

    @Test
    void timesOutWithoutClaimingPublicationFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        when(producer.send(new MessageEvent("hello"))).thenReturn(new CompletableFuture<>());

        MessagePublicationService service = new MessagePublicationService(producer, Duration.ofMillis(20));

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
    }

    @SuppressWarnings("unchecked")
    private SendResult<String, MessageEvent> sendResult(String topic, int partition, long offset) {
        SendResult<String, MessageEvent> result = mock(SendResult.class);
        var metadata = new org.apache.kafka.clients.producer.RecordMetadata(
                new TopicPartition(topic, partition), offset, 0, System.currentTimeMillis(), 0, 0);
        when(result.getRecordMetadata()).thenReturn(metadata);
        return result;
    }
}
