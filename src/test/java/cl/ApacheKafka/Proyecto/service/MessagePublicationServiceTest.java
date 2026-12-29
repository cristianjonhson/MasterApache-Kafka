package cl.ApacheKafka.Proyecto.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.UUID;

import org.apache.kafka.common.errors.TimeoutException;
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
        UUID eventId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        SendResult<String, MessageEvent> sendResult = sendResult("test-topic", 2, 7);
        when(producer.send(new MessageEvent(eventId, "hello")))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(10), Runnable::run);

        MessagePublicationService.PublicationResult result = service
                .publish(new PublishMessageRequest(eventId, "hello"))
                .get();

        assertThat(result.eventId()).isEqualTo(eventId);
        assertThat(result.topic()).isEqualTo("test-topic");
        assertThat(result.partition()).isEqualTo(2);
        assertThat(result.offset()).isEqualTo(7);
    }

    @Test
    void mapsAsynchronousProducerFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        CompletableFuture<SendResult<String, MessageEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(producer.send(any(MessageEvent.class))).thenReturn(failed);

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(10), Runnable::run);

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(MessagePublicationService.PublicationFailedException.class);
    }

    @Test
    void mapsSynchronousProducerFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        when(producer.send(any(MessageEvent.class))).thenThrow(new IllegalStateException("broker unavailable"));

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(10), Runnable::run);

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(MessagePublicationService.PublicationFailedException.class);
    }

    @Test
    void timesOutWithoutClaimingPublicationFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        when(producer.send(any(MessageEvent.class))).thenReturn(new CompletableFuture<>());

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofMillis(20), Runnable::run);

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
    }

    @Test
    void timeoutCoversTheInitialProducerCall() throws Exception {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        CountDownLatch producerEntered = new CountDownLatch(1);
        CountDownLatch releaseProducer = new CountDownLatch(1);
        when(producer.send(any(MessageEvent.class))).thenAnswer(invocation -> {
            producerEntered.countDown();
            releaseProducer.await(1, TimeUnit.SECONDS);
            return CompletableFuture.completedFuture(sendResult("test-topic", 0, 1));
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            MessagePublicationService service = new MessagePublicationService(
                    producer, Duration.ofMillis(50), executor);
            CompletableFuture<MessagePublicationService.PublicationResult> result =
                    service.publish(new PublishMessageRequest("hello"));

            assertThat(producerEntered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(result::join)
                    .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
        } finally {
            releaseProducer.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void doesNotStartAQueuedSendAfterItsDeadline() throws Exception {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        CountDownLatch firstProducerEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstProducer = new CountDownLatch(1);
        when(producer.send(org.mockito.ArgumentMatchers.any(MessageEvent.class))).thenAnswer(invocation -> {
            MessageEvent event = invocation.getArgument(0);
            if (event.content().equals("first")) {
                firstProducerEntered.countDown();
                releaseFirstProducer.await(1, TimeUnit.SECONDS);
                return CompletableFuture.completedFuture(sendResult("test-topic", 0, 1));
            }
            throw new AssertionError("The queued send should not start after its deadline");
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            MessagePublicationService service = new MessagePublicationService(
                    producer, Duration.ofMillis(50), executor);
            service.publish(new PublishMessageRequest("first"));
            assertThat(firstProducerEntered.await(1, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<MessagePublicationService.PublicationResult> queued =
                    service.publish(new PublishMessageRequest("second"));
            assertThatThrownBy(queued::join)
                    .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);

            releaseFirstProducer.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(1, TimeUnit.SECONDS)).isTrue();
            verify(producer).send(argThat(event -> event.content().equals("first")));
            verify(producer, never()).send(argThat(event -> event.content().equals("second")));
        } finally {
            releaseFirstProducer.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void turnsExecutorRejectionIntoNotStartedFailure() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(1), task -> {
                    throw new java.util.concurrent.RejectedExecutionException("saturated");
                });

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(MessagePublicationService.PublicationRejectedException.class);
        org.mockito.Mockito.verifyNoInteractions(producer);
    }

    @Test
    void treatsKafkaTimeoutAsUnknownPublicationOutcome() {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        when(producer.send(any(MessageEvent.class)))
                .thenThrow(new TimeoutException("metadata timeout"));

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(10), Runnable::run);

        assertThatThrownBy(() -> service.publish(new PublishMessageRequest("hello")).join())
                .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
    }

    @Test
    void generatesAnEventIdWhenRequestDoesNotProvideOne() throws Exception {
        MessageKafkaProducer producer = mock(MessageKafkaProducer.class);
        SendResult<String, MessageEvent> sendResult = sendResult("test-topic", 0, 1);
        when(producer.send(any(MessageEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(10), Runnable::run);

        MessagePublicationService.PublicationResult result = service
                .publish(new PublishMessageRequest("hello"))
                .get();

        assertThat(result.eventId()).isNotNull();
        verify(producer).send(argThat(event -> result.eventId().equals(event.eventId())
                && event.content().equals("hello")));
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
