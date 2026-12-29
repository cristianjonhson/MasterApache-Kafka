package cl.ApacheKafka.Proyecto.service;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.UUID;

import org.apache.kafka.common.errors.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import cl.ApacheKafka.Proyecto.api.PublishMessageRequest;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.kafka.MessageKafkaProducer;

@Service
public class MessagePublicationService {
    private static final Logger LOGGER = LoggerFactory.getLogger(MessagePublicationService.class);

    private final MessageKafkaProducer producer;
    private final Duration publicationTimeout;
    private final Executor publicationExecutor;

    public MessagePublicationService(
            MessageKafkaProducer producer,
            @Value("${app.kafka.publication-timeout:10s}") Duration publicationTimeout,
            @Qualifier("kafkaPublicationExecutor") Executor publicationExecutor) {
        this.producer = producer;
        this.publicationTimeout = publicationTimeout;
        this.publicationExecutor = publicationExecutor;
    }

    public CompletableFuture<PublicationResult> publish(PublishMessageRequest request) {
        UUID eventId = request.eventId() == null ? UUID.randomUUID() : request.eventId();
        long deadlineNanos = System.nanoTime() + publicationTimeout.toNanos();
        CompletableFuture<SendResult<String, MessageEvent>> sendFuture;
        try {
            sendFuture = CompletableFuture
                    .supplyAsync(() -> {
                        // A queued task may outlive the HTTP result; do not start a new send after its deadline.
                        if (System.nanoTime() - deadlineNanos >= 0) {
                            throw new java.util.concurrent.CompletionException(
                                    new java.util.concurrent.TimeoutException("Publication deadline expired before send"));
                        }
                        return producer.send(new MessageEvent(eventId, request.content()));
                    }, publicationExecutor)
                    .thenCompose(Function.identity());
        } catch (RejectedExecutionException exception) {
            return failedFuture(new PublicationRejectedException(exception));
        }

        return sendFuture.orTimeout(publicationTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .thenApply(result -> {
                    var metadata = result.getRecordMetadata();
                    LOGGER.info("Kafka publication acknowledged topic={} partition={} offset={}",
                            metadata.topic(), metadata.partition(), metadata.offset());
                    return new PublicationResult(eventId, metadata.topic(), metadata.partition(), metadata.offset());
                })
                .exceptionallyCompose(error -> {
                    Throwable cause = unwrap(error);
                    if (cause instanceof java.util.concurrent.TimeoutException || cause instanceof TimeoutException) {
                        LOGGER.warn("Kafka publication confirmation timed out after {}", publicationTimeout);
                        java.util.concurrent.TimeoutException timeout = new java.util.concurrent.TimeoutException(
                                "Kafka publication confirmation timed out");
                        timeout.initCause(cause);
                        return failedFuture(timeout);
                    }
                    LOGGER.warn("Kafka publication failed: {}", cause.getClass().getSimpleName());
                    return failedFuture(new PublicationFailedException(cause));
                });
    }

    private static Throwable unwrap(Throwable error) {
        if ((error instanceof java.util.concurrent.CompletionException
                || error instanceof java.util.concurrent.ExecutionException)
                && error.getCause() != null) {
            return unwrap(error.getCause());
        }
        return error;
    }

    private static <T> CompletableFuture<T> failedFuture(Throwable error) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }

    public record PublicationResult(UUID eventId, String topic, int partition, long offset) {
        public PublicationResult(String topic, int partition, long offset) {
            this(null, topic, partition, offset);
        }
    }

    public static class PublicationFailedException extends RuntimeException {
        public PublicationFailedException(Throwable cause) {
            super("Kafka publication failed", cause);
        }
    }

    public static class PublicationRejectedException extends RuntimeException {
        public PublicationRejectedException(Throwable cause) {
            super("Kafka publication executor rejected the task", cause);
        }
    }
}
