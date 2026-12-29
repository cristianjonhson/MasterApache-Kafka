package cl.ApacheKafka.Proyecto.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.backoff.ExponentialBackOff;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executor;

@Configuration
public class KafkaConfig {

    @Bean(name = "kafkaPublicationExecutor")
    public Executor kafkaPublicationExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(4);
        executor.setMaxPoolSize(4);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("kafka-publication-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(10);
        executor.initialize();
        return executor;
    }

    @Bean
    public ProducerFactory<String, MessageEvent> producerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configs.putAll(kafkaProperties.getProperties());
        configs.putAll(kafkaProperties.getProducer().getProperties());
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG,
                kafkaProperties.getProducer().getAcks() == null
                        ? "all"
                        : kafkaProperties.getProducer().getAcks());
        return new DefaultKafkaProducerFactory<>(configs);
    }

    @Bean
    public KafkaTemplate<String, MessageEvent> kafkaTemplate(
            ProducerFactory<String, MessageEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ProducerFactory<Object, Object> deserializationDltProducerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configs.putAll(kafkaProperties.getProperties());
        configs.putAll(kafkaProperties.getProducer().getProperties());
        configs.put(ProducerConfig.ACKS_CONFIG,
                kafkaProperties.getProducer().getAcks() == null
                        ? "all"
                        : kafkaProperties.getProducer().getAcks());

        Map<Class<?>, Serializer<?>> keySerializers = new HashMap<>();
        keySerializers.put(String.class, new StringSerializer());
        keySerializers.put(byte[].class, new ByteArraySerializer());
        Map<Class<?>, Serializer<?>> valueSerializers = new HashMap<>();
        valueSerializers.put(MessageEvent.class, new JsonSerializer<>());
        valueSerializers.put(byte[].class, new ByteArraySerializer());

        return new DefaultKafkaProducerFactory<>(configs,
                new DelegatingByTypeSerializer(keySerializers),
                new DelegatingByTypeSerializer(valueSerializers));
    }

    @Bean
    public KafkaTemplate<Object, Object> deserializationDltKafkaTemplate(
            ProducerFactory<Object, Object> deserializationDltProducerFactory) {
        return new KafkaTemplate<>(deserializationDltProducerFactory);
    }

    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            @Qualifier("deserializationDltKafkaTemplate") KafkaOperations<Object, Object> dltKafkaTemplate,
            @org.springframework.beans.factory.annotation.Value("${app.kafka.dlt-topic}") String dltTopic,
            @org.springframework.beans.factory.annotation.Value("${app.kafka.deserialization-dlt-topic}") String deserializationDltTopic,
            @org.springframework.beans.factory.annotation.Value("${app.kafka.dlt-publication-timeout}") Duration dltTimeout) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dltKafkaTemplate,
                (record, exception) -> new TopicPartition(
                        isValueDeserializationFailure(record) ? deserializationDltTopic : dltTopic,
                        record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setWaitForSendResultTimeout(dltTimeout);
        recoverer.setAppendOriginalHeaders(true);
        recoverer.setRetainExceptionHeader(false);
        recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_STACKTRACE);
        recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_MSG);
        recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_CAUSE);
        recoverer.setLogRecoveryRecord(false);
        return recoverer;
    }

    private static boolean isValueDeserializationFailure(
            org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record) {
        return record.headers().lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER) != null;
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer,
            @org.springframework.beans.factory.annotation.Value("${app.kafka.retry.initial-interval}") Duration initialInterval,
            @org.springframework.beans.factory.annotation.Value("${app.kafka.retry.max-retries}") int maxRetries) {
        ExponentialBackOff backOff = new ExponentialBackOff(initialInterval.toMillis(), 2.0);
        backOff.setMaxInterval(initialInterval.toMillis() * 2);
        backOff.setMaxAttempts(maxRetries);

        StoppingAfterRecoveryFailureErrorHandler errorHandler = new StoppingAfterRecoveryFailureErrorHandler(
                deadLetterPublishingRecoverer, backOff);
        errorHandler.addNotRetryableExceptions(
                cl.ApacheKafka.Proyecto.service.MessageService.EventIdConflictException.class,
                org.springframework.dao.DataIntegrityViolationException.class);
        errorHandler.setSeekAfterError(false);
        errorHandler.setBackOffFunction((record, exception) -> isTransientPersistenceFailure(exception)
                ? transientBackOff(initialInterval, maxRetries)
                : new org.springframework.util.backoff.FixedBackOff(0L, 0L));
        errorHandler.setRetryListeners(new RetryLoggingListener(errorHandler));
        return errorHandler;
    }

    private static boolean isTransientPersistenceFailure(Throwable exception) {
        Throwable current = exception;
        while (current != null) {
            if (current instanceof org.springframework.dao.TransientDataAccessException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static ExponentialBackOff transientBackOff(Duration initialInterval, int maxRetries) {
        ExponentialBackOff backOff = new ExponentialBackOff(initialInterval.toMillis(), 2.0);
        backOff.setMaxInterval(initialInterval.toMillis() * 2);
        backOff.setMaxAttempts(maxRetries);
        return backOff;
    }

    private static final class RetryLoggingListener implements org.springframework.kafka.listener.RetryListener {
        private static final org.slf4j.Logger LOGGER = org.slf4j.LoggerFactory.getLogger(RetryLoggingListener.class);
        private final StoppingAfterRecoveryFailureErrorHandler errorHandler;

        private RetryLoggingListener(StoppingAfterRecoveryFailureErrorHandler errorHandler) {
            this.errorHandler = errorHandler;
        }

        @Override
        public void failedDelivery(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                Exception exception, int deliveryAttempt) {
            LOGGER.warn("Kafka delivery failed topic={} partition={} offset={} attempt={} eventId={}",
                    record.topic(), record.partition(), record.offset(), deliveryAttempt,
                    record.value() instanceof MessageEvent event ? event.eventId() : null);
        }

        @Override
        public void recovered(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record, Exception exception) {
            LOGGER.warn("Kafka record recovered in DLT topic={} partition={} offset={} eventId={}",
                    record.topic(), record.partition(), record.offset(),
                    record.value() instanceof MessageEvent event ? event.eventId() : null);
        }

        @Override
        public void recoveryFailed(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                Exception exception, Exception recoveryException) {
            LOGGER.error("Kafka DLT recovery failed topic={} partition={} offset={} eventId={}",
                    record.topic(), record.partition(), record.offset(),
                    record.value() instanceof MessageEvent event ? event.eventId() : null,
                    recoveryException);
            errorHandler.stopCurrentContainer();
        }
    }

    private static final class StoppingAfterRecoveryFailureErrorHandler extends DefaultErrorHandler {
        private final ThreadLocal<org.springframework.kafka.listener.MessageListenerContainer> currentContainer =
                new ThreadLocal<>();

        private StoppingAfterRecoveryFailureErrorHandler(ConsumerRecordRecoverer recoverer,
                org.springframework.util.backoff.BackOff backOff) {
            super(recoverer, backOff);
        }

        @Override
        public boolean handleOne(Exception exception, org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                org.springframework.kafka.listener.MessageListenerContainer container) {
            currentContainer.set(container);
            try {
                return super.handleOne(exception, record, consumer, container);
            } finally {
                currentContainer.remove();
            }
        }

        @Override
        public void handleRemaining(Exception exception,
                java.util.List<org.apache.kafka.clients.consumer.ConsumerRecord<?, ?>> records,
                org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                org.springframework.kafka.listener.MessageListenerContainer container) {
            currentContainer.set(container);
            try {
                super.handleRemaining(exception, records, consumer, container);
            } finally {
                currentContainer.remove();
            }
        }

        private void stopCurrentContainer() {
            org.springframework.kafka.listener.MessageListenerContainer container = currentContainer.get();
            if (container == null) {
                org.slf4j.LoggerFactory.getLogger(getClass()).error(
                        "Could not stop Kafka listener after DLT failure because no container was bound");
                return;
            }
            try {
                container.stop();
            } catch (RuntimeException stopFailure) {
                org.slf4j.LoggerFactory.getLogger(getClass()).error("Could not stop Kafka listener after DLT failure",
                        stopFailure);
            }
        }
    }
}
