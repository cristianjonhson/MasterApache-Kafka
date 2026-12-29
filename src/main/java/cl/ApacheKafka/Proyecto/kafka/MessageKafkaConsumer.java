package cl.ApacheKafka.Proyecto.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

import cl.ApacheKafka.Proyecto.service.MessageService;

@Component
public class MessageKafkaConsumer {
    private static final Logger LOGGER = LoggerFactory.getLogger(MessageKafkaConsumer.class);

    private final MessageService messageService;

    public MessageKafkaConsumer(MessageService messageService) {
        this.messageService = messageService;
    }

    @KafkaListener(id = "message-kafka-consumer", topics = "${app.kafka.topic-name}", groupId = "${app.kafka.consumer-group}")
    public void consumeMessage(ConsumerRecord<String, MessageEvent> record) {
        MessageEvent event = record.value();
        if (event == null) {
            if (record.headers().lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER) != null) {
                throw new IllegalStateException("Kafka value deserialization failed before listener invocation");
            }
            LOGGER.info("Ignored Kafka tombstone topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset());
            return;
        }
        messageService.saveMessage(event);
        LOGGER.info("MessageEvent persisted");
    }
}
