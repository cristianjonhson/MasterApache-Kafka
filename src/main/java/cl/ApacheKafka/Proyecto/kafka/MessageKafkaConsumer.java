package cl.ApacheKafka.Proyecto.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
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
    public void consumeMessage(MessageEvent event) {
        messageService.saveMessage(event);
        LOGGER.info("MessageEvent persisted -> {}", event);
    }
}
