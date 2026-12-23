package cl.ApacheKafka.Proyecto.kafka;

import java.util.concurrent.CompletableFuture;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class MessageKafkaProducer {

    private final KafkaTemplate<String, MessageEvent> kafkaTemplate;
    private final String topicName;

    public MessageKafkaProducer(
            KafkaTemplate<String, MessageEvent> kafkaTemplate,
            @Value("${app.kafka.topic-name}") String topicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public CompletableFuture<SendResult<String, MessageEvent>> send(MessageEvent event) {
        return kafkaTemplate.send(topicName, event);
    }
}
