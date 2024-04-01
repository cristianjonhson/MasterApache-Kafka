package cl.ApacheKafka.Proyecto.kafka;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@Component
public class KafkaConsumer {

    private static final String TOPIC_NAME = "test-topic";

    private final IMessageRepository messageRepository;

    @Autowired
    public KafkaConsumer(IMessageRepository messageRepository) {
        this.messageRepository = messageRepository;
    }

    @KafkaListener(topics = TOPIC_NAME, groupId = "mygroup")
    public void listen(String message) {
        System.out.println("Mensaje recibido: " + message);
        MessageEntity entity = new MessageEntity();
        entity.setContent(message);
        messageRepository.save(entity);
    }
}
