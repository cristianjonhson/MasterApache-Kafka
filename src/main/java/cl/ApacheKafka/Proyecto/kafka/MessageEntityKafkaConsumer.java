package cl.ApacheKafka.Proyecto.kafka;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageEntityKafkaConsumer {
    private static final Logger LOGGER = LoggerFactory.getLogger(MessageEntityKafkaConsumer.class);

    private static final String TOPIC_NAME = "test-topic";
    
    @KafkaListener(topics = TOPIC_NAME, groupId = "mygroup")
    public void consumeMessageEntity(MessageEntity messageEntity){
        LOGGER.info(String.format("MessageEntity received -> %s", messageEntity.toString()));
    }
}
