package cl.ApacheKafka.Proyecto.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class KafkaConsumer {

    private static final String TOPIC_NAME = "test-topic";

    @KafkaListener(topics = TOPIC_NAME, groupId = "mygroup")
    public void listen(String message) {
        System.out.println("Mensaje recibido: " + message);
        // Aquí puedes procesar el mensaje como lo desees
    }
}

