package cl.ApacheKafka.Proyecto;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEntityKafkaConsumer;
import cl.ApacheKafka.Proyecto.kafka.MessageEntityKafkaProducer;

@SpringBootApplication
public class MasterApacheKafkaApplication {

	public static void main(String[] args) {
		SpringApplication.run(MasterApacheKafkaApplication.class, args);
	}

	  @Bean
	    public MessageEntityKafkaConsumer messageEntityKafkaConsumer() {
	        return new MessageEntityKafkaConsumer();
	    }

	    // Bean para el productor de Kafka
	    @Bean
	    public MessageEntityKafkaProducer messageEntityKafkaProducer(KafkaTemplate<String, MessageEntity> kafkaTemplate) {
	        return new MessageEntityKafkaProducer(kafkaTemplate);
	    }
}
