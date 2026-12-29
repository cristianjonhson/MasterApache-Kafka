package cl.ApacheKafka.Proyecto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;

import cl.ApacheKafka.Proyecto.kafka.MessageKafkaConsumer;

@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.url=jdbc:h2:mem:application-context;DB_CLOSE_DELAY=-1"
})
class MasterApacheKafkaApplicationTests {

    @Autowired
    private ApplicationContext applicationContext;

    @Test
    void contextLoads() {
        assertThat(applicationContext).isNotNull();
    }

    @Test
    void registersTypedAndRawDltKafkaTemplatesAndOneConsumer() {
        assertThat(applicationContext.getBeansOfType(KafkaTemplate.class)).hasSize(2);
        assertThat(applicationContext.getBeansOfType(MessageKafkaConsumer.class)).hasSize(1);
    }
}
