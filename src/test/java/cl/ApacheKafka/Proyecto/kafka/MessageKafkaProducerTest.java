package cl.ApacheKafka.Proyecto.kafka;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class MessageKafkaProducerTest {

    @Test
    void sendsMessageEventToConfiguredTopic() {
        KafkaTemplate<String, MessageEvent> template = Mockito.mock(KafkaTemplate.class);
        MessageEvent event = new MessageEvent("hello");
        CompletableFuture<SendResult<String, MessageEvent>> result = new CompletableFuture<>();
        when(template.send("test-topic", event)).thenReturn(result);

        MessageKafkaProducer producer = new MessageKafkaProducer(template, "test-topic");

        org.assertj.core.api.Assertions.assertThat(producer.send(event)).isSameAs(result);
        verify(template).send("test-topic", event);
    }
}
