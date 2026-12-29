package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import cl.ApacheKafka.Proyecto.service.MessageService;

class MessageKafkaConsumerTest {

    @Test
    void delegatesEventToMessageService() {
        MessageService service = Mockito.mock(MessageService.class);
        MessageEvent event = new MessageEvent("hello");

        new MessageKafkaConsumer(service).consumeMessage(
                new ConsumerRecord<>("test-topic", 0, 0L, "key", event));

        verify(service).saveMessage(event);
    }

    @Test
    void propagatesPersistenceFailure() {
        MessageService service = Mockito.mock(MessageService.class);
        MessageEvent event = new MessageEvent("hello");
        doThrow(new IllegalStateException("database unavailable"))
                .when(service).saveMessage(event);

        assertThatThrownBy(() -> new MessageKafkaConsumer(service).consumeMessage(
                new ConsumerRecord<>("test-topic", 0, 0L, "key", event)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("database unavailable");
    }

    @Test
    void ignoresTombstoneWithoutCallingPersistence() {
        MessageService service = Mockito.mock(MessageService.class);

        new MessageKafkaConsumer(service).consumeMessage(
                new ConsumerRecord<>("test-topic", 0, 4L, "key", null));

        Mockito.verifyNoInteractions(service);
    }
}
