package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import cl.ApacheKafka.Proyecto.service.MessageService;

class MessageKafkaConsumerTest {

    @Test
    void delegatesEventToMessageService() {
        MessageService service = Mockito.mock(MessageService.class);
        MessageEvent event = new MessageEvent("hello");

        new MessageKafkaConsumer(service).consumeMessage(event);

        verify(service).saveMessage(event);
    }

    @Test
    void propagatesPersistenceFailure() {
        MessageService service = Mockito.mock(MessageService.class);
        MessageEvent event = new MessageEvent("hello");
        doThrow(new IllegalStateException("database unavailable"))
                .when(service).saveMessage(event);

        assertThatThrownBy(() -> new MessageKafkaConsumer(service).consumeMessage(event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("database unavailable");
    }
}
