package cl.ApacheKafka.Proyecto.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

class MessageServiceTest {

    @Test
    void mapsEventToEntityAndPersistsIt() {
        IMessageRepository repository = Mockito.mock(IMessageRepository.class);
        when(repository.saveAndFlush(any(MessageEntity.class))).thenAnswer(invocation -> invocation.getArgument(0));
        MessageService service = new MessageService(repository);

        MessageEntity saved = service.saveMessage(new MessageEvent("hello"));

        assertThat(saved.getContent()).isEqualTo("hello");
        verify(repository).saveAndFlush(any(MessageEntity.class));
    }
}
