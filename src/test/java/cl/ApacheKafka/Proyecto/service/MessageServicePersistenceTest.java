package cl.ApacheKafka.Proyecto.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@DataJpaTest
class MessageServicePersistenceTest {

    @Autowired
    private IMessageRepository repository;

    @Test
    void persistsMessageEventInH2() {
        MessageService service = new MessageService(repository);

        MessageEntity saved = service.saveMessage(new MessageEvent("persisted"));

        assertThat(saved.getId()).isNotNull();
        assertThat(repository.findById(saved.getId()))
                .get()
                .extracting(MessageEntity::getContent)
                .isEqualTo("persisted");
    }
}
