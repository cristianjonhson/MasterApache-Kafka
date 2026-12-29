package cl.ApacheKafka.Proyecto.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.springframework.dao.DataIntegrityViolationException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@DataJpaTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class MessageServicePersistenceTest {

    @Autowired
    private IMessageRepository repository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void persistsMessageEventInH2() {
        MessageService service = service();

        MessageEntity saved = service.saveMessage(new MessageEvent("persisted"));

        assertThat(saved.getId()).isNotNull();
        assertThat(repository.findById(saved.getId()))
                .get()
                .extracting(MessageEntity::getContent)
                .isEqualTo("persisted");
    }

    @Test
    void persistsLegacyEventsWithNullEventId() {
        MessageService service = service();

        service.saveMessage(new MessageEvent("legacy-one"));
        service.saveMessage(new MessageEvent("legacy-two"));

        assertThat(repository.count()).isEqualTo(2);
        assertThat(repository.findAll()).allMatch(message -> message.getEventId() == null);
    }

    @Test
    void treatsSameEventIdAndContentAsOnePersistedEvent() {
        MessageService service = service();
        UUID eventId = UUID.randomUUID();

        MessageEntity first = service.saveMessage(new MessageEvent(eventId, "same-content"));
        MessageEntity second = service.saveMessage(new MessageEvent(eventId, "same-content"));

        assertThat(second.getId()).isEqualTo(first.getId());
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void rejectsSameEventIdWithDifferentContent() {
        MessageService service = service();
        UUID eventId = UUID.randomUUID();
        service.saveMessage(new MessageEvent(eventId, "original"));

        assertThatThrownBy(() -> service.saveMessage(new MessageEvent(eventId, "changed")))
                .isInstanceOf(MessageService.EventIdConflictException.class);
        assertThat(repository.findAll()).singleElement()
                .extracting(MessageEntity::getContent)
                .isEqualTo("original");
    }

    @Test
    void treatsSameContentWithDifferentEventIdsAsDifferentEvents() {
        MessageService service = service();

        service.saveMessage(new MessageEvent(UUID.randomUUID(), "same-content"));
        service.saveMessage(new MessageEvent(UUID.randomUUID(), "same-content"));

        assertThat(repository.count()).isEqualTo(2);
    }

    @Test
    void propagatesIntegrityErrorsThatAreNotEventIdDuplicates() {
        MessageService service = service();

        assertThatThrownBy(() -> service.saveMessage(new MessageEvent(UUID.randomUUID(), null)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    @DirtiesContext
    void resolvesConcurrentSameEventIdThroughTheUniqueConstraint() throws Exception {
        MessageService service = service();
        UUID eventId = UUID.randomUUID();
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<MessageEntity> first = executor.submit(() -> saveAfterStart(
                    service, new MessageEvent(eventId, "concurrent"), ready, start));
            Future<MessageEntity> second = executor.submit(() -> saveAfterStart(
                    service, new MessageEvent(eventId, "concurrent"), ready, start));

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            assertThat(first.get(10, TimeUnit.SECONDS).getEventId()).isEqualTo(eventId);
            assertThat(second.get(10, TimeUnit.SECONDS).getEventId()).isEqualTo(eventId);
            assertThat(repository.count()).isEqualTo(1);
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }

    private MessageEntity saveAfterStart(
            MessageService service,
            MessageEvent event,
            CountDownLatch ready,
            CountDownLatch start) throws InterruptedException {
        ready.countDown();
        assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
        return service.saveMessage(event);
    }

    private MessageService service() {
        return new MessageService(repository, transactionManager);
    }
}
