package cl.ApacheKafka.Proyecto.service;

import java.util.Objects;
import java.util.function.Supplier;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.hibernate.exception.ConstraintViolationException;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@Service
public class MessageService {

    private final IMessageRepository messageRepository;
    private final PlatformTransactionManager transactionManager;

    @Autowired
    public MessageService(
            IMessageRepository messageRepository,
            PlatformTransactionManager transactionManager) {
        this.messageRepository = messageRepository;
        this.transactionManager = transactionManager;
    }

    public MessageService(IMessageRepository messageRepository) {
        this(messageRepository, null);
    }

    public MessageEntity saveMessage(MessageEvent event) {
        MessageEntity messageEntity = new MessageEntity();
        messageEntity.setEventId(event.eventId());
        messageEntity.setContent(event.content());

        try {
            return inNewTransaction(() -> messageRepository.saveAndFlush(messageEntity));
        } catch (DataIntegrityViolationException exception) {
            if (event.eventId() == null || !isEventIdUniqueViolation(exception)) {
                throw exception;
            }
            MessageEntity existing = inNewTransaction(
                    () -> messageRepository.findByEventId(event.eventId()).orElse(null));
            if (existing == null) {
                throw exception;
            }
            if (!Objects.equals(existing.getContent(), event.content())) {
                throw new EventIdConflictException(event.eventId());
            }
            return existing;
        }
    }

    private <T> T inNewTransaction(Supplier<T> operation) {
        if (transactionManager == null) {
            return operation.get();
        }
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        transaction.setPropagationBehaviorName("PROPAGATION_REQUIRES_NEW");
        return transaction.execute(status -> operation.get());
    }

    private static boolean isEventIdUniqueViolation(DataIntegrityViolationException exception) {
        Throwable current = exception;
        while (current != null) {
            if (current instanceof ConstraintViolationException violation) {
                String constraintName = violation.getConstraintName();
                return constraintName != null
                        && ("uk_message_entity_event_id".equalsIgnoreCase(constraintName)
                                || constraintName.toLowerCase().contains("event_id"));
            }
            current = current.getCause();
        }
        return false;
    }

    public static class EventIdConflictException extends RuntimeException {
        public EventIdConflictException(java.util.UUID eventId) {
            super("Event ID is already associated with different content: " + eventId);
        }
    }
}
