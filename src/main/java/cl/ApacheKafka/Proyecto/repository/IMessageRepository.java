package cl.ApacheKafka.Proyecto.repository;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;

public interface IMessageRepository extends JpaRepository<MessageEntity, Long> {

    Optional<MessageEntity> findByEventId(UUID eventId);

}
