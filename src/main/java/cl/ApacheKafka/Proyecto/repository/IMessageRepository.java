package cl.ApacheKafka.Proyecto.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;

public interface IMessageRepository extends JpaRepository<MessageEntity, Long> {

}
