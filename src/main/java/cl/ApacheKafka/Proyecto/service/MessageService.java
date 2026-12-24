package cl.ApacheKafka.Proyecto.service;

import org.springframework.stereotype.Service;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@Service
public class MessageService {

    private final IMessageRepository messageRepository;

    public MessageService(IMessageRepository messageRepository) {
        this.messageRepository = messageRepository;
    }

    public MessageEntity saveMessage(MessageEvent event) {
        MessageEntity messageEntity = new MessageEntity();
        messageEntity.setContent(event.content());
        return messageRepository.save(messageEntity);
    }
}
