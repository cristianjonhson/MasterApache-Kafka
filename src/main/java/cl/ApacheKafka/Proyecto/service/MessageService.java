package cl.ApacheKafka.Proyecto.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@Service
public class MessageService {

    @Autowired
    private IMessageRepository messageRepository;

    public void saveMessage(String content) {
        MessageEntity messageEntity = new MessageEntity();
        messageEntity.setContent(content);
        messageRepository.save(messageEntity);
    }
}

