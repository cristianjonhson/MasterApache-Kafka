package cl.ApacheKafka.Proyecto.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class MessageService {

    @Autowired
    private MessageRepository messageRepository;

    public void saveMessage(String content) {
        MessageEntity messageEntity = new MessageEntity();
        messageEntity.setContent(content);
        messageRepository.save(messageEntity);
    }
}

