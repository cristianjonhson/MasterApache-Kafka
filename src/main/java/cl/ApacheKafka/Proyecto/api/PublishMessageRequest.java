package cl.ApacheKafka.Proyecto.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.UUID;

public record PublishMessageRequest(
        UUID eventId,
        @NotBlank(message = "content must not be blank")
        @Size(max = 4000, message = "content must not exceed 4000 characters")
        String content) {

    public PublishMessageRequest(String content) {
        this(null, content);
    }
}
