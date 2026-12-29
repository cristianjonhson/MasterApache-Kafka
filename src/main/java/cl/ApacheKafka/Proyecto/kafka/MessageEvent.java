package cl.ApacheKafka.Proyecto.kafka;

import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Immutable JSON contract exchanged through Kafka. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record MessageEvent(UUID eventId, String content) {

    public MessageEvent(String content) {
        this(null, content);
    }
}
