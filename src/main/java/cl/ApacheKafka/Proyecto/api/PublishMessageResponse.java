package cl.ApacheKafka.Proyecto.api;

import java.util.UUID;

public record PublishMessageResponse(
        String status,
        String publicationStatus,
        UUID eventId,
        String topic,
        Integer partition,
        Long offset) {
}
