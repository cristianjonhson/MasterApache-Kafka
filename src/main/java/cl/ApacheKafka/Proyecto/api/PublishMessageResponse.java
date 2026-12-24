package cl.ApacheKafka.Proyecto.api;

public record PublishMessageResponse(
        String status,
        String publicationStatus,
        String topic,
        Integer partition,
        Long offset) {
}
