package cl.ApacheKafka.Proyecto.kafka;

/** Immutable JSON contract exchanged through Kafka. */
public record MessageEvent(String content) {
}
