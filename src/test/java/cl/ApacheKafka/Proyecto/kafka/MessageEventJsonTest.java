package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class MessageEventJsonTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void serializesAndDeserializesTheMessageContract() throws Exception {
        MessageEvent original = new MessageEvent("hello");

        String json = objectMapper.writeValueAsString(original);
        MessageEvent restored = objectMapper.readValue(json, MessageEvent.class);

        assertThat(json).isEqualTo("{\"content\":\"hello\"}");
        assertThat(restored).isEqualTo(original);
    }

    @Test
    void serializesEventIdAndReadsLegacyJsonWithoutEventId() throws Exception {
        UUID eventId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        MessageEvent current = new MessageEvent(eventId, "hello");

        String json = objectMapper.writeValueAsString(current);
        MessageEvent legacy = objectMapper.readValue("{\"content\":\"hello\"}", MessageEvent.class);

        assertThat(json).isEqualTo("{\"eventId\":\"123e4567-e89b-12d3-a456-426614174000\",\"content\":\"hello\"}");
        assertThat(legacy.eventId()).isNull();
        assertThat(legacy.content()).isEqualTo("hello");
    }
}
