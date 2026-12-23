package cl.ApacheKafka.Proyecto.kafka;

import static org.assertj.core.api.Assertions.assertThat;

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
}
