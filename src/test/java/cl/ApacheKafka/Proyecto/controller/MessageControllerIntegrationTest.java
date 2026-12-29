package cl.ApacheKafka.Proyecto.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import cl.ApacheKafka.Proyecto.dto.MessageEntity;
import cl.ApacheKafka.Proyecto.repository.IMessageRepository;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.topic-name=http-integration-topic",
        "app.kafka.consumer-group=http-integration-consumer-group",
        "spring.kafka.consumer.group-id=http-integration-consumer-group",
        "spring.datasource.url=jdbc:h2:mem:http-integration;DB_CLOSE_DELAY=-1",
        "app.kafka.publication-timeout=10s"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "http-integration-topic")
@DirtiesContext
class MessageControllerIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private IMessageRepository repository;

    @Test
    void acknowledgesKafkaBeforeWaitingForSubsequentPersistence() throws Exception {
        UUID eventId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventId\":\"" + eventId + "\",\"content\":\"http-integration-message\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.publicationStatus").value("ACKNOWLEDGED"))
                .andExpect(jsonPath("$.eventId").value(eventId.toString()))
                .andExpect(jsonPath("$.topic").value("http-integration-topic"))
                .andExpect(jsonPath("$.partition").isNumber())
                .andExpect(jsonPath("$.offset").isNumber());

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(repository.findAll())
                .extracting(MessageEntity::getContent)
                .contains("http-integration-message"));
        assertThat(repository.findAll()).extracting(MessageEntity::getEventId).contains(eventId);
    }
}
