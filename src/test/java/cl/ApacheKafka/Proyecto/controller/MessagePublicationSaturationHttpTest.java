package cl.ApacheKafka.Proyecto.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import cl.ApacheKafka.Proyecto.kafka.MessageKafkaProducer;
import cl.ApacheKafka.Proyecto.service.MessagePublicationService;

class MessagePublicationSaturationHttpTest {

    @Test
    void returns503NotAttemptedWhenExecutorRejectsBeforeSend() throws Exception {
        MessageKafkaProducer producer = Mockito.mock(MessageKafkaProducer.class);
        MessagePublicationService service = new MessagePublicationService(
                producer, Duration.ofSeconds(1), task -> {
                    throw new java.util.concurrent.RejectedExecutionException("saturated");
                });
        MockMvc mockMvc = MockMvcBuilders.standaloneSetup(new MessageController(service)).build();

        Instant requestStart = Instant.now();
        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"hello\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));

        org.assertj.core.api.Assertions.assertThat(Duration.between(requestStart, Instant.now()))
                .isLessThan(Duration.ofSeconds(1));
        Mockito.verifyNoInteractions(producer);
    }
}
