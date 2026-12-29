package cl.ApacheKafka.Proyecto.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import cl.ApacheKafka.Proyecto.kafka.MessageEvent;
import cl.ApacheKafka.Proyecto.kafka.MessageKafkaProducer;

@SpringBootTest(properties = {
        "app.kafka.publication-timeout=100ms",
        "spring.mvc.async.request-timeout=1s",
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.url=jdbc:h2:mem:http-timeout;DB_CLOSE_DELAY=-1"
})
@AutoConfigureMockMvc
@DirtiesContext
class MessagePublicationHttpTimeoutTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private MessageKafkaProducer producer;

    @Test
    void returns504WhenInitialProducerCallDoesNotFinishBeforeDeadline() throws Exception {
        CountDownLatch producerEntered = new CountDownLatch(1);
        CountDownLatch releaseProducer = new CountDownLatch(1);
        when(producer.send(any(MessageEvent.class))).thenAnswer(invocation -> {
            producerEntered.countDown();
            releaseProducer.await(1, TimeUnit.SECONDS);
            return new CompletableFuture<SendResult<String, MessageEvent>>();
        });

        try {
            Instant requestStart = Instant.now();
            MvcResult result = mockMvc.perform(post("/api/messages")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"hello\"}"))
                    .andExpect(request().asyncStarted())
                    .andReturn();

            org.assertj.core.api.Assertions.assertThat(producerEntered.await(1, TimeUnit.SECONDS)).isTrue();

            mockMvc.perform(asyncDispatch(result))
                    .andExpect(status().isGatewayTimeout())
                    .andExpect(jsonPath("$.publicationStatus").value("UNKNOWN"));
            org.assertj.core.api.Assertions.assertThat(Duration.between(requestStart, Instant.now()))
                    .isLessThan(Duration.ofSeconds(1));
        } finally {
            releaseProducer.countDown();
        }
    }
}
