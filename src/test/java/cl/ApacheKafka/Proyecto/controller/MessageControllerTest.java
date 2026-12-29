package cl.ApacheKafka.Proyecto.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.concurrent.CompletableFuture;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import cl.ApacheKafka.Proyecto.service.MessagePublicationService;

@WebMvcTest(MessageController.class)
@Import(ApiExceptionHandler.class)
class MessageControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private MessagePublicationService publicationService;

    @Test
    void returnsAcceptedAfterKafkaAcknowledgement() throws Exception {
        UUID eventId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        when(publicationService.publish(any())).thenReturn(CompletableFuture.completedFuture(
                new MessagePublicationService.PublicationResult(eventId, "test-topic", 0, 12)));

        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"hello\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.publicationStatus").value("ACKNOWLEDGED"))
                .andExpect(jsonPath("$.eventId").value(eventId.toString()))
                .andExpect(jsonPath("$.topic").value("test-topic"))
                .andExpect(jsonPath("$.partition").value(0))
                .andExpect(jsonPath("$.offset").value(12));
    }

    @Test
    void returnsBadRequestForMalformedJson() throws Exception {
        mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));
    }

    @Test
    void returnsBadRequestForInvalidEventId() throws Exception {
        mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventId\":\"not-a-uuid\",\"content\":\"hello\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"content\":null}", "{\"content\":\"\"}", "{\"content\":\"   \"}"})
    void returnsBadRequestForInvalidContent(String content) throws Exception {
        mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(content))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));
    }

    @Test
    void returnsBadRequestWhenContentIsMissing() throws Exception {
        mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));
    }

    @Test
    void returnsBadRequestWhenContentIsTooLong() throws Exception {
        String content = "a".repeat(4001);

        mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"" + content + "\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_ATTEMPTED"));
    }

    @Test
    void returnsServiceUnavailableForKnownPublicationFailure() throws Exception {
        CompletableFuture<MessagePublicationService.PublicationResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new MessagePublicationService.PublicationFailedException(
                new IllegalStateException("broker unavailable")));
        when(publicationService.publish(any())).thenReturn(failed);

        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"hello\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.publicationStatus").value("NOT_CONFIRMED"));
    }

    @Test
    void returnsGatewayTimeoutWithUnknownPublicationStatus() throws Exception {
        CompletableFuture<MessagePublicationService.PublicationResult> timedOut = new CompletableFuture<>();
        timedOut.completeExceptionally(new java.util.concurrent.TimeoutException());
        when(publicationService.publish(any())).thenReturn(timedOut);

        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"hello\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isGatewayTimeout())
                .andExpect(jsonPath("$.publicationStatus").value("UNKNOWN"));
    }

    @Test
    void returnsInternalServerErrorWithoutInternalDetails() throws Exception {
        CompletableFuture<MessagePublicationService.PublicationResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalArgumentException("internal detail"));
        when(publicationService.publish(any())).thenReturn(failed);

        MvcResult result = mockMvc.perform(post("/api/messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"hello\"}"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.error").value("Unexpected publication error"))
                .andExpect(jsonPath("$.message").doesNotExist());
    }
}
