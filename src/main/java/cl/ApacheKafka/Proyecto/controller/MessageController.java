package cl.ApacheKafka.Proyecto.controller;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import cl.ApacheKafka.Proyecto.api.ApiError;
import cl.ApacheKafka.Proyecto.api.PublishMessageRequest;
import cl.ApacheKafka.Proyecto.api.PublishMessageResponse;
import cl.ApacheKafka.Proyecto.service.MessagePublicationService;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessagePublicationService publicationService;

    public MessageController(MessagePublicationService publicationService) {
        this.publicationService = publicationService;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<?>> publish(@Valid @RequestBody PublishMessageRequest request) {
        return publicationService.publish(request)
                .<ResponseEntity<?>>thenApply(result -> ResponseEntity.accepted().body(
                        new PublishMessageResponse(
                                "ACCEPTED", "ACKNOWLEDGED", result.eventId(), result.topic(), result.partition(), result.offset())))
                .exceptionally(error -> (ResponseEntity<?>) toErrorResponse(unwrap(error)));
    }

    private ResponseEntity<ApiError> toErrorResponse(Throwable error) {
        if (error instanceof TimeoutException) {
            return ResponseEntity.status(504)
                    .body(ApiError.of(504, "Kafka publication confirmation timed out", "UNKNOWN"));
        }
        if (error instanceof MessagePublicationService.PublicationRejectedException) {
            return ResponseEntity.status(503)
                    .body(ApiError.of(503, "Kafka publication was not started", "NOT_ATTEMPTED"));
        }
        if (error instanceof MessagePublicationService.PublicationFailedException) {
            return ResponseEntity.status(503)
                    .body(ApiError.of(503, "Kafka publication failed", "NOT_CONFIRMED"));
        }
        return ResponseEntity.internalServerError()
                .body(ApiError.of(500, "Unexpected publication error", "UNKNOWN"));
    }

    private static Throwable unwrap(Throwable error) {
        if ((error instanceof CompletionException || error instanceof java.util.concurrent.ExecutionException)
                && error.getCause() != null) {
            return unwrap(error.getCause());
        }
        return error;
    }
}
