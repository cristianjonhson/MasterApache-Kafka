package cl.ApacheKafka.Proyecto.api;

import java.util.Map;

public record ApiError(
        int status,
        String error,
        String publicationStatus,
        Map<String, String> fieldErrors) {

    public static ApiError of(int status, String error, String publicationStatus) {
        return new ApiError(status, error, publicationStatus, Map.of());
    }
}
