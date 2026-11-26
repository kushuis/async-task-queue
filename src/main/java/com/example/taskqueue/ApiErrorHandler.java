package com.example.taskqueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

@RestControllerAdvice
public class ApiErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiErrorHandler.class);
    public record ErrorBody(String code, String message) {}
    @ExceptionHandler(ApiException.class)
    public ResponseEntity<ErrorBody> api(ApiException error) {
        var response = ResponseEntity.status(error.status());
        if (error.status() == 429 || error.status() == 503) response.header("Retry-After", "1");
        return response.body(new ErrorBody(error.code(), error.getMessage()));
    }
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorBody> invalidJson(HttpMessageNotReadableException error) {
        return ResponseEntity.badRequest().body(new ErrorBody("INVALID_JSON", "Invalid JSON, field type, or failureMode"));
    }
    @ExceptionHandler(DataAccessException.class)
    public ResponseEntity<ErrorBody> database(DataAccessException error) {
        log.error("Database request failed; caller should retry using the same businessKey", error);
        return ResponseEntity.status(503).header("Retry-After", "1")
                .body(new ErrorBody("STORAGE_UNAVAILABLE", "Storage unavailable; retry with the same businessKey"));
    }
}
