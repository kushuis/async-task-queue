package com.example.taskqueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

/** 把参数错误、背压和数据库异常转换为明确的 HTTP 响应，内部堆栈保留在服务日志中。 */
@RestControllerAdvice
public class ApiErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiErrorHandler.class);
    public record ErrorBody(String code, String message) {}
    @ExceptionHandler(ApiException.class)
    public ResponseEntity<ErrorBody> api(ApiException error) {
        var response = ResponseEntity.status(error.status());
        // 429/503 告诉调用方稍后再试；重放提交时必须继续使用同一个 businessKey。
        if (error.status() == 429 || error.status() == 503) response.header("Retry-After", "1");
        return response.body(new ErrorBody(error.code(), error.getMessage()));
    }
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorBody> invalidJson(HttpMessageNotReadableException error) {
        return ResponseEntity.badRequest().body(new ErrorBody("INVALID_JSON", "Invalid JSON, field type, or failureMode"));
    }
    // 写入报错时，调用方可能无法判断事务是否已提交；幂等键可安全处理这类不确定响应。
    @ExceptionHandler(DataAccessException.class)
    public ResponseEntity<ErrorBody> database(DataAccessException error) {
        log.error("Database request failed; caller should retry using the same businessKey", error);
        return ResponseEntity.status(503).header("Retry-After", "1")
                .body(new ErrorBody("STORAGE_UNAVAILABLE", "Storage unavailable; retry with the same businessKey"));
    }
}
