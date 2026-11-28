package com.example.taskqueue;

/** 可预期的接口异常：同时携带 HTTP 状态码和稳定的业务错误码。 */
public class ApiException extends RuntimeException {
    private final int status;
    private final String code;
    public ApiException(int status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }
    public int status() { return status; }
    public String code() { return code; }
}
