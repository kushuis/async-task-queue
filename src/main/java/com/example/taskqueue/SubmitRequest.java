package com.example.taskqueue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** failFirstAttempts and failureMode are deterministic fault injection, not real model calls. */
public record SubmitRequest(String businessKey, String deviceId, String anomalyType,
                            int priority, long workMs, int failFirstAttempts, FailureMode failureMode) {
    public SubmitRequest normalized() {
        if (businessKey == null || businessKey.isBlank() || businessKey.length() > 128
                || deviceId == null || deviceId.isBlank() || deviceId.length() > 64
                || anomalyType == null || anomalyType.isBlank() || anomalyType.length() > 64
                || priority < 0 || priority > 9 || workMs < 0 || workMs > 60000
                || failFirstAttempts < 0 || failFirstAttempts > 20) {
            throw new ApiException(400, "INVALID_REQUEST", "businessKey/deviceId/anomalyType required; priority 0..9, workMs 0..60000, failFirstAttempts 0..20");
        }
        FailureMode mode = failureMode == null ? FailureMode.NONE : failureMode;
        if ((mode == FailureMode.NONE) != (failFirstAttempts == 0)) {
            throw new ApiException(400, "INVALID_REQUEST", "NONE requires failFirstAttempts=0; failure modes require failFirstAttempts>0");
        }
        return new SubmitRequest(businessKey.trim(), deviceId.trim(), anomalyType.trim(),
                priority, workMs, failFirstAttempts, mode);
    }

    public String fingerprint() {
        // Length prefixes avoid ambiguous concatenation of user-controlled strings.
        String canonical = part(deviceId) + part(anomalyType) + priority + ":" + workMs
                + ":" + failFirstAttempts + ":" + failureMode.name();
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
    private static String part(String value) { return value.length() + ":" + value; }
}
