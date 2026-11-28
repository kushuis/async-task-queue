package com.example.taskqueue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** failFirstAttempts and failureMode are deterministic fault injection, not real model calls. */
public record SubmitRequest(String businessKey, String deviceId, String anomalyType,
                            int priority, long workMs, int failFirstAttempts, FailureMode failureMode) {
    public SubmitRequest normalized() {
        String key = normalizeText(businessKey);
        String device = normalizeText(deviceId);
        String anomaly = normalizeText(anomalyType);
        if (!validText(key, 128) || !validText(device, 64) || !validText(anomaly, 64)
                || priority < 0 || priority > 9 || workMs < 0 || workMs > 60000
                || failFirstAttempts < 0 || failFirstAttempts > 20) {
            throw new ApiException(400, "INVALID_REQUEST", "businessKey/deviceId/anomalyType required; priority 0..9, workMs 0..60000, failFirstAttempts 0..20");
        }
        FailureMode mode = failureMode == null ? FailureMode.NONE : failureMode;
        if ((mode == FailureMode.NONE) != (failFirstAttempts == 0)) {
            throw new ApiException(400, "INVALID_REQUEST", "NONE requires failFirstAttempts=0; failure modes require failFirstAttempts>0");
        }
        return new SubmitRequest(key, device, anomaly,
                priority, workMs, failFirstAttempts, mode);
    }

    private static String normalizeText(String value) { return value == null ? null : value.strip(); }
    private static boolean validText(String value, int maxLength) {
        return value != null && !value.isBlank() && value.length() <= maxLength
                && value.codePoints().noneMatch(Character::isISOControl);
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
