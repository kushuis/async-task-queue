package com.example.taskqueue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** 提交参数；failFirstAttempts 和 failureMode 是确定性故障注入，便于学习和测试，不调用真实模型。 */
public record SubmitRequest(String businessKey, String deviceId, String anomalyType,
                            int priority, long workMs, int failFirstAttempts, FailureMode failureMode) {
    public SubmitRequest normalized() {
        // 先去掉首尾空白，再校验最终值，避免“原输入非空，归一化后却为空”仍然入库。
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
    // 拒绝控制字符，避免空字符等非法业务键进入数据库；普通中文字符不受影响。
    private static boolean validText(String value, int maxLength) {
        return value != null && !value.isBlank() && value.length() <= maxLength
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    public String fingerprint() {
        // 字符串加长度前缀，避免不同字段组合拼接成同一串文本。
        // 摘要包含业务输入及模拟参数；businessKey 本身用于查找，不需要重复放入摘要。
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
