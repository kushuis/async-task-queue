package com.example.taskqueue;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** 验证退避范围与输入边界，不依赖随机结果恰好取到某个具体值。 */
class RetryPolicyTest {
    @Test void exponentialDelayHasJitterAndHardCap() {
        var policy = new RetryPolicy(new QueueProperties(1, 4, 10, 3, 20, 100, 800, 100));
        for (int attempt = 1; attempt <= 20; attempt++) {
            long cap = Math.min(800, 100L << Math.min(attempt - 1, 10));
            for (int i = 0; i < 100; i++) {
                long delay = policy.delayMs(attempt);
                assertTrue(delay >= cap / 2 && delay <= cap);
            }
        }
    }
    @Test void invalidConfigurationFailsFast() {
        assertThrows(IllegalArgumentException.class, () -> new QueueProperties(0, 4, 10, 3, 20, 100, 800, 100));
        assertThrows(IllegalArgumentException.class, () -> new QueueProperties(1, 0, 10, 3, 20, 100, 800, 100));
    }
    @Test void canonicalRequestPreventsAmbiguousIdempotency() {
        var request = new SubmitRequest(" key ", "device", "event", 1, 0, 0, null).normalized();
        assertEquals("key", request.businessKey());
        assertEquals(FailureMode.NONE, request.failureMode());
        assertEquals(64, request.fingerprint().length());
        assertThrows(ApiException.class, () -> new SubmitRequest("key", "device", "event", 10, 0, 0, null).normalized());
        assertThrows(ApiException.class, () -> new SubmitRequest("key", "device", "event", 1, 0, 1, null).normalized());
    }
    @Test void normalizedTextIsValidatedAndControlCharactersAreRejected() {
        for (String invalid : new String[]{"\u0000", "device\u0000", "\u2003 \u2003"}) {
            assertThrows(ApiException.class, () -> new SubmitRequest(invalid, "device", "event", 0, 0, 0, null).normalized());
            assertThrows(ApiException.class, () -> new SubmitRequest("key", invalid, "event", 0, 0, 0, null).normalized());
            assertThrows(ApiException.class, () -> new SubmitRequest("key", "device", invalid, 0, 0, 0, null).normalized());
        }
        var normalized = new SubmitRequest("\u2003key\u2003", " device ", " event ", 0, 0, 0, null).normalized();
        assertEquals("key", normalized.businessKey());
        assertEquals("device", normalized.deviceId());
        assertEquals("event", normalized.anomalyType());
    }

}
