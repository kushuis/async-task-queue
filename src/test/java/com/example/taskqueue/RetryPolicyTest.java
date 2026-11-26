package com.example.taskqueue;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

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
}
