package com.example.taskqueue;

import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

@Component
public class RetryPolicy {
    private final QueueProperties config;
    public RetryPolicy(QueueProperties config) { this.config = config; }

    /** Equal jitter: [50%, 100%] of capped exponential delay. No sleeping retry workers. */
    public long delayMs(int attempt) {
        long cap = config.retryBaseMs();
        for (int i = 1; i < attempt && cap < config.retryMaxMs(); i++) {
            cap = Math.min(config.retryMaxMs(), cap * 2);
        }
        long lower = Math.max(1, cap / 2);
        return ThreadLocalRandom.current().nextLong(lower, cap + 1);
    }
}
