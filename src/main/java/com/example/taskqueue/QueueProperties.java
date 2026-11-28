package com.example.taskqueue;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** 绑定 application.yml 中的 queue 配置；启动时校验，避免非法容量或退避参数运行到一半才报错。 */
@ConfigurationProperties("queue")
public record QueueProperties(int workers, int capacity, int maxOutstanding, int maxAttempts,
                              long pollMs, long retryBaseMs, long retryMaxMs, long shutdownMs) {
    public QueueProperties {
        if (workers < 1 || workers > 256 || capacity < 1 || capacity > 100000
                || maxOutstanding < workers || maxOutstanding > 1000000
                || maxAttempts < 1 || maxAttempts > 20 || pollMs < 10
                || retryBaseMs < 1 || retryMaxMs < retryBaseMs
                || retryMaxMs > 86400000 || shutdownMs < 0 || shutdownMs > 60000) {
            throw new IllegalArgumentException("Invalid queue configuration; see README capacity and retry bounds");
        }
    }
}
