package com.example.taskqueue;

import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

@Component
public class RetryPolicy {
    private final QueueProperties config;
    public RetryPolicy(QueueProperties config) { this.config = config; }

    /**
     * 指数退避加等比例抖动：先计算有上限的 base × 2^(attempt-1)，再取其 50%～100%。
     * 例如 base=500 时，前两轮分别在 250～500、500～1000 毫秒之间随机等待。
     * 此方法只返回延迟；TaskStore 写入下次执行时间，不让工作线程 sleep 等待重试。
     */
    public long delayMs(int attempt) {
        long cap = config.retryBaseMs();
        for (int i = 1; i < attempt && cap < config.retryMaxMs(); i++) {
            cap = Math.min(config.retryMaxMs(), cap * 2);
        }
        // 抖动分散同一时间失败的任务，降低它们同时再次访问下游的概率。
        long lower = Math.max(1, cap / 2);
        return ThreadLocalRandom.current().nextLong(lower, cap + 1);
    }
}
