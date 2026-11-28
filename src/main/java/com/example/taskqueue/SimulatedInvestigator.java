package com.example.taskqueue;

import org.springframework.stereotype.Component;

/** 模拟设备异常调查，只生成文本；不实际修改设备参数或调用模型。 */
@Component
public class SimulatedInvestigator {
    /** 用 category 标明失败分类，用 retryable 明确是否允许重试，而不是靠异常文案猜测。 */
    public static final class TaskFailure extends RuntimeException {
        private final String category;
        private final boolean retryable;
        public TaskFailure(String category, boolean retryable, String message) {
            super(message);
            this.category = category;
            this.retryable = retryable;
        }
        public String category() { return category; }
        public boolean retryable() { return retryable; }
    }

    public String investigate(Task task) throws InterruptedException {
        // 用可中断 sleep 模拟查询日志、等待模型等 IO 耗时；停机时通过中断协作退出。
        Thread.sleep(task.workMs());
        // 前 N 次固定失败，而不是随机失败，使“失败两次后成功”等场景能够稳定复现。
        if (task.attempts() <= task.failFirstAttempts()) {
            switch (task.failureMode()) {
                case BUSINESS -> throw new TaskFailure("BUSINESS", true, "Evidence temporarily incomplete");
                case TRANSIENT_SYSTEM -> throw new TaskFailure("TRANSIENT_SYSTEM", true, "Simulated downstream timeout");
                case PERMANENT_SYSTEM -> throw new TaskFailure("PERMANENT_SYSTEM", false, "Simulated invalid service credentials");
                case NONE -> { }
            }
        }
        // 同一逻辑请求生成确定结果，不产生外部副作用；实际写外部系统时还需下游幂等。
        return "Simulated investigation: device=" + task.deviceId() + ", anomaly=" + task.anomalyType()
                + "; evidence collected; suggested action=manual review. Not a medical diagnosis.";
    }
}
