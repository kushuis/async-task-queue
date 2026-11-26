package com.example.taskqueue;

import org.springframework.stereotype.Component;

@Component
public class SimulatedInvestigator {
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
        // Simulates I/O waiting for logs / a model response; interruption is cooperative.
        Thread.sleep(task.workMs());
        if (task.attempts() <= task.failFirstAttempts()) {
            switch (task.failureMode()) {
                case BUSINESS -> throw new TaskFailure("BUSINESS", true, "Evidence temporarily incomplete");
                case TRANSIENT_SYSTEM -> throw new TaskFailure("TRANSIENT_SYSTEM", true, "Simulated downstream timeout");
                case PERMANENT_SYSTEM -> throw new TaskFailure("PERMANENT_SYSTEM", false, "Simulated invalid service credentials");
                case NONE -> { }
            }
        }
        // Deterministic for the same logical request; no external side effect.
        return "Simulated investigation: device=" + task.deviceId() + ", anomaly=" + task.anomalyType()
                + "; evidence collected; suggested action=manual review. Not a medical diagnosis.";
    }
}
