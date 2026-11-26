package com.example.taskqueue;

import com.fasterxml.jackson.annotation.JsonIgnore;

/** Times and durations are epoch milliseconds / milliseconds. Immutable database snapshot. */
public record Task(String id, String businessKey, @JsonIgnore String fingerprint, String deviceId,
                   String anomalyType, int priority, long workMs, int failFirstAttempts,
                   FailureMode failureMode, TaskStatus status, int attempts, int maxAttempts,
                   long nextAttemptAt, long createdAt, long readyAt, Long startedAt, long updatedAt,
                   String lastError, String errorCategory, long queueWaitMs, long processingMs,
                   int completedAttempts, int recoveryCount) {
    public int retryCount() { return Math.max(0, attempts - 1); }
}
