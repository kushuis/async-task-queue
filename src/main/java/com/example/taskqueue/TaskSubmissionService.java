package com.example.taskqueue;

import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.stereotype.Service;

@Service
public class TaskSubmissionService {
    private final TaskMapper mapper;
    private final TaskStore store;
    private final QueueProperties config;
    // Single-instance H2 file mode: serialize admission, including the insert transaction commit.
    private final ReentrantLock admission = new ReentrantLock();
    private volatile boolean accepting;

    public TaskSubmissionService(TaskMapper mapper, TaskStore store, QueueProperties config) {
        this.mapper = mapper;
        this.store = store;
        this.config = config;
    }
    public record Receipt(String taskId, TaskStatus status, boolean duplicate) {}

    public Receipt submit(SubmitRequest input) {
        SubmitRequest request = input.normalized();
        // Do not hold servlet threads waiting indefinitely for the admission gate.
        if (!admission.tryLock()) throw new ApiException(429, "ADMISSION_BUSY", "Admission busy; retry with the same businessKey");
        try {
            if (!accepting) throw new ApiException(503, "NOT_ACCEPTING", "Service is starting or shutting down");
            Task previous = mapper.findByBusinessKey(request.businessKey());
            if (previous != null) {
                if (!previous.fingerprint().equals(request.fingerprint())) {
                    throw new ApiException(409, "IDEMPOTENCY_CONFLICT", "businessKey already used with a different payload");
                }
                return new Receipt(previous.id(), previous.status(), true);
            }
            if (mapper.countOutstanding() >= config.maxOutstanding()) {
                throw new ApiException(429, "BACKLOG_FULL", "Outstanding task limit reached; retry later with the same businessKey");
            }
            long now = System.currentTimeMillis();
            Task task = new Task(UUID.randomUUID().toString(), request.businessKey(), request.fingerprint(),
                    request.deviceId(), request.anomalyType(), request.priority(), request.workMs(),
                    request.failFirstAttempts(), request.failureMode(), TaskStatus.QUEUED, 0, config.maxAttempts(),
                    now, now, now, null, now, null, null, 0, 0, 0, 0);
            store.insert(task); // Proxy returns only after transaction commit. Never enqueue before commit.
            return new Receipt(task.id(), task.status(), false);
        } finally {
            admission.unlock();
        }
    }
    public void startAccepting() {
        admission.lock();
        try { accepting = true; } finally { admission.unlock(); }
    }
    public void stopAccepting() {
        admission.lock();
        try { accepting = false; } finally { admission.unlock(); }
    }
    public boolean isAccepting() { return accepting; }
}
