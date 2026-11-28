package com.example.taskqueue;

import java.util.List;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** All multi-statement state changes are committed atomically through this Spring proxy. */
@Service
@DependsOnDatabaseInitialization
public class TaskStore {
    private final TaskMapper mapper;
    private final RetryPolicy retryPolicy;
    public TaskStore(TaskMapper mapper, RetryPolicy retryPolicy) {
        this.mapper = mapper;
        this.retryPolicy = retryPolicy;
    }
    @Transactional
    public void insert(Task task) { mapper.insert(task); }

    @Transactional
    public Task claim(String id) {
        if (mapper.claim(id, System.currentTimeMillis()) == 0) return null;
        return mapper.find(id);
    }

    @Transactional
    public void succeed(Task task, String content, long duration) {
        long now = System.currentTimeMillis();
        if (mapper.succeed(task.id(), task.attempts(), duration, now) != 1) {
            throw new IllegalStateException("Lost task ownership: " + task.id());
        }
        mapper.insertResult(task.id(), content, now);
    }

    @Transactional
    public void fail(Task task, String reason, String category, boolean retryable, long duration) {
        long now = System.currentTimeMillis();
        TaskStatus status = retryable && task.attempts() < task.maxAttempts()
                ? TaskStatus.RETRY_WAIT : TaskStatus.FAILED;
        long next = status == TaskStatus.RETRY_WAIT ? now + retryPolicy.delayMs(task.attempts()) : now;
        if (mapper.fail(task.id(), task.attempts(), status, truncate(reason), category, duration, now, next) != 1) {
            throw new IllegalStateException("Lost task ownership: " + task.id());
        }
    }

    @Transactional
    public int recover(Task task) {
        long now = System.currentTimeMillis();
        return mapper.recover(task.id(), task.attempts(), now, now + retryPolicy.delayMs(task.attempts()));
    }

    /** Only called by the interrupted owner before it exits; crash recovery still charges attempts. */
    @Transactional
    public void requeueAfterShutdown(Task task) {
        if (mapper.requeueAfterShutdown(task.id(), task.attempts(), System.currentTimeMillis()) != 1) {
            throw new IllegalStateException("Lost task ownership: " + task.id());
        }
    }

    public List<Task> running() { return mapper.findRunning(); }
    private static String truncate(String value) {
        if (value == null) return "Unknown failure";
        return value.substring(0, Math.min(2000, value.length()));
    }
}
