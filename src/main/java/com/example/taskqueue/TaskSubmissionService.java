package com.example.taskqueue;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.stereotype.Service;

/** 接收入口：参数校验 → 准入锁 → 幂等检查 → 容量判断 → 事务落库 → 返回任务 ID。 */
@Service
public class TaskSubmissionService {
    private final TaskMapper mapper;
    private final TaskStore store;
    private final QueueProperties config;
    // 单实例 H2 文件模式下，把“容量检查 + 插入事务提交”串行化，避免并发请求超收。
    // 这是进程内锁，不能直接用于多实例共享数据库的场景。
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
        // 短暂竞争时最多等待 500 毫秒；超时仍返回 429，避免请求线程无限等锁。
        try {
            if (!admission.tryLock(500, TimeUnit.MILLISECONDS)) {
                throw new ApiException(429, "ADMISSION_BUSY", "Admission busy; retry with the same businessKey");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new ApiException(503, "ADMISSION_INTERRUPTED", "Admission wait interrupted; retry with the same businessKey");
        }
        // 只有成功取得锁才进入此 try-finally，超时或中断时不能 unlock。
        try {
            if (!accepting) throw new ApiException(503, "NOT_ACCEPTING", "Service is starting or shutting down");
            // 先查幂等键，再判断容量：积压已满时，同一请求重放仍能返回原任务 ID。
            Task previous = mapper.findByBusinessKey(request.businessKey());
            if (previous != null) {
                // 同键但参数不同属于业务冲突；不能悄悄复用另一份输入对应的任务。
                if (!previous.fingerprint().equals(request.fingerprint())) {
                    throw new ApiException(409, "IDEMPOTENCY_CONFLICT", "businessKey already used with a different payload");
                }
                return new Receipt(previous.id(), previous.status(), true);
            }
            // 容量包括排队、运行和等待重试；重试复用原记录，不额外占一个任务名额。
            if (mapper.countOutstanding() >= config.maxOutstanding()) {
                throw new ApiException(429, "BACKLOG_FULL", "Outstanding task limit reached; retry later with the same businessKey");
            }
            long now = System.currentTimeMillis();
            Task task = new Task(UUID.randomUUID().toString(), request.businessKey(), request.fingerprint(),
                    request.deviceId(), request.anomalyType(), request.priority(), request.workMs(),
                    request.failFirstAttempts(), request.failureMode(), TaskStatus.QUEUED, 0, config.maxAttempts(),
                    now, now, now, null, now, null, null, 0, 0, 0, 0);
            store.insert(task); // Spring 事务代理提交成功后才返回，这就是“接收成功”的持久化边界。
            // 不等待调查执行；即使此时进程退出，调度器重启后也能从数据库找到任务。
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
