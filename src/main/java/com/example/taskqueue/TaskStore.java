package com.example.taskqueue;

import java.util.List;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 任务状态迁移的事务层；调用方通过 Spring 注入的代理访问这些方法。
 * 不能把带 @Transactional 的方法改成同类内部直接调用，否则代理不会为该次调用开启事务。
 */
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

    /** 条件认领和读取认领后的快照在同一事务；返回 null 说明本次没有取得执行权。 */
    @Transactional
    public Task claim(String id) {
        if (mapper.claim(id, System.currentTimeMillis()) == 0) return null;
        return mapper.find(id);
    }

    /** 成功状态与结果必须同事务：结果插入失败时，前面的状态更新也一起回滚。 */
    @Transactional
    public void succeed(Task task, String content, long duration) {
        long now = System.currentTimeMillis();
        if (mapper.succeed(task.id(), task.attempts(), duration, now) != 1) {
            throw new IllegalStateException("Lost task ownership: " + task.id());
        }
        mapper.insertResult(task.id(), content, now);
    }

    /** 仅当异常可重试且预算尚有剩余时，才安排下一次执行；否则落入可查询的失败终态。 */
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

    /** 崩溃或提交结果不确定时的恢复；不会退回已消耗的尝试，避免无限恢复。 */
    @Transactional
    public int recover(Task task) {
        long now = System.currentTimeMillis();
        return mapper.recover(task.id(), task.attempts(), now, now + retryPolicy.delayMs(task.attempts()));
    }

    /** 仅由确认收到停机中断的原消费者在退出前调用；与崩溃恢复不同，此时可以退回尝试预算。 */
    @Transactional
    public void requeueAfterShutdown(Task task) {
        if (mapper.requeueAfterShutdown(task.id(), task.attempts(), System.currentTimeMillis()) != 1) {
            throw new IllegalStateException("Lost task ownership: " + task.id());
        }
    }

    public List<Task> running() { return mapper.findRunning(); }
    // 失败原因字段最长 2000 字符；截断避免异常信息过长反过来导致失败状态无法落库。
    private static String truncate(String value) {
        if (value == null) return "Unknown failure";
        return value.substring(0, Math.min(2000, value.length()));
    }
}
