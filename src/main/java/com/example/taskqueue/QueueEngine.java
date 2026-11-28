package com.example.taskqueue;

import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 调度与执行核心：数据库到期任务 → 有界内存队列 → 消费者认领 → 执行 → 持久化结果。
 * SmartLifecycle 让 Spring 在启动时恢复任务，在销毁数据源前先停止消费者。
 * 学习时重点看 start、dispatch、consume、stop 四个方法。
 */
@Component
public class QueueEngine implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(QueueEngine.class);
    private final TaskMapper mapper;
    private final TaskStore store;
    private final TaskSubmissionService submissions;
    private final SimulatedInvestigator investigator;
    private final QueueProperties config;
    // 本进程当前持有的任务 ID；必须先登记持有关系，再把数据库状态改为 RUNNING。
    // 调度器据此区分“正在执行”与“已经没有消费者负责”的任务；不用于跨进程协调。
    private final Set<String> activeIds = ConcurrentHashMap.newKeySet();
    private final AtomicInteger activeWorkers = new AtomicInteger();
    // 消费者、调度器和停机线程共享此开关，volatile 保证其他线程能看到状态变化。
    private volatile boolean running;
    private volatile String dispatchError;
    private volatile long lastDispatchAt;
    private BoundedPriorityQueue queue;
    private ThreadPoolExecutor workers;
    private Thread dispatcher;

    public QueueEngine(TaskMapper mapper, TaskStore store, TaskSubmissionService submissions,
                       SimulatedInvestigator investigator, QueueProperties config) {
        this.mapper = mapper;
        this.store = store;
        this.submissions = submissions;
        this.investigator = investigator;
        this.config = config;
    }

    @Override
    public synchronized void start() {
        if (running) return;
        // 新进程中没有旧消费者：遗留 RUNNING 表示上次执行结果不确定，按预算恢复。
        for (Task task : store.running()) store.recover(task);
        queue = new BoundedPriorityQueue(config.capacity());
        AtomicInteger sequence = new AtomicInteger();
        // 线程池只接收固定数量的长期消费循环，不为每个业务任务提交一个 Runnable。
        // SynchronousQueue 不积压执行器任务；业务积压由数据库和下面的有界队列承接。
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(), runnable -> new Thread(runnable, "task-worker-" + sequence.incrementAndGet()),
                new ThreadPoolExecutor.AbortPolicy());
        running = true;
        for (int i = 0; i < config.workers(); i++) workers.execute(this::consume);
        dispatcher = new Thread(this::dispatch, "task-dispatcher");
        dispatcher.start();
        // 恢复完成、消费者及调度器启动后，才允许新请求进入。
        submissions.startAccepting();
        log.info("Queue started: workers={}, memoryCapacity={}, outstandingLimit={}",
                config.workers(), config.capacity(), config.maxOutstanding());
    }

    /** 定期扫描到期任务；重试退避期间只占数据库记录，不占工作线程。 */
    private void dispatch() {
        while (running) {
            try {
                // 最终状态提交失败后，任务可能仍是 RUNNING。无人持有时自动恢复，避免一直悬挂。
                for (Task task : store.running()) {
                    if (!activeIds.contains(task.id())) store.recover(task);
                }
                // 认领交接期间，最多有 workers 条记录尚未从 QUEUED 改为 RUNNING。
                // 因此多查 workers 条，过滤这些 ID 后，仍能为容量为 capacity 的队列补充引用。
                for (Task task : mapper.findReady(System.currentTimeMillis(), config.capacity() + config.workers())) {
                    // offer 失败或替换其他引用都不会删除数据库任务，后续扫描还能再次调度。
                    if (!activeIds.contains(task.id())) queue.offer(BoundedPriorityQueue.Entry.of(task));
                }
                lastDispatchAt = System.currentTimeMillis();
                dispatchError = null;
            } catch (RuntimeException exception) {
                dispatchError = exception.getClass().getSimpleName();
                log.error("Dispatch unavailable; durable tasks retained, will retry", exception);
            }
            try { Thread.sleep(config.pollMs()); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); break; }
        }
    }

    /** 每个工作线程一直循环取任务；单个任务失败不能让整个消费循环消失。 */
    private void consume() {
        while (running) {
            String id = null;
            boolean owned = false;
            try {
                BoundedPriorityQueue.Entry entry = queue.take();
                if (entry == null || !running) return;
                id = entry.id();
                // 同一 ID 可能存在陈旧引用，只有成功登记的消费者才有资格认领。
                if (!activeIds.add(id)) continue;
                owned = true;
                Task task = store.claim(id);
                if (task == null) continue; // 数据库条件更新未命中：引用已失效、未到期或已被处理，直接跳过。
                activeWorkers.incrementAndGet();
                long start = System.nanoTime();
                try {
                    String result;
                    try {
                        result = investigator.investigate(task);
                    } catch (SimulatedInvestigator.TaskFailure failure) {
                        // 已分类失败：由异常上的 retryable 决定是否允许进入下一次尝试。
                        store.fail(task, failure.getMessage(), failure.category(), failure.retryable(), elapsedMs(start));
                        log.warn("Task execution failed: id={}, attempt={}, category={}", id, task.attempts(), failure.category());
                        continue;
                    } catch (InterruptedException interrupted) {
                        Thread.interrupted(); // 清除中断标记，避免继续运行的消费者下一次 take 时立即再次抛异常。
                        if (!running) {
                            // 确认是正常停机：原消费者退出前写回任务，并退回本次尝试预算。
                            store.requeueAfterShutdown(task);
                            Thread.currentThread().interrupt();
                            return;
                        }
                        // 服务仍在运行：作为可恢复系统故障处理，保留循环以继续消费。
                        store.fail(task, "Execution interrupted: " + interrupted.getMessage(),
                                "TRANSIENT_SYSTEM", true, elapsedMs(start));
                        log.warn("Unexpected task interruption: id={}; consumer continues", id);
                        continue;
                    } catch (RuntimeException exception) {
                        // 未分类的处理器错误默认不盲目重试，保存具体异常类型和原因便于查询。
                        store.fail(task, exception.getClass().getSimpleName() + ": " + exception.getMessage(),
                                "UNEXPECTED_SYSTEM", false, elapsedMs(start));
                        log.error("Unexpected execution error: id={}", id, exception);
                        continue;
                    }
                    // 写库失败意味着提交结果可能不确定，不能误判为永久执行错误。
                    // 所以把成功提交放在处理器异常捕获块之外，由外层统一交给恢复机制。
                    store.succeed(task, result, elapsedMs(start));
                    log.info("Task succeeded: id={}, attempt={}", id, task.attempts());
                } finally {
                    activeWorkers.decrementAndGet();
                }
            } catch (InterruptedException interrupted) {
                if (!running) {
                    Thread.currentThread().interrupt();
                    return;
                }
                Thread.interrupted();
                log.warn("Idle consumer interrupted; continuing to consume");
            } catch (RuntimeException exception) {
                // 事务等基础设施异常只记录日志，不擅自认定执行成功或失败。
                // 释放持有关系后，调度器会恢复遗留 RUNNING，且仍受 maxAttempts 限制。
                log.error("Worker failed: id={}; uncommitted RUNNING task will be recovered", id, exception);
            } finally {
                // 只有自己登记成功才能移除；跳过重复引用的线程不能移除其他线程的持有关系。
                if (owned) activeIds.remove(id);
            }
        }
    }

    // nanoTime 用于计算经过时长，避免系统时钟校准影响执行耗时；持久化时间戳另用毫秒时钟。
    private static long elapsedMs(long start) { return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start); }

    /** 停机顺序：关接收 → 停调度/唤醒空闲消费者 → 等在途执行 → 超时中断 → 恢复遗留记录。 */
    @Override
    public synchronized void stop() {
        if (!running) return;
        submissions.stopAccepting(); // 与提交共用准入锁，等已获得提交权的请求完成事务后关闭接收。
        running = false;
        dispatcher.interrupt();
        int references = queue.closeAndClear(); // 引用对应的任务早已落库，清空内存不等于删除业务任务。
        workers.shutdown();
        try {
            if (!workers.awaitTermination(config.shutdownMs(), TimeUnit.MILLISECONDS)) {
                // 超时后发出协作中断，不能把它理解为能安全强杀任意第三方调用。
                workers.shutdownNow();
                workers.awaitTermination(1000, TimeUnit.MILLISECONDS);
            }
            dispatcher.join(1000);
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
        // 只有线程确实退出，才能恢复遗留 RUNNING；不能把仍在执行的任务交给另一线程。
        if (workers.isTerminated() && !dispatcher.isAlive()) {
            try {
                // 处理正常回写未完成的遗留记录；这里按结果不确定的恢复规则处理。
                for (Task task : store.running()) store.recover(task);
            } catch (RuntimeException exception) {
                log.error("Shutdown recovery deferred to next startup; durable rows retained", exception);
            }
        }
        log.info("Queue stopped: discardedMemoryReferences={}, workersTerminated={}", references, workers.isTerminated());
    }
    @Override public boolean isRunning() { return running; }
    // 生命周期按阶段逆序停机；此阶段先于常规组件销毁，以便停机回写时数据源仍可用。
    @Override public int getPhase() { return Integer.MAX_VALUE - 100; }
    public int queueSize() { return queue == null ? 0 : queue.size(); }
    public int activeWorkerCount() { return activeWorkers.get(); }
    public String dispatchError() { return dispatchError; }
    public long lastDispatchAt() { return lastDispatchAt; }
}
