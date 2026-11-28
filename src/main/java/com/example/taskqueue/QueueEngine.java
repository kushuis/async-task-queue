package com.example.taskqueue;

import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class QueueEngine implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(QueueEngine.class);
    private final TaskMapper mapper;
    private final TaskStore store;
    private final TaskSubmissionService submissions;
    private final SimulatedInvestigator investigator;
    private final QueueProperties config;
    // Ownership is established BEFORE changing a task to RUNNING.
    private final Set<String> activeIds = ConcurrentHashMap.newKeySet();
    private final AtomicInteger activeWorkers = new AtomicInteger();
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
        for (Task task : store.running()) store.recover(task);
        queue = new BoundedPriorityQueue(config.capacity());
        AtomicInteger sequence = new AtomicInteger();
        // Exactly N long-lived consumer loops. No executor work-item backlog.
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(), runnable -> new Thread(runnable, "task-worker-" + sequence.incrementAndGet()),
                new ThreadPoolExecutor.AbortPolicy());
        running = true;
        for (int i = 0; i < config.workers(); i++) workers.execute(this::consume);
        dispatcher = new Thread(this::dispatch, "task-dispatcher");
        dispatcher.start();
        submissions.startAccepting();
        log.info("Queue started: workers={}, memoryCapacity={}, outstandingLimit={}",
                config.workers(), config.capacity(), config.maxOutstanding());
    }

    private void dispatch() {
        while (running) {
            try {
                // A failed final database write must not strand RUNNING tasks until a restart.
                for (Task task : store.running()) {
                    if (!activeIds.contains(task.id())) store.recover(task);
                }
                // At most N active handoffs can still appear QUEUED in this query.
                for (Task task : mapper.findReady(System.currentTimeMillis(), config.capacity() + config.workers())) {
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

    private void consume() {
        while (running) {
            String id = null;
            boolean owned = false;
            try {
                BoundedPriorityQueue.Entry entry = queue.take();
                if (entry == null || !running) return;
                id = entry.id();
                if (!activeIds.add(id)) continue;
                owned = true;
                Task task = store.claim(id);
                if (task == null) continue; // CAS protects stale or duplicated references.
                activeWorkers.incrementAndGet();
                long start = System.nanoTime();
                try {
                    String result;
                    try {
                        result = investigator.investigate(task);
                    } catch (SimulatedInvestigator.TaskFailure failure) {
                        store.fail(task, failure.getMessage(), failure.category(), failure.retryable(), elapsedMs(start));
                        log.warn("Task execution failed: id={}, attempt={}, category={}", id, task.attempts(), failure.category());
                        continue;
                    } catch (InterruptedException interrupted) {
                        Thread.interrupted(); // A live consumer must not carry a stale interrupt into take().
                        if (!running) {
                            store.requeueAfterShutdown(task);
                            Thread.currentThread().interrupt();
                            return;
                        }
                        store.fail(task, "Execution interrupted: " + interrupted.getMessage(),
                                "TRANSIENT_SYSTEM", true, elapsedMs(start));
                        log.warn("Unexpected task interruption: id={}; consumer continues", id);
                        continue;
                    } catch (RuntimeException exception) {
                        store.fail(task, exception.getClass().getSimpleName() + ": " + exception.getMessage(),
                                "UNEXPECTED_SYSTEM", false, elapsedMs(start));
                        log.error("Unexpected execution error: id={}", id, exception);
                        continue;
                    }
                    // Storage errors are outcome-uncertain, not permanent execution failures.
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
                // Covers transaction failures and unknown execution errors. Orphan sweep is bounded by maxAttempts.
                log.error("Worker failed: id={}; uncommitted RUNNING task will be recovered", id, exception);
            } finally {
                if (owned) activeIds.remove(id);
            }
        }
    }

    private static long elapsedMs(long start) { return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start); }

    @Override
    public synchronized void stop() {
        if (!running) return;
        submissions.stopAccepting(); // Locks against submit through its transaction commit.
        running = false;
        dispatcher.interrupt();
        int references = queue.closeAndClear(); // Every reference already has its durable row.
        workers.shutdown();
        try {
            if (!workers.awaitTermination(config.shutdownMs(), TimeUnit.MILLISECONDS)) {
                workers.shutdownNow();
                workers.awaitTermination(1000, TimeUnit.MILLISECONDS);
            }
            dispatcher.join(1000);
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
        // Only after actual consumers exit; never reclaim a still-running owner's task.
        if (workers.isTerminated() && !dispatcher.isAlive()) {
            try {
                for (Task task : store.running()) store.recover(task);
            } catch (RuntimeException exception) {
                log.error("Shutdown recovery deferred to next startup; durable rows retained", exception);
            }
        }
        log.info("Queue stopped: discardedMemoryReferences={}, workersTerminated={}", references, workers.isTerminated());
    }
    @Override public boolean isRunning() { return running; }
    @Override public int getPhase() { return Integer.MAX_VALUE - 100; }
    public int queueSize() { return queue == null ? 0 : queue.size(); }
    public int activeWorkerCount() { return activeWorkers.get(); }
    public String dispatchError() { return dispatchError; }
    public long lastDispatchAt() { return lastDispatchAt; }
}
