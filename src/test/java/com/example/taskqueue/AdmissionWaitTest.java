package com.example.taskqueue;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/** 只验证准入锁等待，不连接数据库；插入计数用于确认超时或中断后没有继续接收。 */
class AdmissionWaitTest {
    record Fixture(TaskSubmissionService service, ReentrantLock lock, AtomicInteger inserts) {}

    private Fixture fixture() {
        TaskMapper mapper = (TaskMapper) Proxy.newProxyInstance(TaskMapper.class.getClassLoader(),
                new Class<?>[]{TaskMapper.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "findByBusinessKey" -> null;
                    case "countOutstanding" -> 0L;
                    default -> throw new AssertionError("Unexpected mapper call: " + method.getName());
                });
        var inserts = new AtomicInteger();
        TaskStore store = new TaskStore(mapper, null) {
            @Override public void insert(Task task) { inserts.incrementAndGet(); }
        };
        var config = new QueueProperties(1, 2, 10, 3, 10, 20, 40, 100);
        var service = new TaskSubmissionService(mapper, store, config);
        service.startAccepting();
        return new Fixture(service, (ReentrantLock) ReflectionTestUtils.getField(service, "admission"), inserts);
    }
    private SubmitRequest request() {
        return new SubmitRequest("wait-test", "ICM", "UPLOAD", 5, 0, 0, FailureMode.NONE);
    }
    private void awaitLockWait(AtomicReference<Thread> thread) {
        await().pollInterval(Duration.ofMillis(1)).atMost(Duration.ofSeconds(2))
                .until(() -> thread.get() != null && thread.get().getState() == Thread.State.TIMED_WAITING);
    }
    @Test void shortContentionWaitsAndThenAccepts() throws Exception {
        var fixture = fixture();
        var executor = Executors.newSingleThreadExecutor();
        var thread = new AtomicReference<Thread>();
        fixture.lock().lock();
        try {
            var response = executor.submit(() -> {
                thread.set(Thread.currentThread());
                return fixture.service().submit(request());
            });
            awaitLockWait(thread);
            assertFalse(response.isDone());
            fixture.lock().unlock();
            assertNotNull(response.get(2, TimeUnit.SECONDS).taskId());
            assertEquals(1, fixture.inserts().get());
        } finally {
            if (fixture.lock().isHeldByCurrentThread()) fixture.lock().unlock();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }
    @Test void contentionBeyond500msRejectsWithoutInsert() throws Exception {
        var fixture = fixture();
        var executor = Executors.newSingleThreadExecutor();
        fixture.lock().lock();
        try {
            var response = executor.submit(() -> {
                long start = System.nanoTime();
                ApiException error = assertThrows(ApiException.class, () -> fixture.service().submit(request()));
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(elapsed >= 450 && elapsed < 2500, "elapsed=" + elapsed);
                return error;
            });
            ApiException error = response.get(3, TimeUnit.SECONDS);
            assertEquals(429, error.status());
            assertEquals("ADMISSION_BUSY", error.code());
            assertEquals(0, fixture.inserts().get());
        } finally {
            fixture.lock().unlock();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }
    @Test void interruptedWaitRestoresFlagAndRejectsWithoutUnlockingUnownedLock() throws Exception {
        var fixture = fixture();
        var executor = Executors.newSingleThreadExecutor();
        var thread = new AtomicReference<Thread>();
        fixture.lock().lock();
        try {
            var response = executor.submit(() -> {
                thread.set(Thread.currentThread());
                ApiException error = assertThrows(ApiException.class, () -> fixture.service().submit(request()));
                assertTrue(Thread.currentThread().isInterrupted());
                return error;
            });
            awaitLockWait(thread);
            thread.get().interrupt();
            ApiException error = response.get(2, TimeUnit.SECONDS);
            assertEquals(503, error.status());
            assertEquals("ADMISSION_INTERRUPTED", error.code());
            assertTrue(fixture.lock().isHeldByCurrentThread());
            assertEquals(0, fixture.inserts().get());
        } finally {
            fixture.lock().unlock();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }
}
