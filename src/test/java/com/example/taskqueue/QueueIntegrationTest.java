package com.example.taskqueue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** 联合验证接口、真实文件库、调度线程和消费者；每项测试前清理数据并重新启动队列。 */
@SpringBootTest(properties = {"queue.workers=2", "queue.capacity=3", "queue.max-outstanding=8",
        "queue.poll-ms=20", "queue.retry-base-ms=100", "queue.retry-max-ms=200", "queue.shutdown-ms=100"})
@AutoConfigureMockMvc
class QueueIntegrationTest {
    static final Path DIRECTORY = temporaryDirectory();
    static Path temporaryDirectory() {
        try { return Files.createTempDirectory("queue-integration-"); }
        catch (Exception e) { throw new IllegalStateException(e); }
    }
    @DynamicPropertySource static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:file:" + DIRECTORY.resolve("tasks") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
    }
    @Autowired TaskSubmissionService submissions;
    @Autowired TaskStore store;
    @Autowired TaskMapper mapper;
    @Autowired QueueEngine engine;
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;

    @BeforeEach void reset() {
        engine.stop();
        jdbc.update("DELETE FROM task_results");
        jdbc.update("DELETE FROM tasks");
        engine.start();
    }
    @AfterEach void stop() { engine.stop(); }

    SubmitRequest request(String key, long work, int failures, FailureMode mode) {
        return new SubmitRequest(key, "ICM-001", "UPLOAD_INTERRUPTED", 5, work, failures, mode);
    }
    Task finished(String id) {
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            Task task = mapper.find(id);
            return task.status() == TaskStatus.SUCCEEDED || task.status() == TaskStatus.FAILED;
        });
        return mapper.find(id);
    }
    void pauseConsumers() { engine.stop(); submissions.startAccepting(); }

    @Test void taskRunsAndResultIsQueryable() throws Exception {
        var receipt = submissions.submit(request("success", 30, 0, FailureMode.NONE));
        assertEquals(TaskStatus.SUCCEEDED, finished(receipt.taskId()).status());
        assertNotNull(mapper.result(receipt.taskId()));
        mvc.perform(get("/api/tasks/" + receipt.taskId())).andExpect(status().isOk())
                .andExpect(jsonPath("$.retryCount").value(0)).andExpect(jsonPath("$.task.fingerprint").doesNotExist());
        mvc.perform(get("/api/tasks/" + receipt.taskId() + "/result")).andExpect(status().isOk())
                .andExpect(jsonPath("$.content").isNotEmpty());
        mvc.perform(get("/api/tasks/metrics")).andExpect(status().isOk())
                .andExpect(jsonPath("$.successCount").value(1)).andExpect(jsonPath("$.queueCapacity").value(3));
        mvc.perform(get("/api/tasks/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.SUCCEEDED").value(1));
    }
    @Test void businessAndTransientFailuresRetryThenSucceed() {
        for (FailureMode mode : List.of(FailureMode.BUSINESS, FailureMode.TRANSIENT_SYSTEM)) {
            var receipt = submissions.submit(request(mode.name(), 10, 2, mode));
            Task task = finished(receipt.taskId());
            assertEquals(TaskStatus.SUCCEEDED, task.status());
            assertEquals(3, task.attempts());
            assertEquals(2, task.retryCount());
            assertEquals(3, task.completedAttempts());
            assertNull(task.lastError());
        }
        assertEquals(4, mapper.totals().retryCount());
    }
    @Test void retryExhaustionAndPermanentFailureAreTerminal() {
        var exhausted = submissions.submit(request("exhausted", 10, 10, FailureMode.BUSINESS));
        Task task = finished(exhausted.taskId());
        assertEquals(TaskStatus.FAILED, task.status());
        assertEquals(3, task.attempts());
        assertEquals("BUSINESS", task.errorCategory());
        assertNotNull(task.lastError());
        assertNull(mapper.result(task.id()));
        var permanent = submissions.submit(request("permanent", 0, 1, FailureMode.PERMANENT_SYSTEM));
        Task failed = finished(permanent.taskId());
        assertEquals(TaskStatus.FAILED, failed.status());
        assertEquals(1, failed.attempts());
    }
    @Test void retryWaitPersistsWithoutOccupyingMemoryQueue() {
        var receipt = submissions.submit(request("retry-wait", 0, 1, FailureMode.BUSINESS));
        await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(2))
                .until(() -> mapper.find(receipt.taskId()).status() == TaskStatus.RETRY_WAIT);
        assertEquals(0, engine.activeWorkerCount());
        assertEquals(1, mapper.countOutstanding());
        assertTrue(engine.queueSize() <= 3);
        assertEquals(TaskStatus.SUCCEEDED, finished(receipt.taskId()).status());
    }
    @Test void idempotencyWorksEvenWhenBacklogFullAndRejectsPayloadConflict() {
        pauseConsumers();
        var original = request("same-key", 0, 0, FailureMode.NONE);
        var first = submissions.submit(original);
        for (int i = 0; i < 7; i++) submissions.submit(request("full-" + i, 0, 0, FailureMode.NONE));
        var duplicate = submissions.submit(original);
        assertEquals(first.taskId(), duplicate.taskId());
        assertTrue(duplicate.duplicate());
        ApiException conflict = assertThrows(ApiException.class,
                () -> submissions.submit(request("same-key", 1, 0, FailureMode.NONE)));
        assertEquals(409, conflict.status());
        ApiException full = assertThrows(ApiException.class,
                () -> submissions.submit(request("overflow", 0, 0, FailureMode.NONE)));
        assertEquals(429, full.status());
        assertNull(mapper.findByBusinessKey("overflow"));
    }
    // 同时放行多个提交线程，检查容量检查与事务插入之间没有并发超收窗口。
    @Test void parallelAdmissionNeverExceedsOutstandingLimit() throws Exception {
        pauseConsumers();
        var pool = Executors.newFixedThreadPool(16);
        var start = new CountDownLatch(1);
        List<Future<Boolean>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 80; i++) {
                String key = "parallel-" + i;
                futures.add(pool.submit(() -> {
                    start.await();
                    try { submissions.submit(request(key, 0, 0, FailureMode.NONE)); return true; }
                    catch (ApiException rejection) { assertEquals(429, rejection.status()); return false; }
                }));
            }
            start.countDown();
            int accepted = 0;
            for (var future : futures) if (future.get(5, TimeUnit.SECONDS)) accepted++;
            assertTrue(accepted > 0 && accepted <= 8);
            assertEquals(accepted, mapper.countOutstanding());
        } finally { pool.shutdownNow(); }
    }
    @Test void concurrentDuplicatesResolveToOneTaskId() throws Exception {
        var pool = Executors.newFixedThreadPool(8);
        List<Future<String>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 24; i++) futures.add(pool.submit(() -> {
                for (int attempt = 0; attempt < 500; attempt++) {
                    try { return submissions.submit(request("concurrent-same", 50, 0, FailureMode.NONE)).taskId(); }
                    catch (ApiException busy) { if (busy.status() != 429) throw busy; Thread.sleep(2); }
                }
                throw new AssertionError("Admission never became available");
            }));
            Set<String> ids = new HashSet<>();
            for (var future : futures) ids.add(future.get(5, TimeUnit.SECONDS));
            assertEquals(1, ids.size());
            assertEquals(TaskStatus.SUCCEEDED, finished(ids.iterator().next()).status());
            assertEquals(1, mapper.totals().claimCount());
        } finally { pool.shutdownNow(); }
    }
    // 人为制造结果主键冲突，证明“状态更新成功但结果插入失败”时整个事务都会回滚。
    @Test void resultWriteFailureRollsBackSuccessStatus() {
        pauseConsumers();
        String id = submissions.submit(request("atomic", 0, 0, FailureMode.NONE)).taskId();
        Task claimed = store.claim(id);
        mapper.insertResult(id, "preexisting result forces unique-key conflict", System.currentTimeMillis());
        assertThrows(DataAccessException.class, () -> store.succeed(claimed, "new result", 1));
        assertEquals(TaskStatus.RUNNING, mapper.find(id).status());
        assertEquals(0, mapper.find(id).completedAttempts());
    }
    @Test void shutdownIsBoundedRejectsNewTasksAndRestartsUnfinishedWork() {
        String id = submissions.submit(request("shutdown", 1000, 0, FailureMode.NONE)).taskId();
        await().atMost(Duration.ofSeconds(2)).until(() -> mapper.find(id).status() == TaskStatus.RUNNING);
        long start = System.nanoTime();
        engine.stop();
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 2500);
        assertEquals(TaskStatus.RETRY_WAIT, mapper.find(id).status());
        assertEquals(0, mapper.find(id).attempts());
        assertEquals(503, assertThrows(ApiException.class,
                () -> submissions.submit(request("after-stop", 0, 0, FailureMode.NONE))).status());
        engine.start();
        assertEquals(TaskStatus.SUCCEEDED, finished(id).status());
        assertEquals(1, mapper.find(id).recoveryCount());
        assertEquals(1, mapper.find(id).attempts());
    }
    @Test void backlogLargerThanMemoryQueueDrainsWithoutDuplicateExecution() throws Exception {
        for (int i = 0; i < 60; i++) {
            SubmitRequest input = request("drain-" + i, 5, 0, FailureMode.NONE);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (true) {
                try { submissions.submit(input); break; }
                catch (ApiException backpressure) {
                    assertEquals(429, backpressure.status());
                    if (System.nanoTime() >= deadline) throw backpressure;
                    Thread.sleep(2);
                }
            }
            assertTrue(engine.queueSize() <= 3);
        }
        await().atMost(Duration.ofSeconds(5)).until(() -> mapper.countOutstanding() == 0);
        assertEquals(60, mapper.totals().successCount());
        assertEquals(60, mapper.totals().claimCount());
        assertEquals(0, mapper.totals().recoveryCount());
    }
    @Test void durableDispatchQueryOrdersByPriority() {
        pauseConsumers();
        submissions.submit(new SubmitRequest("low", "ICM", "UPLOAD", 1, 0, 0, FailureMode.NONE));
        submissions.submit(new SubmitRequest("high", "ICM", "UPLOAD", 9, 0, 0, FailureMode.NONE));
        assertEquals("high", mapper.findReady(System.currentTimeMillis(), 2).get(0).businessKey());
    }

    @Test void httpValidationStatusCodesAndRetryHeaders() throws Exception {
        mvc.perform(post("/api/tasks").contentType("application/json").content("{}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/tasks").contentType("application/json").content("{invalid"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/tasks/no-such-id")).andExpect(status().isNotFound());
        pauseConsumers();
        String json = "{\"businessKey\":\"http\",\"deviceId\":\"ICM-1\",\"anomalyType\":\"UPLOAD\",\"workMs\":10}";
        mvc.perform(post("/api/tasks").contentType("application/json").content(json))
                .andExpect(status().isAccepted()).andExpect(header().exists("Location"));
        mvc.perform(post("/api/tasks").contentType("application/json").content(json)).andExpect(status().isOk());
        String id = mapper.findByBusinessKey("http").id();
        mvc.perform(get("/api/tasks/" + id + "/result")).andExpect(status().isConflict());
        for (int i = 0; i < 7; i++) submissions.submit(request("http-full-" + i, 0, 0, FailureMode.NONE));
        mvc.perform(post("/api/tasks").contentType("application/json").content(json.replace("\"http\"", "\"overflow\"")))
                .andExpect(status().isTooManyRequests()).andExpect(header().string("Retry-After", "1"));
        submissions.stopAccepting();
        mvc.perform(post("/api/tasks").contentType("application/json").content(json))
                .andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After", "1"));
    }
}
