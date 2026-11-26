package com.example.taskqueue;

import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/** Close and reopen a real H2 file, with an intentionally abandoned RUNNING row. */
class FileRecoveryTest {
    @TempDir Path directory;
    private ConfigurableApplicationContext open() {
        return new SpringApplicationBuilder(TaskQueueApplication.class).web(WebApplicationType.NONE).run(
                "--spring.datasource.url=jdbc:h2:file:" + directory.resolve("persistent") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE",
                "--queue.workers=1", "--queue.capacity=2", "--queue.max-outstanding=20",
                "--queue.poll-ms=20", "--queue.retry-base-ms=30", "--queue.retry-max-ms=60");
    }
    @Test void reopenRestoresQueuedAndRunningTasksAndPreservesResults() {
        String successId;
        String abandonedId;
        String queuedId;
        String exhaustedId;
        try (var context = open()) {
            var submissions = context.getBean(TaskSubmissionService.class);
            var mapper = context.getBean(TaskMapper.class);
            var store = context.getBean(TaskStore.class);
            successId = submissions.submit(request("already-success")).taskId();
            await().atMost(Duration.ofSeconds(3)).until(() -> mapper.find(successId).status() == TaskStatus.SUCCEEDED);
            context.getBean(QueueEngine.class).stop();
            submissions.startAccepting(); // Fixture: seed durable tasks while consumers are paused.
            abandonedId = submissions.submit(request("abandoned")).taskId();
            assertNotNull(store.claim(abandonedId));
            queuedId = submissions.submit(request("queued")).taskId();
            exhaustedId = submissions.submit(request("exhausted-crash")).taskId();
            for (int i = 0; i < 2; i++) {
                Task task = store.claim(exhaustedId);
                store.fail(task, "transient fixture", "TRANSIENT_SYSTEM", true, 0);
                await().atMost(Duration.ofSeconds(1)).until(() -> mapper.find(exhaustedId).nextAttemptAt() <= System.currentTimeMillis());
            }
            assertNotNull(store.claim(exhaustedId)); // Last attempt abandoned: recovery must be terminal.
        }
        try (var context = open()) {
            var mapper = context.getBean(TaskMapper.class);
            await().atMost(Duration.ofSeconds(3)).until(() -> mapper.find(abandonedId).status() == TaskStatus.SUCCEEDED
                    && mapper.find(queuedId).status() == TaskStatus.SUCCEEDED);
            assertEquals(1, mapper.find(abandonedId).recoveryCount());
            assertEquals(2, mapper.find(abandonedId).attempts());
            assertEquals(1, mapper.find(queuedId).attempts());
            assertEquals(TaskStatus.SUCCEEDED, mapper.find(successId).status());
            assertNotNull(mapper.result(successId));
            assertEquals(1, mapper.find(successId).attempts());
            assertEquals(TaskStatus.FAILED, mapper.find(exhaustedId).status());
            assertEquals("SYSTEM_RECOVERY", mapper.find(exhaustedId).errorCategory());
            assertEquals(3, mapper.find(exhaustedId).attempts());
        }
    }
    private SubmitRequest request(String key) {
        return new SubmitRequest(key, "ICD-001", "HANDSHAKE_FAILED", 5, 0, 0, FailureMode.NONE);
    }
}
