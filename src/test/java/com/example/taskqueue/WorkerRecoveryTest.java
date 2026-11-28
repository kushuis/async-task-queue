package com.example.taskqueue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/** 故障回归：覆盖意外中断、未知异常和计划停机；单消费者更容易暴露“循环退出无人消费”。 */
class WorkerRecoveryTest {
    @TempDir Path directory;

    // 仅测试替换处理器：记录真实执行线程以便中断，并可注入带明确原因的未知异常。
    static class InvestigatorProbe extends SimulatedInvestigator {
        final AtomicReference<Thread> consumer = new AtomicReference<>();
        @Override public String investigate(Task task) throws InterruptedException {
            consumer.set(Thread.currentThread());
            if (task.anomalyType().equals("UNKNOWN")) throw new IllegalStateException("Invalid investigation configuration");
            return super.investigate(task);
        }
    }
    @TestConfiguration
    static class Injection {
        @Bean @Primary InvestigatorProbe investigatorProbe() { return new InvestigatorProbe(); }
    }
    private ConfigurableApplicationContext open(int attempts) {
        return new SpringApplicationBuilder(TaskQueueApplication.class, Injection.class).web(WebApplicationType.NONE).run(
                "--spring.datasource.url=jdbc:h2:file:" + directory.resolve("tasks") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE",
                "--queue.workers=1", "--queue.capacity=3", "--queue.max-outstanding=10", "--queue.max-attempts=" + attempts,
                "--queue.poll-ms=10", "--queue.retry-base-ms=30", "--queue.retry-max-ms=60", "--queue.shutdown-ms=10");
    }
    private String submit(ConfigurableApplicationContext context, String key, String type, long work) {
        return context.getBean(TaskSubmissionService.class).submit(
                new SubmitRequest(key, "ICM-1", type, 5, work, 0, FailureMode.NONE)).taskId();
    }
    private Task finished(TaskMapper mapper, String id) {
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            var status = mapper.find(id).status();
            return status == TaskStatus.SUCCEEDED || status == TaskStatus.FAILED;
        });
        return mapper.find(id);
    }
    @Test void unexpectedInterruptionRetriesTaskAndKeepsConsumerAlive() {
        try (var context = open(3)) {
            var mapper = context.getBean(TaskMapper.class);
            var probe = context.getBean(InvestigatorProbe.class);
            String id = submit(context, "interrupt", "UPLOAD", 500);
            await().atMost(Duration.ofSeconds(2)).until(() -> probe.consumer.get() != null
                    && mapper.find(id).status() == TaskStatus.RUNNING);
            probe.consumer.get().interrupt();
            Task completed = finished(mapper, id);
            assertEquals(TaskStatus.SUCCEEDED, completed.status());
            assertEquals(2, completed.attempts());
            assertEquals(2, completed.completedAttempts());
            String next = submit(context, "after-interrupt", "UPLOAD", 0);
            assertEquals(TaskStatus.SUCCEEDED, finished(mapper, next).status());
        }
    }
    @Test void idleConsumerInterruptionDoesNotRemoveConsumerLoop() {
        try (var context = open(3)) {
            var mapper = context.getBean(TaskMapper.class);
            String first = submit(context, "before-idle", "UPLOAD", 0);
            assertEquals(TaskStatus.SUCCEEDED, finished(mapper, first).status());
            Thread consumer = context.getBean(InvestigatorProbe.class).consumer.get();
            await().atMost(Duration.ofSeconds(2)).until(() -> consumer.getState() == Thread.State.WAITING);
            consumer.interrupt();
            String next = submit(context, "after-idle", "UPLOAD", 0);
            assertEquals(TaskStatus.SUCCEEDED, finished(mapper, next).status());
        }
    }
    @Test void unknownExecutionFailurePreservesCauseAndDoesNotStopConsumer() {
        try (var context = open(3)) {
            var mapper = context.getBean(TaskMapper.class);
            Task task = finished(mapper, submit(context, "unknown", "UNKNOWN", 0));
            assertEquals(TaskStatus.FAILED, task.status());
            assertEquals("UNEXPECTED_SYSTEM", task.errorCategory());
            assertEquals("IllegalStateException: Invalid investigation configuration", task.lastError());
            assertEquals(1, task.attempts());
            assertEquals(1, task.completedAttempts());
            assertEquals(TaskStatus.SUCCEEDED, finished(mapper, submit(context, "after-error", "UPLOAD", 0)).status());
        }
    }
    // 尝试上限设为 1：若停机仍消耗预算，重启后就会永久失败，这能直接验证退回逻辑。
    @Test void gracefulStopRefundsInterruptedAttemptAndRestartsWithSingleAttemptBudget() {
        String id;
        try (var context = open(1)) {
            var mapper = context.getBean(TaskMapper.class);
            id = submit(context, "shutdown", "UPLOAD", 500);
            await().atMost(Duration.ofSeconds(2)).until(() -> mapper.find(id).status() == TaskStatus.RUNNING);
            context.getBean(QueueEngine.class).stop();
            Task paused = mapper.find(id);
            assertEquals(TaskStatus.RETRY_WAIT, paused.status());
            assertEquals("GRACEFUL_SHUTDOWN", paused.errorCategory());
            assertEquals(0, paused.attempts());
            assertEquals(0, paused.queueWaitMs());
            assertEquals(0, paused.completedAttempts());
        }
        try (var context = open(1)) {
            var mapper = context.getBean(TaskMapper.class);
            Task completed = finished(mapper, id);
            assertEquals(TaskStatus.SUCCEEDED, completed.status());
            assertEquals(1, completed.attempts());
            assertEquals(0, completed.retryCount());
            assertEquals(1, completed.recoveryCount());
            assertEquals(1, mapper.totals().claimCount());
            assertEquals(0, mapper.totals().retryCount());
            assertNotNull(mapper.result(id));
        }
    }
}
