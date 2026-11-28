package com.example.taskqueue;

import java.io.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import static org.junit.jupiter.api.Assertions.*;

/** 启动真实独立 JVM，在 Unix 下验证强杀与正常终止；用文件标记同步，不需要监听端口。 */
class ProcessRecoveryTest {
    @TempDir Path directory;

    @Test void forcedAndGracefulProcessExitPreserveAcceptedTasks() throws Exception {
        Process process = null;
        try {
            process = launch("seed");
            waitForFile("seed.ready", process);
            // 强杀不执行停机回写，验证数据库本身保留了任务。
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));

            process = launch("recover");
            waitForFile("recovery.verified", process);
            waitForFile("graceful.ready", process);
            long start = System.nanoTime();
            // 正常终止会触发 Spring 停机流程，确认在途任务可以退回预算。
            process.destroy();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() < 5000);

            process = launch("final");
            assertTrue(process.waitFor(15, TimeUnit.SECONDS), "Final verification timed out");
            assertEquals(0, process.exitValue(), () -> log("final"));
            assertTrue(Files.exists(directory.resolve("final.verified")), () -> log("final"));
        } finally {
            if (process != null && process.isAlive()) {
                // 测试失败时也清理子进程，避免留下占用数据库文件的后台进程。
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }
    private Process launch(String stage) throws IOException {
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", classpath, Probe.class.getName(), directory.toString(), stage)
                .redirectErrorStream(true).redirectOutput(directory.resolve(stage + ".log").toFile()).start();
    }
    private void waitForFile(String name, Process process) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!Files.exists(directory.resolve(name))) {
            if (!process.isAlive() || System.nanoTime() > deadline) {
                throw new AssertionError("Child did not create " + name + "\n" + log("seed") + log("recover"));
            }
            Thread.sleep(10);
        }
    }
    private String log(String stage) {
        try { return Files.readString(directory.resolve(stage + ".log")); }
        catch (IOException ignored) { return ""; }
    }

    public static class Probe {
        public static void main(String[] args) throws Exception {
            Path dir = Path.of(args[0]);
            String stage = args[1];
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(TaskQueueApplication.class)
                    .web(WebApplicationType.NONE).run(
                            "--spring.datasource.url=jdbc:h2:file:" + dir.resolve("tasks") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE",
                            "--queue.workers=1", "--queue.capacity=2", "--queue.max-outstanding=10",
                            "--queue.poll-ms=20", "--queue.retry-base-ms=3000", "--queue.retry-max-ms=3000",
                            "--queue.shutdown-ms=100")) {
                TaskSubmissionService service = context.getBean(TaskSubmissionService.class);
                TaskMapper mapper = context.getBean(TaskMapper.class);
                if (stage.equals("seed")) {
                    Properties ids = new Properties();
                    String retry = submit(service, "retry", 0, 1, FailureMode.TRANSIENT_SYSTEM);
                    until(() -> mapper.find(retry).status() == TaskStatus.RETRY_WAIT);
                    ids.setProperty("retry", retry);
                    String running = submit(service, "running", 1200, 0, FailureMode.NONE);
                    until(() -> mapper.find(running).status() == TaskStatus.RUNNING);
                    ids.setProperty("running", running);
                    String queued = submit(service, "queued", 10, 0, FailureMode.NONE);
                    check(mapper.find(queued).status() == TaskStatus.QUEUED, "queued fixture");
                    ids.setProperty("queued", queued);
                    write(dir, "ids.properties", ids);
                    Files.writeString(dir.resolve("seed.ready"), "ready");
                    new CountDownLatch(1).await();
                } else if (stage.equals("recover")) {
                    Properties ids = read(dir, "ids.properties");
                    for (String key : List.of("retry", "running", "queued")) {
                        String id = ids.getProperty(key);
                        until(() -> mapper.find(id).status() == TaskStatus.SUCCEEDED);
                        check(mapper.result(id) != null, "result " + key);
                    }
                    Task recovered = mapper.find(ids.getProperty("running"));
                    check(recovered.attempts() == 2 && recovered.recoveryCount() == 1, "running recovery");
                    check(mapper.find(ids.getProperty("queued")).attempts() == 1, "queued execution");
                    check(mapper.find(ids.getProperty("retry")).attempts() == 2, "retry restoration");
                    check(submit(service, "queued", 10, 0, FailureMode.NONE).equals(ids.getProperty("queued")), "persistent idempotency");
                    Files.writeString(dir.resolve("recovery.verified"), "PASS");
                    String graceful = submit(service, "graceful", 1200, 0, FailureMode.NONE);
                    until(() -> mapper.find(graceful).status() == TaskStatus.RUNNING);
                    ids.setProperty("graceful", graceful);
                    write(dir, "ids.properties", ids);
                    Files.writeString(dir.resolve("graceful.ready"), "ready");
                    new CountDownLatch(1).await();
                } else {
                    String graceful = read(dir, "ids.properties").getProperty("graceful");
                    until(() -> mapper.find(graceful).status() == TaskStatus.SUCCEEDED);
                    Task recovered = mapper.find(graceful);
                    check(recovered.attempts() == 1 && recovered.retryCount() == 0 && recovered.recoveryCount() == 1, "graceful recovery");
                    check(mapper.countOutstanding() == 0 && mapper.totals().successCount() == 4, "durable metrics");
                    Files.writeString(dir.resolve("final.verified"), "PASS");
                }
            }
        }
        private static String submit(TaskSubmissionService service, String key, long work, int failures, FailureMode mode) {
            return service.submit(new SubmitRequest(key, "ICM-PROBE", "UPLOAD", 5, work, failures, mode)).taskId();
        }
        private static void until(BooleanSupplier condition) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!condition.getAsBoolean()) {
                if (System.nanoTime() > deadline) throw new AssertionError("Child condition timed out");
                Thread.sleep(5);
            }
        }
        private static void check(boolean condition, String description) {
            if (!condition) throw new AssertionError(description);
        }
        private static Properties read(Path dir, String name) throws IOException {
            Properties properties = new Properties();
            try (var input = Files.newInputStream(dir.resolve(name))) { properties.load(input); }
            return properties;
        }
        private static void write(Path dir, String name, Properties values) throws IOException {
            Path temp = dir.resolve(name + ".tmp");
            try (var output = Files.newOutputStream(temp)) { values.store(output, "test task ids"); }
            Files.move(temp, dir.resolve(name), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
    }
}
