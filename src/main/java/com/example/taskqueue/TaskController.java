package com.example.taskqueue;

import java.net.URI;
import java.util.EnumMap;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/tasks")
public class TaskController {
    private final TaskSubmissionService submissions;
    private final TaskMapper mapper;
    private final QueueEngine engine;
    private final QueueProperties config;
    public TaskController(TaskSubmissionService submissions, TaskMapper mapper, QueueEngine engine, QueueProperties config) {
        this.submissions = submissions;
        this.mapper = mapper;
        this.engine = engine;
        this.config = config;
    }
    @PostMapping
    public ResponseEntity<TaskSubmissionService.Receipt> submit(@RequestBody SubmitRequest request) {
        var receipt = submissions.submit(request);
        return ResponseEntity.status(receipt.duplicate() ? 200 : 202)
                .location(URI.create("/api/tasks/" + receipt.taskId())).body(receipt);
    }
    public record TaskView(Task task, int retryCount, String result) {}
    @GetMapping("/{id}")
    public TaskView find(@PathVariable String id) {
        Task task = require(id);
        return new TaskView(task, task.retryCount(), task.status() == TaskStatus.SUCCEEDED ? mapper.result(id) : null);
    }
    public record Result(String taskId, String content) {}
    @GetMapping("/{id}/result")
    public Result result(@PathVariable String id) {
        Task task = require(id);
        if (task.status() != TaskStatus.SUCCEEDED) {
            throw new ApiException(409, "RESULT_NOT_READY", "Task status is " + task.status());
        }
        return new Result(id, mapper.result(id));
    }
    @GetMapping("/stats")
    public Map<TaskStatus, Long> stats() {
        Map<TaskStatus, Long> counts = new EnumMap<>(TaskStatus.class);
        for (TaskStatus status : TaskStatus.values()) counts.put(status, 0L);
        for (var row : mapper.counts()) counts.put(row.status(), row.count());
        return counts;
    }
    public record Metrics(int queueLength, int queueCapacity, int workers, int activeThreads,
                          long outstanding, int outstandingLimit, long successCount, long failureCount,
                          long retryCount, long recoveryCount, double averageQueueWaitMs,
                          double averageProcessingMs, boolean accepting, String dispatchError,
                          long lastDispatchAt) {}
    @GetMapping("/metrics")
    public Metrics metrics() {
        var totals = mapper.totals();
        return new Metrics(engine.queueSize(), config.capacity(), config.workers(), engine.activeWorkerCount(),
                mapper.countOutstanding(), config.maxOutstanding(), totals.successCount(), totals.failureCount(),
                totals.retryCount(), totals.recoveryCount(),
                average(totals.queueWaitMs(), totals.claimCount()),
                average(totals.processingMs(), totals.completedAttempts()), submissions.isAccepting(),
                engine.dispatchError(), engine.lastDispatchAt());
    }
    private Task require(String id) {
        Task task = mapper.find(id);
        if (task == null) throw new ApiException(404, "TASK_NOT_FOUND", "No task with this ID");
        return task;
    }
    private static double average(long sum, long count) { return count == 0 ? 0 : (double) sum / count; }
}
