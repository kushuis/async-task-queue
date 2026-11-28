package com.example.taskqueue;

import java.net.URI;
import java.util.EnumMap;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** HTTP 接口层：提交、查询、统计；并发与事务规则分别放在提交服务和存储层。 */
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
    /** 新任务返回 202，仅表示已持久化接收；相同请求重放返回 200，原任务进度需看返回状态。 */
    @PostMapping
    public ResponseEntity<TaskSubmissionService.Receipt> submit(@RequestBody SubmitRequest request) {
        var receipt = submissions.submit(request);
        return ResponseEntity.status(receipt.duplicate() ? 200 : 202)
                .location(URI.create("/api/tasks/" + receipt.taskId())).body(receipt);
    }
    // 结果只在成功时提供；attempts 是尝试数，单独返回 retryCount 便于调用方理解。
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
    // 补齐零值状态，避免没有失败任务时响应中完全缺少 FAILED 字段。
    @GetMapping("/stats")
    public Map<TaskStatus, Long> stats() {
        Map<TaskStatus, Long> counts = new EnumMap<>(TaskStatus.class);
        for (TaskStatus status : TaskStatus.values()) counts.put(status, 0L);
        for (var row : mapper.counts()) counts.put(row.status(), row.count());
        return counts;
    }
    // queueLength 是内存引用数，outstanding 是数据库未完成数，不能把两者当成同一指标。
    public record Metrics(int queueLength, int queueCapacity, int workers, int activeThreads,
                          long outstanding, int outstandingLimit, long successCount, long failureCount,
                          long retryCount, long recoveryCount, double averageQueueWaitMs,
                          double averageProcessingMs, boolean accepting, String dispatchError,
                          long lastDispatchAt) {}
    @GetMapping("/metrics")
    public Metrics metrics() {
        // 累计指标从数据库汇总；排队均值按认领次数计算，处理均值按已记录结束的尝试数计算。
        // 多条查询是运行时近似快照，不保证所有字段恰好来自同一数据库时点。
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
