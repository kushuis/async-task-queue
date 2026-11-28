package com.example.taskqueue;

import java.util.List;
import org.apache.ibatis.annotations.*;

/** MyBatis 持久化接口。重点看更新语句的 WHERE 条件：状态和尝试次数共同校验执行权。 */
@Mapper
public interface TaskMapper {
    @Select("SELECT * FROM tasks WHERE id=#{id}")
    Task find(String id);

    @Select("SELECT * FROM tasks WHERE business_key=#{key}")
    Task findByBusinessKey(String key);

    @Insert("""
        INSERT INTO tasks(id,business_key,fingerprint,device_id,anomaly_type,priority,work_ms,
          fail_first_attempts,failure_mode,status,attempts,max_attempts,next_attempt_at,created_at,
          ready_at,updated_at)
        VALUES(#{id},#{businessKey},#{fingerprint},#{deviceId},#{anomalyType},#{priority},#{workMs},
          #{failFirstAttempts},#{failureMode},#{status},0,#{maxAttempts},#{nextAttemptAt},#{createdAt},
          #{readyAt},#{updatedAt})
        """)
    void insert(Task task);

    // 已成功/失败的历史记录不计入积压容量；等待重试的任务仍计入。
    @Select("SELECT COUNT(*) FROM tasks WHERE status IN ('QUEUED','RUNNING','RETRY_WAIT')")
    long countOutstanding();

    // 只调度已到期任务：优先级降序，创建时间升序；LIMIT 限制每轮读取量。
    @Select("""
        SELECT * FROM tasks WHERE status IN ('QUEUED','RETRY_WAIT') AND next_attempt_at<=#{now}
        ORDER BY priority DESC, created_at, id LIMIT #{limit}
        """)
    List<Task> findReady(@Param("now") long now, @Param("limit") int limit);

    // 用单条条件 UPDATE 实现数据库认领：返回 1 才取得执行权；返回 0 说明引用已失效。
    // 等待时长从 ready_at 算起，重试的退避阶段不计入排队时长。
    @Update("""
        UPDATE tasks SET status='RUNNING', attempts=attempts+1, started_at=#{now}, updated_at=#{now},
          queue_wait_ms=queue_wait_ms+GREATEST(0,#{now}-ready_at)
        WHERE id=#{id} AND status IN ('QUEUED','RETRY_WAIT') AND next_attempt_at<=#{now}
          AND attempts<max_attempts
        """)
    int claim(@Param("id") String id, @Param("now") long now);

    @Insert("INSERT INTO task_results(task_id,content,completed_at) VALUES(#{id},#{content},#{now})")
    void insertResult(@Param("id") String id, @Param("content") String content, @Param("now") long now);

    @Select("SELECT content FROM task_results WHERE task_id=#{id}")
    String result(String id);

    // 除状态外还比较 attempts，避免旧尝试的迟到更新覆盖新尝试；事务由 TaskStore 负责。
    @Update("""
        UPDATE tasks SET status='SUCCEEDED', updated_at=#{now}, last_error=NULL, error_category=NULL,
          processing_ms=processing_ms+#{duration}, completed_attempts=completed_attempts+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt}
        """)
    int succeed(@Param("id") String id, @Param("attempt") int attempt,
                @Param("duration") long duration, @Param("now") long now);

    // 失败或等待重试都更新原记录；不额外插入新任务，不放大容量压力。
    @Update("""
        UPDATE tasks SET status=#{status}, updated_at=#{now}, next_attempt_at=#{next}, ready_at=#{next},
          last_error=#{reason}, error_category=#{category}, processing_ms=processing_ms+#{duration},
          completed_attempts=completed_attempts+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt}
        """)
    int fail(@Param("id") String id, @Param("attempt") int attempt, @Param("status") TaskStatus status,
             @Param("reason") String reason, @Param("category") String category,
             @Param("duration") long duration, @Param("now") long now, @Param("next") long next);

    @Select("SELECT * FROM tasks WHERE status='RUNNING'")
    List<Task> findRunning();

    // 结果不确定的恢复仍受次数上限限制；最后一次尝试遗留的 RUNNING 会进入 FAILED。
    @Update("""
        UPDATE tasks SET status=CASE WHEN attempts>=max_attempts THEN 'FAILED' ELSE 'RETRY_WAIT' END,
          next_attempt_at=#{next}, ready_at=#{next}, updated_at=#{now},
          last_error='Execution interrupted or outcome not committed; recovered for at-least-once execution',
          error_category='SYSTEM_RECOVERY', recovery_count=recovery_count+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt}
        """)
    int recover(@Param("id") String id, @Param("attempt") int attempt,
                @Param("now") long now, @Param("next") long next);

    // 正常停机中断：退回本次认领及其排队统计，但保留之前的尝试和耗时。
    // 只能在原消费者确定停止本次执行后使用，否则退回次数可能让旧执行与新执行混淆。
    @Update("""
        UPDATE tasks SET status='RETRY_WAIT', attempts=attempts-1,
          queue_wait_ms=GREATEST(0,queue_wait_ms-GREATEST(0,started_at-ready_at)),
          next_attempt_at=#{now}, ready_at=#{now}, started_at=NULL, updated_at=#{now},
          last_error='Execution paused for graceful shutdown; resume without charging an attempt',
          error_category='GRACEFUL_SHUTDOWN', recovery_count=recovery_count+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt} AND attempts>0
        """)
    int requeueAfterShutdown(@Param("id") String id, @Param("attempt") int attempt, @Param("now") long now);

    record StatusCount(TaskStatus status, long count) {}
    @Select("SELECT status, COUNT(*) AS count FROM tasks GROUP BY status")
    List<StatusCount> counts();

    // 从任务表汇总的累计口径，重启仍可查询；计划停机已退回的尝试不计入 claimCount。
    record Totals(long successCount, long failureCount, long retryCount, long recoveryCount,
                  long claimCount, long completedAttempts, long queueWaitMs, long processingMs) {}
    @Select("""
        SELECT COALESCE(SUM(CASE WHEN status='SUCCEEDED' THEN 1 ELSE 0 END),0) AS success_count,
          COALESCE(SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END),0) AS failure_count,
          COALESCE(SUM(GREATEST(attempts-1,0)),0) AS retry_count,
          COALESCE(SUM(recovery_count),0) AS recovery_count,
          COALESCE(SUM(attempts),0) AS claim_count,
          COALESCE(SUM(completed_attempts),0) AS completed_attempts,
          COALESCE(SUM(queue_wait_ms),0) AS queue_wait_ms,
          COALESCE(SUM(processing_ms),0) AS processing_ms FROM tasks
        """)
    Totals totals();
}
