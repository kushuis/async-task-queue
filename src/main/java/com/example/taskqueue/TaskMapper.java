package com.example.taskqueue;

import java.util.List;
import org.apache.ibatis.annotations.*;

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

    @Select("SELECT COUNT(*) FROM tasks WHERE status IN ('QUEUED','RUNNING','RETRY_WAIT')")
    long countOutstanding();

    @Select("""
        SELECT * FROM tasks WHERE status IN ('QUEUED','RETRY_WAIT') AND next_attempt_at<=#{now}
        ORDER BY priority DESC, created_at, id LIMIT #{limit}
        """)
    List<Task> findReady(@Param("now") long now, @Param("limit") int limit);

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

    @Update("""
        UPDATE tasks SET status='SUCCEEDED', updated_at=#{now}, last_error=NULL, error_category=NULL,
          processing_ms=processing_ms+#{duration}, completed_attempts=completed_attempts+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt}
        """)
    int succeed(@Param("id") String id, @Param("attempt") int attempt,
                @Param("duration") long duration, @Param("now") long now);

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

    @Update("""
        UPDATE tasks SET status=CASE WHEN attempts>=max_attempts THEN 'FAILED' ELSE 'RETRY_WAIT' END,
          next_attempt_at=#{next}, ready_at=#{next}, updated_at=#{now},
          last_error='Execution interrupted or outcome not committed; recovered for at-least-once execution',
          error_category='SYSTEM_RECOVERY', recovery_count=recovery_count+1
        WHERE id=#{id} AND status='RUNNING' AND attempts=#{attempt}
        """)
    int recover(@Param("id") String id, @Param("attempt") int attempt,
                @Param("now") long now, @Param("next") long next);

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
