-- 任务表是唯一事实来源；内存队列只保存这些任务的调度引用。
CREATE TABLE IF NOT EXISTS tasks (
    id VARCHAR(36) PRIMARY KEY, -- 任务唯一 ID，重试时保持不变
    business_key VARCHAR(128) NOT NULL UNIQUE, -- 业务幂等键，唯一索引作为最终约束
    fingerprint VARCHAR(64) NOT NULL, -- 输入摘要，识别同键不同参数的冲突
    device_id VARCHAR(64) NOT NULL,
    anomaly_type VARCHAR(64) NOT NULL,
    priority INT NOT NULL CHECK (priority BETWEEN 0 AND 9), -- 优先级越大越靠前
    work_ms BIGINT NOT NULL,
    fail_first_attempts INT NOT NULL,
    failure_mode VARCHAR(32) NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('QUEUED','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED')),
    attempts INT NOT NULL DEFAULT 0, -- 已认领尝试数，确认的停机中断可以退回
    max_attempts INT NOT NULL, -- 尝试预算，含首次执行
    next_attempt_at BIGINT NOT NULL, -- 下次可认领时刻，控制持久化退避
    created_at BIGINT NOT NULL,
    ready_at BIGINT NOT NULL, -- 本轮排队起点，重试时取退避到期时间
    started_at BIGINT, -- 最近认领时刻，便于撤销停机尝试的排队统计
    updated_at BIGINT NOT NULL,
    last_error VARCHAR(2000),
    error_category VARCHAR(40),
    queue_wait_ms BIGINT NOT NULL DEFAULT 0, -- 有效认领累计排队耗时
    processing_ms BIGINT NOT NULL DEFAULT 0, -- 已记录结束的尝试累计处理耗时
    completed_attempts INT NOT NULL DEFAULT 0, -- 处理平均耗时的分母，包含已记录失败 -- 已认领尝试数，确认的停机中断可以退回
    recovery_count INT NOT NULL DEFAULT 0 -- 恢复次数，包含正常停机恢复
);
-- 支持按状态和到期时间筛选；实际调度优先级还由查询的 ORDER BY 决定。
CREATE INDEX IF NOT EXISTS idx_tasks_ready ON tasks(status, next_attempt_at, priority DESC, created_at);
-- 结果单独保存；task_id 主键限制每个任务至多一条已提交结果。
CREATE TABLE IF NOT EXISTS task_results (
    task_id VARCHAR(36) PRIMARY KEY REFERENCES tasks(id),
    content CLOB NOT NULL,
    completed_at BIGINT NOT NULL
);
-- 同步只在一个事务内插入结果并更新 SUCCEEDED，避免“成功但结果丢失”。
