CREATE TABLE IF NOT EXISTS tasks (
    id VARCHAR(36) PRIMARY KEY,
    business_key VARCHAR(128) NOT NULL UNIQUE,
    fingerprint VARCHAR(64) NOT NULL,
    device_id VARCHAR(64) NOT NULL,
    anomaly_type VARCHAR(64) NOT NULL,
    priority INT NOT NULL CHECK (priority BETWEEN 0 AND 9),
    work_ms BIGINT NOT NULL,
    fail_first_attempts INT NOT NULL,
    failure_mode VARCHAR(32) NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('QUEUED','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL,
    next_attempt_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    ready_at BIGINT NOT NULL,
    started_at BIGINT,
    updated_at BIGINT NOT NULL,
    last_error VARCHAR(2000),
    error_category VARCHAR(40),
    queue_wait_ms BIGINT NOT NULL DEFAULT 0,
    processing_ms BIGINT NOT NULL DEFAULT 0,
    completed_attempts INT NOT NULL DEFAULT 0,
    recovery_count INT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_tasks_ready ON tasks(status, next_attempt_at, priority DESC, created_at);
CREATE TABLE IF NOT EXISTS task_results (
    task_id VARCHAR(36) PRIMARY KEY REFERENCES tasks(id),
    content CLOB NOT NULL,
    completed_at BIGINT NOT NULL
);
-- 同步只在一个事务内插入结果并更新 SUCCEEDED，避免“成功但结果丢失”。
