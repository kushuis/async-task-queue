package com.example.taskqueue;

import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * 任务表的一份不可变快照；修改状态通过 TaskStore/TaskMapper 完成，不直接修改此对象。
 * 时间戳为 Unix 毫秒，时长也以毫秒计。fingerprint 用于幂等比较，不返回给接口调用方。
 *
 * @param id 任务 ID，同一任务重试时不变
 * @param businessKey 业务幂等键，例如异常事件 ID
 * @param fingerprint 归一化输入的摘要，判断同一业务键是否对应相同参数
 * @param deviceId 设备标识
 * @param anomalyType 异常类型
 * @param priority 优先级，0～9，越大越优先
 * @param workMs 模拟 IO 等待时间
 * @param failFirstAttempts 前几次尝试固定失败，用于复现重试场景
 * @param failureMode 注入的失败类型
 * @param status 当前持久化状态
 * @param attempts 已认领的尝试数；确认的计划停机中断会退回本次计数
 * @param maxAttempts 含第一次执行的最大尝试数
 * @param nextAttemptAt 最早允许再次认领的时刻
 * @param createdAt 首次提交时间
 * @param readyAt 本轮排队开始时间；重试时取到期时间，以排除退避等待
 * @param startedAt 最近一次认领时间；计划停机退回后清空
 * @param updatedAt 最近一次状态更新时间
 * @param lastError 最近失败或恢复原因，成功后清空
 * @param errorCategory 错误或恢复分类，成功后清空
 * @param queueWaitMs 各次有效认领累计的排队耗时
 * @param processingMs 已成功记录结束的尝试累计处理耗时
 * @param completedAttempts 已记录处理耗时的尝试数，包括已记录的失败
 * @param recoveryCount 恢复次数，包含确认的计划停机恢复
 */
public record Task(String id, String businessKey, @JsonIgnore String fingerprint, String deviceId,
                   String anomalyType, int priority, long workMs, int failFirstAttempts,
                   FailureMode failureMode, TaskStatus status, int attempts, int maxAttempts,
                   long nextAttemptAt, long createdAt, long readyAt, Long startedAt, long updatedAt,
                   String lastError, String errorCategory, long queueWaitMs, long processingMs,
                   int completedAttempts, int recoveryCount) {
    // 第一次不是重试；仅安排但尚未开始的重试，以及已退回的停机尝试，不计入。
    public int retryCount() { return Math.max(0, attempts - 1); }
}
