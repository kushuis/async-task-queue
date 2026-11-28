package com.example.taskqueue;
/** QUEUED：排队；RUNNING：执行中；RETRY_WAIT：等待重试/恢复；SUCCEEDED、FAILED：终态。 */
public enum TaskStatus { QUEUED, RUNNING, RETRY_WAIT, SUCCEEDED, FAILED }
