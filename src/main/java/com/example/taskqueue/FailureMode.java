package com.example.taskqueue;
/** 故障注入类型：无故障、业务暂时失败、可恢复系统故障、不可恢复系统故障。 */
public enum FailureMode { NONE, BUSINESS, TRANSIENT_SYSTEM, PERMANENT_SYSTEM }
