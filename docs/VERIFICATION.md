# 验证记录

验证日期：2026-11-28（局部修复后重新验证）。环境：macOS arm64、Microsoft OpenJDK 21.0.12；编译目标 Java 17，class major version 61。通过 Maven Wrapper 使用本机现有依赖缓存离线构建；没有安装或修改全局 Maven。

## 自动化结果

最终运行结果：**26 项测试，0 失败，0 错误，0 跳过，BUILD SUCCESS**。

| 测试类 | 数量 | 覆盖 |
| --- | ---: | --- |
| BoundedPriorityQueueTest | 4 | 硬容量、优先级、去重、同优先级时间顺序、替换、关闭唤醒、多生产者/消费者 |
| QueueIntegrationTest | 12 | 完整链路、指标、重试、重试耗尽、永久失败、退避、幂等、并发容量、并发重复提交、事务回滚、停机、积压排空、SQL优先级、HTTP状态码（部分合并于同一测试方法） |
| FileRecoveryTest | 1 | 同一真实H2文件关闭重开，QUEUED/RUNNING恢复、结果保留、尝试耗尽恢复为FAILED |
| ProcessRecoveryTest | 1 | 三个独立JVM、真实强制进程退出与正常终止、重启后恢复、幂等、结果和持久化计数 |
| RetryPolicyTest | 4 | 指数退避和抖动上下限、配置校验、请求归一化与指纹、空值和控制字符校验 |
| WorkerRecoveryTest | 4 | 工作中及空闲时意外中断后继续消费、未知执行异常原因持久化、单次预算任务正常停机后恢复及统计 |

标准复现命令：

```bash
./mvnw test
```

本次离线执行时另指定了临时 Maven settings，用于识别本机缓存中已有依赖的仓库标识；项目没有绑定私人仓库，常规联网环境使用上述标准命令。

## 真实进程恢复

ProcessRecoveryTest 不依赖监听端口，独立启动实际 Spring 应用，通过临时文件标记同步：

1. 第一个 JVM：提交一个进入 RETRY_WAIT 的任务、一个正在 RUNNING 的任务、一个 QUEUED 的任务。父测试调用 `destroyForcibly`，在本次 macOS 环境对应强杀。
2. 第二个 JVM：打开同一 H2 文件，验证三个任务均成功；RUNNING 任务 attempts=2、recoveryCount=1；QUEUED 任务只执行一次；重试任务继续剩余次数；相同业务键返回原 ID。随后再提交在途任务。
3. 父测试调用 `destroy`，在本次环境触发正常终止信号，验证限时退出。
4. 第三个 JVM：重开数据库，验证被正常停机中断的任务恢复并成功；确认该次停机不消耗尝试预算，最终 attempts=1、retryCount=0，四个结果保留、积压归零。

这些进程使用测试入口启动相同生产配置与组件，不通过修改生产接口暴露测试后门。

## 打包与启动

`package` 已成功生成 Spring Boot 可执行 JAR。另通过 `java -jar`、`web-application-type=none` 启动验证：创建真实 H2 文件、启动队列消费者、正常终止后工作线程退出，Hikari 数据源关闭。字节码检查为 major version 61（Java 17）。

## 环境限制

本次执行环境不允许绑定本地监听端口：尝试真实 HTTP 验收脚本时，端口绑定返回 `Operation not permitted`。因此未声称通过可监听端口的完整 HTTP + JAR 验收；Controller 的请求、响应、状态码和错误头通过 MockMvc 测试，实际 JVM 退出和文件持久化通过独立子进程测试。

已提供 `scripts/verify_process_recovery.py`，可在允许监听本地端口的开发机运行真正的 HTTP + JAR + SIGKILL/SIGTERM 验收。未在本次环境验证服务器部署、突然断电或永久磁盘故障。

## 交付检查

源码、自动建表DDL、Maven Wrapper、测试、设计说明、需求对照、AI关键对话和真实Git提交历史均在项目内。打包脚本排除 target、data、运行日志、IDE文件及Git reflog，保留Git对象和分支提交记录。

## 本次修复范围

4 个生产源文件局部调整，无 DDL 或表结构迁移。新增 5 项回归测试，并更新原有停机恢复断言：

- 工作中/空闲时意外中断后保留消费循环；工作中断使用原重试预算。
- 未分类处理器异常记录异常类和消息，按不可恢复执行错误失败；数据库结果提交失败仍按结果不确定恢复。
- 原消费者在确认正常停机中断后原子写回任务并退回本次尝试和排队耗时；该事务失败则保留原崩溃恢复边界。
- 文本先归一化再校验，空键或控制字符不再入库。

## 中文注释版本验证

2026-11-28 将自有源码、测试及脚本中的英文注释改为中文，补充任务字段、并发保护、事务边界与恢复流程说明，README 增加源码阅读顺序。

核对 22 个 Java 文件的非注释内容与修改前完全一致；SQL 和 YAML 的有效内容不变，Python 去除说明文档后的语法树不变。重新执行测试及打包：26 项测试全部通过，可执行 JAR 构建成功。第三方 Maven Wrapper 许可说明保持原文。
