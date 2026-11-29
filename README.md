# 设备异常预调查异步任务队列

以 ICM/ICD 远程监测平台中的“设备上传异常预调查”为场景，实现接收、持久化、优先级排队、处理、重试和结果查询。任务只模拟日志查询及模型等待，不实际连接设备、模型或医疗服务。

技术：Java 17+、Spring Boot 3.4.3、MyBatis 3.0.4、H2 文件模式、JDK `ReentrantLock` / `Condition` / `TreeSet` / `ThreadPoolExecutor`。无消息队列中间件。

## 建议阅读顺序

源码已补充中文注释，建议先沿着一次任务的完整链路阅读，再看故障测试。

| 顺序 | 文件 | 重点理解 |
| --- | --- | --- |
| 1 | [Task](src/main/java/com/example/taskqueue/Task.java)、[SubmitRequest](src/main/java/com/example/taskqueue/SubmitRequest.java) | 任务字段、尝试次数、排队时间、业务键与输入摘要 |
| 2 | [TaskController](src/main/java/com/example/taskqueue/TaskController.java)、[TaskSubmissionService](src/main/java/com/example/taskqueue/TaskSubmissionService.java) | 提交入口、幂等、准入锁、429 背压、接收成功边界 |
| 3 | [QueueEngine](src/main/java/com/example/taskqueue/QueueEngine.java) | 按 start → dispatch → consume → stop 阅读启动、调度、执行及停机 |
| 4 | [BoundedPriorityQueue](src/main/java/com/example/taskqueue/BoundedPriorityQueue.java) | 排序、硬容量、锁、条件变量和替换引用 |
| 5 | [TaskStore](src/main/java/com/example/taskqueue/TaskStore.java)、[TaskMapper](src/main/java/com/example/taskqueue/TaskMapper.java) | 事务原子性、条件认领、旧尝试保护与停机退回 |
| 6 | [RetryPolicy](src/main/java/com/example/taskqueue/RetryPolicy.java)、[SimulatedInvestigator](src/main/java/com/example/taskqueue/SimulatedInvestigator.java) | 失败分类、指数退避、抖动和模拟耗时 |
| 7 | [QueueIntegrationTest](src/test/java/com/example/taskqueue/QueueIntegrationTest.java)、[WorkerRecoveryTest](src/test/java/com/example/taskqueue/WorkerRecoveryTest.java)、[ProcessRecoveryTest](src/test/java/com/example/taskqueue/ProcessRecoveryTest.java) | 对照具体故障看断言，理解代码如何证明并发、事务与恢复行为 |

## 快速启动

需要 JDK 17 或以上。首次运行 Maven Wrapper 需要网络下载 Maven 和依赖；无需预装 Maven。

```bash
cd /Users/kushui/code/work/async-task-queue
./mvnw clean test package
java -jar target/async-task-queue-1.0.0.jar
```

Windows 使用 `mvnw.cmd clean test package`。复制到其他路径后，在项目根目录执行即可。默认监听 `8080`，数据库位于当前工作目录的 `data/tasks.mv.db`，重启保留任务与结果。请始终在相同工作目录启动，或通过 `TASK_DB_PATH` 指定固定绝对路径。不要同时运行两个实例访问同一个数据库文件。

也可以运行 `./mvnw spring-boot:run`。使用 `Ctrl+C` 或 `kill -TERM <pid>` 正常停机。

## 提交和查询

```bash
curl -i -X POST http://localhost:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -d '{"businessKey":"upload-event-001","deviceId":"ICM-001","anomalyType":"UPLOAD_INTERRUPTED","priority":8,"workMs":500,"failFirstAttempts":1,"failureMode":"TRANSIENT_SYSTEM"}'
```

首次成功返回 HTTP `202`：

```json
{"taskId":"生成的 UUID","status":"QUEUED","duplicate":false}
```

将返回的 UUID 替换到下面的 `TASK_ID`：

```bash
curl http://localhost:8080/api/tasks/TASK_ID
curl http://localhost:8080/api/tasks/TASK_ID/result
curl http://localhost:8080/api/tasks/stats
curl http://localhost:8080/api/tasks/metrics
```

任务查询包含 `task`、`retryCount`、`result`。`task` 包含状态、尝试次数、下一次执行时间、错误分类、失败原因、累计排队和处理耗时。时间戳均为 Unix 毫秒，时长单位为毫秒。

| 接口 | 作用 |
| --- | --- |
| `POST /api/tasks` | 持久化提交；新任务 202，相同请求重放 200 |
| `GET /api/tasks/{id}` | 状态、原因、次数与已完成结果 |
| `GET /api/tasks/{id}/result` | 成功结果；未成功 409 |
| `GET /api/tasks/stats` | 五种状态计数，含零值 |
| `GET /api/tasks/metrics` | 队列、线程、积压、累计成功/失败/重试、平均耗时 |

| 字段 | 约束与含义 |
| --- | --- |
| `businessKey` | 必填，最多 128 字符；建议使用“异常事件 ID” |
| `deviceId` / `anomalyType` | 必填，各最多 64 字符 |
| `priority` | 0–9，越大越优先；默认 0 |
| `workMs` | 模拟 IO 耗时 0–60000 毫秒；默认 0 |
| `failFirstAttempts` | 前 N 次执行必失败，0–20；默认 0 |
| `failureMode` | `NONE`、`BUSINESS`、`TRANSIENT_SYSTEM`、`PERMANENT_SYSTEM`；默认 `NONE` |

`NONE` 必须对应 `failFirstAttempts=0`；其他模式必须大于 0。注入失败采用确定规则，便于复现实验，而非不可重复的随机概率。

- 相同业务键、相同归一化输入：返回同一任务 ID，完成后以及重启后也有效。
- 相同业务键、不同输入（包括优先级）：409。新一轮调查应使用新的业务键。
- 未完成任务总量达到上限：429；提交锁繁忙先最多等待 500 毫秒，超时仍未获得锁再返回 429，带 `Retry-After: 1`。
- 正在停机、准入等待被中断或数据库不可用：503；数据库异常可能发生在提交结果不明确的时刻，客户端仍用原业务键重试。
- 校验失败：400；ID 不存在：404。重放请求在容量判断之前处理，因此积压满时仍可查询已有任务 ID。

## 设计摘要

数据库是任务的唯一事实来源；提交事务成功后才返回接收成功。内存只保存有限数量的任务引用，任务在内存被替换、进程退出或发生重启，都可依据持久化状态恢复。

```mermaid
flowchart TD
    A[提交与幂等检查] --> B[H2 事务持久化]
    B --> C[返回任务 ID]
    B --> D[轮询到期任务]
    D --> E[有界优先级队列]
    E --> F[工作线程条件认领]
    F --> G{执行结果}
    G --> H[同事务保存结果与成功状态]
    G --> I[持久化退避或失败状态]
    I --> D
```

默认 4 个工作线程、32 个内存引用、200 个未完成任务。重试仍占原任务的一份名额，不额外创建任务，不建立无界延迟队列。详见 [设计说明](docs/DESIGN.md)。

本实现面向**单进程、单个 H2 文件**。提供“至少一次执行”和可查询的终态，不能把外部模型调用或其他外部副作用变成恰好一次。硬盘损坏、机器丢盘及突然断电不属于已验证保证。详见持久化边界与故障窗口说明。

## 配置

通过 `--queue.workers=8` 等 Spring Boot 参数覆盖：

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `queue.workers` | 4 | 固定工作线程数 |
| `queue.capacity` | 32 | 内存队列最大引用数 |
| `queue.max-outstanding` | 200 | QUEUED + RUNNING + RETRY_WAIT 上限 |
| `queue.max-attempts` | 3 | 含第一次的最大尝试次数；确认的正常停机中断不消耗预算 |
| `queue.poll-ms` | 100 | 扫描到期任务和孤立 RUNNING 的间隔 |
| `queue.retry-base-ms` | 500 | 初始退避上限 |
| `queue.retry-max-ms` | 10000 | 指数退避硬上限 |
| `queue.shutdown-ms` | 5000 | 在途任务的正常等待预算 |

停止后再允许最多 1 秒协作中断收敛、最多 1 秒等待调度线程，随后执行短数据库恢复事务；不宣称任意失去响应的外部 SDK 都能被安全强停。当前模拟器使用可中断 `sleep`，已通过限时停机测试。

正常停机中断的任务在原消费者退出前写回待执行状态，并退回本次尝试及排队统计；若该事务未成功提交，则重启按崩溃恢复规则处理。意外中断会按预算重试并保留消费循环，未知执行异常保存真实原因后直接失败。

数据源连接池默认 8；参数非法时启动失败。`PORT` 可改端口，`TASK_DB_PATH` 可改文件路径，`TASK_DB_PASSWORD` 可改数据库密码。更改密码时应使用新数据库或先完成数据库密码迁移。

## 验证与交付

```bash
# 单元、并发、MockMvc、文件数据库重开和真实 JVM 强杀/正常停机恢复
./mvnw test

# 额外的真实 HTTP + 可执行 JAR + SIGKILL/SIGTERM 测试（需要本机可监听端口）
./mvnw -DskipTests package
python3 scripts/verify_process_recovery.py

# 生成源码提交包，包含 Git 历史，不含 target、运行数据库和日志
python3 scripts/package_submission.py

git log --oneline --reverse
```

HTTP 验证脚本需要 Python 3，使用临时 H2 文件及空闲本地端口，结束后清理子进程与临时数据。默认 JUnit 的子进程恢复测试通过文件标记同步，无需监听端口；强杀与正常停机的信号行为主要针对 Linux/macOS。

- [设计说明与故障窗口](docs/DESIGN.md)
- [需求验收对照表](docs/REQUIREMENTS.md)
- [AI 关键对话与协作记录](docs/AI_CONVERSATION.md)
- [本次验证记录](docs/VERIFICATION.md)

部署到个人服务器为可选加分项，本次交付本地完整项目，没有外部部署。
