# 笔试题验收对照

依据《Java 开发工程师笔试题-异步任务队列-v1.2.pdf》。部署到服务器是选做，本项目未部署。

| 题目要求 | 实现位置与验证 |
| --- | --- |
| 选择场景、定义任务输入输出、解释耗时与失败 | README、DESIGN；设备异常预调查，IO 等待与确定失败注入 |
| 接收、排队、处理、结果可查 | TaskController、TaskSubmissionService、QueueEngine、TaskStore |
| 入队不丢失与接收成功边界 | 事务提交后返回；文件 H2，启动与运行时孤立任务恢复 |
| 内存有界、可配置、背压 | BoundedPriorityQueue；内存32、未完成200；429与Retry-After |
| 自实现队列、不引入队列中间件 | TreeSet + ReentrantLock + Condition；固定消费者池 |
| 优先级 | 数值越高越优先；队列满时替换最低优先级引用，磁盘记录保留 |
| 快速返回任务 ID、重复提交规则 | 提交不等待执行；同键同输入返回原 ID，不同输入409 |
| 自身失败与系统异常分类 | BUSINESS / TRANSIENT_SYSTEM / PERMANENT_SYSTEM / UNEXPECTED_SYSTEM / SYSTEM_RECOVERY / GRACEFUL_SHUTDOWN |
| 次数上限、退避、死信/失败与原因 | 同一条任务，指数退避加抖动，最多3次，FAILED含原因 |
| 重试不得无限放大压力 | 同一ID和容量名额，持久化到期时间，不创建无限延迟任务 |
| 状态、结果、失败原因、重试次数 | GET /api/tasks/{id}、/{id}/result |
| 按状态计数 | /api/tasks/stats 返回五种状态 |
| 优雅停机与重启恢复 | SmartLifecycle，停止接收、限时等待、中断、恢复；已持久化引用无需临停回写 |
| 队列长度/容量、活跃线程、累计计数、平均耗时 | /api/tasks/metrics；口径见 DESIGN |
| Java17+、Spring、H2文件、JPA或MyBatis | Java17字节码，Spring Boot，MyBatis，H2文件模式 |
| DDL随项目提供、启动自动建表 | src/main/resources/schema.sql；spring.sql.init.mode=always |
| 任务状态表与结果表分离 | tasks、task_results；成功更新与结果写入同事务 |
| AI作答及关键对话 | docs/AI_CONVERSATION.md，保留实际对话摘录及设计记录 |
| 迭代Git提交记录 | 项目内 .git，git log --oneline --reverse |
| 单元测试与并发测试（加分） | 有界优先级、并发容量、去重、重试、事务回滚、文件重开、真实JVM退出恢复 |
| 完整可运行项目/仓库或压缩包 | Maven Wrapper、启动说明；package_submission.py 包含Git历史，排除编译文件与运行日志 |
