package com.example.taskqueue;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/** 应用启动入口；启用队列配置绑定，队列恢复和停机由 QueueEngine 的生命周期方法负责。 */
@SpringBootApplication
@EnableConfigurationProperties(QueueProperties.class)
public class TaskQueueApplication {
    public static void main(String[] args) {
        SpringApplication.run(TaskQueueApplication.class, args);
    }
}
