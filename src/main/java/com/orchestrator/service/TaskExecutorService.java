package com.orchestrator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.kafka.producer.KafkaProducerService;
import com.orchestrator.model.dto.TaskEvent;
import com.orchestrator.model.dto.TaskResultEvent;
import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.redis.RedisService;
import com.orchestrator.repository.TaskExecutionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaskExecutorService {

    private final KafkaProducerService kafkaProducerService;
    private final RedisService redisService;
    private final TaskExecutionRepository taskExecutionRepository;
    private final ObjectMapper objectMapper;

    private static final String WORKER_ID = "worker-" + UUID.randomUUID().toString().substring(0, 8);

    @Async("taskExecutorPool")
    public void executeTask(TaskEvent taskEvent) {
        UUID taskExecutionId = taskEvent.getTaskExecutionId();

        if (!redisService.acquireTaskLock(taskExecutionId, WORKER_ID, taskEvent.getTimeoutMs() / 1000 + 60)) {
            log.warn("Could not acquire lock for task: {}", taskExecutionId);
            return;
        }

        taskExecutionRepository.findById(taskExecutionId).ifPresent(te -> {
            te.setStatus(TaskStatus.RUNNING);
            te.setStartedAt(LocalDateTime.now());
            te.setWorkerId(WORKER_ID);
            taskExecutionRepository.save(te);
        });

        log.info("Executing task: type={}, taskExecId={}", taskEvent.getTaskType(), taskExecutionId);
        long startTime = System.currentTimeMillis();

        try {
            String result = switch (taskEvent.getTaskType()) {
                case HTTP_REQUEST -> executeHttpRequest(taskEvent);
                case KAFKA_PUBLISH -> executeKafkaPublish(taskEvent);
                case DATABASE_QUERY -> executeDatabaseQuery(taskEvent);
                case SCRIPT_EXECUTION -> executeScript(taskEvent);
                case EMAIL_NOTIFICATION -> executeEmailNotification(taskEvent);
                case WAIT -> executeWait(taskEvent);
                case CONDITIONAL -> executeConditional(taskEvent);
                default -> "{}";
            };

            long duration = System.currentTimeMillis() - startTime;
            publishSuccessResult(taskEvent, result, duration);

        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error("Task execution failed: taskExecId={}", taskExecutionId, e);
            publishFailureResult(taskEvent, e, duration);
        }
    }

    private String executeHttpRequest(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        String url = (String) config.get("url");
        String method = (String) config.getOrDefault("method", "GET");
        String body = (String) config.get("body");

        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(taskEvent.getTimeoutMs()))
                .build();

        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofMillis(taskEvent.getTimeoutMs()));

        if ("POST".equalsIgnoreCase(method) && body != null) {
            requestBuilder.POST(HttpRequest.BodyPublishers.ofString(body));
            requestBuilder.header("Content-Type", "application/json");
        } else {
            requestBuilder.GET();
        }

        HttpResponse<String> response = client.send(requestBuilder.build(),
                HttpResponse.BodyHandlers.ofString());

        return objectMapper.writeValueAsString(Map.of(
                "statusCode", response.statusCode(),
                "body", response.body()
        ));
    }

    private String executeKafkaPublish(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        String topic = (String) config.get("topic");
        String message = (String) config.get("message");

        kafkaProducerService.publishWorkflowEvent(topic, message);
        return objectMapper.writeValueAsString(Map.of("published", true, "topic", topic));
    }

    private String executeDatabaseQuery(TaskEvent taskEvent) throws Exception {
        log.info("Database query task executed (simulation): taskExecId={}", taskEvent.getTaskExecutionId());
        Thread.sleep(100);
        return objectMapper.writeValueAsString(Map.of("rowsAffected", 1, "status", "success"));
    }

    private String executeScript(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        String script = (String) config.getOrDefault("script", "echo 'hello'");
        log.info("Script task executed (simulation): {}", script);
        Thread.sleep(200);
        return objectMapper.writeValueAsString(Map.of("exitCode", 0, "output", "Script executed successfully"));
    }

    private String executeEmailNotification(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        String recipient = (String) config.get("recipient");
        String subject = (String) config.get("subject");
        log.info("Email notification sent (simulation): to={}, subject={}", recipient, subject);
        return objectMapper.writeValueAsString(Map.of("sent", true, "recipient", recipient));
    }

    private String executeWait(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        long waitMs = ((Number) config.getOrDefault("waitMs", 1000)).longValue();
        Thread.sleep(Math.min(waitMs, taskEvent.getTimeoutMs()));
        return objectMapper.writeValueAsString(Map.of("waited", waitMs));
    }

    private String executeConditional(TaskEvent taskEvent) throws Exception {
        Map<?, ?> config = objectMapper.readValue(taskEvent.getTaskConfig(), Map.class);
        boolean condition = Boolean.parseBoolean(String.valueOf(config.getOrDefault("condition", "true")));
        return objectMapper.writeValueAsString(Map.of("conditionResult", condition));
    }

    private void publishSuccessResult(TaskEvent taskEvent, String outputData, long duration) {
        TaskResultEvent resultEvent = TaskResultEvent.builder()
                .taskExecutionId(taskEvent.getTaskExecutionId())
                .executionId(taskEvent.getExecutionId())
                .workflowId(taskEvent.getWorkflowId())
                .taskId(taskEvent.getTaskId())
                .status(TaskStatus.COMPLETED)
                .outputData(outputData)
                .workerId(WORKER_ID)
                .completedAt(LocalDateTime.now())
                .durationMs(duration)
                .build();

        kafkaProducerService.publishTaskResultEvent(resultEvent);
    }

    private void publishFailureResult(TaskEvent taskEvent, Exception exception, long duration) {
        TaskResultEvent resultEvent = TaskResultEvent.builder()
                .taskExecutionId(taskEvent.getTaskExecutionId())
                .executionId(taskEvent.getExecutionId())
                .workflowId(taskEvent.getWorkflowId())
                .taskId(taskEvent.getTaskId())
                .status(TaskStatus.FAILED)
                .errorMessage(exception.getMessage())
                .stackTrace(getStackTrace(exception))
                .workerId(WORKER_ID)
                .completedAt(LocalDateTime.now())
                .durationMs(duration)
                .build();

        kafkaProducerService.publishTaskResultEvent(resultEvent);
    }

    private String getStackTrace(Exception e) {
        StringBuilder sb = new StringBuilder();
        sb.append(e.toString()).append("\n");
        for (StackTraceElement element : e.getStackTrace()) {
            sb.append("\tat ").append(element.toString()).append("\n");
        }
        return sb.toString();
    }
}
