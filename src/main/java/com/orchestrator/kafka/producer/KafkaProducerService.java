package com.orchestrator.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.model.dto.TaskEvent;
import com.orchestrator.model.dto.TaskResultEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.task-dispatch}")
    private String taskDispatchTopic;

    @Value("${kafka.topics.task-result}")
    private String taskResultTopic;

    @Value("${kafka.topics.task-retry}")
    private String taskRetryTopic;

    @Value("${kafka.topics.workflow-events}")
    private String workflowEventsTopic;

    public void publishTaskEvent(TaskEvent taskEvent) {
        try {
            String payload = objectMapper.writeValueAsString(taskEvent);
            String key = taskEvent.getExecutionId().toString();

            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(taskDispatchTopic, key, payload);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Task event published: taskId={}, executionId={}, offset={}",
                            taskEvent.getTaskId(), taskEvent.getExecutionId(),
                            result.getRecordMetadata().offset());
                } else {
                    log.error("Failed to publish task event: taskId={}", taskEvent.getTaskId(), ex);
                }
            });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize task event", e);
            throw new RuntimeException("Failed to serialize task event", e);
        }
    }

    public void publishTaskRetryEvent(TaskEvent taskEvent) {
        try {
            String payload = objectMapper.writeValueAsString(taskEvent);
            String key = taskEvent.getExecutionId().toString();

            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(taskRetryTopic, key, payload);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Task retry event published: taskId={}, retryCount={}",
                            taskEvent.getTaskId(), taskEvent.getRetryCount());
                } else {
                    log.error("Failed to publish retry event: taskId={}", taskEvent.getTaskId(), ex);
                }
            });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize retry event", e);
            throw new RuntimeException("Failed to serialize retry event", e);
        }
    }

    public void publishTaskResultEvent(TaskResultEvent resultEvent) {
        try {
            String payload = objectMapper.writeValueAsString(resultEvent);
            String key = resultEvent.getExecutionId().toString();

            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(taskResultTopic, key, payload);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Task result published: taskId={}, status={}",
                            resultEvent.getTaskId(), resultEvent.getStatus());
                } else {
                    log.error("Failed to publish task result", ex);
                }
            });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize task result event", e);
            throw new RuntimeException("Failed to serialize task result event", e);
        }
    }

    public void publishWorkflowEvent(String eventType, Object payload) {
        try {
            String message = objectMapper.writeValueAsString(payload);
            kafkaTemplate.send(workflowEventsTopic, eventType, message);
            log.debug("Workflow event published: type={}", eventType);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize workflow event", e);
        }
    }
}
