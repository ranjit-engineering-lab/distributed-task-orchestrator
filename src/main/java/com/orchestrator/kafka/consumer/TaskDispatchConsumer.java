package com.orchestrator.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.model.dto.TaskEvent;
import com.orchestrator.model.dto.TaskResultEvent;
import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.service.TaskExecutorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

@Component
@RequiredArgsConstructor
@Slf4j
public class TaskDispatchConsumer {

    private final TaskExecutorService taskExecutorService;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.task-dispatch}",
            groupId = "${kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeTaskEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        log.info("Received task event: partition={}, offset={}", record.partition(), record.offset());

        try {
            TaskEvent taskEvent = objectMapper.readValue(record.value(), TaskEvent.class);
            log.info("Processing task: taskId={}, executionId={}", taskEvent.getTaskId(), taskEvent.getExecutionId());

            taskExecutorService.executeTask(taskEvent);
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Error processing task event: key={}", record.key(), e);
            acknowledgment.acknowledge();
        }
    }

    @KafkaListener(
            topics = "${kafka.topics.task-retry}",
            groupId = "${kafka.consumer.group-id}-retry",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeRetryEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        log.info("Received retry event: partition={}, offset={}", record.partition(), record.offset());

        try {
            TaskEvent taskEvent = objectMapper.readValue(record.value(), TaskEvent.class);
            log.info("Processing retry: taskId={}, retryCount={}", taskEvent.getTaskId(), taskEvent.getRetryCount());

            taskExecutorService.executeTask(taskEvent);
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Error processing retry event", e);
            acknowledgment.acknowledge();
        }
    }
}
