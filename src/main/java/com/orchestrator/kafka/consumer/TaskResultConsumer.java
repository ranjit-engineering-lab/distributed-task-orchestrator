package com.orchestrator.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.model.dto.TaskResultEvent;
import com.orchestrator.service.WorkflowOrchestrationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class TaskResultConsumer {

    private final WorkflowOrchestrationService orchestrationService;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.task-result}",
            groupId = "${kafka.consumer.group-id}-result",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeTaskResult(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        log.info("Received task result: partition={}, offset={}", record.partition(), record.offset());

        try {
            TaskResultEvent resultEvent = objectMapper.readValue(record.value(), TaskResultEvent.class);
            log.info("Processing task result: taskId={}, status={}", resultEvent.getTaskId(), resultEvent.getStatus());

            orchestrationService.handleTaskCompletion(resultEvent);
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Error processing task result", e);
            acknowledgment.acknowledge();
        }
    }
}
