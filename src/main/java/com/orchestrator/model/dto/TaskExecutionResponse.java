package com.orchestrator.model.dto;

import com.orchestrator.model.enums.TaskStatus;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
public class TaskExecutionResponse {
    private UUID id;
    private UUID taskId;
    private String taskName;
    private TaskStatus status;
    private int retryCount;
    private String workerId;
    private String inputData;
    private String outputData;
    private String errorMessage;
    private LocalDateTime startedAt;
    private LocalDateTime completedAt;
    private Long durationMs;
    private LocalDateTime nextRetryAt;
}
