package com.orchestrator.model.dto;

import com.orchestrator.model.enums.TaskStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TaskResultEvent {
    private UUID taskExecutionId;
    private UUID executionId;
    private UUID workflowId;
    private UUID taskId;
    private TaskStatus status;
    private String outputData;
    private String errorMessage;
    private String stackTrace;
    private String workerId;
    private LocalDateTime completedAt;
    private Long durationMs;
}
