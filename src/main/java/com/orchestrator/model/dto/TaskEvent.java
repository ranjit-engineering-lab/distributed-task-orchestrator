package com.orchestrator.model.dto;

import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.model.enums.TaskType;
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
public class TaskEvent {
    private UUID taskExecutionId;
    private UUID executionId;
    private UUID workflowId;
    private UUID taskId;
    private String taskName;
    private TaskType taskType;
    private TaskStatus status;
    private String taskConfig;
    private String inputData;
    private int retryCount;
    private int maxRetries;
    private long retryDelayMs;
    private long timeoutMs;
    private String workerId;
    private LocalDateTime scheduledAt;
}
