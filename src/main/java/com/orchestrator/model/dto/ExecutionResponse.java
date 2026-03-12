package com.orchestrator.model.dto;

import com.orchestrator.model.enums.WorkflowStatus;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Data
@Builder
public class ExecutionResponse {
    private UUID id;
    private UUID workflowId;
    private String workflowName;
    private WorkflowStatus status;
    private String triggerType;
    private String triggeredBy;
    private String inputPayload;
    private String outputPayload;
    private String errorMessage;
    private LocalDateTime startedAt;
    private LocalDateTime completedAt;
    private Long durationMs;
    private List<TaskExecutionResponse> taskExecutions;
    private LocalDateTime createdAt;
}
