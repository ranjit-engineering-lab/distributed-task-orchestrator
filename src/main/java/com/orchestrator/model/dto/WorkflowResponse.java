package com.orchestrator.model.dto;

import com.orchestrator.model.enums.WorkflowStatus;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Data
@Builder
public class WorkflowResponse {
    private UUID id;
    private String name;
    private String description;
    private WorkflowStatus status;
    private String dagDefinition;
    private int maxRetries;
    private long timeoutSeconds;
    private String createdBy;
    private List<WorkflowTaskResponse> tasks;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
    private long totalExecutions;
    private long successfulExecutions;
    private long failedExecutions;
}
