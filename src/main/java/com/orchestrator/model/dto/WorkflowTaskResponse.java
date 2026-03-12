package com.orchestrator.model.dto;

import com.orchestrator.model.enums.RetryPolicy;
import com.orchestrator.model.enums.TaskType;
import lombok.Builder;
import lombok.Data;

import java.util.List;
import java.util.UUID;

@Data
@Builder
public class WorkflowTaskResponse {
    private UUID id;
    private String name;
    private String description;
    private TaskType taskType;
    private String taskConfig;
    private double positionX;
    private double positionY;
    private int maxRetries;
    private RetryPolicy retryPolicy;
    private long retryDelayMs;
    private long timeoutMs;
    private List<UUID> dependencyIds;
}
