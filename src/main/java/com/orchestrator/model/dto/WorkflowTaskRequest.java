package com.orchestrator.model.dto;

import com.orchestrator.model.enums.RetryPolicy;
import com.orchestrator.model.enums.TaskType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.util.List;
import java.util.UUID;

@Data
public class WorkflowTaskRequest {

    @NotBlank(message = "Task name is required")
    private String name;

    private String description;

    @NotNull(message = "Task type is required")
    private TaskType taskType;

    private String taskConfig;

    private double positionX = 0.0;
    private double positionY = 0.0;

    private int maxRetries = 3;
    private RetryPolicy retryPolicy = RetryPolicy.EXPONENTIAL_BACKOFF;
    private long retryDelayMs = 1000;
    private long timeoutMs = 30000;

    private List<UUID> dependencyIds;
}
