package com.orchestrator.model.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import lombok.Data;

import java.util.List;

@Data
public class WorkflowRequest {

    @NotBlank(message = "Workflow name is required")
    private String name;

    private String description;

    private String dagDefinition;

    @Positive
    private int maxRetries = 3;

    @Positive
    private long timeoutSeconds = 3600;

    private List<WorkflowTaskRequest> tasks;
}
