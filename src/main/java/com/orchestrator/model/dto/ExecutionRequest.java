package com.orchestrator.model.dto;

import lombok.Data;

import java.util.Map;

@Data
public class ExecutionRequest {
    private String triggerType = "MANUAL";
    private String triggeredBy;
    private Map<String, Object> inputPayload;
}
