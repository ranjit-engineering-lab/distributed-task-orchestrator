package com.orchestrator.controller;

import com.orchestrator.model.dto.ApiResponse;
import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.model.enums.WorkflowStatus;
import com.orchestrator.redis.RedisService;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowExecutionRepository;
import com.orchestrator.repository.WorkflowRepository;
import com.orchestrator.websocket.ExecutionWebSocketHandler;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/metrics")
@RequiredArgsConstructor
@Tag(name = "Metrics", description = "System metrics and monitoring")
public class MetricsController {

    private final WorkflowRepository workflowRepository;
    private final WorkflowExecutionRepository executionRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final RedisService redisService;
    private final ExecutionWebSocketHandler webSocketHandler;

    @GetMapping("/summary")
    @Operation(summary = "Get system metrics summary")
    public ResponseEntity<ApiResponse<Map<String, Object>>> getSummary() {
        long totalWorkflows = workflowRepository.count();
        long activeWorkflows = workflowRepository.findByStatus(WorkflowStatus.ACTIVE).size();
        long runningWorkflows = workflowRepository.findByStatus(WorkflowStatus.RUNNING).size();
        long totalExecutions = executionRepository.count();
        long runningExecutions = executionRepository.findByStatus(WorkflowStatus.RUNNING).size();

        Map<String, Object> metrics = Map.of(
                "totalWorkflows", totalWorkflows,
                "activeWorkflows", activeWorkflows,
                "runningWorkflows", runningWorkflows,
                "totalExecutions", totalExecutions,
                "runningExecutions", runningExecutions,
                "connectedWebSocketSessions", webSocketHandler.getConnectedSessionCount()
        );

        return ResponseEntity.ok(ApiResponse.success(metrics));
    }

    @GetMapping("/executions/{executionId}/progress")
    @Operation(summary = "Get real-time execution progress from Redis")
    public ResponseEntity<ApiResponse<Map<Object, Object>>> getExecutionProgress(
            @PathVariable UUID executionId) {
        Map<Object, Object> progress = redisService.getExecutionProgress(executionId);
        return ResponseEntity.ok(ApiResponse.success(progress));
    }
}
