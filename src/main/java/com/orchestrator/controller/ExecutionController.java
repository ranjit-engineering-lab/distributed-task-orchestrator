package com.orchestrator.controller;

import com.orchestrator.model.dto.*;
import com.orchestrator.service.WorkflowOrchestrationService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Executions", description = "Workflow execution endpoints")
public class ExecutionController {

    private final WorkflowOrchestrationService orchestrationService;

    @PostMapping("/workflows/{workflowId}/execute")
    @Operation(summary = "Trigger workflow execution")
    public ResponseEntity<ApiResponse<ExecutionResponse>> triggerExecution(
            @PathVariable UUID workflowId,
            @RequestBody(required = false) ExecutionRequest request,
            @AuthenticationPrincipal UserDetails userDetails) {

        if (request == null) request = new ExecutionRequest();
        if (userDetails != null) {
            request.setTriggeredBy(userDetails.getUsername());
        }

        ExecutionResponse response = orchestrationService.triggerExecution(workflowId, request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.success("Execution started", response));
    }

    @GetMapping("/workflows/{workflowId}/executions")
    @Operation(summary = "List executions for a workflow")
    public ResponseEntity<ApiResponse<Page<ExecutionResponse>>> getExecutions(
            @PathVariable UUID workflowId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {

        PageRequest pageable = PageRequest.of(page, size, Sort.by("createdAt").descending());
        Page<ExecutionResponse> executions = orchestrationService.getExecutions(workflowId, pageable);
        return ResponseEntity.ok(ApiResponse.success(executions));
    }

    @GetMapping("/executions/{executionId}")
    @Operation(summary = "Get execution details")
    public ResponseEntity<ApiResponse<ExecutionResponse>> getExecution(@PathVariable UUID executionId) {
        ExecutionResponse response = orchestrationService.getExecution(executionId);
        return ResponseEntity.ok(ApiResponse.success(response));
    }

    @PostMapping("/executions/{executionId}/cancel")
    @Operation(summary = "Cancel a running execution")
    public ResponseEntity<ApiResponse<Void>> cancelExecution(@PathVariable UUID executionId) {
        orchestrationService.cancelExecution(executionId);
        return ResponseEntity.ok(ApiResponse.success("Execution cancelled", null));
    }
}
