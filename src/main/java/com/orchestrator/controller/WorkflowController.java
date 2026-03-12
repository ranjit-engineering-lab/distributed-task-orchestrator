package com.orchestrator.controller;

import com.orchestrator.model.dto.*;
import com.orchestrator.model.enums.WorkflowStatus;
import com.orchestrator.service.WorkflowService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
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
@RequestMapping("/api/v1/workflows")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Workflows", description = "Workflow management endpoints")
public class WorkflowController {

    private final WorkflowService workflowService;

    @PostMapping
    @Operation(summary = "Create a new workflow")
    public ResponseEntity<ApiResponse<WorkflowResponse>> createWorkflow(
            @Valid @RequestBody WorkflowRequest request,
            @AuthenticationPrincipal UserDetails userDetails) {

        String username = userDetails != null ? userDetails.getUsername() : "anonymous";
        WorkflowResponse response = workflowService.createWorkflow(request, username);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.success("Workflow created successfully", response));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get workflow by ID")
    public ResponseEntity<ApiResponse<WorkflowResponse>> getWorkflow(@PathVariable UUID id) {
        WorkflowResponse response = workflowService.getWorkflow(id);
        return ResponseEntity.ok(ApiResponse.success(response));
    }

    @GetMapping
    @Operation(summary = "List workflows")
    public ResponseEntity<ApiResponse<Page<WorkflowResponse>>> listWorkflows(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) WorkflowStatus status,
            @AuthenticationPrincipal UserDetails userDetails) {

        String username = userDetails != null ? userDetails.getUsername() : "anonymous";
        PageRequest pageable = PageRequest.of(page, size, Sort.by("createdAt").descending());
        Page<WorkflowResponse> workflows = workflowService.listWorkflows(username, status, pageable);
        return ResponseEntity.ok(ApiResponse.success(workflows));
    }

    @PutMapping("/{id}")
    @Operation(summary = "Update workflow")
    public ResponseEntity<ApiResponse<WorkflowResponse>> updateWorkflow(
            @PathVariable UUID id,
            @Valid @RequestBody WorkflowRequest request,
            @AuthenticationPrincipal UserDetails userDetails) {

        String username = userDetails != null ? userDetails.getUsername() : "anonymous";
        WorkflowResponse response = workflowService.updateWorkflow(id, request, username);
        return ResponseEntity.ok(ApiResponse.success("Workflow updated successfully", response));
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Delete workflow")
    public ResponseEntity<ApiResponse<Void>> deleteWorkflow(@PathVariable UUID id) {
        workflowService.deleteWorkflow(id);
        return ResponseEntity.ok(ApiResponse.success("Workflow deleted successfully", null));
    }

    @PostMapping("/{id}/activate")
    @Operation(summary = "Activate workflow")
    public ResponseEntity<ApiResponse<WorkflowResponse>> activateWorkflow(@PathVariable UUID id) {
        WorkflowResponse response = workflowService.activateWorkflow(id);
        return ResponseEntity.ok(ApiResponse.success("Workflow activated", response));
    }
}
