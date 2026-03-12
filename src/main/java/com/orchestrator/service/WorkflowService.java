package com.orchestrator.service;

import com.orchestrator.exception.ResourceNotFoundException;
import com.orchestrator.exception.WorkflowValidationException;
import com.orchestrator.model.dto.*;
import com.orchestrator.model.entity.Workflow;
import com.orchestrator.model.entity.WorkflowTask;
import com.orchestrator.model.enums.WorkflowStatus;
import com.orchestrator.redis.RedisService;
import com.orchestrator.repository.WorkflowRepository;
import com.orchestrator.repository.WorkflowTaskRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional
public class WorkflowService {

    private final WorkflowRepository workflowRepository;
    private final WorkflowTaskRepository workflowTaskRepository;
    private final RedisService redisService;
    private final DagValidationService dagValidationService;

    public WorkflowResponse createWorkflow(WorkflowRequest request, String username) {
        log.info("Creating workflow: name={}, user={}", request.getName(), username);

        Workflow workflow = Workflow.builder()
                .name(request.getName())
                .description(request.getDescription())
                .dagDefinition(request.getDagDefinition())
                .maxRetries(request.getMaxRetries())
                .timeoutSeconds(request.getTimeoutSeconds())
                .status(WorkflowStatus.DRAFT)
                .createdBy(username)
                .build();

        workflow = workflowRepository.save(workflow);

        if (request.getTasks() != null && !request.getTasks().isEmpty()) {
            List<WorkflowTask> tasks = createTasks(request.getTasks(), workflow);
            dagValidationService.validateDag(tasks);
            workflow.getTasks().addAll(tasks);
        }

        workflow = workflowRepository.save(workflow);
        log.info("Workflow created: id={}", workflow.getId());
        return mapToResponse(workflow);
    }

    @Transactional(readOnly = true)
    public WorkflowResponse getWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findByIdWithTasks(id)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow not found: " + id));
        return mapToResponse(workflow);
    }

    @Transactional(readOnly = true)
    public Page<WorkflowResponse> listWorkflows(String username, WorkflowStatus status, Pageable pageable) {
        Page<Workflow> workflows;
        if (status != null) {
            workflows = workflowRepository.findByStatusAndCreatedBy(status, username, pageable);
        } else {
            workflows = workflowRepository.findByCreatedBy(username, pageable);
        }
        return workflows.map(this::mapToResponse);
    }

    public WorkflowResponse updateWorkflow(UUID id, WorkflowRequest request, String username) {
        Workflow workflow = workflowRepository.findByIdWithTasks(id)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow not found: " + id));

        if (workflow.getStatus() == WorkflowStatus.RUNNING) {
            throw new WorkflowValidationException("Cannot update a running workflow");
        }

        workflow.setName(request.getName());
        workflow.setDescription(request.getDescription());
        workflow.setDagDefinition(request.getDagDefinition());
        workflow.setMaxRetries(request.getMaxRetries());
        workflow.setTimeoutSeconds(request.getTimeoutSeconds());

        if (request.getTasks() != null) {
            workflowTaskRepository.deleteByWorkflowId(id);
            workflow.getTasks().clear();
            List<WorkflowTask> tasks = createTasks(request.getTasks(), workflow);
            dagValidationService.validateDag(tasks);
            workflow.getTasks().addAll(tasks);
        }

        redisService.invalidateWorkflowCache(id);
        workflow = workflowRepository.save(workflow);
        log.info("Workflow updated: id={}", id);
        return mapToResponse(workflow);
    }

    public void deleteWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow not found: " + id));

        if (workflow.getStatus() == WorkflowStatus.RUNNING) {
            throw new WorkflowValidationException("Cannot delete a running workflow");
        }

        redisService.invalidateWorkflowCache(id);
        workflowRepository.delete(workflow);
        log.info("Workflow deleted: id={}", id);
    }

    public WorkflowResponse activateWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findByIdWithTasks(id)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow not found: " + id));

        if (workflow.getTasks().isEmpty()) {
            throw new WorkflowValidationException("Cannot activate workflow with no tasks");
        }

        workflow.setStatus(WorkflowStatus.ACTIVE);
        workflow = workflowRepository.save(workflow);
        redisService.invalidateWorkflowCache(id);
        log.info("Workflow activated: id={}", id);
        return mapToResponse(workflow);
    }

    private List<WorkflowTask> createTasks(List<WorkflowTaskRequest> taskRequests, Workflow workflow) {
        List<WorkflowTask> savedTasks = new ArrayList<>();

        for (WorkflowTaskRequest req : taskRequests) {
            WorkflowTask task = WorkflowTask.builder()
                    .name(req.getName())
                    .description(req.getDescription())
                    .taskType(req.getTaskType())
                    .taskConfig(req.getTaskConfig())
                    .positionX(req.getPositionX())
                    .positionY(req.getPositionY())
                    .maxRetries(req.getMaxRetries())
                    .retryPolicy(req.getRetryPolicy())
                    .retryDelayMs(req.getRetryDelayMs())
                    .timeoutMs(req.getTimeoutMs())
                    .workflow(workflow)
                    .build();
            savedTasks.add(workflowTaskRepository.save(task));
        }

        for (int i = 0; i < taskRequests.size(); i++) {
            List<UUID> depIds = taskRequests.get(i).getDependencyIds();
            if (depIds != null && !depIds.isEmpty()) {
                WorkflowTask task = savedTasks.get(i);
                List<WorkflowTask> deps = depIds.stream()
                        .map(depId -> savedTasks.stream()
                                .filter(t -> t.getId().equals(depId))
                                .findFirst()
                                .orElseThrow(() -> new WorkflowValidationException("Unknown dependency: " + depId)))
                        .collect(Collectors.toList());
                task.setDependencies(deps);
                workflowTaskRepository.save(task);
            }
        }

        return savedTasks;
    }

    private WorkflowResponse mapToResponse(Workflow workflow) {
        long total = workflowRepository.findById(workflow.getId())
                .map(w -> w.getExecutions().size())
                .orElse(0);

        List<WorkflowTaskResponse> taskResponses = workflow.getTasks().stream()
                .map(task -> WorkflowTaskResponse.builder()
                        .id(task.getId())
                        .name(task.getName())
                        .description(task.getDescription())
                        .taskType(task.getTaskType())
                        .taskConfig(task.getTaskConfig())
                        .positionX(task.getPositionX())
                        .positionY(task.getPositionY())
                        .maxRetries(task.getMaxRetries())
                        .retryPolicy(task.getRetryPolicy())
                        .retryDelayMs(task.getRetryDelayMs())
                        .timeoutMs(task.getTimeoutMs())
                        .dependencyIds(task.getDependencies().stream()
                                .map(WorkflowTask::getId)
                                .collect(Collectors.toList()))
                        .build())
                .collect(Collectors.toList());

        return WorkflowResponse.builder()
                .id(workflow.getId())
                .name(workflow.getName())
                .description(workflow.getDescription())
                .status(workflow.getStatus())
                .dagDefinition(workflow.getDagDefinition())
                .maxRetries(workflow.getMaxRetries())
                .timeoutSeconds(workflow.getTimeoutSeconds())
                .createdBy(workflow.getCreatedBy())
                .tasks(taskResponses)
                .createdAt(workflow.getCreatedAt())
                .updatedAt(workflow.getUpdatedAt())
                .totalExecutions(total)
                .build();
    }
}
