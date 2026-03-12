package com.orchestrator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.exception.ResourceNotFoundException;
import com.orchestrator.exception.WorkflowValidationException;
import com.orchestrator.kafka.producer.KafkaProducerService;
import com.orchestrator.model.dto.*;
import com.orchestrator.model.entity.*;
import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.model.enums.WorkflowStatus;
import com.orchestrator.redis.RedisService;
import com.orchestrator.repository.*;
import com.orchestrator.websocket.ExecutionWebSocketHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional
public class WorkflowOrchestrationService {

    private final WorkflowRepository workflowRepository;
    private final WorkflowTaskRepository workflowTaskRepository;
    private final WorkflowExecutionRepository executionRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final KafkaProducerService kafkaProducerService;
    private final RedisService redisService;
    private final DagValidationService dagValidationService;
    private final ExecutionWebSocketHandler webSocketHandler;
    private final ObjectMapper objectMapper;

    public ExecutionResponse triggerExecution(UUID workflowId, ExecutionRequest request) {
        log.info("Triggering execution for workflow: {}", workflowId);

        Workflow workflow = workflowRepository.findByIdWithTasks(workflowId)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow not found: " + workflowId));

        if (workflow.getStatus() != WorkflowStatus.ACTIVE) {
            throw new WorkflowValidationException("Workflow must be ACTIVE to trigger execution");
        }

        if (workflow.getTasks().isEmpty()) {
            throw new WorkflowValidationException("Workflow has no tasks");
        }

        try {
            String inputPayload = request.getInputPayload() != null
                    ? objectMapper.writeValueAsString(request.getInputPayload())
                    : null;

            WorkflowExecution execution = WorkflowExecution.builder()
                    .workflow(workflow)
                    .status(WorkflowStatus.RUNNING)
                    .triggerType(request.getTriggerType())
                    .triggeredBy(request.getTriggeredBy())
                    .inputPayload(inputPayload)
                    .startedAt(LocalDateTime.now())
                    .build();

            execution = executionRepository.save(execution);
            List<WorkflowTask> allTasks = workflowTaskRepository.findByWorkflowIdWithDependencies(workflowId);
            List<WorkflowTask> rootTasks = allTasks.stream()
                    .filter(t -> t.getDependencies().isEmpty())
                    .collect(Collectors.toList());

            for (WorkflowTask task : allTasks) {
                TaskExecution taskExecution = TaskExecution.builder()
                        .execution(execution)
                        .task(task)
                        .status(TaskStatus.PENDING)
                        .build();
                taskExecutionRepository.save(taskExecution);
            }

            workflow.setStatus(WorkflowStatus.RUNNING);
            workflowRepository.save(workflow);

            UUID executionId = execution.getId();
            for (WorkflowTask rootTask : rootTasks) {
                Optional<TaskExecution> taskExec = taskExecutionRepository
                        .findByExecutionIdAndTaskId(executionId, rootTask.getId());

                taskExec.ifPresent(te -> {
                    te.setStatus(TaskStatus.QUEUED);
                    taskExecutionRepository.save(te);
                    dispatchTask(te, rootTask, execution);
                });
            }

            webSocketHandler.broadcastExecutionUpdate(executionId, "STARTED", null);
            log.info("Execution triggered: executionId={}, workflow={}", execution.getId(), workflowId);
            return mapToExecutionResponse(execution);

        } catch (Exception e) {
            log.error("Failed to trigger execution for workflow: {}", workflowId, e);
            throw new RuntimeException("Failed to trigger execution", e);
        }
    }

    public void handleTaskCompletion(TaskResultEvent resultEvent) {
        log.info("Handling task completion: taskExecId={}, status={}", resultEvent.getTaskExecutionId(), resultEvent.getStatus());

        TaskExecution taskExecution = taskExecutionRepository.findById(resultEvent.getTaskExecutionId())
                .orElseThrow(() -> new ResourceNotFoundException("Task execution not found: " + resultEvent.getTaskExecutionId()));

        taskExecution.setStatus(resultEvent.getStatus());
        taskExecution.setOutputData(resultEvent.getOutputData());
        taskExecution.setErrorMessage(resultEvent.getErrorMessage());
        taskExecution.setStackTrace(resultEvent.getStackTrace());
        taskExecution.setCompletedAt(resultEvent.getCompletedAt());
        taskExecution.setDurationMs(resultEvent.getDurationMs());

        redisService.releaseTaskLock(taskExecution.getId());
        redisService.updateExecutionProgress(resultEvent.getExecutionId(),
                taskExecution.getTask().getId().toString(), resultEvent.getStatus().name());

        taskExecutionRepository.save(taskExecution);

        webSocketHandler.broadcastTaskUpdate(resultEvent.getExecutionId(),
                taskExecution.getTask().getId(), resultEvent.getStatus().name());

        if (resultEvent.getStatus() == TaskStatus.COMPLETED) {
            scheduleNextTasks(resultEvent.getExecutionId(), taskExecution.getTask());
        } else if (resultEvent.getStatus() == TaskStatus.FAILED) {
            handleTaskFailure(taskExecution, resultEvent);
        }
    }

    private void scheduleNextTasks(UUID executionId, WorkflowTask completedTask) {
        List<WorkflowTask> allTasks = workflowTaskRepository
                .findByWorkflowIdWithDependencies(completedTask.getWorkflow().getId());

        Set<UUID> completedTaskIds = taskExecutionRepository.findByExecutionId(executionId).stream()
                .filter(te -> te.getStatus() == TaskStatus.COMPLETED || te.getStatus() == TaskStatus.SKIPPED)
                .map(te -> te.getTask().getId())
                .collect(Collectors.toSet());

        completedTaskIds.add(completedTask.getId());

        List<WorkflowTask> nextTasks = dagValidationService
                .getExecutableTasksAfterCompletion(completedTask, completedTaskIds, allTasks);

        if (nextTasks.isEmpty()) {
            checkWorkflowCompletion(executionId);
            return;
        }

        WorkflowExecution execution = executionRepository.findById(executionId)
                .orElseThrow(() -> new ResourceNotFoundException("Execution not found: " + executionId));

        for (WorkflowTask nextTask : nextTasks) {
            taskExecutionRepository.findByExecutionIdAndTaskId(executionId, nextTask.getId())
                    .ifPresent(te -> {
                        te.setStatus(TaskStatus.QUEUED);
                        taskExecutionRepository.save(te);
                        dispatchTask(te, nextTask, execution);
                    });
        }
    }

    private void handleTaskFailure(TaskExecution taskExecution, TaskResultEvent resultEvent) {
        int retryCount = taskExecution.getRetryCount();
        WorkflowTask task = taskExecution.getTask();

        if (retryCount < task.getMaxRetries()) {
            long delay = calculateRetryDelay(task, retryCount);
            taskExecution.setRetryCount(retryCount + 1);
            taskExecution.setStatus(TaskStatus.RETRYING);
            taskExecution.setNextRetryAt(LocalDateTime.now().plusNanos(delay * 1_000_000));
            taskExecutionRepository.save(taskExecution);

            TaskEvent retryEvent = buildTaskEvent(taskExecution, task);
            kafkaProducerService.publishTaskRetryEvent(retryEvent);
            log.info("Task scheduled for retry: taskExecId={}, retryCount={}", taskExecution.getId(), retryCount + 1);
        } else {
            log.warn("Task failed after max retries: taskExecId={}", taskExecution.getId());
            markExecutionFailed(resultEvent.getExecutionId(), "Task failed: " + task.getName());
        }
    }

    private long calculateRetryDelay(WorkflowTask task, int retryCount) {
        return switch (task.getRetryPolicy()) {
            case FIXED_DELAY -> task.getRetryDelayMs();
            case EXPONENTIAL_BACKOFF -> (long) (task.getRetryDelayMs() * Math.pow(2, retryCount));
            case LINEAR_BACKOFF -> task.getRetryDelayMs() * (retryCount + 1);
            default -> 0L;
        };
    }

    private void checkWorkflowCompletion(UUID executionId) {
        long incompleteCount = taskExecutionRepository.countIncompleteByExecutionId(executionId);

        if (incompleteCount == 0) {
            WorkflowExecution execution = executionRepository.findById(executionId)
                    .orElseThrow(() -> new ResourceNotFoundException("Execution not found: " + executionId));

            long failedCount = taskExecutionRepository.countByExecutionIdAndStatus(executionId, TaskStatus.FAILED);

            if (failedCount > 0) {
                markExecutionFailed(executionId, "One or more tasks failed");
            } else {
                execution.setStatus(WorkflowStatus.COMPLETED);
                execution.setCompletedAt(LocalDateTime.now());
                if (execution.getStartedAt() != null) {
                    execution.setDurationMs(java.time.Duration.between(
                            execution.getStartedAt(), execution.getCompletedAt()).toMillis());
                }
                executionRepository.save(execution);

                Workflow workflow = execution.getWorkflow();
                workflow.setStatus(WorkflowStatus.ACTIVE);
                workflowRepository.save(workflow);

                webSocketHandler.broadcastExecutionUpdate(executionId, "COMPLETED", null);
                log.info("Workflow execution completed: executionId={}", executionId);
            }

            redisService.deleteExecutionState(executionId);
        }
    }

    private void markExecutionFailed(UUID executionId, String errorMessage) {
        executionRepository.findById(executionId).ifPresent(execution -> {
            execution.setStatus(WorkflowStatus.FAILED);
            execution.setErrorMessage(errorMessage);
            execution.setCompletedAt(LocalDateTime.now());
            executionRepository.save(execution);

            Workflow workflow = execution.getWorkflow();
            workflow.setStatus(WorkflowStatus.ACTIVE);
            workflowRepository.save(workflow);

            webSocketHandler.broadcastExecutionUpdate(executionId, "FAILED", errorMessage);
            redisService.deleteExecutionState(executionId);
            log.error("Workflow execution failed: executionId={}", executionId);
        });
    }

    private void dispatchTask(TaskExecution taskExecution, WorkflowTask task, WorkflowExecution execution) {
        TaskEvent taskEvent = buildTaskEvent(taskExecution, task);
        taskEvent = taskEvent.toBuilder()
                .executionId(execution.getId())
                .workflowId(execution.getWorkflow().getId())
                .scheduledAt(LocalDateTime.now())
                .build();

        kafkaProducerService.publishTaskEvent(taskEvent);
        log.debug("Task dispatched: taskId={}, executionId={}", task.getId(), execution.getId());
    }

    private TaskEvent buildTaskEvent(TaskExecution taskExecution, WorkflowTask task) {
        return TaskEvent.builder()
                .taskExecutionId(taskExecution.getId())
                .taskId(task.getId())
                .taskName(task.getName())
                .taskType(task.getTaskType())
                .taskConfig(task.getTaskConfig())
                .status(TaskStatus.QUEUED)
                .retryCount(taskExecution.getRetryCount())
                .maxRetries(task.getMaxRetries())
                .retryDelayMs(task.getRetryDelayMs())
                .timeoutMs(task.getTimeoutMs())
                .build();
    }

    @Transactional(readOnly = true)
    public Page<ExecutionResponse> getExecutions(UUID workflowId, Pageable pageable) {
        return executionRepository.findByWorkflowId(workflowId, pageable)
                .map(this::mapToExecutionResponse);
    }

    @Transactional(readOnly = true)
    public ExecutionResponse getExecution(UUID executionId) {
        WorkflowExecution execution = executionRepository.findByIdWithTaskExecutions(executionId)
                .orElseThrow(() -> new ResourceNotFoundException("Execution not found: " + executionId));
        return mapToExecutionResponse(execution);
    }

    public void cancelExecution(UUID executionId) {
        WorkflowExecution execution = executionRepository.findById(executionId)
                .orElseThrow(() -> new ResourceNotFoundException("Execution not found: " + executionId));

        if (execution.getStatus() != WorkflowStatus.RUNNING) {
            throw new WorkflowValidationException("Can only cancel running executions");
        }

        execution.setStatus(WorkflowStatus.FAILED);
        execution.setErrorMessage("Cancelled by user");
        execution.setCompletedAt(LocalDateTime.now());
        executionRepository.save(execution);

        taskExecutionRepository.findByExecutionIdAndStatus(executionId, TaskStatus.QUEUED)
                .forEach(te -> {
                    te.setStatus(TaskStatus.CANCELLED);
                    taskExecutionRepository.save(te);
                });

        Workflow workflow = execution.getWorkflow();
        workflow.setStatus(WorkflowStatus.ACTIVE);
        workflowRepository.save(workflow);

        redisService.deleteExecutionState(executionId);
        webSocketHandler.broadcastExecutionUpdate(executionId, "CANCELLED", null);
        log.info("Execution cancelled: {}", executionId);
    }

    private ExecutionResponse mapToExecutionResponse(WorkflowExecution execution) {
        List<TaskExecutionResponse> taskExecutionResponses = execution.getTaskExecutions().stream()
                .map(te -> TaskExecutionResponse.builder()
                        .id(te.getId())
                        .taskId(te.getTask().getId())
                        .taskName(te.getTask().getName())
                        .status(te.getStatus())
                        .retryCount(te.getRetryCount())
                        .workerId(te.getWorkerId())
                        .inputData(te.getInputData())
                        .outputData(te.getOutputData())
                        .errorMessage(te.getErrorMessage())
                        .startedAt(te.getStartedAt())
                        .completedAt(te.getCompletedAt())
                        .durationMs(te.getDurationMs())
                        .nextRetryAt(te.getNextRetryAt())
                        .build())
                .collect(Collectors.toList());

        return ExecutionResponse.builder()
                .id(execution.getId())
                .workflowId(execution.getWorkflow().getId())
                .workflowName(execution.getWorkflow().getName())
                .status(execution.getStatus())
                .triggerType(execution.getTriggerType())
                .triggeredBy(execution.getTriggeredBy())
                .inputPayload(execution.getInputPayload())
                .outputPayload(execution.getOutputPayload())
                .errorMessage(execution.getErrorMessage())
                .startedAt(execution.getStartedAt())
                .completedAt(execution.getCompletedAt())
                .durationMs(execution.getDurationMs())
                .taskExecutions(taskExecutionResponses)
                .createdAt(execution.getCreatedAt())
                .build();
    }
}
