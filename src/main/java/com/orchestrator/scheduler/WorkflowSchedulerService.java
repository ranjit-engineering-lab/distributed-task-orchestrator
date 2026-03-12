package com.orchestrator.scheduler;

import com.orchestrator.model.dto.ExecutionRequest;
import com.orchestrator.model.entity.WorkflowSchedule;
import com.orchestrator.model.enums.TaskStatus;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowScheduleRepository;
import com.orchestrator.service.WorkflowOrchestrationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

@Component
@RequiredArgsConstructor
@Slf4j
public class WorkflowSchedulerService {

    private final WorkflowScheduleRepository scheduleRepository;
    private final WorkflowOrchestrationService orchestrationService;
    private final TaskExecutionRepository taskExecutionRepository;

    @Scheduled(fixedDelay = 30000)
    public void processScheduledWorkflows() {
        List<WorkflowSchedule> dueSchedules = scheduleRepository.findSchedulesDue(LocalDateTime.now());

        for (WorkflowSchedule schedule : dueSchedules) {
            try {
                log.info("Triggering scheduled workflow: scheduleId={}, workflowId={}",
                        schedule.getId(), schedule.getWorkflow().getId());

                ExecutionRequest request = new ExecutionRequest();
                request.setTriggerType("SCHEDULED");
                request.setTriggeredBy("scheduler");

                orchestrationService.triggerExecution(schedule.getWorkflow().getId(), request);

                schedule.setLastRunAt(LocalDateTime.now());
                schedule.setNextRunAt(calculateNextRunTime(schedule.getCronExpression()));
                scheduleRepository.save(schedule);

            } catch (Exception e) {
                log.error("Failed to trigger scheduled workflow: scheduleId={}", schedule.getId(), e);
            }
        }
    }

    @Scheduled(fixedDelay = 60000)
    public void processRetryQueue() {
        List<com.orchestrator.model.entity.TaskExecution> retryTasks =
                taskExecutionRepository.findTasksDueForRetry(TaskStatus.RETRYING, LocalDateTime.now());

        for (com.orchestrator.model.entity.TaskExecution taskExecution : retryTasks) {
            log.info("Processing retry for task: taskExecId={}, retryCount={}",
                    taskExecution.getId(), taskExecution.getRetryCount());
        }
    }

    private LocalDateTime calculateNextRunTime(String cronExpression) {
        return LocalDateTime.now().plusHours(1);
    }
}
