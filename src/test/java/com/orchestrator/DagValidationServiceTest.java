package com.orchestrator.service;

import com.orchestrator.exception.WorkflowValidationException;
import com.orchestrator.model.entity.WorkflowTask;
import com.orchestrator.model.enums.RetryPolicy;
import com.orchestrator.model.enums.TaskType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class DagValidationServiceTest {

    private DagValidationService dagValidationService;

    @BeforeEach
    void setUp() {
        dagValidationService = new DagValidationService();
    }

    @Test
    void validateDag_withValidLinearDag_shouldPass() {
        WorkflowTask task1 = createTask("Task 1");
        WorkflowTask task2 = createTask("Task 2");
        WorkflowTask task3 = createTask("Task 3");

        task2.getDependencies().add(task1);
        task1.getDependents().add(task2);

        task3.getDependencies().add(task2);
        task2.getDependents().add(task3);

        List<WorkflowTask> tasks = List.of(task1, task2, task3);
        assertDoesNotThrow(() -> dagValidationService.validateDag(tasks));
    }

    @Test
    void validateDag_withCyclicDependency_shouldThrow() {
        WorkflowTask task1 = createTask("Task 1");
        WorkflowTask task2 = createTask("Task 2");

        task1.getDependencies().add(task2);
        task2.getDependencies().add(task1);

        List<WorkflowTask> tasks = List.of(task1, task2);
        assertThrows(WorkflowValidationException.class,
                () -> dagValidationService.validateDag(tasks));
    }

    @Test
    void validateDag_withDiamondShape_shouldPass() {
        WorkflowTask start = createTask("Start");
        WorkflowTask branch1 = createTask("Branch 1");
        WorkflowTask branch2 = createTask("Branch 2");
        WorkflowTask merge = createTask("Merge");

        branch1.getDependencies().add(start);
        branch2.getDependencies().add(start);
        merge.getDependencies().add(branch1);
        merge.getDependencies().add(branch2);

        List<WorkflowTask> tasks = List.of(start, branch1, branch2, merge);
        assertDoesNotThrow(() -> dagValidationService.validateDag(tasks));
    }

    @Test
    void getExecutableTasksAfterCompletion_shouldReturnCorrectTasks() {
        WorkflowTask task1 = createTask("Task 1");
        WorkflowTask task2 = createTask("Task 2");
        WorkflowTask task3 = createTask("Task 3");

        task2.getDependencies().add(task1);
        task3.getDependencies().add(task2);

        Set<UUID> completedIds = Set.of(task1.getId());
        List<WorkflowTask> result = dagValidationService.getExecutableTasksAfterCompletion(
                task1, completedIds, List.of(task1, task2, task3));

        assertEquals(1, result.size());
        assertEquals(task2.getId(), result.get(0).getId());
    }

    @Test
    void validateDag_withEmptyTaskList_shouldPass() {
        assertDoesNotThrow(() -> dagValidationService.validateDag(new ArrayList<>()));
    }

    @Test
    void validateDag_withNoRootTasks_shouldThrow() {
        WorkflowTask task1 = createTask("Task 1");
        WorkflowTask task2 = createTask("Task 2");

        task1.getDependencies().add(task2);
        task2.getDependencies().add(task1);

        assertThrows(WorkflowValidationException.class,
                () -> dagValidationService.validateDag(List.of(task1, task2)));
    }

    private WorkflowTask createTask(String name) {
        WorkflowTask task = WorkflowTask.builder()
                .id(UUID.randomUUID())
                .name(name)
                .taskType(TaskType.HTTP_REQUEST)
                .maxRetries(3)
                .retryPolicy(RetryPolicy.EXPONENTIAL_BACKOFF)
                .retryDelayMs(1000)
                .timeoutMs(30000)
                .dependencies(new ArrayList<>())
                .dependents(new ArrayList<>())
                .build();
        return task;
    }
}
