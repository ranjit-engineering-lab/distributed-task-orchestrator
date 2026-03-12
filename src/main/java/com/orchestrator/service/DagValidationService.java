package com.orchestrator.service;

import com.orchestrator.exception.WorkflowValidationException;
import com.orchestrator.model.entity.WorkflowTask;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
@Slf4j
public class DagValidationService {

    public void validateDag(List<WorkflowTask> tasks) {
        if (tasks == null || tasks.isEmpty()) {
            return;
        }

        log.debug("Validating DAG with {} tasks", tasks.size());

        Map<UUID, WorkflowTask> taskMap = new HashMap<>();
        for (WorkflowTask task : tasks) {
            taskMap.put(task.getId(), task);
        }

        if (hasCycle(tasks, taskMap)) {
            throw new WorkflowValidationException("DAG contains a cycle - cyclic dependencies are not allowed");
        }

        validateConnectivity(tasks);
        log.debug("DAG validation passed");
    }

    private boolean hasCycle(List<WorkflowTask> tasks, Map<UUID, WorkflowTask> taskMap) {
        Set<UUID> visited = new HashSet<>();
        Set<UUID> recursionStack = new HashSet<>();

        for (WorkflowTask task : tasks) {
            if (dfsCycleCheck(task, visited, recursionStack, taskMap)) {
                return true;
            }
        }
        return false;
    }

    private boolean dfsCycleCheck(WorkflowTask task, Set<UUID> visited,
                                   Set<UUID> recursionStack, Map<UUID, WorkflowTask> taskMap) {
        UUID taskId = task.getId();

        if (recursionStack.contains(taskId)) {
            return true;
        }

        if (visited.contains(taskId)) {
            return false;
        }

        visited.add(taskId);
        recursionStack.add(taskId);

        for (WorkflowTask dependency : task.getDependencies()) {
            WorkflowTask depTask = taskMap.get(dependency.getId());
            if (depTask != null && dfsCycleCheck(depTask, visited, recursionStack, taskMap)) {
                return true;
            }
        }

        recursionStack.remove(taskId);
        return false;
    }

    private void validateConnectivity(List<WorkflowTask> tasks) {
        long rootTaskCount = tasks.stream()
                .filter(t -> t.getDependencies().isEmpty())
                .count();

        if (rootTaskCount == 0) {
            throw new WorkflowValidationException("DAG has no root tasks - at least one task must have no dependencies");
        }
    }

    public List<List<WorkflowTask>> topologicalSort(List<WorkflowTask> tasks) {
        Map<UUID, Integer> inDegree = new HashMap<>();
        Map<UUID, WorkflowTask> taskMap = new HashMap<>();

        for (WorkflowTask task : tasks) {
            taskMap.put(task.getId(), task);
            inDegree.put(task.getId(), 0);
        }

        for (WorkflowTask task : tasks) {
            for (WorkflowTask dep : task.getDependencies()) {
                inDegree.merge(task.getId(), 1, Integer::sum);
            }
        }

        List<List<WorkflowTask>> levels = new ArrayList<>();
        Queue<WorkflowTask> queue = new LinkedList<>();

        for (WorkflowTask task : tasks) {
            if (inDegree.get(task.getId()) == 0) {
                queue.offer(task);
            }
        }

        while (!queue.isEmpty()) {
            List<WorkflowTask> level = new ArrayList<>();
            int levelSize = queue.size();

            for (int i = 0; i < levelSize; i++) {
                WorkflowTask task = queue.poll();
                level.add(task);

                for (WorkflowTask dependent : task.getDependents()) {
                    WorkflowTask depTask = taskMap.get(dependent.getId());
                    if (depTask != null) {
                        int newInDegree = inDegree.merge(depTask.getId(), -1, Integer::sum);
                        if (newInDegree == 0) {
                            queue.offer(depTask);
                        }
                    }
                }
            }

            levels.add(level);
        }

        return levels;
    }

    public List<WorkflowTask> getExecutableTasksAfterCompletion(
            WorkflowTask completedTask,
            Set<UUID> completedTaskIds,
            List<WorkflowTask> allTasks) {

        List<WorkflowTask> executableTasks = new ArrayList<>();

        for (WorkflowTask task : allTasks) {
            if (completedTaskIds.contains(task.getId())) {
                continue;
            }

            boolean allDependenciesCompleted = task.getDependencies().stream()
                    .allMatch(dep -> completedTaskIds.contains(dep.getId()));

            if (allDependenciesCompleted) {
                boolean dependsOnCompleted = task.getDependencies().contains(completedTask);
                if (dependsOnCompleted || task.getDependencies().isEmpty()) {
                    executableTasks.add(task);
                }
            }
        }

        return executableTasks;
    }
}
