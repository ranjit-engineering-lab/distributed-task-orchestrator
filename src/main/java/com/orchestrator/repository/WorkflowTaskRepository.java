package com.orchestrator.repository;

import com.orchestrator.model.entity.WorkflowTask;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface WorkflowTaskRepository extends JpaRepository<WorkflowTask, UUID> {

    List<WorkflowTask> findByWorkflowId(UUID workflowId);

    @Query("SELECT t FROM WorkflowTask t LEFT JOIN FETCH t.dependencies WHERE t.workflow.id = :workflowId")
    List<WorkflowTask> findByWorkflowIdWithDependencies(@Param("workflowId") UUID workflowId);

    @Query("SELECT t FROM WorkflowTask t WHERE t.workflow.id = :workflowId AND t.dependencies IS EMPTY")
    List<WorkflowTask> findRootTasks(@Param("workflowId") UUID workflowId);

    void deleteByWorkflowId(UUID workflowId);
}
