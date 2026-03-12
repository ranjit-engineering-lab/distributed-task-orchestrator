package com.orchestrator.repository;

import com.orchestrator.model.entity.WorkflowExecution;
import com.orchestrator.model.enums.WorkflowStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface WorkflowExecutionRepository extends JpaRepository<WorkflowExecution, UUID> {

    Page<WorkflowExecution> findByWorkflowId(UUID workflowId, Pageable pageable);

    List<WorkflowExecution> findByStatus(WorkflowStatus status);

    @Query("SELECT e FROM WorkflowExecution e LEFT JOIN FETCH e.taskExecutions WHERE e.id = :id")
    Optional<WorkflowExecution> findByIdWithTaskExecutions(@Param("id") UUID id);

    @Query("SELECT e FROM WorkflowExecution e WHERE e.status = :status AND e.startedAt < :timeout")
    List<WorkflowExecution> findTimedOutExecutions(@Param("status") WorkflowStatus status,
                                                    @Param("timeout") LocalDateTime timeout);

    long countByWorkflowIdAndStatus(UUID workflowId, WorkflowStatus status);

    @Query("SELECT COUNT(e) FROM WorkflowExecution e WHERE e.workflow.id = :workflowId")
    long countTotalByWorkflowId(@Param("workflowId") UUID workflowId);
}
