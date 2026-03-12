package com.orchestrator.repository;

import com.orchestrator.model.entity.TaskExecution;
import com.orchestrator.model.enums.TaskStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface TaskExecutionRepository extends JpaRepository<TaskExecution, UUID> {

    List<TaskExecution> findByExecutionId(UUID executionId);

    List<TaskExecution> findByExecutionIdAndStatus(UUID executionId, TaskStatus status);

    Optional<TaskExecution> findByExecutionIdAndTaskId(UUID executionId, UUID taskId);

    @Query("SELECT te FROM TaskExecution te WHERE te.status = :status AND te.nextRetryAt <= :now")
    List<TaskExecution> findTasksDueForRetry(@Param("status") TaskStatus status,
                                              @Param("now") LocalDateTime now);

    long countByExecutionIdAndStatus(UUID executionId, TaskStatus status);

    @Query("SELECT COUNT(te) FROM TaskExecution te WHERE te.execution.id = :executionId AND te.status NOT IN ('COMPLETED', 'SKIPPED', 'CANCELLED')")
    long countIncompleteByExecutionId(@Param("executionId") UUID executionId);
}
