package com.orchestrator.repository;

import com.orchestrator.model.entity.WorkflowSchedule;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Repository
public interface WorkflowScheduleRepository extends JpaRepository<WorkflowSchedule, UUID> {

    List<WorkflowSchedule> findByWorkflowId(UUID workflowId);

    List<WorkflowSchedule> findByEnabledTrue();

    @Query("SELECT s FROM WorkflowSchedule s WHERE s.enabled = true AND s.nextRunAt <= :now")
    List<WorkflowSchedule> findSchedulesDue(@Param("now") LocalDateTime now);

    void deleteByWorkflowId(UUID workflowId);
}
