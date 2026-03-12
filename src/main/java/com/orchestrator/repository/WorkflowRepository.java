package com.orchestrator.repository;

import com.orchestrator.model.entity.Workflow;
import com.orchestrator.model.enums.WorkflowStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface WorkflowRepository extends JpaRepository<Workflow, UUID> {

    Page<Workflow> findByCreatedBy(String createdBy, Pageable pageable);

    List<Workflow> findByStatus(WorkflowStatus status);

    Page<Workflow> findByStatusAndCreatedBy(WorkflowStatus status, String createdBy, Pageable pageable);

    @Query("SELECT w FROM Workflow w WHERE w.name LIKE %:keyword% OR w.description LIKE %:keyword%")
    Page<Workflow> searchByKeyword(@Param("keyword") String keyword, Pageable pageable);

    @Query("SELECT w FROM Workflow w LEFT JOIN FETCH w.tasks WHERE w.id = :id")
    Optional<Workflow> findByIdWithTasks(@Param("id") UUID id);

    boolean existsByNameAndCreatedBy(String name, String createdBy);
}
