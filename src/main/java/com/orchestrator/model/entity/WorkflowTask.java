package com.orchestrator.model.entity;

import com.orchestrator.model.enums.RetryPolicy;
import com.orchestrator.model.enums.TaskType;
import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "workflow_tasks")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class WorkflowTask {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false)
    private String name;

    @Column(columnDefinition = "TEXT")
    private String description;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private TaskType taskType;

    @Column(name = "task_config", columnDefinition = "TEXT")
    private String taskConfig;

    @Column(name = "position_x")
    @Builder.Default
    private double positionX = 0.0;

    @Column(name = "position_y")
    @Builder.Default
    private double positionY = 0.0;

    @Column(name = "max_retries")
    @Builder.Default
    private int maxRetries = 3;

    @Enumerated(EnumType.STRING)
    @Column(name = "retry_policy")
    @Builder.Default
    private RetryPolicy retryPolicy = RetryPolicy.EXPONENTIAL_BACKOFF;

    @Column(name = "retry_delay_ms")
    @Builder.Default
    private long retryDelayMs = 1000;

    @Column(name = "timeout_ms")
    @Builder.Default
    private long timeoutMs = 30000;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "workflow_id", nullable = false)
    private Workflow workflow;

    @ManyToMany
    @JoinTable(
        name = "task_dependencies",
        joinColumns = @JoinColumn(name = "task_id"),
        inverseJoinColumns = @JoinColumn(name = "dependency_id")
    )
    @Builder.Default
    private List<WorkflowTask> dependencies = new ArrayList<>();

    @ManyToMany(mappedBy = "dependencies")
    @Builder.Default
    private List<WorkflowTask> dependents = new ArrayList<>();

    @CreationTimestamp
    @Column(name = "created_at", updatable = false)
    private LocalDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
