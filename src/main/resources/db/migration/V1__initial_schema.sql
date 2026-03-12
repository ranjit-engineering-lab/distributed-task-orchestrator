-- V1__initial_schema.sql
-- Distributed Task Orchestrator - Initial Schema

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Workflows table
CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    status VARCHAR(50) NOT NULL DEFAULT 'DRAFT',
    dag_definition TEXT,
    max_retries INT NOT NULL DEFAULT 3,
    timeout_seconds BIGINT NOT NULL DEFAULT 3600,
    created_by VARCHAR(255),
    version BIGINT DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workflows_status ON workflows(status);
CREATE INDEX idx_workflows_created_by ON workflows(created_by);
CREATE INDEX idx_workflows_created_at ON workflows(created_at DESC);

-- Workflow tasks table
CREATE TABLE workflow_tasks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    task_type VARCHAR(100) NOT NULL,
    task_config TEXT,
    position_x DOUBLE PRECISION DEFAULT 0.0,
    position_y DOUBLE PRECISION DEFAULT 0.0,
    max_retries INT NOT NULL DEFAULT 3,
    retry_policy VARCHAR(50) NOT NULL DEFAULT 'EXPONENTIAL_BACKOFF',
    retry_delay_ms BIGINT NOT NULL DEFAULT 1000,
    timeout_ms BIGINT NOT NULL DEFAULT 30000,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workflow_tasks_workflow_id ON workflow_tasks(workflow_id);
CREATE INDEX idx_workflow_tasks_type ON workflow_tasks(task_type);

-- Task dependencies table (many-to-many)
CREATE TABLE task_dependencies (
    task_id UUID NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
    dependency_id UUID NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, dependency_id)
);

CREATE INDEX idx_task_dependencies_task_id ON task_dependencies(task_id);
CREATE INDEX idx_task_dependencies_dependency_id ON task_dependencies(dependency_id);

-- Workflow executions table
CREATE TABLE workflow_executions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    status VARCHAR(50) NOT NULL DEFAULT 'RUNNING',
    trigger_type VARCHAR(100),
    triggered_by VARCHAR(255),
    input_payload TEXT,
    output_payload TEXT,
    error_message TEXT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    duration_ms BIGINT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workflow_executions_workflow_id ON workflow_executions(workflow_id);
CREATE INDEX idx_workflow_executions_status ON workflow_executions(status);
CREATE INDEX idx_workflow_executions_started_at ON workflow_executions(started_at DESC);

-- Task executions table
CREATE TABLE task_executions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    execution_id UUID NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
    task_id UUID NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    worker_id VARCHAR(255),
    input_data TEXT,
    output_data TEXT,
    error_message TEXT,
    stack_trace TEXT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    duration_ms BIGINT,
    next_retry_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_task_executions_execution_id ON task_executions(execution_id);
CREATE INDEX idx_task_executions_task_id ON task_executions(task_id);
CREATE INDEX idx_task_executions_status ON task_executions(status);
CREATE INDEX idx_task_executions_next_retry_at ON task_executions(next_retry_at) WHERE status = 'RETRYING';

-- Workflow schedules table
CREATE TABLE workflow_schedules (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    cron_expression VARCHAR(100) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    next_run_at TIMESTAMP,
    last_run_at TIMESTAMP,
    input_payload TEXT,
    created_by VARCHAR(255),
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workflow_schedules_workflow_id ON workflow_schedules(workflow_id);
CREATE INDEX idx_workflow_schedules_enabled ON workflow_schedules(enabled);
CREATE INDEX idx_workflow_schedules_next_run_at ON workflow_schedules(next_run_at) WHERE enabled = true;

-- Function to auto-update updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Apply triggers
CREATE TRIGGER update_workflows_updated_at BEFORE UPDATE ON workflows
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_workflow_tasks_updated_at BEFORE UPDATE ON workflow_tasks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_workflow_executions_updated_at BEFORE UPDATE ON workflow_executions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_task_executions_updated_at BEFORE UPDATE ON task_executions
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_workflow_schedules_updated_at BEFORE UPDATE ON workflow_schedules
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Seed data for demonstration
INSERT INTO workflows (id, name, description, status, max_retries, timeout_seconds, created_by)
VALUES
    ('a0000000-0000-0000-0000-000000000001', 'Sample ETL Pipeline', 'Extract, transform and load data workflow', 'ACTIVE', 3, 3600, 'admin'),
    ('a0000000-0000-0000-0000-000000000002', 'Email Notification Flow', 'Send notification emails on events', 'DRAFT', 2, 1800, 'admin');

INSERT INTO workflow_tasks (id, workflow_id, name, task_type, task_config, position_x, position_y, max_retries)
VALUES
    ('b0000000-0000-0000-0000-000000000001', 'a0000000-0000-0000-0000-000000000001', 'Extract Data', 'HTTP_REQUEST',
     '{"url":"https://api.example.com/data","method":"GET"}', 100, 100, 3),
    ('b0000000-0000-0000-0000-000000000002', 'a0000000-0000-0000-0000-000000000001', 'Transform Data', 'SCRIPT_EXECUTION',
     '{"script":"transform.py"}', 300, 100, 2),
    ('b0000000-0000-0000-0000-000000000003', 'a0000000-0000-0000-0000-000000000001', 'Load Data', 'DATABASE_QUERY',
     '{"query":"INSERT INTO target SELECT * FROM staging"}', 500, 100, 3);

INSERT INTO task_dependencies (task_id, dependency_id)
VALUES
    ('b0000000-0000-0000-0000-000000000002', 'b0000000-0000-0000-0000-000000000001'),
    ('b0000000-0000-0000-0000-000000000003', 'b0000000-0000-0000-0000-000000000002');
