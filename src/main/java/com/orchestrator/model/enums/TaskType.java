package com.orchestrator.model.enums;

public enum TaskType {
    HTTP_REQUEST,
    KAFKA_PUBLISH,
    DATABASE_QUERY,
    SCRIPT_EXECUTION,
    EMAIL_NOTIFICATION,
    WAIT,
    CONDITIONAL,
    PARALLEL_GATEWAY,
    MERGE_GATEWAY
}
