package com.orchestrator.model.enums;

public enum RetryPolicy {
    NO_RETRY,
    FIXED_DELAY,
    EXPONENTIAL_BACKOFF,
    LINEAR_BACKOFF
}
