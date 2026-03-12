package com.orchestrator.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class RedisService {

    private final RedisTemplate<String, String> redisTemplate;
    private final ObjectMapper objectMapper;

    private static final String EXECUTION_STATE_PREFIX = "execution:state:";
    private static final String TASK_LOCK_PREFIX = "task:lock:";
    private static final String WORKFLOW_CACHE_PREFIX = "workflow:cache:";
    private static final String EXECUTION_PROGRESS_PREFIX = "execution:progress:";
    private static final long DEFAULT_TTL_SECONDS = 86400;

    public void saveExecutionState(UUID executionId, Map<String, Object> state) {
        try {
            String key = EXECUTION_STATE_PREFIX + executionId;
            String value = objectMapper.writeValueAsString(state);
            redisTemplate.opsForValue().set(key, value, DEFAULT_TTL_SECONDS, TimeUnit.SECONDS);
        } catch (JsonProcessingException e) {
            log.error("Failed to save execution state for: {}", executionId, e);
        }
    }

    @SuppressWarnings("unchecked")
    public Optional<Map<String, Object>> getExecutionState(UUID executionId) {
        try {
            String key = EXECUTION_STATE_PREFIX + executionId;
            String value = redisTemplate.opsForValue().get(key);
            if (value != null) {
                return Optional.of(objectMapper.readValue(value, Map.class));
            }
        } catch (JsonProcessingException e) {
            log.error("Failed to get execution state for: {}", executionId, e);
        }
        return Optional.empty();
    }

    public void deleteExecutionState(UUID executionId) {
        redisTemplate.delete(EXECUTION_STATE_PREFIX + executionId);
    }

    public boolean acquireTaskLock(UUID taskExecutionId, String workerId, long ttlSeconds) {
        String key = TASK_LOCK_PREFIX + taskExecutionId;
        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(key, workerId, Duration.ofSeconds(ttlSeconds));
        return Boolean.TRUE.equals(acquired);
    }

    public void releaseTaskLock(UUID taskExecutionId) {
        redisTemplate.delete(TASK_LOCK_PREFIX + taskExecutionId);
    }

    public void cacheWorkflow(UUID workflowId, Object workflow) {
        try {
            String key = WORKFLOW_CACHE_PREFIX + workflowId;
            String value = objectMapper.writeValueAsString(workflow);
            redisTemplate.opsForValue().set(key, value, 3600, TimeUnit.SECONDS);
        } catch (JsonProcessingException e) {
            log.error("Failed to cache workflow: {}", workflowId, e);
        }
    }

    public void invalidateWorkflowCache(UUID workflowId) {
        redisTemplate.delete(WORKFLOW_CACHE_PREFIX + workflowId);
    }

    public void updateExecutionProgress(UUID executionId, String taskId, String status) {
        String key = EXECUTION_PROGRESS_PREFIX + executionId;
        redisTemplate.opsForHash().put(key, taskId, status);
        redisTemplate.expire(key, DEFAULT_TTL_SECONDS, TimeUnit.SECONDS);
    }

    public Map<Object, Object> getExecutionProgress(UUID executionId) {
        String key = EXECUTION_PROGRESS_PREFIX + executionId;
        return redisTemplate.opsForHash().entries(key);
    }

    public void incrementCounter(String counterKey) {
        redisTemplate.opsForValue().increment(counterKey);
        redisTemplate.expire(counterKey, DEFAULT_TTL_SECONDS, TimeUnit.SECONDS);
    }

    public Long getCounter(String counterKey) {
        String value = redisTemplate.opsForValue().get(counterKey);
        return value != null ? Long.parseLong(value) : 0L;
    }

    public void setValue(String key, String value, long ttlSeconds) {
        redisTemplate.opsForValue().set(key, value, ttlSeconds, TimeUnit.SECONDS);
    }

    public Optional<String> getValue(String key) {
        return Optional.ofNullable(redisTemplate.opsForValue().get(key));
    }

    public void deleteKey(String key) {
        redisTemplate.delete(key);
    }

    public Set<String> getKeys(String pattern) {
        return redisTemplate.keys(pattern);
    }
}
