package com.orchestrator.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
@RequiredArgsConstructor
@Slf4j
public class ExecutionWebSocketHandler extends TextWebSocketHandler {

    private final ObjectMapper objectMapper;
    private final Map<String, CopyOnWriteArrayList<WebSocketSession>> executionSessions = new ConcurrentHashMap<>();
    private final Map<String, WebSocketSession> allSessions = new ConcurrentHashMap<>();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String executionId = extractExecutionId(session);
        allSessions.put(session.getId(), session);

        if (executionId != null) {
            executionSessions.computeIfAbsent(executionId, k -> new CopyOnWriteArrayList<>()).add(session);
            log.info("WebSocket connected: sessionId={}, executionId={}", session.getId(), executionId);
        } else {
            log.info("WebSocket connected: sessionId={}", session.getId());
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String executionId = extractExecutionId(session);
        allSessions.remove(session.getId());

        if (executionId != null) {
            CopyOnWriteArrayList<WebSocketSession> sessions = executionSessions.get(executionId);
            if (sessions != null) {
                sessions.remove(session);
                if (sessions.isEmpty()) {
                    executionSessions.remove(executionId);
                }
            }
        }
        log.info("WebSocket disconnected: sessionId={}", session.getId());
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        log.debug("Received WS message: {}", message.getPayload());
    }

    public void broadcastExecutionUpdate(UUID executionId, String status, String errorMessage) {
        Map<String, Object> payload = new ConcurrentHashMap<>();
        payload.put("type", "EXECUTION_UPDATE");
        payload.put("executionId", executionId.toString());
        payload.put("status", status);
        if (errorMessage != null) {
            payload.put("errorMessage", errorMessage);
        }
        payload.put("timestamp", java.time.LocalDateTime.now().toString());

        broadcastToExecution(executionId.toString(), payload);
        broadcastToAll(payload);
    }

    public void broadcastTaskUpdate(UUID executionId, UUID taskId, String status) {
        Map<String, Object> payload = new ConcurrentHashMap<>();
        payload.put("type", "TASK_UPDATE");
        payload.put("executionId", executionId.toString());
        payload.put("taskId", taskId.toString());
        payload.put("status", status);
        payload.put("timestamp", java.time.LocalDateTime.now().toString());

        broadcastToExecution(executionId.toString(), payload);
    }

    private void broadcastToExecution(String executionId, Map<String, Object> payload) {
        CopyOnWriteArrayList<WebSocketSession> sessions = executionSessions.get(executionId);
        if (sessions != null) {
            String message = serialize(payload);
            sessions.forEach(session -> sendMessage(session, message));
        }
    }

    private void broadcastToAll(Map<String, Object> payload) {
        String message = serialize(payload);
        allSessions.values().stream()
                .filter(s -> !isSubscribedToExecution(s))
                .forEach(session -> sendMessage(session, message));
    }

    private boolean isSubscribedToExecution(WebSocketSession session) {
        String executionId = extractExecutionId(session);
        return executionId != null;
    }

    private void sendMessage(WebSocketSession session, String message) {
        if (session.isOpen()) {
            try {
                session.sendMessage(new TextMessage(message));
            } catch (IOException e) {
                log.error("Failed to send WebSocket message: sessionId={}", session.getId(), e);
            }
        }
    }

    private String extractExecutionId(WebSocketSession session) {
        String uri = session.getUri() != null ? session.getUri().toString() : "";
        String[] parts = uri.split("/");
        if (parts.length > 0) {
            String lastPart = parts[parts.length - 1];
            try {
                UUID.fromString(lastPart);
                return lastPart;
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        return null;
    }

    private String serialize(Object object) {
        try {
            return objectMapper.writeValueAsString(object);
        } catch (Exception e) {
            log.error("Failed to serialize WebSocket payload", e);
            return "{}";
        }
    }

    public int getConnectedSessionCount() {
        return allSessions.size();
    }
}
