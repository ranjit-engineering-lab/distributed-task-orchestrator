package com.orchestrator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.model.dto.WorkflowRequest;
import com.orchestrator.model.dto.WorkflowTaskRequest;
import com.orchestrator.model.enums.TaskType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class WorkflowControllerIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @WithMockUser(username = "admin", roles = {"ADMIN"})
    void createWorkflow_withValidRequest_shouldReturnCreated() throws Exception {
        WorkflowTaskRequest taskRequest = new WorkflowTaskRequest();
        taskRequest.setName("Test Task");
        taskRequest.setTaskType(TaskType.HTTP_REQUEST);
        taskRequest.setTaskConfig("{\"url\":\"https://api.example.com\",\"method\":\"GET\"}");

        WorkflowRequest request = new WorkflowRequest();
        request.setName("Test Workflow");
        request.setDescription("Integration test workflow");
        request.setTasks(List.of(taskRequest));

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.name").value("Test Workflow"));
    }

    @Test
    @WithMockUser(username = "admin", roles = {"ADMIN"})
    void createWorkflow_withInvalidRequest_shouldReturnBadRequest() throws Exception {
        WorkflowRequest request = new WorkflowRequest();
        // name is missing

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void createWorkflow_withoutAuth_shouldReturnUnauthorized() throws Exception {
        WorkflowRequest request = new WorkflowRequest();
        request.setName("Test");

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @WithMockUser(username = "admin", roles = {"ADMIN"})
    void getWorkflow_withNonExistentId_shouldReturnNotFound() throws Exception {
        mockMvc.perform(get("/api/v1/workflows/00000000-0000-0000-0000-000000000000"))
                .andExpect(status().isNotFound());
    }

    @Test
    @WithMockUser(username = "admin", roles = {"ADMIN"})
    void listWorkflows_shouldReturnPagedResults() throws Exception {
        mockMvc.perform(get("/api/v1/workflows")
                        .param("page", "0")
                        .param("size", "10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").exists());
    }
}
