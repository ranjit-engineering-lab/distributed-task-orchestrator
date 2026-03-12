# Distributed Task Orchestrator

A production-grade microservices workflow engine with visual DAG builder, fault-tolerant retries, and real-time execution monitoring.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      API Gateway / Ingress                      │
└─────────────────────────┬───────────────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────────────┐
│                  Spring Boot Application                        │
│   ┌─────────────┐  ┌──────────────┐  ┌──────────────────────┐   │
│   │ REST API    │  │  WebSocket   │  │   Scheduler Service  │   │
│   │ Controllers │  │  Handler     │  │   (Cron triggers)    │   │
│   └──────┬──────┘  └──────┬───────┘  └──────────────────────┘   │
│          │                │                                     │
│   ┌──────▼────────────────▼──────────────────────────────────┐  │
│   │              Workflow Orchestration Service              │  │
│   │    ┌─────────────────┐  ┌──────────────────────────┐     │  │
│   │    │  DAG Validation │  │  Task Retry Logic (EBO)  │     │  │
│   │    └─────────────────┘  └──────────────────────────┘     │  │
│   └────────────────────────────────────────────────────────--┘  │
│                                                                 │
│   ┌─────────────────────────────────────────────────────────┐   │
│   │                  Kafka Layer                            │   │
│   │  ┌──────────────┐          ┌───────────────────────┐    │   │
│   │  │  Producers   │          │     Consumers         │    │   │
│   │  │ task-dispatch│          │ TaskDispatchConsumer  │    │   │
│   │  │ task-result  │          │ TaskResultConsumer    │    │   │
│   │  │ task-retry   │          │                       │    │   │
│   │  └──────────────┘          └───────────────────────┘    │   │
│   └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│   ┌──────────────┐  ┌────────────────┐  ┌──────────────────┐    │
│   │  PostgreSQL  │  │     Redis      │  │  Task Executor   │    │
│   │  (JPA/Flyway)│  │ (State/Locks)  │  │  (HTTP/Script/..)│    │
│   └──────────────┘  └────────────────┘  └──────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
```

## Tech Stack

| Component       | Technology                  |
|-----------------|-----------------------------|
| Framework       | Spring Boot 3.2             |
| Message Broker  | Apache Kafka 7.5            |
| Cache/State     | Redis 7 (Lettuce client)    |
| Database        | PostgreSQL 16               |
| Migrations      | Flyway                      |
| Containerization| Docker + Docker Compose     |
| Orchestration   | Kubernetes (k8s)            |
| Monitoring      | Prometheus + Grafana        |
| API Docs        | SpringDoc OpenAPI (Swagger) |
| Security        | Spring Security (Basic Auth)|

## Key Features

- **Visual DAG Builder** - Define task dependencies via JSON DAG definition
- **Fault-Tolerant Retries** - Fixed, exponential backoff, and linear retry policies
- **Real-Time Monitoring** - WebSocket-based live execution updates
- **Multiple Task Types** - HTTP, Kafka, DB, Script, Email, Wait, Conditional
- **Distributed Locking** - Redis-based task locking for idempotent execution
- **Horizontal Scaling** - Kubernetes HPA with 2-10 replicas
- **Scheduled Workflows** - Cron-based execution scheduling
- **Metrics** - Prometheus/Grafana dashboards

## Project Structure

```
src/main/java/com/orchestrator/
├── DistributedTaskOrchestratorApplication.java
├── config/
│   ├── AsyncConfig.java           # Thread pool configuration
│   ├── JacksonConfig.java         # JSON serialization
│   ├── KafkaConfig.java           # Kafka producer/consumer setup
│   ├── RedisConfig.java           # Redis connection config
│   ├── SecurityConfig.java        # Spring Security (Basic Auth)
│   └── WebSocketConfig.java       # WebSocket endpoint registration
├── controller/
│   ├── WorkflowController.java    # CRUD for workflows
│   ├── ExecutionController.java   # Trigger and monitor executions
│   └── MetricsController.java     # System metrics endpoint
├── kafka/
│   ├── producer/
│   │   └── KafkaProducerService.java
│   └── consumer/
│       ├── TaskDispatchConsumer.java
│       └── TaskResultConsumer.java
├── model/
│   ├── entity/
│   │   ├── Workflow.java
│   │   ├── WorkflowTask.java
│   │   ├── WorkflowExecution.java
│   │   ├── TaskExecution.java
│   │   └── WorkflowSchedule.java
│   ├── dto/           (Request/Response DTOs)
│   └── enums/         (TaskStatus, WorkflowStatus, TaskType, RetryPolicy)
├── repository/        (Spring Data JPA repositories)
├── redis/
│   └── RedisService.java          # Distributed state/locking
├── scheduler/
│   └── WorkflowSchedulerService.java
├── service/
│   ├── WorkflowService.java
│   ├── WorkflowOrchestrationService.java
│   ├── DagValidationService.java
│   └── TaskExecutorService.java
├── websocket/
│   └── ExecutionWebSocketHandler.java
└── exception/
    ├── GlobalExceptionHandler.java
    ├── ResourceNotFoundException.java
    └── WorkflowValidationException.java
```

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Java 17+ (for local development)
- Maven 3.9+

### Run with Docker Compose

```bash
# Clone the repo
git clone <repo-url>
cd distributed-task-orchestrator

# Start all services
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f app
```

### Services

| Service     | URL                          | Credentials       |
|-------------|------------------------------|-------------------|
| API         | http://localhost:8080        | admin / admin123  |
| Swagger UI  | http://localhost:8080/swagger-ui.html | -      |
| Kafka UI    | http://localhost:8090        | -                 |
| Grafana     | http://localhost:3000        | admin / admin     |
| Prometheus  | http://localhost:9090        | -                 |

## API Usage

### Create a Workflow

```bash
curl -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -u admin:admin123 \
  -d '{
    "name": "My ETL Pipeline",
    "description": "Extract, transform, load",
    "maxRetries": 3,
    "timeoutSeconds": 3600,
    "tasks": [
      {
        "name": "Extract",
        "taskType": "HTTP_REQUEST",
        "taskConfig": "{\"url\":\"https://api.example.com/data\",\"method\":\"GET\"}",
        "positionX": 100,
        "positionY": 100
      },
      {
        "name": "Transform",
        "taskType": "SCRIPT_EXECUTION",
        "taskConfig": "{\"script\":\"transform.py\"}",
        "positionX": 300,
        "positionY": 100,
        "dependencyIds": ["<extract-task-id>"]
      }
    ]
  }'
```

### Trigger Execution

```bash
curl -X POST http://localhost:8080/api/v1/workflows/{id}/execute \
  -H "Content-Type: application/json" \
  -u admin:admin123 \
  -d '{"triggerType": "MANUAL", "triggeredBy": "admin"}'
```

### Monitor via WebSocket

```javascript
const ws = new WebSocket('ws://localhost:8080/ws/executions/{executionId}');
ws.onmessage = (event) => {
  const update = JSON.parse(event.data);
  console.log('Update:', update.type, update.status);
};
```

## Kubernetes Deployment

```bash
# Apply namespace and configs
kubectl apply -f k8s/config.yaml

# Deploy the application
kubectl apply -f k8s/deployment.yaml

# Scale manually
kubectl scale deployment orchestrator-app --replicas=5 -n orchestrator

# View status
kubectl get pods -n orchestrator
kubectl logs -f deployment/orchestrator-app -n orchestrator
```

## Retry Policies

| Policy              | Behavior                              |
|---------------------|---------------------------------------|
| `NO_RETRY`          | Fail immediately                      |
| `FIXED_DELAY`       | Wait fixed ms between retries         |
| `EXPONENTIAL_BACKOFF`| Delay doubles: 1s, 2s, 4s, 8s...    |
| `LINEAR_BACKOFF`    | Delay increases linearly: 1s, 2s, 3s |

## Supported Task Types

| Type                | Description                          |
|---------------------|--------------------------------------|
| `HTTP_REQUEST`      | Make GET/POST HTTP calls             |
| `KAFKA_PUBLISH`     | Publish message to Kafka topic       |
| `DATABASE_QUERY`    | Execute SQL queries                  |
| `SCRIPT_EXECUTION`  | Run shell scripts                    |
| `EMAIL_NOTIFICATION`| Send email notifications             |
| `WAIT`              | Pause execution for N milliseconds   |
| `CONDITIONAL`       | Branch logic based on condition      |
| `PARALLEL_GATEWAY`  | Fan-out parallel execution           |
| `MERGE_GATEWAY`     | Merge parallel branches              |

## Default Credentials

- **Admin**: `admin` / `admin123`
- **User**: `user` / `user123`

> Change credentials before production deployment!
