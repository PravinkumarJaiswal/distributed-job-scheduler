# Distributed Job Scheduler & Worker Runtime

A runnable Go project demonstrating a coordinator/worker architecture for submitting, prioritizing, dispatching, executing, retrying, and tracking background jobs. Redis stores job state and provides atomic queue operations.

> **Implementation honesty:** The current version uses a small JSON-over-HTTP control plane and worker polling. The resume mentions gRPC; gRPC transport is a clearly identified extension, not implemented in this repository. Do not describe this version as using gRPC until that transport is added and tested.

## Implemented

- Job submission with `low`, `normal`, and `high` priorities.
- Atomic priority-aware job claiming using a Redis Lua script.
- Coordinator and independently running worker processes.
- Worker registration and heartbeat timestamps.
- Job status and result retrieval.
- Per-job execution timeout and bounded retry attempts.
- Retry scheduling with a configurable delay.
- Idempotency key support for duplicate submissions.
- Redis persistence for job metadata and queue state.
- Recovery of jobs left `running` after worker/coordinator interruption: stale jobs are re-queued or marked failed after the attempt limit.
- Graceful HTTP server shutdown and worker cancellation.
- Unit tests for priority ordering, retry policy, and job validation.
- Docker Compose environment for Redis, coordinator, and worker.

## Architecture

```mermaid
flowchart LR
    Client[Client / curl] -->|POST /jobs| API[Coordinator HTTP API]
    API --> Redis[(Redis)]
    Redis -->|priority queues| Worker[Worker Runtime]
    Worker -->|claim / heartbeat / complete| API
    Worker -->|job execution| Handler[Task Handler]
    API -->|status / result| Client
```

The coordinator owns job state transitions. Workers request a job, execute the registered handler, and report completion or failure. Redis Lua scripts make queue claiming atomic across concurrent workers.

## Requirements

- Go 1.22+
- Docker Desktop (recommended) or Redis 7+
- PowerShell, Bash, or another terminal

## Run with Docker Compose

```bash
docker compose up --build
```

Coordinator listens on `http://localhost:8080`. Compose starts one worker. Submit a sample job:

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"echo","payload":{"message":"hello from worker"},"priority":"high","max_attempts":3}'
```

Copy the returned `id`, then check:

```bash
curl http://localhost:8080/jobs/JOB_ID
```

To run additional local worker processes, set a unique `WORKER_ID` for each process and point `COORDINATOR_URL` to the coordinator address. Avoid scaling the single Compose worker service as-is because its example `WORKER_ID` is fixed; duplicate worker IDs make worker ownership ambiguous.

## Run locally

Start Redis:

```bash
docker run --rm -p 6379:6379 redis:7-alpine
```

In terminal 1:

```bash
go run ./cmd/scheduler coordinator
```

In terminal 2:

```bash
WORKER_ID=worker-local-1 go run ./cmd/scheduler worker
```

On Windows PowerShell, set the worker ID like this:

```powershell
$env:WORKER_ID="worker-local-1"
go run ./cmd/scheduler worker
```

## API

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Health check |
| `POST` | `/jobs` | Submit a job |
| `GET` | `/jobs/{id}` | Get job status and result |
| `POST` | `/internal/workers/register` | Register worker |
| `POST` | `/internal/workers/heartbeat` | Update worker heartbeat |
| `POST` | `/internal/jobs/claim` | Atomically claim highest-priority available job |
| `POST` | `/internal/jobs/{id}/complete` | Mark job successful |
| `POST` | `/internal/jobs/{id}/fail` | Record failure and retry if eligible |

### Job request

```json
{
  "type": "echo",
  "payload": {"message": "hello"},
  "priority": "high",
  "max_attempts": 3,
  "idempotency_key": "optional-client-key"
}
```

Built-in handlers: `echo`, `sleep`. Unknown job types fail and follow the retry policy.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_PASSWORD` | empty | Redis password |
| `REDIS_DB` | `0` | Redis database |
| `HTTP_ADDR` | `:8080` | Coordinator bind address |
| `COORDINATOR_URL` | `http://localhost:8080` | URL used by workers to reach the coordinator |
| `WORKER_ID` | generated | Worker identity |
| `POLL_INTERVAL` | `1s` | Worker polling interval |
| `HEARTBEAT_INTERVAL` | `5s` | Worker heartbeat interval |
| `JOB_TIMEOUT` | `30s` | Per-job timeout |
| `MAX_ATTEMPTS` | `3` | Default maximum attempts |

## Tests

```bash
go test ./...
go test -race ./...
```

## Job lifecycle

`queued -> running -> succeeded`

On execution failure or timeout:

`running -> queued` (if attempts remain), otherwise `running -> failed`.

Jobs have at-least-once execution semantics. A worker can complete a task and crash before reporting completion, so handlers should be idempotent. The idempotency key prevents duplicate job creation; it does not provide exactly-once execution.

## Limitations and next steps

- HTTP/JSON is used instead of the gRPC transport named in the resume.
- The sample handlers are `echo` and `sleep`; add application-specific handlers in `internal/worker/handlers.go`.
- Authentication, authorization, TLS, rate limiting, and multi-tenant isolation are not implemented.
- Redis is a single-node dependency in the provided Compose setup; Redis Sentinel/Cluster and operational failover are not configured.
- Benchmarks are not claimed as measured results. Add workload-specific benchmarks before publishing throughput or latency numbers.
- A production deployment should add metrics/tracing, dead-letter handling, schema/version management, and load/failure tests.

## Suggested interview discussion

Be ready to explain atomic claiming, priority starvation trade-offs, at-least-once delivery, idempotent handlers, heartbeat-based recovery, retry backoff, and why job state transitions must be coordinated with queue updates.
