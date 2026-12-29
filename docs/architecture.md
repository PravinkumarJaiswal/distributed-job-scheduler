# Architecture and Design Notes

## Components

- **Coordinator:** HTTP API, job state transitions, Redis persistence, queue claims.
- **Worker runtime:** registers, heartbeats, claims work, executes handlers, reports outcomes.
- **Redis:** stores job documents, idempotency keys, priority sorted sets, worker heartbeat hashes, and worker lease keys.

## Priority and claiming

Three sorted sets are used: `jobs:queue:high`, `jobs:queue:normal`, and `jobs:queue:low`. A Redis Lua script checks them in priority order and removes one job atomically. This prevents two workers from claiming the same queue entry. Strict priority can starve low-priority jobs under sustained high-priority traffic; weighted fairness is a future improvement.

## Delivery semantics

Execution is at-least-once. A worker may execute a job and crash before the coordinator records success. A lease expiry allows recovery and requeue, so a handler may execute more than once. Handlers should therefore be idempotent.

## Recovery

The coordinator performs a startup scan for jobs marked `running` whose lease key no longer exists. It requeues jobs with attempts remaining and marks exhausted jobs failed. This is a simple demonstrator recovery mechanism; a production service should run periodic recovery and use robust lease renewal tied to active execution.

## State transitions

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> running: worker claims
  running --> succeeded: completion
  running --> queued: retry / recovery
  running --> failed: attempts exhausted
```

## Security boundary

The internal worker endpoints are not authenticated in this learning project. Do not expose them to an untrusted network. Add service identity, TLS, authorization, request validation, and audit events before production use.
