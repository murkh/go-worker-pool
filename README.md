# go-worker-pool

A small Go library and demo HTTP server for running batches of jobs with **bounded concurrency**, **fail-fast error propagation**, and **graceful shutdown with draining**.

## Why

Spawning one goroutine per item is easy, but it falls apart in production:

- Unbounded goroutines can overwhelm downstream services, databases, or memory.
- When one job fails, the rest keep running and waste work.
- On `SIGTERM` (deploys, autoscaling, Kubernetes pod eviction), in-flight work gets killed mid-way.

This project shows a minimal, idiomatic pattern that solves all three using only a buffered channel as a semaphore and `golang.org/x/sync/errgroup`.

## Features

- **Bounded concurrency** — at most `maxConcurrent` jobs run at once.
- **Fail fast** — the first error cancels the shared context so sibling jobs can stop early.
- **Graceful drain** — on shutdown, no new jobs are scheduled; in-flight jobs get a grace period to finish.
- **Context-aware jobs** — every job receives a `context.Context` and should honour cancellation.

## How it works

```mermaid
flowchart LR
    J[Jobs slice] --> S{Semaphore<br/>cap = maxConcurrent}
    S -->|slot free| W1[Worker]
    S -->|slot free| W2[Worker]
    S -->|slot free| W3[Worker]
    W1 & W2 & W3 --> G[errgroup]
    G -->|first error| C[Cancel shared ctx]
    C -.-> W1 & W2 & W3
    G -->|all done| R[Return result]
```

Each job takes a slot in the buffered channel before it starts and gives the slot back when it finishes. When a job fails, `errgroup` cancels the shared context, so the other jobs can stop early.

### Graceful shutdown

```mermaid
sequenceDiagram
    participant OS
    participant Server
    participant Pool
    participant Jobs as In-flight jobs

    OS->>Server: SIGTERM
    Server->>Server: Stop accepting connections
    Server->>Pool: shutdownCtx cancelled
    Pool->>Pool: Stop scheduling new jobs
    Pool->>Jobs: Wait (up to drainCtx deadline)
    alt Jobs finish in time
        Jobs-->>Pool: done
        Pool-->>Server: result
    else Drain timeout
        Pool-->>Server: "drain timed out" error
    end
    Server->>OS: exit
```

## Project layout

```
.
├── main.go            # Demo HTTP server exposing POST /batch
└── pool/
    ├── pool.go        # RunPool and RunWithDrain
    └── pool_test.go   # Concurrency-limit and error-propagation tests
```

## Requirements

- Go 1.26+

## Getting started

```bash
git clone https://github.com/murkh/go-worker-pool.git
cd go-worker-pool
go run .
```

The server listens on `:8080`.

### Example request

```bash
curl -X POST http://localhost:8080/batch \
  -H "Content-Type: application/json" \
  -d '{"items": ["a", "b", "c", "d"], "max_concurrent": 2}'
```

Response:

```json
{"status":"completed","processed":4}
```

Each demo job sleeps 50 ms. An item named `"poison"` fails on purpose, so you can see fail-fast behaviour:

```bash
curl -X POST http://localhost:8080/batch \
  -d '{"items": ["a", "poison", "c"]}'
# job 1 failed: downstream rejected item "poison"
```

If `max_concurrent` is missing or `<= 0`, it defaults to `10`.

## Library usage

```go
import "github.com/murkh/go-worker-pool/pool"

jobs := []pool.Job{
    func(ctx context.Context) error { /* work */ return nil },
    // ...
}

// Simple bounded pool, cancels on first error.
err := pool.RunPool(ctx, jobs, 5)

// Pool that stops scheduling when shutdownCtx is cancelled,
// then waits up to drainCtx's deadline for running jobs.
err = pool.RunWithDrain(shutdownCtx, drainCtx, jobs, 5)
```

### API

| Function | Behaviour |
|---|---|
| `RunPool(ctx, jobs, maxConcurrent)` | Runs jobs with at most `maxConcurrent` in flight. Returns the first error and cancels the rest. |
| `RunWithDrain(shutdownCtx, drainCtx, jobs, maxConcurrent)` | Like `RunPool`, but stops scheduling when `shutdownCtx` is done and waits for in-flight jobs until `drainCtx` expires. |

Both return an error if `maxConcurrent <= 0`.

## Graceful shutdown

On `SIGINT`/`SIGTERM` the server:

1. Stops accepting new HTTP connections (20 s timeout).
2. Stops scheduling new jobs in active batches.
3. Lets running jobs finish within a 15 s per-batch drain window.

## Running tests

```bash
go test ./... -race
```
