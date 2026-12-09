# kafein

A lightweight, type-safe Go concurrency and durability library for coalescing high-frequency writes into batched operations without overwhelming downstream databases.

`kafein` provides two execution primitives tailored to different consistency and latency trade-offs:
* **`syncq`**: Synchronous work-coalescing batcher for **strong consistency** with bounded caller deadlines.
* **`asyncq`**: WAL-backed asynchronous queue for **non-blocking ingestion** and crash-recoverable durability.

## Architecture Overview

```text
syncq :  [N Callers] --AddTaskQ(ctx, T)--> [Batcher] --Run(func(ctx, []Task[T, R]) error)--> [DB / Sink] --task.SendOutput/Err--> [Callers]
asyncq:  [N Callers] --AddTaskQ(T)-------> [WAL Ring Buffer + fsync] ---------------------> [Worker: Run(func([]T) error)] -----> [DB / Sink]
```

| Feature | `syncq` (Synchronous Batcher) | `asyncq` (Asynchronous WAL Queue) |
| :--- | :--- | :--- |
| **Ingestion Behavior** | Blocking with `context.Context` deadline (`AddTaskQ`) | Non-blocking, fire-and-forget (`AddTaskQ`) |
| **Caller Feedback** | Encapsulated `atomic.Bool` reply (`SendOutput` / `SendError`) | Decoupled (no reply channel) |
| **Worker Lifecycle** | Self-managed background loop (`Run(func(ctx, []Task[T, R]) error)`) | Self-managed background flusher (`Run(func([]T) error)`) |
| **Durability Model** | Caller-driven consistency (in-flight wait) | Pre-allocated ring-buffer WAL + background `fsync` |
| **Primary Use Case** | Financial mutations, balance updates, transactional writes | High-volume telemetry, audit logs, event ingestion |

---

## Quick Start

### 1. `syncq` — Synchronous Work-Coalescing Batcher
Returns a type-safe `worker` and `producer`. Concurrent callers block on `AddTaskQ` until their batch is flushed or their `context.Context` deadline expires. `worker.Run` manages its own background goroutine, passing a slice of `syncq.Task[Input, Output]` that encapsulates the input (`GetInput()`) alongside an `atomic.Bool`-guarded reply channel (`SendOutput` / `SendError`) to guarantee single-delivery replies without double-send panics.

```go
package main

import (
	"context"
	"time"

	"github.com/riorichard-portfolio/kafein/syncq"
)

type PaymentTask struct {
	OrderID string
	Amount  int64
}

type PaymentReceipt struct {
	TxID string
}

func main() {
	worker, producer := syncq.New[PaymentTask, PaymentReceipt](syncq.Config{
		WorkerBatchSize: 100,
		FTimeout:        5 * time.Millisecond,
	})

	// Starts internal background batch consumer
	worker.Run(func(ctx context.Context, tasks []syncq.Task[PaymentTask, PaymentReceipt]) error {
		inputs := make([]PaymentTask, len(tasks))
		for i := range tasks {
			inputs[i] = tasks[i].GetInput()
		}

		// Execute a single batched DB transaction for all items
		receipts, err := processBatchTx(ctx, inputs)
		for i := range tasks {
			if err != nil {
				tasks[i].SendError(err) // Atomic & idempotent per-caller reply
				continue
			}
			tasks[i].SendOutput(receipts[i])
		}
		return nil
	})

	// Concurrent caller with strict deadline
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	receipt, err := producer.AddTaskQ(ctx, PaymentTask{OrderID: "ORD-101", Amount: 250000})
	_, _ = receipt, err
}
```

### 2. `asyncq` — WAL-Backed Asynchronous Queue
Designed for fire-and-forget ingestion where callers must not block on downstream I/O. Tasks are appended to a named ring-buffer Write-Ahead Log (WAL) backed by OS page cache and background `fsync`, with decoupled reader/writer cursors for crash recovery.

```go
package main

import (
	"log"

	"github.com/riorichard-portfolio/kafein/asyncq"
)

type AuditEvent struct {
	UserID string
	Action string
}

func main() {
	worker, producer, err := asyncq.New[AuditEvent]("audit_segment", asyncq.Config{
		WorkerBatchSize: 500,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Starts internal background flusher (decoupled from caller lifecycle)
	worker.Run(func(tasks []AuditEvent) error {
		return persistAuditBatch(tasks)
	})

	// Non-blocking fire-and-forget ingestion
	producer.AddTaskQ(AuditEvent{UserID: "usr-42", Action: "LOGIN"})
}
```

---

## Empirical Benchmarks (`k6`)

Validated under local stress testing against PostgreSQL(syncq) using `k6`:
* **`syncq`**: Sustained **5,500–7,000+ write RPS** by collapsing concurrent row mutations into batched database transactions with **100% reconciliation accuracy** and zero lost updates.
* **`asyncq`**: Sustained **~5,900 RPS across 645,000+ requests** with a **0.00% error rate**.

---

## Architecture Decision Records (ADRs)

Detailed low-level design notes—covering ring-buffer cursor coordination, `fsync` coalescing trade-offs, and crash-recovery guarantees—are documented in [`docs/adr/`](./docs/adr).