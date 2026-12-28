# asyncq

[![Crates.io](https://img.shields.io/crates/v/asyncq.svg)](https://crates.io/crates/asyncq)
[![Documentation](https://docs.rs/asyncq/badge.svg)](https://docs.rs/asyncq)
[![CI](https://github.com/biplabku/asyncq/actions/workflows/ci.yml/badge.svg)](https://github.com/biplabku/asyncq/actions/workflows/ci.yml)
[![License](https://img.shields.io/crates/l/asyncq.svg)](LICENSE-MIT)

**Type-safe background jobs for Rust.** Define once with `#[derive(Job)]`, run anywhere.

```toml
[dependencies]
asyncq = "0.2"
asyncq-redis = "0.2"   # Redis backend (recommended for production)
# asyncq-postgres = "0.2"  # PostgreSQL backend — no Redis needed
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

> **Note:** `#[derive(Job)]` comes from `asyncq` directly — you do not need to add `asyncq-derive` as a separate dependency.

## Why asyncq?

Most Rust job queues copy the Tower/Service pattern — you write boilerplate for every job type. asyncq takes a different approach: **derive macros with compile-time validation**.

```rust
// asyncq — define your job, implement perform, done
#[derive(Job, Serialize, Deserialize)]
#[job(queue = "emails", retries = 3)]
struct WelcomeEmail { to: String }

impl Perform for WelcomeEmail {
    async fn perform(self, ctx: JobContext) -> JobResult {
        send_email(&self.to).await
    }
}
```

Compare to apalis (Tower-based):
```rust
// apalis — define job, define service, define layer, wire builder
struct WelcomeEmail { to: String }
async fn send_email(job: WelcomeEmail, ctx: JobContext) -> Result<(), Error> { ... }

WorkerBuilder::new("email-worker")
    .layer(RetryLayer::new(DefaultRetryPolicy))
    .layer(TimeoutLayer::new(Duration::from_secs(30)))
    .source(storage.clone())
    .build_fn(send_email)
```

**asyncq moves configuration to the type level** — retries, timeouts, and queue names are part of the job definition, not runtime wiring. Typos become compile errors.

## Quick start

```rust
use asyncq::{Job, Perform, JobContext, JobResult, Queue, Worker};
use asyncq_redis::RedisBackend;
use serde::{Serialize, Deserialize};

#[derive(Job, Serialize, Deserialize)]
#[job(queue = "emails", retries = 3)]
struct WelcomeEmail { to: String }

impl Perform for WelcomeEmail {
    async fn perform(self, _ctx: JobContext) -> JobResult {
        println!("Sending to {}", self.to);
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    let backend = RedisBackend::new("redis://127.0.0.1/").await.unwrap();
    let queue = Queue::new(backend);

    // Enqueue from anywhere
    queue.enqueue(WelcomeEmail { to: "user@example.com".into() }).await.unwrap();

    // Process
    Worker::new(queue)
        .register::<WelcomeEmail>()
        .concurrency(10)
        .run()
        .await;
}
```

## Features

### State injection

Pass app state once at startup. Access via `ctx.state::<T>()` — same pattern as axum.

```rust
let pool = Arc::new(PgPool::connect("postgres://...").await?);
let queue = Queue::new(backend).with_state(Arc::clone(&pool));

impl Perform for ProcessOrder {
    async fn perform(self, ctx: JobContext) -> JobResult {
        let pool = ctx.state::<Arc<PgPool>>().expect("pool");
        sqlx::query!("UPDATE orders SET status = 'processed' WHERE id = $1", self.id)
            .execute(pool.as_ref()).await?;
        Ok(())
    }
}
```

### Scheduling

```rust
queue.enqueue(job).await?;                                    // now
queue.enqueue_in(job, Duration::from_secs(3600)).await?;      // 1 hour
queue.enqueue_at(job, Utc::now() + Duration::days(1)).await?; // tomorrow
```

### Cron scheduling

Run jobs on a recurring schedule:

```rust
use asyncq::Scheduler;

#[derive(Job, Serialize, Deserialize, Default)]
#[job(queue = "reports")]
struct DailyReport;

let scheduler = Scheduler::new(queue.clone())
    .register::<DailyReport>("0 0 9 * * *")      // every day at 9am
    .register::<WeeklyDigest>("0 0 0 * * Sun");  // every Sunday at midnight

// Run alongside your worker
tokio::select! {
    _ = scheduler.run() => {}
    _ = worker.run() => {}
}
```

Cron format: `second minute hour day-of-month month day-of-week`

### Error handling

```rust
impl Perform for ProcessPayment {
    async fn perform(self, ctx: JobContext) -> JobResult {
        match charge_card(&self.token).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_retryable() => Err(JobError::retry(e)),   // retry with backoff
            Err(e) => Err(JobError::discard(e)),                     // skip to DLQ
        }
    }
}
```

Backoff is exponential: `30s × 2^attempt`, capped at 1 hour.

A job that panics counts as a failed attempt: it is retried, then moved to the dead-letter queue with the panic
message. This needs the default `panic = "unwind"`.

### Job attributes

```rust
#[derive(Job, Serialize, Deserialize)]
#[job(
    queue = "payments",    // required
    retries = 5,           // default: 10
    timeout_secs = 30,     // optional
    kind = "ProcessPay",   // optional: custom type identifier
)]
struct ProcessPayment { amount_cents: u64 }
```

A job that passes `timeout_secs` is stopped at its next `.await` and counts as a failed attempt. Code that blocks the
thread can't be interrupted.

### Worker options

```rust
Worker::new(queue)
    .register::<WelcomeEmail>()
    .register::<ProcessPayment>()
    .concurrency(20)                          // concurrent jobs
    .queues(["critical", "default", "low"])   // priority order
    .stuck_timeout(Duration::from_secs(120))  // requeue stuck jobs
    .run()
    .await;
```

Use the same `stuck_timeout` for all workers that share a Redis or Postgres database. Workers recover stuck jobs from
every queue in it, so one with a much shorter timeout can re-run another's jobs.

### Graceful shutdown

```rust
worker.run_graceful(async {
    tokio::signal::ctrl_c().await.ok();
}).await;
```

The worker stops claiming, waits for its running jobs to finish, and returns. Wrap the call in `tokio::time::timeout`
to limit the wait.

### Dead-letter queue

```rust
let dead = queue.dead_jobs("payments", 50, 0).await?;
queue.retry_dead(dead[0].id).await?;           // retry one
queue.retry_all_dead("payments").await?;       // retry all
```

### Queue stats

```rust
let stats = queue.stats("emails").await?;
println!("pending={} running={} dead={}", stats.pending, stats.running, stats.dead);
```

## Tested under faults

asyncq is tested with [queue-chaos](https://github.com/biplabku/queue-chaos), a fault-injection harness that runs a
steady stream of jobs while it kills workers, pauses them past their lease, restarts the broker, and cuts the network
between workers and the broker. A checker then reads the event log and counts jobs that were lost or that ran on
two workers at the same time.

The harness found five bugs in earlier versions, all fixed:

- **0.2.0:** workers didn't heartbeat, so long jobs were reaped and re-run while still running; the Redis reaper
  wasn't exclusive, so two workers could run the same job; reaped jobs never reached the dead-letter queue; a
  stale worker that resumed could ack or nack a job someone else had already re-claimed.
- **0.2.1:** Redis state transitions (claim, reap, ack/nack, delayed promotion) ran as several commands, so a worker
  killed in between could strand a job. Each transition is now a single Lua script.

Three more, found by reading the code rather than by the harness, are fixed in **0.2.3**: a panicking job stayed
"running" and was never retried, `timeout_secs` was ignored, and a worker with no free slot could hold a job that
another worker then ran too. The results below are from the versions shown and haven't been rerun on 0.2.3.

Results (full tables, settings and raw data in
[FINDINGS.md](https://github.com/biplabku/queue-chaos/blob/main/FINDINGS.md)):

| Test | Version | Lost | Ran concurrently |
|---|---|---|---|
| Worker killed every 0.2 s, 24,000 jobs, Redis | 0.2.0 | 22 | 0 |
| Worker killed every 0.2 s, 24,000 jobs, Redis | 0.2.1 | 0 | 0 |
| Network partitions of 5 s and 15 s, Redis and Postgres | 0.2.1 | 0 | 0 |
| Kill, pause and broker restart, Redis and Postgres | 0.2.0 | 0 | 0 |
| Kill, pause and broker restart, Redis | 0.1.9 (control) | 0 | up to 1.1% of jobs |

asyncq is at-least-once: a job can run again if its worker dies after finishing it but before the ack, or if a
paused worker comes back after its lease expired. Make handlers idempotent.

## Architecture

`asyncq` itself defines the job model (`Job`, `Perform`, `Worker`, `Queue<B>`)
and is generic over a storage `Backend`. A backend crate (Redis or Postgres)
implements that trait to give you durable storage; an integration crate
(axum or actix-web) mounts an admin API on top of the same `Queue<B>` your
worker uses. Enqueue and worker processes both talk to the same backend, so
they can be the same binary or split across services.

```mermaid
flowchart LR
    subgraph App["Your application"]
        Producer["Producer<br/>queue.enqueue(job)"]
        WorkerNode["Worker<br/>register + run()"]
    end

    subgraph Core["asyncq (core)"]
        QueueT["Queue&lt;B&gt;<br/>generic over Backend"]
        JobTrait["Job / Perform / JobContext"]
    end

    subgraph Store["Storage backend (pick one)"]
        Redis["asyncq-redis<br/>ZSET + LIST"]
        Postgres["asyncq-postgres<br/>SKIP LOCKED"]
    end

    subgraph Admin["Framework integration (optional)"]
        Axum["asyncq-axum<br/>admin_with_queues()"]
        Actix["asyncq-actix<br/>admin_with_queues()"]
    end

    Producer -->|enqueue / enqueue_in / enqueue_at| QueueT
    QueueT -->|claim / ack / nack| Redis
    QueueT -->|claim / ack / nack| Postgres
    Redis -->|pending jobs| WorkerNode
    Postgres -->|pending jobs| WorkerNode
    WorkerNode -->|perform| JobTrait

    QueueT -. stats / dlq / retry .-> Axum
    QueueT -. stats / dlq / retry .-> Actix
```

Enqueue writes a job record into the backend; the worker polls (or blocks on)
the same backend to claim jobs, executes `Perform::perform`, and acks or
retries/dead-letters on failure. The admin crates read and mutate that same
`Queue<B>` over HTTP — they don't add a second source of truth.

## Backends and integrations

| Crate | Use case |
|-------|----------|
| [`asyncq-redis`](https://crates.io/crates/asyncq-redis) | Redis backend (recommended for production) |
| [`asyncq-postgres`](https://crates.io/crates/asyncq-postgres) | PostgreSQL — no Redis needed, transactional outbox |
| [`asyncq-axum`](https://crates.io/crates/asyncq-axum) | Axum admin API + live Prometheus metrics |
| [`asyncq-actix`](https://crates.io/crates/asyncq-actix) | Actix-web admin API + live Prometheus metrics |

### PostgreSQL + transactional outbox

Enqueue jobs in the same transaction as your business logic — if the transaction rolls back, so does the job.

```rust
use asyncq_postgres::PostgresBackend;

let backend = PostgresBackend::new("postgres://...").await?;
backend.migrate().await?;  // creates asyncq_jobs table

let mut tx = pool.begin().await?;
sqlx::query("INSERT INTO orders ...").execute(&mut *tx).await?;
backend.enqueue_in_tx("SendReceipt", "emails", payload, 3, Utc::now(), &mut tx).await?;
tx.commit().await?;  // job visible only after commit
```

### Admin API (asyncq-axum / asyncq-actix)

Mount admin endpoints to inspect and manage your queues in production.

**Axum:**
```rust
use asyncq_axum::admin_with_queues;
use axum::Router;

let app = Router::new()
    .nest("/admin", admin_with_queues(queue.clone(), vec!["emails".into(), "payments".into()]));
```

**Actix-web:**
```rust
use asyncq_actix::admin_with_queues;
use actix_web::{web, App};

App::new()
    .service(
        web::scope("/admin")
            .configure(admin_with_queues(queue.clone(), vec!["emails".into(), "payments".into()]))
    );
```

| Endpoint | Description |
|----------|-------------|
| `GET /queues/:name` | Queue stats (pending, running, dead) |
| `GET /queues/:name/dlq` | Dead jobs (paginated: `?limit=50&offset=0`) |
| `POST /queues/:name/dlq/retry-all` | Requeue all dead jobs |
| `DELETE /queues/:name/dlq/:id` | Retry one dead job by ID |
| `GET /metrics` | Live Prometheus gauges per queue |

**Prometheus output** (with `admin_with_queues`):
```
asyncq_jobs_pending{queue="emails"} 3
asyncq_jobs_running{queue="emails"} 1
asyncq_jobs_dead{queue="emails"} 0
asyncq_jobs_completed{queue="emails"} 142
```

## Testing

Use `InMemoryBackend` — no Redis required:

```rust
#[tokio::test]
async fn test_my_job() {
    let backend = InMemoryBackend::new().with_immediate_retries();
    let queue = Queue::new(backend.clone());

    queue.enqueue(MyJob { .. }).await.unwrap();
    Worker::new(queue).register::<MyJob>().run_once().await.unwrap();

    assert_eq!(backend.completed_count("default").await, 1);
}
```

`run_once()` processes all pending jobs and returns — no Ctrl-C needed.

## Feature flags

`asyncq` ships with the `scheduler` feature enabled by default. To opt out of the `cron` dependency (e.g., serverless environments where you never use `Scheduler`):

```toml
asyncq = { version = "0.2", default-features = false }
```

## Roadmap

- [x] **Cron scheduling** — `Scheduler::register::<Job>("0 0 9 * * *")`
- [x] **Actix-web integration** — `asyncq-actix` admin API + Prometheus metrics
- [x] **Live Prometheus metrics** — `admin_with_queues` exposes per-queue gauges
- [ ] **Unique jobs** — deduplicate by payload hash
- [ ] **Middleware** — before/after hooks
- [ ] **Rate limiting** — per-queue throttling
- [ ] **Job chains** — `JobA.then(JobB).then(JobC)`

## Changelog

### 0.2.3
- A job that panics is retried or dead-lettered; before, it stayed "running" until the worker process exited
- `timeout_secs` is enforced; before, it was accepted and ignored
- Workers claim a job only when they have a free slot, so a busy worker no longer holds jobs that others then re-run
- Redis: the running count in stats and metrics covers only the queue asked for, not all queues
- Add `Worker::run_graceful`, which this README already described

### 0.2.2
- Docs only: fault-injection results in the README

### 0.2.1
- Redis: every job state transition (claim, reap, ack/nack, delayed promotion) is now one atomic Lua script. A
  worker killed mid-transition could strand a job; under a kill every 0.2 s, 0.2.0 lost 22 of 24,000 jobs, 0.2.1 lost 0
- Claim polls instead of `BRPOP`

### 0.2.0
- Workers heartbeat while a job runs, so long jobs are no longer reaped and re-run mid-flight
- Redis reaper is exclusive; two workers can no longer run the same job
- Reaped jobs that run out of attempts go to the dead-letter queue (Redis also no longer decrements the attempt)
- Add `Backend::ack_claim` / `nack_claim`, fenced by attempt, so a stale worker can't ack or nack a re-claimed job.
  Default impls keep third-party backends compiling

### 0.1.7 – 0.1.9
- Fix completed job count in the Redis backend
- Fix `pg_type` race when `migrate()` runs concurrently (Postgres)
- Add `asyncq-postgres` examples (basic and transactional outbox)
- Fix docs.rs links on sub-crates, add LICENSE

### 0.1.6
- Add `asyncq-actix` — actix-web admin API with the same endpoints as `asyncq-axum`
- Add `admin_with_queues` to both axum and actix integrations — live Prometheus gauges per queue
- Make `cron` dependency optional via `scheduler` feature (default on, zero breakage)
- Improve keywords across all crates for better crates.io discovery
- Fix `asyncq-postgres` description to highlight "no Redis needed"

### 0.1.5
- Admin REST API via `asyncq-axum` — stats, DLQ, retry, metrics endpoints
- PostgreSQL backend with `SELECT FOR UPDATE SKIP LOCKED`
- `enqueue_in_tx` — transactional outbox for PostgreSQL

### 0.1.4
- Cron scheduling via `Scheduler` — `register::<Job>("0 0 9 * * *")`
- `enqueue_in`, `enqueue_at` — delayed and scheduled jobs
- Redis ZSET-based delayed job promotion

### 0.1.0
- Initial release: `#[derive(Job)]` API, Redis backend, `InMemoryBackend` for tests
- `Worker::run_once` for infrastructure-free testing
- State injection via `Queue::with_state` + `ctx.state::<T>()`
- DLQ with `retry_dead` / `retry_all_dead`

## License

MIT OR Apache-2.0
