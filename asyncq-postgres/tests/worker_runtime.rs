//! Worker behavior that must hold on every backend: panics, per-job timeouts,
//! claiming only with a free slot, and graceful shutdown.
//! Requires Postgres (see DATABASE_URL). Each test uses its own queue,
//! and the same stuck timeout: workers recover stuck jobs across the whole database.
use asyncq::{Job, JobContext, JobRecord, JobResult, Perform, Queue, Worker};
use asyncq_postgres::PostgresBackend;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

async fn backend() -> PostgresBackend {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
    let b = PostgresBackend::new(&url).await.unwrap();
    b.migrate().await.unwrap();
    b
}

fn unique_queue(tag: &str) -> String {
    let n = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("runtime-{tag}-{n}")
}

fn record(kind: &str, queue: &str, max_attempts: u32) -> JobRecord {
    JobRecord::new(kind, queue, b"null".to_vec(), max_attempts)
}

/// Poll `cond` until it is true or `secs` pass.
macro_rules! wait_until {
    ($secs:expr, $cond:expr) => {{
        let end = Instant::now() + Duration::from_secs($secs);
        while !$cond && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }};
}

#[derive(Job, Serialize, Deserialize)]
#[job(queue = "unused", retries = 1)]
struct Panics;
impl Perform for Panics {
    async fn perform(self, _ctx: JobContext) -> JobResult {
        panic!("boom")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn panicking_job_is_dead_lettered_with_its_message() {
    let b = backend().await;
    let q = unique_queue("panic");
    let queue = Queue::new(b.clone());
    queue.enqueue_record(record(Panics::KIND, &q, 1)).await.unwrap();
    let worker = tokio::spawn(
        Worker::new(Queue::new(b.clone()))
            .register::<Panics>()
            .queues([q.clone()])
            .poll_timeout(Duration::from_millis(50))
            .stuck_timeout(Duration::from_secs(2))
            .run(),
    );
    wait_until!(8, queue.stats(&q).await.unwrap().dead == 1);
    worker.abort();
    let stats = queue.stats(&q).await.unwrap();
    assert_eq!((stats.running, stats.dead), (0, 1), "panicking job is stuck");
    let dead = queue.dead_jobs(&q, 1, 0).await.unwrap();
    let err = dead[0].last_error.as_deref().unwrap_or("");
    assert!(err.contains("panicked") && err.contains("boom"), "last_error: {err}");
}

static SLEEPS_FINISHED: AtomicUsize = AtomicUsize::new(0);

#[derive(Job, Serialize, Deserialize)]
#[job(queue = "unused", retries = 1, timeout_secs = 1)]
struct Sleeps;
impl Perform for Sleeps {
    async fn perform(self, _ctx: JobContext) -> JobResult {
        tokio::time::sleep(Duration::from_secs(3)).await;
        SLEEPS_FINISHED.fetch_add(1, SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn job_is_stopped_at_its_timeout() {
    let b = backend().await;
    let q = unique_queue("timeout");
    let queue = Queue::new(b.clone());
    queue.enqueue_record(record(Sleeps::KIND, &q, 1)).await.unwrap();
    let started = Instant::now();
    Worker::new(Queue::new(b.clone()))
        .register::<Sleeps>()
        .queues([q.clone()])
        .run_once()
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(2500), "timeout_secs ignored");
    assert_eq!(SLEEPS_FINISHED.load(SeqCst), 0);
    let dead = queue.dead_jobs(&q, 1, 0).await.unwrap();
    let err = dead[0].last_error.as_deref().unwrap_or("");
    assert!(err.contains("timed out after 1s"), "last_error: {err}");
}

static LONG_RUNS: AtomicUsize = AtomicUsize::new(0);

#[derive(Job, Serialize, Deserialize)]
#[job(queue = "unused", retries = 5)]
struct Long;
impl Perform for Long {
    async fn perform(self, _ctx: JobContext) -> JobResult {
        LONG_RUNS.fetch_add(1, SeqCst);
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok(())
    }
}

/// Two workers with one slot each. A worker that claims before it has a free
/// slot holds a job it isn't heartbeating, and the other worker runs it too.
#[tokio::test(flavor = "multi_thread")]
async fn busy_worker_does_not_hold_jobs_it_cannot_run() {
    let b = backend().await;
    let q = unique_queue("slots");
    let queue = Queue::new(b.clone());
    for _ in 0..4 {
        queue.enqueue_record(record(Long::KIND, &q, 5)).await.unwrap();
    }
    let workers: Vec<_> = (0..2)
        .map(|_| {
            tokio::spawn(
                Worker::new(Queue::new(b.clone()))
                    .register::<Long>()
                    .queues([q.clone()])
                    .concurrency(1)
                    .poll_timeout(Duration::from_millis(50))
                    .stuck_timeout(Duration::from_secs(2))
                    .run(),
            )
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mid = queue.stats(&q).await.unwrap();
    wait_until!(20, {
        let s = queue.stats(&q).await.unwrap();
        s.pending + s.running == 0
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    workers.iter().for_each(|w| w.abort());
    assert_eq!((mid.running, mid.pending), (2, 2), "claimed more jobs than slots");
    assert_eq!(LONG_RUNS.load(SeqCst), 4, "a job ran more than once");
}

static GRACEFUL_STARTED: AtomicUsize = AtomicUsize::new(0);
static GRACEFUL_FINISHED: AtomicUsize = AtomicUsize::new(0);

#[derive(Job, Serialize, Deserialize)]
#[job(queue = "unused", retries = 1)]
struct Graceful;
impl Perform for Graceful {
    async fn perform(self, _ctx: JobContext) -> JobResult {
        GRACEFUL_STARTED.fetch_add(1, SeqCst);
        tokio::time::sleep(Duration::from_secs(2)).await;
        GRACEFUL_FINISHED.fetch_add(1, SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn graceful_shutdown_finishes_running_jobs_and_claims_no_more() {
    let b = backend().await;
    let q = unique_queue("graceful");
    let queue = Queue::new(b.clone());
    for _ in 0..5 {
        queue.enqueue_record(record(Graceful::KIND, &q, 1)).await.unwrap();
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::spawn(
        Worker::new(Queue::new(b.clone()))
            .register::<Graceful>()
            .queues([q.clone()])
            .concurrency(2)
            .poll_timeout(Duration::from_millis(50))
            .stuck_timeout(Duration::from_secs(2))
            .run_graceful(async {
                let _ = stopped.await;
            }),
    );
    wait_until!(5, GRACEFUL_STARTED.load(SeqCst) == 2);
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), worker)
        .await
        .expect("worker did not stop")
        .unwrap();
    assert_eq!(GRACEFUL_STARTED.load(SeqCst), 2, "claimed a job after shutdown");
    assert_eq!(GRACEFUL_FINISHED.load(SeqCst), 2, "returned before its jobs finished");
    let s = queue.stats(&q).await.unwrap();
    assert_eq!((s.pending, s.running, s.dead), (3, 0, 0));
}
