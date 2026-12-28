use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;

use crate::{
    backend::Backend,
    context::JobContext,
    error::{JobError, Result},
    job::{make_handler, BoxedHandler, JobId, Perform},
    queue::Queue,
};

const DEFAULT_CONCURRENCY: usize = 10;
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_STUCK_TIMEOUT: Duration = Duration::from_secs(120);
/// Shortest wait for a free slot, so a zero poll timeout doesn't spin.
const MIN_SLOT_WAIT: Duration = Duration::from_millis(50);

/// Processes jobs from one or more queues.
///
/// # Quick start
///
/// ```rust,no_run
/// # use asyncq::{Worker, Queue, Job, Perform, JobContext, JobResult, backends::InMemoryBackend};
/// # use serde::{Serialize, Deserialize};
/// # #[derive(Job, Serialize, Deserialize)]
/// # #[job(queue = "jobs", retries = 1)]
/// # struct MyJob;
/// # impl Perform for MyJob { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
/// # #[derive(Job, Serialize, Deserialize)]
/// # #[job(queue = "jobs", retries = 1)]
/// # struct AnotherJob;
/// # impl Perform for AnotherJob { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
/// # async fn _run() {
/// # let queue = Queue::new(InMemoryBackend::new());
/// Worker::new(queue)
///     .register::<MyJob>()
///     .register::<AnotherJob>()
///     .concurrency(20)
///     .run()
///     .await;
/// # }
/// ```
pub struct Worker<B: Backend> {
    queue: Queue<B>,
    handlers: HashMap<String, Arc<BoxedHandler>>,
    queues: Vec<String>,
    concurrency: usize,
    poll_timeout: Duration,
    stuck_timeout: Duration,
}

impl<B: Backend> Worker<B> {
    /// Create a worker that processes jobs from the given queue.
    pub fn new(queue: Queue<B>) -> Self {
        Self {
            queue,
            handlers: HashMap::new(),
            queues: Vec::new(),
            concurrency: DEFAULT_CONCURRENCY,
            poll_timeout: DEFAULT_POLL_TIMEOUT,
            stuck_timeout: DEFAULT_STUCK_TIMEOUT,
        }
    }

    /// Register a job type. The worker will call `J::perform` when it claims a job of type `J`.
    ///
    /// ```rust,no_run
    /// # use asyncq::{Worker, Queue, Job, Perform, JobContext, JobResult, backends::InMemoryBackend};
    /// # use serde::{Serialize, Deserialize};
    /// # #[derive(Job, Serialize, Deserialize)]
    /// # #[job(queue = "emails", retries = 1)]
    /// # struct WelcomeEmail;
    /// # impl Perform for WelcomeEmail { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
    /// # #[derive(Job, Serialize, Deserialize)]
    /// # #[job(queue = "payments", retries = 1)]
    /// # struct ProcessPayment;
    /// # impl Perform for ProcessPayment { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
    /// # #[derive(Job, Serialize, Deserialize)]
    /// # #[job(queue = "reports", retries = 1)]
    /// # struct GenerateReport;
    /// # impl Perform for GenerateReport { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
    /// # let queue = Queue::new(InMemoryBackend::new());
    /// Worker::new(queue)
    ///     .register::<WelcomeEmail>()
    ///     .register::<ProcessPayment>()
    ///     .register::<GenerateReport>();
    /// ```
    pub fn register<J: Perform>(mut self) -> Self {
        let kind = J::KIND.to_owned();
        let queue_name = J::QUEUE.to_owned();
        self.handlers.insert(kind, Arc::new(make_handler::<J>()));
        if !self.queues.contains(&queue_name) {
            self.queues.push(queue_name);
        }
        self
    }

    /// Override which queues to poll and in what priority order.
    ///
    /// By default the worker polls all queues registered via `register::<J>()`.
    /// Use this to set explicit priority order: queues listed first are checked first.
    pub fn queues(mut self, queues: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.queues = queues.into_iter().map(Into::into).collect();
        self
    }

    /// Maximum number of jobs processed concurrently. Default: 10.
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n;
        self
    }

    /// How long to wait for a job when all queues are empty. Default: 2 seconds.
    pub fn poll_timeout(mut self, d: Duration) -> Self {
        self.poll_timeout = d;
        self
    }

    /// Jobs running longer than this are reset to pending (recovery from crashes).
    /// Default: 120 seconds.
    pub fn stuck_timeout(mut self, d: Duration) -> Self {
        self.stuck_timeout = d;
        self
    }

    // ── Running ───────────────────────────────────────────────────────────────

    /// Run the worker until the process exits.
    pub async fn run(self) -> ! {
        self.run_graceful(std::future::pending::<()>()).await;
        unreachable!("the shutdown signal never fires")
    }

    /// Run the worker until `shutdown` completes, then stop claiming, wait for
    /// the jobs already running to finish, and return.
    ///
    /// There is no limit on the wait. Wrap the call in `tokio::time::timeout`
    /// if you need one; jobs cut off when the process exits are recovered by
    /// another worker after its stuck timeout.
    ///
    /// ```rust,no_run
    /// # use asyncq::{Worker, Queue, backends::InMemoryBackend};
    /// # async fn _run() {
    /// # let worker = Worker::new(Queue::new(InMemoryBackend::new()));
    /// worker
    ///     .run_graceful(async {
    ///         tokio::signal::ctrl_c().await.ok();
    ///     })
    ///     .await;
    /// # }
    /// ```
    pub async fn run_graceful(self, shutdown: impl Future<Output = ()>) {
        let slots = u32::try_from(self.concurrency).unwrap_or(u32::MAX);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(slots as usize));
        let state = Arc::clone(&self.queue.state);
        let backend = Arc::clone(&self.queue.backend);
        let handlers = Arc::new(self.handlers);
        let queue_refs: Vec<&str> = self.queues.iter().map(String::as_str).collect();
        let stuck_timeout = self.stuck_timeout;
        let poll_timeout = self.poll_timeout;

        tokio::pin!(shutdown);
        let mut stopping = false;

        while !stopping {
            // Recover stuck jobs each cycle, also while every slot is busy.
            if let Err(e) = backend.reap_stuck(stuck_timeout).await {
                tracing::warn!(error = %e, "failed to reap stuck jobs");
            }

            // Take a slot before claiming. A job claimed without one would sit
            // here with no heartbeat until it is reaped and run elsewhere.
            let slot = tokio::time::timeout(
                poll_timeout.max(MIN_SLOT_WAIT),
                Arc::clone(&semaphore).acquire_owned(),
            );
            let permit = tokio::select! {
                biased;
                _ = &mut shutdown => break,
                slot = slot => match slot {
                    Ok(permit) => permit.expect("semaphore closed"),
                    Err(_) => continue, // still full
                },
            };

            // Never drop a claim halfway: the backend may already have handed
            // the job over. On shutdown let it finish and run what it returns.
            let claimed = {
                let claim = backend.claim(&queue_refs, poll_timeout);
                tokio::pin!(claim);
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut shutdown, if !stopping => stopping = true,
                        claimed = &mut claim => break claimed,
                    }
                }
            };

            match claimed {
                Ok(Some(record)) => {
                    let backend = Arc::clone(&backend);
                    let handlers = Arc::clone(&handlers);
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        let _permit = permit;
                        run_job(record, handlers, state, backend, heartbeat_every(stuck_timeout)).await;
                    });
                }
                Ok(None) => {} // poll timeout — loop again
                Err(e) => {
                    tracing::error!(error = %e, "backend claim failed");
                    if !stopping {
                        tokio::select! {
                            _ = &mut shutdown => stopping = true,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                }
            }
        }

        // Every slot is free again once the running jobs are done.
        let _ = semaphore.acquire_many(slots).await;
    }

    /// Run one full cycle: recover stuck jobs, claim and process all currently
    /// available jobs, then return.
    ///
    /// Designed for tests — no need to `Ctrl+C` to stop.
    ///
    /// ```rust,no_run
    /// # use asyncq::{Worker, Queue, Job, Perform, JobContext, JobResult, backends::InMemoryBackend};
    /// # use serde::{Serialize, Deserialize};
    /// # #[derive(Job, Serialize, Deserialize)]
    /// # #[job(queue = "jobs", retries = 1)]
    /// # struct MyJob;
    /// # impl Perform for MyJob { async fn perform(self, _ctx: JobContext) -> JobResult { Ok(()) } }
    /// # let queue = Queue::new(InMemoryBackend::new());
    /// # async {
    /// Worker::new(queue)
    ///     .register::<MyJob>()
    ///     .run_once()
    ///     .await
    ///     .unwrap();
    /// # };
    /// ```
    pub async fn run_once(self) -> Result<usize> {
        let backend = Arc::clone(&self.queue.backend);
        let handlers = Arc::new(self.handlers);
        let state = Arc::clone(&self.queue.state);
        let queues: Vec<String> = self.queues.clone();
        let stuck_timeout = self.stuck_timeout;

        backend.reap_stuck(stuck_timeout).await?;

        let queue_refs: Vec<&str> = queues.iter().map(String::as_str).collect();

        // Snapshot: drain all currently-available jobs into a local Vec FIRST,
        // then process them. This ensures that jobs requeued during processing
        // (retried failures) are not picked up in the same run_once() cycle.
        // This gives run_once() predictable, test-friendly semantics.
        let mut records = Vec::new();
        while let Some(record) = backend.claim(&queue_refs, Duration::from_millis(0)).await? {
            records.push(record);
        }

        let count = records.len();
        for record in records {
            run_job(
                record,
                Arc::clone(&handlers),
                Arc::clone(&state),
                Arc::clone(&backend),
                heartbeat_every(stuck_timeout),
            )
            .await;
        }
        Ok(count)
    }
}

// ── Job execution ─────────────────────────────────────────────────────────────

async fn run_job<B: Backend>(
    record: crate::job::JobRecord,
    handlers: Arc<HashMap<String, Arc<BoxedHandler>>>,
    state: Arc<dyn std::any::Any + Send + Sync>,
    backend: Arc<B>,
    heartbeat_interval: Duration,
) {
    let job_id = record.id;
    let kind = record.kind.clone();
    let attempt = record.attempt;
    let enqueued_at = record.created_at;
    let queue_name = record.queue.clone();
    let max_attempts = record.max_attempts;

    let ctx = JobContext::new(job_id, queue_name, attempt, enqueued_at, state);

    let handler = match handlers.get(&kind) {
        Some(h) => Arc::clone(h),
        None => {
            tracing::error!(kind, "no handler registered for job kind — sending to DLQ");
            let _ = backend.nack_claim(job_id, attempt, "no handler registered", None).await;
            return;
        }
    };

    // Keep the claim alive while the job runs. Without this, any job that runs
    // longer than `stuck_timeout` is reaped and executed again concurrently.
    let hb_backend = Arc::clone(&backend);
    let heartbeat = AbortOnDrop(tokio::spawn(async move {
        let mut tick = tokio::time::interval(heartbeat_interval);
        tick.tick().await; // first tick fires immediately; claim just set the timestamp
        loop {
            tick.tick().await;
            if let Err(e) = hb_backend.heartbeat(job_id).await {
                tracing::warn!(%job_id, error = %e, "failed to send job heartbeat");
            }
        }
    }));

    // A panic counts as a failed attempt, like an error returned by the job.
    let result = AssertUnwindSafe(handler(record, ctx))
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(JobError::Retry(panic_message(panic.as_ref()))));
    drop(heartbeat);

    match result {
        Ok(()) => {
            tracing::debug!(%job_id, %kind, attempt, "job completed");
            match backend.ack_claim(job_id, attempt).await {
                Ok(true) => {}
                Ok(false) => stale_claim(job_id, attempt),
                Err(e) => tracing::error!(%job_id, error = %e, "failed to ack job"),
            }
        }
        Err(JobError::Discard(msg)) => {
            tracing::warn!(%job_id, %kind, attempt, error = %msg, "job discarded — sending to DLQ");
            match backend.nack_claim(job_id, attempt, &msg, None).await {
                Ok(true) => {}
                Ok(false) => stale_claim(job_id, attempt),
                Err(e) => tracing::error!(%job_id, error = %e, "failed to nack (discard) job"),
            }
        }
        Err(JobError::Retry(msg)) => {
            if attempt >= max_attempts {
                tracing::warn!(%job_id, %kind, attempt, max_attempts, error = %msg,
                    "job exhausted retries — sending to DLQ");
                match backend.nack_claim(job_id, attempt, &msg, None).await {
                    Ok(true) => {}
                    Ok(false) => stale_claim(job_id, attempt),
                    Err(e) => tracing::error!(%job_id, error = %e, "failed to nack (dead) job"),
                }
            } else {
                let retry_at = next_retry_at(attempt);
                tracing::warn!(%job_id, %kind, attempt, error = %msg,
                    retry_in_secs = (retry_at - chrono::Utc::now()).num_seconds(),
                    "job failed — scheduling retry");
                match backend.nack_claim(job_id, attempt, &msg, Some(retry_at)).await {
                    Ok(true) => {}
                    Ok(false) => stale_claim(job_id, attempt),
                    Err(e) => tracing::error!(%job_id, error = %e, "failed to nack (retry) job"),
                }
            }
        }
    }
}

/// Stops the heartbeat however the job ends. A heartbeat that outlives its job
/// keeps the claim fresh, and the job is never recovered.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    match msg {
        Some(msg) => format!("job panicked: {msg}"),
        None => "job panicked".to_owned(),
    }
}

fn stale_claim(job_id: JobId, attempt: u32) {
    tracing::warn!(%job_id, attempt,
        "claim lost (job was reaped and re-claimed while this worker ran it); result ignored");
}

/// Heartbeat at a third of the stuck timeout, so two missed beats still leave margin.
fn heartbeat_every(stuck_timeout: Duration) -> Duration {
    (stuck_timeout / 3).max(Duration::from_millis(10))
}

/// Exponential backoff with jitter: base_delay * 2^attempt, capped at 1 hour.
fn next_retry_at(attempt: u32) -> chrono::DateTime<chrono::Utc> {
    use chrono::Duration;
    let base_secs: i64 = 30;
    let shift = (attempt as i64).min(10); // cap at 2^10 = 1024
    let delay_secs = (base_secs * (1i64 << shift)).min(3600); // max 1 hour
    chrono::Utc::now() + Duration::seconds(delay_secs)
}

// Suppress unused warning — JobId is used in run_job signature above
fn _use_job_id(_: JobId) {}
