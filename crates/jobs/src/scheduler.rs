use crate::{Counters, JobSpec, atomic_json, confined_path, new_id, read_json};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File, OpenOptions},
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
pub mod remote;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Queue {
    pub max_running: usize,
    pub memory_mb: u64,
    #[serde(default = "default_pending")]
    pub max_pending: usize,
}
fn default_pending() -> usize {
    1000
}
impl Default for Queue {
    fn default() -> Self {
        Self {
            max_running: 2,
            memory_mb: 1024,
            max_pending: 1000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub spec: JobSpec,
    pub state: JobState,
    pub attempts: u32,
    pub message: String,
    pub counters: Option<Counters>,
    #[serde(default)]
    pub submitted_at: Option<u64>,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub finished_at: Option<u64>,
    #[serde(default)]
    pub user: Option<String>,
    /// A protobuf YARN container reserves resources before StartContainers authorizes it.
    #[serde(default)]
    pub awaiting_container_start: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Database {
    pub jobs: Vec<Job>,
    pub queues: BTreeMap<String, Queue>,
}
impl Default for Database {
    fn default() -> Self {
        Self {
            jobs: Vec::new(),
            queues: BTreeMap::from([("default".into(), Queue::default())]),
        }
    }
}
struct Inner {
    root: PathBuf,
    path: PathBuf,
    db: Database,
    max_running: usize,
    memory_mb: u64,
    worker: PathBuf,
    cluster_id: u64,
    started_on: u64,
    remote: Option<remote::Runtime>,
}
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}
pub(crate) struct RestSnapshot {
    pub db: Database,
    pub max_running: usize,
    pub memory_mb: u64,
    pub cluster_id: u64,
    pub started_on: u64,
    pub remote: bool,
    pub nodes: Vec<remote::NodeView>,
}
#[derive(Clone)]
pub struct Scheduler(Arc<Mutex<Inner>>);
impl Scheduler {
    pub fn open(root: &Path, max_running: usize, memory_mb: u64, worker: PathBuf) -> Result<Self> {
        ensure!(max_running > 0 && memory_mb >= 32, "invalid cluster quota");
        fs::create_dir_all(root.join(".yarn"))?;
        let root = root.canonicalize()?;
        let path = root.join(".yarn/state.json");
        let cluster_file = root.join(".yarn/cluster.json");
        let cluster_id =
            if cluster_file.exists() || cluster_file.with_extension("json.bak").exists() {
                read_json(&cluster_file)?
            } else {
                let id = now_ms();
                atomic_json(&cluster_file, &id)?;
                id
            };
        let mut db: Database = if path.exists() || path.with_extension("json.bak").exists() {
            read_json(&path)?
        } else {
            Database::default()
        };
        for job in &mut db.jobs {
            if fs::read_to_string(root.join(&job.spec.output).join("_SUCCESS"))
                .is_ok_and(|marker| marker.trim() == job.id)
            {
                job.state = JobState::Succeeded;
                job.message = "recovered committed output".into();
                job.counters = read_json(&root.join(&job.spec.output).join("_COUNTERS.json")).ok();
                job.finished_at.get_or_insert_with(now_ms);
            }
            if job.state == JobState::Running {
                job.state = JobState::Queued;
                job.message = "recovered interrupted attempt".into();
                // A service restart is infrastructure recovery, not a user task failure.
                job.attempts = job.attempts.saturating_sub(1);
            }
            let _ = fs::remove_file(root.join(".yarn").join(format!("{}.lease", job.id)));
        }
        atomic_json(&path, &db)?;
        Ok(Self(Arc::new(Mutex::new(Inner {
            root,
            path,
            db,
            max_running,
            memory_mb,
            worker,
            cluster_id,
            started_on: now_ms(),
            remote: None,
        }))))
    }
    pub fn submit(&self, spec: JobSpec) -> Result<Job> {
        self.submit_mode(spec, false)
    }
    pub(crate) fn submit_held(&self, spec: JobSpec) -> Result<Job> {
        ensure!(
            self.0.lock().unwrap().remote.is_some(),
            "YARN containers require remote nodes"
        );
        self.submit_mode(spec, true)
    }
    fn submit_mode(&self, spec: JobSpec, held: bool) -> Result<Job> {
        spec.validate()?;
        let mut inner = self.0.lock().unwrap();
        let queue = inner.db.queues.get(&spec.queue).context("unknown queue")?;
        ensure!(
            spec.memory_mb <= queue.memory_mb && spec.memory_mb <= inner.memory_mb,
            "job exceeds memory quota"
        );
        ensure!(
            inner
                .db
                .jobs
                .iter()
                .filter(|j| j.spec.queue == spec.queue && j.state == JobState::Queued)
                .count()
                < queue.max_pending,
            "queue pending limit reached"
        );
        confined_path(&inner.root, &spec.input, true)?;
        confined_path(&inner.root, &spec.output, false)?;
        ensure!(
            !inner.db.jobs.iter().any(|j| j.spec.output == spec.output
                && matches!(j.state, JobState::Running | JobState::Queued)),
            "output reserved by another job"
        );
        let job = Job {
            id: new_id(),
            spec,
            state: JobState::Queued,
            attempts: 0,
            message: String::new(),
            counters: None,
            submitted_at: Some(now_ms()),
            started_at: None,
            finished_at: None,
            user: std::env::var("HADOOP_USER_NAME")
                .or_else(|_| std::env::var("USER"))
                .or_else(|_| std::env::var("USERNAME"))
                .ok(),
            awaiting_container_start: held,
        };
        inner.db.jobs.push(job.clone());
        atomic_json(&inner.path, &inner.db)?;
        Ok(job)
    }
    pub fn snapshot(&self) -> Database {
        self.0.lock().unwrap().db.clone()
    }
    pub(crate) fn start_container(&self, id: &str) -> Result<()> {
        let mut inner = self.0.lock().unwrap();
        let job = inner
            .db
            .jobs
            .iter_mut()
            .find(|job| job.id == id)
            .context("unknown container job")?;
        ensure!(
            matches!(job.state, JobState::Queued | JobState::Running),
            "container job already terminal"
        );
        job.awaiting_container_start = false;
        atomic_json(&inner.path, &inner.db)
    }
    pub(crate) fn container_node(&self, id: &str) -> Option<String> {
        self.0
            .lock()
            .unwrap()
            .remote
            .as_ref()
            .and_then(|runtime| runtime.job_node(id))
    }
    pub(crate) fn schedule_remote(&self) -> Result<()> {
        let mut inner = self.0.lock().unwrap();
        remote::tick(&mut inner)
    }
    pub(crate) fn rest_snapshot(&self) -> RestSnapshot {
        let inner = self.0.lock().unwrap();
        RestSnapshot {
            db: inner.db.clone(),
            max_running: inner.max_running,
            memory_mb: inner.memory_mb,
            cluster_id: inner.cluster_id,
            started_on: inner.started_on,
            remote: inner.remote.is_some(),
            nodes: inner
                .remote
                .as_ref()
                .map(remote::Runtime::views)
                .unwrap_or_default(),
        }
    }
    pub fn cancel(&self, id: &str) -> Result<Job> {
        let mut inner = self.0.lock().unwrap();
        let job = inner
            .db
            .jobs
            .iter_mut()
            .find(|j| j.id == id)
            .context("unknown job")?;
        ensure!(
            matches!(job.state, JobState::Queued | JobState::Running),
            "job is already terminal"
        );
        job.state = JobState::Cancelled;
        job.finished_at = Some(now_ms());
        job.message = "cancelled by user".into();
        let result = job.clone();
        atomic_json(&inner.path, &inner.db)?;
        Ok(result)
    }
    pub fn set_queue(&self, name: String, queue: Queue) -> Result<()> {
        ensure!(
            !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            "invalid queue name"
        );
        ensure!(
            queue.max_running > 0 && queue.memory_mb >= 32 && queue.max_pending > 0,
            "invalid queue quota"
        );
        let mut inner = self.0.lock().unwrap();
        inner.db.queues.insert(name, queue);
        atomic_json(&inner.path, &inner.db)
    }
}
struct Running {
    child: Child,
    started: Instant,
    timeout: Duration,
    lease: PathBuf,
    token: String,
}
impl Drop for Running {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.lease);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn scheduling(scheduler: Scheduler) {
    let mut running = HashMap::<String, Running>::new();
    loop {
        if let Err(error) = tick(&scheduler, &mut running) {
            eprintln!("scheduler: {error:#}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
fn tick(scheduler: &Scheduler, running: &mut HashMap<String, Running>) -> Result<()> {
    let mut inner = scheduler.0.lock().unwrap();
    if inner.remote.is_some() {
        return remote::tick(&mut inner);
    }
    let root = inner.root.clone();
    let mut changed = false;
    for job in &mut inner.db.jobs {
        let Some(process) = running.get_mut(&job.id) else {
            continue;
        };
        let cancelled = job.state == JobState::Cancelled;
        let timeout = process.started.elapsed() > process.timeout;
        if cancelled || timeout {
            let _ = fs::remove_file(&process.lease);
            let _ = process.child.kill();
        } else {
            OpenOptions::new()
                .write(true)
                .open(&process.lease)?
                .write_all(process.token.as_bytes())?;
        }
        let Some(status) = process.child.try_wait()? else {
            continue;
        };
        running.remove(&job.id);
        changed = true;
        if cancelled {
            cleanup_staging(&root, job);
            continue;
        }
        if status.success() {
            job.state = JobState::Succeeded;
            job.message = "completed".into();
        } else {
            job.message = if timeout {
                "task timeout".into()
            } else {
                format!("worker exited {status}")
            };
            job.state = if job.attempts < job.spec.max_attempts {
                JobState::Queued
            } else {
                JobState::Failed
            };
            if job.state == JobState::Failed {
                cleanup_staging(&root, job);
            }
        }
        if matches!(job.state, JobState::Succeeded | JobState::Failed) {
            job.finished_at = Some(now_ms());
        }
    }
    for job in &mut inner.db.jobs {
        if job.state == JobState::Succeeded && job.counters.is_none() {
            job.counters = read_json(&root.join(&job.spec.output).join("_COUNTERS.json")).ok();
        }
    }
    let mut total_memory = 0u64;
    let mut queue_usage = HashMap::<String, (usize, u64)>::new();
    for job in &inner.db.jobs {
        if running.contains_key(&job.id) {
            total_memory += job.spec.memory_mb;
            let usage = queue_usage.entry(job.spec.queue.clone()).or_default();
            usage.0 += 1;
            usage.1 += job.spec.memory_mb;
        }
    }
    let worker = inner.worker.clone();
    let max_running = inner.max_running;
    let memory_mb = inner.memory_mb;
    let queues = inner.db.queues.clone();
    for job in &mut inner.db.jobs {
        if job.state != JobState::Queued {
            continue;
        }
        if fs::read_to_string(root.join(&job.spec.output).join("_SUCCESS"))
            .is_ok_and(|marker| marker.trim() == job.id)
        {
            job.state = JobState::Succeeded;
            job.message = "recognized committed output".into();
            job.counters = read_json(&root.join(&job.spec.output).join("_COUNTERS.json")).ok();
            changed = true;
            continue;
        }
        let Some(queue) = queues.get(&job.spec.queue) else {
            continue;
        };
        let usage = queue_usage.entry(job.spec.queue.clone()).or_default();
        if running.len() >= max_running
            || total_memory + job.spec.memory_mb > memory_mb
            || usage.0 >= queue.max_running
            || usage.1 + job.spec.memory_mb > queue.memory_mb
        {
            continue;
        }
        let prepare = (|| -> Result<PathBuf> {
            let mut spec = job.spec.clone();
            spec.input = confined_path(&root, &spec.input, true)?;
            // An already committed output can be recognized by the same worker on recovery.
            spec.output = if root.join(&spec.output).exists() {
                let path = root.join(&spec.output).canonicalize()?;
                ensure!(path.starts_with(&root), "output escapes root");
                path
            } else {
                confined_path(&root, &spec.output, false)?
            };
            let path = root.join(".yarn").join(format!("{}.json", job.id));
            atomic_json(&path, &spec)?;
            Ok(path)
        })();
        job.attempts += 1;
        changed = true;
        let spawn = prepare.and_then(|path| {
            let lease = root.join(".yarn").join(format!("{}.lease", job.id));
            let token = new_id();
            fs::write(&lease, &token)?;
            let log = OpenOptions::new()
                .create(true)
                .append(true)
                .open(root.join(".yarn").join(format!("{}.log", job.id)))?;
            let child = Command::new(&worker)
                .arg("__worker")
                .arg("--spec")
                .arg(path)
                .arg("--id")
                .arg(&job.id)
                .arg("--lease")
                .arg(&lease)
                .arg("--lease-token")
                .arg(&token)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone()?))
                .stderr(Stdio::from(log))
                .spawn()?;
            Ok((child, lease, token))
        });
        match spawn {
            Ok((child, lease, token)) => {
                job.state = JobState::Running;
                job.started_at.get_or_insert_with(now_ms);
                job.message = "worker running".into();
                running.insert(
                    job.id.clone(),
                    Running {
                        child,
                        started: Instant::now(),
                        timeout: Duration::from_secs(job.spec.timeout_secs),
                        lease,
                        token,
                    },
                );
                usage.0 += 1;
                usage.1 += job.spec.memory_mb;
                total_memory += job.spec.memory_mb;
            }
            Err(error) => {
                job.message = format!("{error:#}");
                job.state = if job.attempts < job.spec.max_attempts {
                    JobState::Queued
                } else {
                    JobState::Failed
                };
                if job.state == JobState::Failed {
                    job.finished_at = Some(now_ms());
                }
            }
        }
    }
    if changed {
        atomic_json(&inner.path, &inner.db)?;
    }
    Ok(())
}
fn cleanup_staging(root: &Path, job: &Job) {
    if let Some(parent) = root.join(&job.spec.output).parent() {
        let _ = fs::remove_dir_all(parent.join(format!(".{}.staging", job.id)));
    }
}

type ApiError = (StatusCode, String);
fn bad(error: anyhow::Error) -> ApiError {
    (StatusCode::BAD_REQUEST, format!("{error:#}"))
}
async fn submit(
    State(scheduler): State<Scheduler>,
    Json(spec): Json<JobSpec>,
) -> Result<Json<Job>, ApiError> {
    scheduler.submit(spec).map(Json).map_err(bad)
}
async fn jobs(State(scheduler): State<Scheduler>) -> Json<Database> {
    Json(scheduler.snapshot())
}
async fn job(
    State(scheduler): State<Scheduler>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Job>, ApiError> {
    scheduler
        .snapshot()
        .jobs
        .into_iter()
        .find(|j| j.id == id)
        .map(Json)
        .ok_or((StatusCode::NOT_FOUND, "unknown job".into()))
}
async fn cancel(
    State(scheduler): State<Scheduler>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Job>, ApiError> {
    scheduler.cancel(&id).map(Json).map_err(bad)
}
async fn queue(
    State(scheduler): State<Scheduler>,
    UrlPath(name): UrlPath<String>,
    Json(queue): Json<Queue>,
) -> Result<StatusCode, ApiError> {
    scheduler
        .set_queue(name, queue)
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(bad)
}
pub fn router(scheduler: Scheduler) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/v1/jobs", get(jobs).post(submit))
        .route("/v1/jobs/{id}", get(job))
        .route("/v1/jobs/{id}/cancel", post(cancel))
        .route("/v1/queues/{name}", axum::routing::put(queue))
        .merge(crate::yarn_rest::routes())
        .merge(remote::routes())
        .layer(axum::middleware::from_fn_with_state(
            scheduler.clone(),
            remote::authenticate,
        ))
        .with_state(scheduler)
}
pub async fn serve(
    root: PathBuf,
    listen: SocketAddr,
    max_running: usize,
    memory_mb: u64,
) -> Result<()> {
    serve_with_remote(root, listen, max_running, memory_mb, None).await
}
pub async fn serve_with_remote(
    root: PathBuf,
    listen: SocketAddr,
    max_running: usize,
    memory_mb: u64,
    remote_config: Option<PathBuf>,
) -> Result<()> {
    serve_with_protocol(root, listen, max_running, memory_mb, remote_config, None).await
}
pub async fn serve_with_protocol(
    root: PathBuf,
    listen: SocketAddr,
    max_running: usize,
    memory_mb: u64,
    remote_config: Option<PathBuf>,
    protocol: Option<crate::yarn_protocol::ProtocolOptions>,
) -> Result<()> {
    ensure!(
        protocol.is_none() || remote_config.is_some(),
        "YARN protobuf execution requires authenticated remote NodeManagers"
    );
    ensure!(
        listen.ip().is_loopback() || remote_config.is_some(),
        "non-loopback scheduler bind requires an authenticated remote config"
    );
    fs::create_dir_all(root.join(".yarn"))?;
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join(".yarn/service.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another scheduler owns this root")?;
    let scheduler = Scheduler::open(&root, max_running, memory_mb, std::env::current_exe()?)?;
    if let Some(config) = remote_config {
        let runtime = remote::Runtime::load(&config)?;
        let mut inner = scheduler.0.lock().unwrap();
        inner.remote = Some(runtime);
        remote::recover_commits(&mut inner)?;
    }
    let _protocol = protocol
        .map(|options| {
            let service = crate::yarn_protocol::Service::open(&root, scheduler.clone(), &options)?;
            crate::yarn_protocol::listen(service, options)
        })
        .transpose()?;
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let task = tokio::spawn(scheduling(scheduler.clone()));
    println!(
        "native YARN listening on http://{} root={}",
        listener.local_addr()?,
        root.display()
    );
    let result = axum::serve(listener, router(scheduler))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    task.abort();
    let _ = task.await;
    drop(_protocol);
    drop(lock);
    Ok(result?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JobKind;
    #[test]
    fn admission_queue_and_recovery() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "a b")?;
        let scheduler = Scheduler::open(dir.path(), 2, 256, PathBuf::from("missing-worker"))?;
        scheduler.set_queue(
            "small".into(),
            Queue {
                max_running: 1,
                memory_mb: 64,
                max_pending: 1,
            },
        )?;
        let mut spec = JobSpec::new(JobKind::Wordcount, "input".into(), "out".into(), 1);
        spec.queue = "small".into();
        assert!(scheduler.submit(spec.clone()).is_err());
        spec.memory_mb = 32;
        let job = scheduler.submit(spec.clone())?;
        spec.output = "out2".into();
        assert!(scheduler.submit(spec).is_err());
        scheduler.cancel(&job.id)?;
        drop(scheduler);
        let recovered = Scheduler::open(dir.path(), 2, 256, PathBuf::from("worker"))?;
        assert_eq!(recovered.snapshot().jobs[0].state, JobState::Cancelled);
        Ok(())
    }
    #[test]
    fn process_failures_retry_and_stop() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "a b")?;
        let scheduler = Scheduler::open(
            dir.path(),
            1,
            128,
            PathBuf::from("certainly-missing-worker-98765"),
        )?;
        let job = scheduler.submit(JobSpec::new(
            JobKind::Wordcount,
            "input".into(),
            "out".into(),
            1,
        ))?;
        let mut running = HashMap::new();
        tick(&scheduler, &mut running)?;
        tick(&scheduler, &mut running)?;
        let snapshot = scheduler.snapshot();
        let result = snapshot.jobs.iter().find(|j| j.id == job.id).unwrap();
        assert_eq!(result.state, JobState::Failed);
        assert_eq!(result.attempts, 2);
        Ok(())
    }
    #[test]
    fn recovers_commit_without_requiring_original_input() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "once twice once")?;
        let scheduler = Scheduler::open(dir.path(), 1, 128, PathBuf::from("worker"))?;
        let job = scheduler.submit(JobSpec::new(
            JobKind::Wordcount,
            "input".into(),
            "out".into(),
            1,
        ))?;
        let mut spec = job.spec.clone();
        spec.input = dir.path().join("input");
        spec.output = dir.path().join("out");
        crate::execute(&spec, &job.id)?;
        fs::remove_file(&spec.input)?;
        drop(scheduler);
        let recovered = Scheduler::open(dir.path(), 1, 128, PathBuf::from("worker"))?;
        assert_eq!(recovered.snapshot().jobs[0].state, JobState::Succeeded);
        assert_eq!(
            recovered.snapshot().jobs[0]
                .counters
                .as_ref()
                .unwrap()
                .map_records,
            3
        );
        Ok(())
    }
}
