//! Authenticated native NodeManager protocol with manager-only, fenced output commits.
use super::{Database, Inner, JobState, Scheduler, now_ms};
use crate::{Counters, JobSpec, atomic_json, confined_path, read_json, sync_directory};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::post,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
mod node;
pub use node::run_node;
#[derive(Clone, Deserialize)]
pub struct Config {
    pub api_token: String,
    pub nodes: BTreeMap<String, String>,
    #[serde(default = "lease_default")]
    pub lease_secs: u64,
}
fn lease_default() -> u64 {
    5
}
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn secret() -> Result<String> {
    let temp = tempfile::Builder::new()
        .prefix("a")
        .rand_bytes(40)
        .tempdir()?;
    Ok(temp
        .path()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned())
}
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0, |acc, (a, b)| acc | (a ^ b))
            == 0
}
fn bearer(headers: &HeaderMap) -> &str {
    headers
        .get("authorization")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .unwrap_or("")
}
#[derive(Clone, Serialize)]
pub struct NodeView {
    pub id: String,
    pub slots: usize,
    pub memory_mb: u64,
    pub state: String,
    pub last_heartbeat: u64,
    pub active_attempts: usize,
    pub allocated_mb: u64,
}
struct Node {
    session: String,
    slots: usize,
    memory_mb: u64,
    last: Instant,
    last_ms: u64,
    lost: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Task {
    pub job_id: String,
    pub token: String,
    pub spec: JobSpec,
}
struct Assignment {
    node: String,
    session: String,
    task: Task,
    started: Instant,
}
pub(super) struct Runtime {
    config: Config,
    nodes: HashMap<String, Node>,
    assignments: HashMap<String, Assignment>,
}
impl Runtime {
    pub(super) fn job_node(&self, id: &str) -> Option<String> {
        self.assignments
            .get(id)
            .map(|assignment| assignment.node.clone())
    }
    pub(super) fn load(path: &Path) -> Result<Self> {
        let config: Config = serde_json::from_reader(fs::File::open(path)?)?;
        ensure!(
            (1..=60).contains(&config.lease_secs),
            "lease_secs must be 1..60"
        );
        ensure!(!config.nodes.is_empty(), "no authorized nodes configured");
        let valid = |token: &str| {
            token.len() >= 32 && token.len() <= 256 && token.bytes().all(|b| b.is_ascii_graphic())
        };
        ensure!(
            valid(&config.api_token),
            "API token must be 32..256 printable non-whitespace bytes"
        );
        for (id, token) in &config.nodes {
            ensure!(
                valid_id(id) && valid(token) && !same(token, &config.api_token),
                "invalid or reused node credentials"
            );
        }
        let values = config
            .nodes
            .values()
            .collect::<std::collections::HashSet<_>>();
        ensure!(
            values.len() == config.nodes.len(),
            "node credentials must be distinct"
        );
        Ok(Self {
            config,
            nodes: HashMap::new(),
            assignments: HashMap::new(),
        })
    }
    pub(crate) fn views(&self) -> Vec<NodeView> {
        let mut nodes = self
            .nodes
            .iter()
            .map(|(id, node)| {
                let active = self
                    .assignments
                    .values()
                    .filter(|a| a.node == *id)
                    .collect::<Vec<_>>();
                NodeView {
                    id: id.clone(),
                    slots: node.slots,
                    memory_mb: node.memory_mb,
                    state: if node.lost
                        || node.last.elapsed() > Duration::from_secs(self.config.lease_secs)
                    {
                        "LOST"
                    } else {
                        "RUNNING"
                    }
                    .into(),
                    last_heartbeat: node.last_ms,
                    active_attempts: active.len(),
                    allocated_mb: active.iter().map(|a| a.task.spec.memory_mb).sum(),
                }
            })
            .collect::<Vec<_>>();
        nodes.sort_by(|a, b| a.id.cmp(&b.id));
        nodes
    }
}
pub async fn authenticate(
    State(scheduler): State<Scheduler>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let authorized = {
        let inner = scheduler.0.lock().unwrap();
        inner
            .remote
            .as_ref()
            .map(|runtime| {
                let provided = bearer(request.headers());
                if request.uri().path().starts_with("/v1/nodes/") {
                    let id = request
                        .headers()
                        .get("x-native-node")
                        .and_then(|s| s.to_str().ok())
                        .unwrap_or("");
                    runtime
                        .config
                        .nodes
                        .get(id)
                        .is_some_and(|token| same(token, provided))
                } else {
                    same(&runtime.config.api_token, provided)
                }
            })
            .unwrap_or(true)
    };
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            "invalid native scheduler credentials",
        )
            .into_response();
    }
    next.run(request).await
}
fn retry(db: &mut Database, id: &str, message: &str) {
    if let Some(job) = db
        .jobs
        .iter_mut()
        .find(|job| job.id == id && job.state == JobState::Running)
    {
        job.state = if job.attempts < job.spec.max_attempts {
            JobState::Queued
        } else {
            JobState::Failed
        };
        job.message = message.into();
        if job.state == JobState::Failed {
            job.finished_at = Some(now_ms());
        }
    }
}
fn workspace(root: &Path, token: &str) -> PathBuf {
    root.join(".yarn/attempts").join(token)
}

#[derive(Serialize, Deserialize)]
struct CommitReceipt {
    node_id: String,
    session: String,
    job_id: String,
    token: String,
    output: PathBuf,
    attempt: u32,
}

fn committed(root: &Path, receipt: &CommitReceipt) -> Result<Counters> {
    let destination = confined_path(root, &receipt.output, true)?;
    ensure!(
        fs::read_to_string(destination.join("_SUCCESS"))?.trim() == receipt.job_id,
        "final output belongs to another job"
    );
    read_json(&destination.join("_COUNTERS.json"))
}

fn publish(root: &Path, receipt: &CommitReceipt) -> Result<Counters> {
    if let Ok(counters) = committed(root, receipt) {
        return Ok(counters);
    }
    let destination = confined_path(root, &receipt.output, false)?;
    let result = workspace(root, &receipt.token).join("result");
    // The receipt was persisted only after validating a completed worker result. A crash
    // during the subsequent marker rewrite may leave that marker empty; the authorization
    // and already durable counters still let recovery finish without rerunning the job.
    let marker = fs::read_to_string(result.join("_SUCCESS"))?;
    ensure!(
        marker.trim().is_empty()
            || marker.trim() == receipt.token
            || marker.trim() == receipt.job_id,
        "attempt output marker mismatch"
    );
    let counters = read_json(&result.join("_COUNTERS.json"))?;
    let mut marker = fs::File::create(result.join("_SUCCESS"))?;
    writeln!(marker, "{}", receipt.job_id)?;
    marker.sync_all()?;
    drop(marker);
    sync_directory(&result)?;
    fs::rename(&result, &destination).context("manager atomic output commit failed")?;
    sync_directory(destination.parent().unwrap())?;
    sync_directory(&workspace(root, &receipt.token))?;
    Ok(counters)
}

fn record_success(job: &mut super::Job, counters: Counters, message: String) {
    job.state = JobState::Succeeded;
    job.counters = Some(counters);
    job.finished_at.get_or_insert_with(now_ms);
    job.message = message;
}

/// Replay only manager-authorized commit intents, never arbitrary worker result directories.
pub(super) fn recover_commits(inner: &mut Inner) -> Result<()> {
    let attempts = inner.root.join(".yarn/attempts");
    if !attempts.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(&attempts)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let _ = fs::remove_file(entry.path().join("lease"));
        let Ok(receipt) = read_json::<CommitReceipt>(&entry.path().join("commit.json")) else {
            continue;
        };
        if entry.file_name().to_str() != Some(&receipt.token) {
            continue;
        }
        let Some(job) = inner
            .db
            .jobs
            .iter_mut()
            .find(|job| job.id == receipt.job_id && job.spec.output == receipt.output)
        else {
            continue;
        };
        if !matches!(job.state, JobState::Queued | JobState::Running) {
            continue;
        }
        let counters = publish(&inner.root, &receipt)
            .with_context(|| format!("recovering authorized commit for {}", receipt.job_id))?;
        job.attempts = job.attempts.max(receipt.attempt);
        record_success(
            job,
            counters,
            "recovered durable remote commit intent".into(),
        );
    }
    atomic_json(&inner.path, &inner.db)
}
fn fence(runtime: &mut Runtime, db: &mut Database, root: &Path, job: &str, message: &str) {
    if let Some(assignment) = runtime.assignments.remove(job) {
        let _ = fs::remove_file(workspace(root, &assignment.task.token).join("lease"));
        retry(db, job, message);
    }
}
pub(super) fn tick(inner: &mut Inner) -> Result<()> {
    let runtime = inner.remote.as_mut().unwrap();
    let mut changed = false;
    for node in runtime.nodes.values_mut() {
        if node.last.elapsed() > Duration::from_secs(runtime.config.lease_secs) {
            node.lost = true;
        }
    }
    let invalid = runtime
        .assignments
        .iter()
        .filter(|(id, a)| {
            runtime
                .nodes
                .get(&a.node)
                .is_none_or(|node| node.lost || node.session != a.session)
                || a.started.elapsed() > Duration::from_secs(a.task.spec.timeout_secs)
                || inner
                    .db
                    .jobs
                    .iter()
                    .find(|job| job.id == **id)
                    .is_none_or(|job| job.state != JobState::Running)
        })
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    for id in invalid {
        fence(
            runtime,
            &mut inner.db,
            &inner.root,
            &id,
            "remote attempt fenced after timeout, node loss, cancellation or session change",
        );
        changed = true;
    }
    for job in &mut inner.db.jobs {
        if job.state != JobState::Queued {
            continue;
        }
        if fs::read_to_string(inner.root.join(&job.spec.output).join("_SUCCESS"))
            .is_ok_and(|s| s.trim() == job.id)
        {
            job.state = JobState::Succeeded;
            job.message = "recovered manager-committed output".into();
            job.counters =
                read_json(&inner.root.join(&job.spec.output).join("_COUNTERS.json")).ok();
            changed = true;
            continue;
        }
        let Some(queue) = inner.db.queues.get(&job.spec.queue) else {
            continue;
        };
        let memory = runtime
            .assignments
            .values()
            .map(|a| a.task.spec.memory_mb)
            .sum::<u64>();
        let queue_tasks = runtime
            .assignments
            .values()
            .filter(|a| a.task.spec.queue == job.spec.queue)
            .collect::<Vec<_>>();
        if runtime.assignments.len() >= inner.max_running
            || memory + job.spec.memory_mb > inner.memory_mb
            || queue_tasks.len() >= queue.max_running
            || queue_tasks
                .iter()
                .map(|a| a.task.spec.memory_mb)
                .sum::<u64>()
                + job.spec.memory_mb
                > queue.memory_mb
        {
            continue;
        }
        let selected = runtime
            .nodes
            .iter()
            .filter(|(_, node)| {
                !node.lost && node.last.elapsed() <= Duration::from_secs(runtime.config.lease_secs)
            })
            .filter(|(id, node)| {
                let active = runtime
                    .assignments
                    .values()
                    .filter(|a| a.node == **id)
                    .collect::<Vec<_>>();
                active.len() < node.slots
                    && active.iter().map(|a| a.task.spec.memory_mb).sum::<u64>()
                        + job.spec.memory_mb
                        <= node.memory_mb
            })
            .min_by_key(|(id, _)| {
                runtime
                    .assignments
                    .values()
                    .filter(|a| a.node == **id)
                    .count()
            })
            .map(|(id, node)| (id.clone(), node.session.clone()));
        let Some((node, session)) = selected else {
            continue;
        };
        let token = secret()?;
        fs::create_dir_all(inner.root.join(".yarn/attempts"))?;
        fs::create_dir(workspace(&inner.root, &token))?;
        let task = Task {
            job_id: job.id.clone(),
            token,
            spec: job.spec.clone(),
        };
        job.attempts += 1;
        job.state = JobState::Running;
        job.started_at.get_or_insert_with(now_ms);
        job.message = format!("remote native worker {node}, attempt {}", job.attempts);
        runtime.assignments.insert(
            job.id.clone(),
            Assignment {
                node,
                session,
                task,
                started: Instant::now(),
            },
        );
        changed = true;
    }
    if changed {
        atomic_json(&inner.path, &inner.db)?;
    }
    Ok(())
}
#[derive(Serialize, Deserialize)]
pub struct Registration {
    pub node_id: String,
    pub slots: usize,
    pub memory_mb: u64,
    pub cluster_id: u64,
}
#[derive(Serialize, Deserialize)]
pub struct Registered {
    pub session: String,
    pub lease_secs: u64,
}
#[derive(Serialize, Deserialize)]
pub struct Heartbeat {
    pub node_id: String,
    pub session: String,
}
#[derive(Serialize, Deserialize)]
pub struct Work {
    pub lease_secs: u64,
    pub tasks: Vec<Task>,
}
#[derive(Serialize, Deserialize)]
pub struct Completion {
    pub node_id: String,
    pub session: String,
    pub job_id: String,
    pub token: String,
    pub success: bool,
    pub message: String,
}
type ApiError = (StatusCode, String);
fn bad(error: anyhow::Error) -> ApiError {
    (StatusCode::BAD_REQUEST, format!("{error:#}"))
}
fn identity(headers: &HeaderMap, id: &str) -> Result<(), ApiError> {
    if headers.get("x-native-node").and_then(|s| s.to_str().ok()) != Some(id) {
        return Err((StatusCode::UNAUTHORIZED, "node identity mismatch".into()));
    }
    Ok(())
}
async fn register(
    State(scheduler): State<Scheduler>,
    headers: HeaderMap,
    Json(request): Json<Registration>,
) -> Result<Json<Registered>, ApiError> {
    identity(&headers, &request.node_id)?;
    if !(1..=64).contains(&request.slots) || !(32..=65536).contains(&request.memory_mb) {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid node resource capacity".into(),
        ));
    }
    let mut inner = scheduler.0.lock().unwrap();
    if request.cluster_id != inner.cluster_id {
        return Err((
            StatusCode::CONFLICT,
            "shared filesystem cluster identity mismatch".into(),
        ));
    }
    let session = secret().map_err(bad)?;
    let root = inner.root.clone();
    let mut runtime = inner
        .remote
        .take()
        .ok_or((StatusCode::NOT_FOUND, "remote mode disabled".into()))?;
    let stale = runtime
        .assignments
        .iter()
        .filter(|(_, a)| a.node == request.node_id)
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    for id in stale {
        fence(
            &mut runtime,
            &mut inner.db,
            &root,
            &id,
            "node session replaced; prior attempts fenced",
        );
    }
    runtime.nodes.insert(
        request.node_id,
        Node {
            session: session.clone(),
            slots: request.slots,
            memory_mb: request.memory_mb,
            last: Instant::now(),
            last_ms: now_ms(),
            lost: false,
        },
    );
    let lease_secs = runtime.config.lease_secs;
    inner.remote = Some(runtime);
    atomic_json(&inner.path, &inner.db).map_err(bad)?;
    Ok(Json(Registered {
        session,
        lease_secs,
    }))
}
async fn heartbeat(
    State(scheduler): State<Scheduler>,
    headers: HeaderMap,
    Json(request): Json<Heartbeat>,
) -> Result<Json<Work>, ApiError> {
    identity(&headers, &request.node_id)?;
    let mut inner = scheduler.0.lock().unwrap();
    let held = inner
        .db
        .jobs
        .iter()
        .filter(|job| job.awaiting_container_start)
        .map(|job| job.id.clone())
        .collect::<std::collections::HashSet<_>>();
    let runtime = inner
        .remote
        .as_mut()
        .ok_or((StatusCode::NOT_FOUND, "remote mode disabled".into()))?;
    let node = runtime
        .nodes
        .get_mut(&request.node_id)
        .ok_or((StatusCode::CONFLICT, "node must register".into()))?;
    if !same(&node.session, &request.session)
        || node.lost
        || node.last.elapsed() > Duration::from_secs(runtime.config.lease_secs)
    {
        return Err((
            StatusCode::CONFLICT,
            "node session or lease expired; register again".into(),
        ));
    }
    node.last = Instant::now();
    node.last_ms = now_ms();
    let tasks = runtime
        .assignments
        .values()
        .filter(|a| {
            a.node == request.node_id
                && a.session == request.session
                && !held.contains(&a.task.job_id)
        })
        .map(|a| a.task.clone())
        .collect();
    Ok(Json(Work {
        lease_secs: runtime.config.lease_secs,
        tasks,
    }))
}
async fn complete(
    State(scheduler): State<Scheduler>,
    headers: HeaderMap,
    Json(request): Json<Completion>,
) -> Result<StatusCode, ApiError> {
    identity(&headers, &request.node_id)?;
    let mut inner = scheduler.0.lock().unwrap();
    let root = inner.root.clone();
    if inner.remote.is_none() {
        return Err((StatusCode::NOT_FOUND, "remote mode disabled".into()));
    }
    // An acknowledged commit remains idempotent across lost HTTP responses and RM restarts.
    // The durable receipt binds the exact old session and token; a new/stale attempt cannot
    // claim another attempt's output just by knowing the public job id.
    if !request.token.is_empty()
        && request.token.len() <= 128
        && request
            .token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        && let Ok(receipt) =
            read_json::<CommitReceipt>(&workspace(&root, &request.token).join("commit.json"))
        && receipt.node_id == request.node_id
        && receipt.session == request.session
        && receipt.job_id == request.job_id
        && receipt.token == request.token
        && let Some(index) = inner
            .db
            .jobs
            .iter()
            .position(|job| job.id == receipt.job_id && job.spec.output == receipt.output)
        && let Ok(counters) = committed(&root, &receipt)
    {
        record_success(
            &mut inner.db.jobs[index],
            counters,
            "acknowledged durable remote commit".into(),
        );
        atomic_json(&inner.path, &inner.db).map_err(bad)?;
        return Ok(StatusCode::NO_CONTENT);
    }
    let runtime = inner
        .remote
        .as_ref()
        .ok_or((StatusCode::NOT_FOUND, "remote mode disabled".into()))?;
    let valid = runtime.assignments.get(&request.job_id).is_some_and(|a| {
        a.node == request.node_id
            && same(&a.session, &request.session)
            && same(&a.task.token, &request.token)
            && a.started.elapsed() <= Duration::from_secs(a.task.spec.timeout_secs)
    }) && runtime.nodes.get(&request.node_id).is_some_and(|node| {
        !node.lost
            && same(&node.session, &request.session)
            && node.last.elapsed() <= Duration::from_secs(runtime.config.lease_secs)
    });
    if !valid
        || !inner
            .db
            .jobs
            .iter()
            .any(|job| job.id == request.job_id && job.state == JobState::Running)
    {
        return Err((
            StatusCode::CONFLICT,
            "stale or fenced attempt cannot commit".into(),
        ));
    }
    let result = (|| -> Result<Counters> {
        ensure!(
            request.success,
            "worker failed: {}",
            request.message.chars().take(4096).collect::<String>()
        );
        let result = workspace(&root, &request.token).join("result");
        ensure!(
            fs::read_to_string(result.join("_SUCCESS"))?.trim() == request.token,
            "attempt output marker mismatch"
        );
        let _: Counters = read_json(&result.join("_COUNTERS.json"))?;
        let job = inner
            .db
            .jobs
            .iter()
            .find(|job| job.id == request.job_id)
            .unwrap();
        confined_path(&root, &job.spec.output, false)?;
        let receipt = CommitReceipt {
            node_id: request.node_id.clone(),
            session: request.session.clone(),
            job_id: request.job_id.clone(),
            token: request.token.clone(),
            output: job.spec.output.clone(),
            attempt: job.attempts,
        };
        // Durable authorization precedes marker mutation and final rename. Recovery can finish
        // either side of that rename without running the native job a second time.
        atomic_json(
            &workspace(&root, &request.token).join("commit.json"),
            &receipt,
        )?;
        match publish(&root, &receipt) {
            Ok(counters) => Ok(counters),
            Err(error) => {
                // A directory-sync failure after rename must never turn a published result
                // into a failed job. Its marker and counters provide authoritative recovery.
                if let Ok(counters) = committed(&root, &receipt) {
                    return Ok(counters);
                }
                fs::remove_file(workspace(&root, &request.token).join("commit.json"))?;
                sync_directory(&workspace(&root, &request.token))?;
                Err(error)
            }
        }
    })();
    inner
        .remote
        .as_mut()
        .unwrap()
        .assignments
        .remove(&request.job_id);
    let _ = fs::remove_file(workspace(&root, &request.token).join("lease"));
    match result {
        Ok(counters) => {
            let job = inner
                .db
                .jobs
                .iter_mut()
                .find(|job| job.id == request.job_id)
                .unwrap();
            record_success(
                job,
                counters,
                format!("committed fenced remote attempt on {}", request.node_id),
            );
        }
        Err(error) => retry(&mut inner.db, &request.job_id, &format!("{error:#}")),
    }
    atomic_json(&inner.path, &inner.db).map_err(bad)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(super) fn routes() -> Router<Scheduler> {
    Router::new()
        .route("/v1/nodes/register", post(register))
        .route("/v1/nodes/heartbeat", post(heartbeat))
        .route("/v1/nodes/complete", post(complete))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobKind, scheduler::Queue};

    #[tokio::test]
    async fn recovers_both_commit_crash_windows_and_duplicate_completion() -> Result<()> {
        for window in ["intent", "marker-truncated", "renamed"] {
            let dir = tempfile::tempdir()?;
            fs::write(dir.path().join("input"), "one two one")?;
            let scheduler = Scheduler::open(dir.path(), 2, 256, "unused".into())?;
            let job = scheduler.submit(JobSpec::new(
                JobKind::Wordcount,
                "input".into(),
                "output".into(),
                1,
            ))?;
            let token = "attempt-crash-window";
            let attempt = workspace(dir.path(), token);
            fs::create_dir_all(&attempt)?;
            let mut spec = job.spec.clone();
            spec.input = dir.path().join("input");
            spec.output = attempt.join("result");
            crate::execute(&spec, token)?;
            let receipt = CommitReceipt {
                node_id: "a".into(),
                session: "old-session".into(),
                job_id: job.id.clone(),
                token: token.into(),
                output: job.spec.output.clone(),
                attempt: 1,
            };
            atomic_json(&attempt.join("commit.json"), &receipt)?;
            {
                let mut inner = scheduler.0.lock().unwrap();
                inner.db.jobs[0].state = JobState::Running;
                inner.db.jobs[0].attempts = 1;
                atomic_json(&inner.path, &inner.db)?;
            }
            if window == "marker-truncated" {
                fs::write(attempt.join("result/_SUCCESS"), "")?;
            }
            if window == "renamed" {
                publish(dir.path(), &receipt)?;
            }
            drop(scheduler);
            // No original input is needed to finish an already authorized commit.
            fs::remove_file(dir.path().join("input"))?;
            let scheduler = Scheduler::open(dir.path(), 2, 256, "unused".into())?;
            recover_commits(&mut scheduler.0.lock().unwrap())?;
            let recovered = scheduler.snapshot().jobs.remove(0);
            assert_eq!(recovered.state, JobState::Succeeded);
            assert_eq!(recovered.attempts, 1);
            let output = fs::read(dir.path().join("output/part-r-00000"))?;
            // A duplicate acknowledgement is a no-op: the receipt and final marker remain
            // authoritative even after the RM process has been reconstructed.
            assert_eq!(publish(dir.path(), &receipt)?.map_records, 3);
            scheduler.0.lock().unwrap().remote = Some(Runtime {
                config: Config {
                    api_token: "unused".into(),
                    nodes: BTreeMap::new(),
                    lease_secs: 5,
                },
                nodes: HashMap::new(),
                assignments: HashMap::new(),
            });
            let mut headers = HeaderMap::new();
            headers.insert("x-native-node", "a".parse()?);
            let request = Completion {
                node_id: "a".into(),
                session: receipt.session,
                job_id: job.id,
                token: token.into(),
                success: true,
                message: "retry after lost response".into(),
            };
            assert_eq!(
                complete(State(scheduler), headers, Json(request))
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?,
                StatusCode::NO_CONTENT
            );
            assert_eq!(fs::read(dir.path().join("output/part-r-00000"))?, output);
        }
        Ok(())
    }

    #[test]
    fn queue_node_memory_timeout_and_cancellation_are_fenced() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "one two")?;
        let scheduler = Scheduler::open(dir.path(), 2, 256, "unused".into())?;
        scheduler.set_queue(
            "default".into(),
            Queue {
                max_running: 1,
                memory_mb: 256,
                max_pending: 10,
            },
        )?;
        let first = scheduler.submit(JobSpec::new(
            JobKind::Wordcount,
            "input".into(),
            "one".into(),
            1,
        ))?;
        let second = scheduler.submit(JobSpec::new(
            JobKind::Wordcount,
            "input".into(),
            "two".into(),
            1,
        ))?;
        let mut inner = scheduler.0.lock().unwrap();
        inner.remote = Some(Runtime {
            config: Config {
                api_token: "unused".into(),
                nodes: BTreeMap::new(),
                lease_secs: 5,
            },
            nodes: HashMap::from_iter([("a".into(), 128), ("b".into(), 64)].map(
                |(id, memory_mb)| {
                    (
                        id,
                        Node {
                            session: "session".into(),
                            slots: 1,
                            memory_mb,
                            last: Instant::now(),
                            last_ms: now_ms(),
                            lost: false,
                        },
                    )
                },
            )),
            assignments: HashMap::new(),
        });
        tick(&mut inner)?;
        assert_eq!(inner.remote.as_ref().unwrap().assignments.len(), 1);
        assert_eq!(inner.db.jobs[1].state, JobState::Queued);
        inner.db.queues.get_mut("default").unwrap().max_running = 2;
        tick(&mut inner)?;
        // The second node has a free slot but insufficient admitted memory.
        assert_eq!(inner.remote.as_ref().unwrap().assignments.len(), 1);
        inner
            .remote
            .as_mut()
            .unwrap()
            .nodes
            .get_mut("b")
            .unwrap()
            .memory_mb = 128;
        tick(&mut inner)?;
        assert_eq!(inner.remote.as_ref().unwrap().assignments.len(), 2);
        let assignment = inner
            .remote
            .as_mut()
            .unwrap()
            .assignments
            .get_mut(&first.id)
            .unwrap();
        let old = assignment.task.token.clone();
        assignment.started = Instant::now() - Duration::from_secs(3601);
        fs::write(workspace(&inner.root, &old).join("lease"), &old)?;
        tick(&mut inner)?;
        assert_eq!(inner.db.jobs[0].attempts, 2);
        assert_ne!(
            inner.remote.as_ref().unwrap().assignments[&first.id]
                .task
                .token,
            old
        );
        assert!(!workspace(&inner.root, &old).join("lease").exists());
        inner.db.jobs[1].state = JobState::Cancelled;
        tick(&mut inner)?;
        assert!(
            !inner
                .remote
                .as_ref()
                .unwrap()
                .assignments
                .contains_key(&second.id)
        );
        for node in inner.remote.as_mut().unwrap().nodes.values_mut() {
            node.last = Instant::now() - Duration::from_secs(6);
        }
        tick(&mut inner)?;
        assert_eq!(inner.db.jobs[0].state, JobState::Failed);
        assert!(inner.remote.as_ref().unwrap().assignments.is_empty());
        Ok(())
    }
}
