use super::hadoop::{common::TokenProto, yarn::*};
use crate::{
    JobSpec, atomic_json, read_json,
    scheduler::{Job, JobState, Scheduler, now_ms},
};
use anyhow::{Context, Result, ensure};
use hadoop_ipc::{Request, RpcError};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

pub const AM_PROTOCOL: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
pub const CLIENT_PROTOCOL: &str = "org.apache.hadoop.yarn.api.ApplicationClientProtocolPB";
pub const NM_PROTOCOL: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";

#[derive(Clone)]
pub struct ProtocolOptions {
    pub listen: SocketAddr,
    pub advertise: SocketAddr,
    pub config: PathBuf,
    pub tls_dir: Option<PathBuf>,
    pub allow_simple_loopback: bool,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ApplicationPolicy {
    queue: String,
    jobs: Vec<JobSpec>,
    #[serde(default = "max_attempts")]
    max_attempts: u32,
}
fn max_attempts() -> u32 {
    2
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    applications: BTreeMap<String, ApplicationPolicy>,
    #[serde(default = "lease_default")]
    lease_secs: u64,
}
fn lease_default() -> u64 {
    30
}
#[derive(Clone, Serialize, Deserialize)]
struct Container {
    number: i64,
    index: usize,
    job_id: String,
    password: Vec<u8>,
    allocated: bool,
    completed: bool,
    #[serde(default)]
    request_id: i64,
}
#[derive(Serialize, Deserialize)]
struct Application {
    number: i32,
    owner: String,
    queue: String,
    state: i32,
    attempt: i32,
    last_ms: u64,
    response_id: i32,
    response: Vec<u8>,
    next: usize,
    pending: u32,
    requested_memory: u64,
    #[serde(default)]
    requested_id: i64,
    containers: Vec<Container>,
    finished_indices: HashSet<usize>,
    diagnostics: String,
    #[serde(default)]
    am_client: Vec<u8>,
    #[serde(default)]
    fenced_clients: Vec<Vec<u8>>,
    #[serde(default)]
    registration_response: Vec<u8>,
    #[serde(default)]
    policy: String,
}
#[derive(Default, Serialize, Deserialize)]
struct Database {
    next_app: i32,
    next_container: i64,
    apps: Vec<Application>,
}
struct Inner {
    config: Config,
    db: Database,
    path: PathBuf,
    scheduler: Scheduler,
    cluster: i64,
    advertise: SocketAddr,
}
#[derive(Clone)]
pub struct Service(Arc<Mutex<Inner>>, Arc<AtomicBool>);

fn invalid(message: impl Into<String>) -> RpcError {
    RpcError::new(
        "org.apache.hadoop.yarn.exceptions.InvalidApplicationMasterRequestException",
        message,
    )
}
fn container_failure(
    id: ContainerIdProto,
    message: impl Into<String>,
) -> ContainerExceptionMapProto {
    ContainerExceptionMapProto {
        container_id: Some(id),
        exception: Some(SerializedExceptionProto {
            message: Some(message.into()),
            class_name: Some("org.apache.hadoop.yarn.exceptions.YarnException".into()),
            ..Default::default()
        }),
    }
}
fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, RpcError> {
    T::decode(bytes).map_err(|e| invalid(e.to_string()))
}
fn resource(memory: u64) -> ResourceProto {
    ResourceProto {
        memory: Some(memory as i64),
        virtual_cores: Some(1),
        ..Default::default()
    }
}
fn app_id(cluster: i64, number: i32) -> ApplicationIdProto {
    ApplicationIdProto {
        id: Some(number),
        cluster_timestamp: Some(cluster),
    }
}
fn attempt_id(cluster: i64, app: &Application) -> ApplicationAttemptIdProto {
    ApplicationAttemptIdProto {
        application_id: Some(app_id(cluster, app.number)),
        attempt_id: Some(app.attempt),
    }
}
fn container_id(cluster: i64, app: &Application, container: &Container) -> ContainerIdProto {
    ContainerIdProto {
        app_attempt_id: Some(attempt_id(cluster, app)),
        id: Some(container.number),
        ..Default::default()
    }
}
fn terminal(state: &JobState) -> bool {
    matches!(
        state,
        JobState::Succeeded | JobState::Failed | JobState::Cancelled
    )
}
fn container_status(
    cluster: i64,
    app: &Application,
    container: &Container,
    job: &Job,
) -> ContainerStatusProto {
    ContainerStatusProto {
        container_id: Some(container_id(cluster, app, container)),
        state: Some(if terminal(&job.state) {
            3
        } else if job.awaiting_container_start {
            1
        } else {
            2
        }),
        exit_status: Some(match job.state {
            JobState::Succeeded => 0,
            JobState::Cancelled => -105,
            JobState::Failed => 1,
            _ => -1000,
        }),
        diagnostics: Some(job.message.clone()),
        capability: Some(resource(job.spec.memory_mb)),
        ..Default::default()
    }
}
fn random_password() -> Result<Vec<u8>> {
    let dir = tempfile::Builder::new()
        .prefix("token")
        .rand_bytes(48)
        .tempdir()?;
    Ok(dir
        .path()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .as_bytes()
        .to_vec())
}
fn token(
    cluster: i64,
    address: SocketAddr,
    app: &Application,
    c: &Container,
    memory: u64,
) -> TokenProto {
    let identifier = ContainerTokenIdentifierProto {
        container_id: Some(container_id(cluster, app, c)),
        nm_host_addr: Some(address.to_string()),
        app_submitter: Some(app.owner.clone()),
        resource: Some(resource(memory)),
        rm_identifier: Some(cluster),
        allocation_request_id: Some(c.request_id),
        ..Default::default()
    };
    TokenProto {
        identifier: identifier.encode_to_vec(),
        password: c.password.clone(),
        kind: "ContainerToken".into(),
        service: address.to_string(),
    }
}
impl Service {
    pub fn open(root: &Path, scheduler: Scheduler, options: &ProtocolOptions) -> Result<Self> {
        let config: Config = serde_json::from_reader(fs::File::open(&options.config)?)?;
        ensure!(
            (1..=300).contains(&config.lease_secs),
            "AM lease_secs must be 1..300"
        );
        ensure!(
            !config.applications.is_empty(),
            "no authorized AM principals"
        );
        for (principal, policy) in &config.applications {
            ensure!(
                !principal.is_empty() && principal.len() <= 128 && policy.jobs.len() <= 10000,
                "invalid application policy"
            );
            ensure!(
                (1..=10).contains(&policy.max_attempts),
                "AM max_attempts must be 1..10"
            );
            for spec in &policy.jobs {
                spec.validate()?;
                ensure!(
                    spec.queue == policy.queue,
                    "approved jobs must match policy queue"
                );
            }
        }
        let path = root.join(".yarn/application-master.json");
        let db: Database = if path.exists() || path.with_extension("json.bak").exists() {
            read_json(&path)?
        } else {
            Database::default()
        };
        for app in &db.apps {
            if app.state < 6 && !app.policy.is_empty() {
                ensure!(
                    config
                        .applications
                        .get(&app.owner)
                        .is_some_and(|policy| serde_json::to_string(policy)
                            .is_ok_and(|json| json == app.policy)),
                    "active application policy changed; recover or finish it before changing its approved jobs"
                );
            }
        }
        let cluster = read_json::<u64>(&root.join(".yarn/cluster.json"))? as i64;
        let service = Self(
            Arc::new(Mutex::new(Inner {
                config,
                db,
                path,
                scheduler,
                cluster,
                advertise: options.advertise,
            })),
            Arc::new(AtomicBool::new(false)),
        );
        {
            let inner = service.0.lock().unwrap();
            let referenced = inner
                .db
                .apps
                .iter()
                .flat_map(|app| app.containers.iter().map(|c| c.job_id.as_str()))
                .collect::<HashSet<_>>();
            for job in inner.scheduler.snapshot().jobs {
                if job.awaiting_container_start
                    && !referenced.contains(job.id.as_str())
                    && !terminal(&job.state)
                {
                    let _ = inner.scheduler.cancel(&job.id);
                }
            }
            // Persisted client identity, response replay and heartbeat deadline survive RM
            // restart. Resetting RUNNING to ACCEPTED here would strand reservations forever
            // when the AM died during the same outage.
            atomic_json(&inner.path, &inner.db)?;
        }
        Ok(service)
    }
    pub fn handle(&self, request: Request) -> Result<Vec<u8>, RpcError> {
        if request.protocol_version != 1 {
            return Err(invalid("YARN protobuf protocol version must be 1"));
        }
        let mut inner = self.0.lock().unwrap();
        if self.1.load(Ordering::Acquire) {
            return Err(invalid("YARN protobuf service is stopping"));
        }
        let owner = request
            .user
            .as_deref()
            .ok_or_else(|| invalid("authenticated AM principal required"))?;
        if !inner.config.applications.contains_key(owner) {
            return Err(RpcError::new(
                "org.apache.hadoop.security.AccessControlException",
                "principal has no approved native application",
            ));
        }
        let response = inner.handle(
            owner,
            &request.protocol,
            &request.method,
            &request.message,
            &request.client_id,
        );
        atomic_json(&inner.path, &inner.db)
            .map_err(|error| invalid(format!("persisting AM state: {error:#}")))?;
        response
    }
    pub fn expire(&self) -> Result<()> {
        let mut inner = self.0.lock().unwrap();
        if self.1.load(Ordering::Acquire) {
            return Ok(());
        }
        let before = inner
            .db
            .apps
            .iter()
            .map(|app| (app.state, app.attempt))
            .collect::<Vec<_>>();
        inner.expire()?;
        if before
            != inner
                .db
                .apps
                .iter()
                .map(|app| (app.state, app.attempt))
                .collect::<Vec<_>>()
        {
            atomic_json(&inner.path, &inner.db)?;
        }
        Ok(())
    }
}
impl Inner {
    fn current(&self, owner: &str) -> Result<usize, RpcError> {
        self.db
            .apps
            .iter()
            .rposition(|app| app.owner == owner)
            .ok_or_else(|| {
                invalid("getNewApplication and submitApplication must precede AM registration")
            })
    }
    fn verify_id(&self, owner: &str, id: Option<&ApplicationIdProto>) -> Result<usize, RpcError> {
        let id = id.ok_or_else(|| invalid("application id required"))?;
        self.db
            .apps
            .iter()
            .position(|app| {
                app.owner == owner
                    && Some(app.number) == id.id
                    && Some(self.cluster) == id.cluster_timestamp
            })
            .ok_or_else(|| invalid("application not owned by this principal"))
    }
    fn verify_attempt(
        &self,
        owner: &str,
        id: Option<&ApplicationAttemptIdProto>,
    ) -> Result<usize, RpcError> {
        let id = id.ok_or_else(|| invalid("application attempt id required"))?;
        let index = self.verify_id(owner, id.application_id.as_ref())?;
        if id.attempt_id != Some(self.db.apps[index].attempt) {
            return Err(invalid(
                "historical attempt reports are unavailable; requested attempt is not current",
            ));
        }
        Ok(index)
    }
    fn container_owner(&self, owner: &str, id: &ContainerIdProto) -> Result<usize, RpcError> {
        let index = self.verify_attempt(owner, id.app_attempt_id.as_ref())?;
        self.find_container(index, id)?;
        Ok(index)
    }
    fn container_report(
        &self,
        index: usize,
        c: &Container,
    ) -> Result<ContainerReportProto, RpcError> {
        let snapshot = self.scheduler.snapshot();
        let job = snapshot
            .jobs
            .iter()
            .find(|job| job.id == c.job_id)
            .ok_or_else(|| invalid("container job missing"))?;
        let status = container_status(self.cluster, &self.db.apps[index], c, job);
        let native = self.container_proto(index, c);
        Ok(ContainerReportProto {
            container_id: status.container_id,
            resource: status.capability,
            node_id: native.node_id,
            priority: native.priority,
            diagnostics_info: status.diagnostics,
            container_exit_status: status.exit_status,
            container_state: status.state,
            ..Default::default()
        })
    }
    fn cancel_app(&mut self, index: usize, state: i32, message: &str) -> Result<(), RpcError> {
        let snapshot = self.scheduler.snapshot();
        for c in &self.db.apps[index].containers {
            let job = snapshot
                .jobs
                .iter()
                .find(|job| job.id == c.job_id)
                .ok_or_else(|| invalid("container job missing during application cancellation"))?;
            if !terminal(&job.state) {
                self.scheduler
                    .cancel(&c.job_id)
                    .map_err(|e| invalid(format!("application cancellation failed: {e:#}")))?;
            }
        }
        let app = &mut self.db.apps[index];
        app.state = state;
        app.pending = 0;
        app.diagnostics = message.into();
        Ok(())
    }
    fn expire(&mut self) -> Result<()> {
        for i in 0..self.db.apps.len() {
            let app = &self.db.apps[i];
            if app.state == 5
                && now_ms().saturating_sub(app.last_ms) > self.config.lease_secs * 1000
            {
                let exhausted =
                    app.attempt as u32 >= self.config.applications[&app.owner].max_attempts;
                self.cancel_app(
                    i,
                    if exhausted { 7 } else { 4 },
                    "AM heartbeat lease expired; containers released",
                )?;
                let snapshot = self.scheduler.snapshot();
                let app = &mut self.db.apps[i];
                for c in &app.containers {
                    if snapshot
                        .jobs
                        .iter()
                        .any(|j| j.id == c.job_id && j.state == JobState::Succeeded)
                    {
                        app.finished_indices.insert(c.index);
                    }
                }
                if !exhausted {
                    app.fenced_clients.push(std::mem::take(&mut app.am_client));
                    app.attempt += 1;
                    app.next = 0;
                    app.containers.clear();
                    app.response_id = 0;
                    app.response.clear();
                }
            }
        }
        self.scheduler.schedule_remote()?;
        Ok(())
    }
    fn handle(
        &mut self,
        owner: &str,
        protocol: &str,
        method: &str,
        bytes: &[u8],
        client_id: &[u8],
    ) -> Result<Vec<u8>, RpcError> {
        self.expire().map_err(|e| invalid(format!("{e:#}")))?;
        if protocol == AM_PROTOCOL {
            let index = self.current(owner)?;
            let app = &self.db.apps[index];
            if app.fenced_clients.iter().any(|id| id == client_id) {
                return Err(invalid("previous AM client is fenced"));
            }
            if method != "registerApplicationMaster" && app.am_client != client_id {
                return Err(invalid("AM client identity differs from registered client"));
            }
        }
        match (protocol, method) {
            (CLIENT_PROTOCOL, "getNewApplication") => {
                let _: GetNewApplicationRequestProto = decode(bytes)?;
                let index = if let Some(index) = self
                    .db
                    .apps
                    .iter()
                    .rposition(|app| app.owner == owner && app.state < 6)
                {
                    index
                } else {
                    self.db.next_app = self
                        .db
                        .next_app
                        .checked_add(1)
                        .ok_or_else(|| invalid("application ids exhausted"))?;
                    self.db.apps.push(Application {
                        number: self.db.next_app,
                        owner: owner.into(),
                        queue: self.config.applications[owner].queue.clone(),
                        state: 1,
                        attempt: 1,
                        last_ms: now_ms(),
                        response_id: 0,
                        response: Vec::new(),
                        next: 0,
                        pending: 0,
                        requested_memory: 0,
                        requested_id: -1,
                        containers: Vec::new(),
                        finished_indices: HashSet::new(),
                        diagnostics: String::new(),
                        am_client: Vec::new(),
                        fenced_clients: Vec::new(),
                        registration_response: Vec::new(),
                        policy: serde_json::to_string(&self.config.applications[owner])
                            .map_err(|e| invalid(e.to_string()))?,
                    });
                    self.db.apps.len() - 1
                };
                Ok(GetNewApplicationResponseProto {
                    application_id: Some(app_id(self.cluster, self.db.apps[index].number)),
                    maximum_capability: Some(resource(self.scheduler.rest_snapshot().memory_mb)),
                }
                .encode_to_vec())
            }
            (CLIENT_PROTOCOL, "submitApplication") => {
                let request: SubmitApplicationRequestProto = decode(bytes)?;
                let context = request
                    .application_submission_context
                    .ok_or_else(|| invalid("submission context required"))?;
                let index = self.verify_id(owner, context.application_id.as_ref())?;
                if context
                    .queue
                    .as_ref()
                    .is_some_and(|queue| queue != &self.db.apps[index].queue)
                {
                    return Err(invalid("queue differs from approved policy"));
                }
                if context.am_container_spec.as_ref().is_some_and(|context| {
                    !context.command.is_empty() || !context.local_resources.is_empty()
                }) {
                    return Err(invalid(
                        "native AM must be unmanaged; remote shell and resource localization are unsupported",
                    ));
                }
                if context.unmanaged_am != Some(true) {
                    return Err(invalid(
                        "only explicitly unmanaged AM applications are supported",
                    ));
                }
                if self.db.apps[index].state == 1 {
                    self.db.apps[index].state = 4;
                }
                Ok(SubmitApplicationResponseProto {}.encode_to_vec())
            }
            (CLIENT_PROTOCOL, "getApplicationReport") => {
                let request: GetApplicationReportRequestProto = decode(bytes)?;
                let index = self.verify_id(owner, request.application_id.as_ref())?;
                let app = &self.db.apps[index];
                Ok(GetApplicationReportResponseProto {
                    application_report: Some(ApplicationReportProto {
                        application_id: Some(app_id(self.cluster, app.number)),
                        user: Some(owner.into()),
                        queue: Some(app.queue.clone()),
                        name: Some("native-approved-mapreduce".into()),
                        yarn_application_state: Some(app.state),
                        current_application_attempt_id: Some(attempt_id(self.cluster, app)),
                        final_application_status: Some(match app.state {
                            6 => 1,
                            7 => 2,
                            8 => 3,
                            _ => 0,
                        }),
                        diagnostics: Some(app.diagnostics.clone()),
                        unmanaged_application: Some(true),
                        ..Default::default()
                    }),
                }
                .encode_to_vec())
            }
            (CLIENT_PROTOCOL, "forceKillApplication") => {
                let request: KillApplicationRequestProto = decode(bytes)?;
                let index = self.verify_id(owner, request.application_id.as_ref())?;
                if self.db.apps[index].state < 6 {
                    self.cancel_app(index, 8, "killed by authenticated application owner")?;
                }
                self.scheduler
                    .schedule_remote()
                    .map_err(|e| invalid(e.to_string()))?;
                Ok(KillApplicationResponseProto {
                    is_kill_completed: Some(true),
                }
                .encode_to_vec())
            }
            (CLIENT_PROTOCOL, "getApplicationAttemptReport") => {
                let request: GetApplicationAttemptReportRequestProto = decode(bytes)?;
                let index = self.verify_attempt(owner, request.application_attempt_id.as_ref())?;
                let app = &self.db.apps[index];
                Ok(GetApplicationAttemptReportResponseProto {
                    application_attempt_report: Some(ApplicationAttemptReportProto {
                        application_attempt_id: Some(attempt_id(self.cluster, app)),
                        diagnostics: Some(app.diagnostics.clone()),
                        yarn_application_attempt_state: Some(match app.state {
                            1 => 1,
                            4 => 2,
                            5 => 8,
                            6 => 10,
                            7 => 7,
                            8 => 11,
                            _ => return Err(invalid("unknown persisted application state")),
                        }),
                        ..Default::default()
                    }),
                }
                .encode_to_vec())
            }
            (CLIENT_PROTOCOL, "getContainerReport") => {
                let request: GetContainerReportRequestProto = decode(bytes)?;
                let id = request
                    .container_id
                    .ok_or_else(|| invalid("container id required"))?;
                let index = self.container_owner(owner, &id)?;
                Ok(GetContainerReportResponseProto {
                    container_report: Some(
                        self.container_report(index, self.find_container(index, &id)?)?,
                    ),
                }
                .encode_to_vec())
            }
            (CLIENT_PROTOCOL, "getContainers") => {
                let request: GetContainersRequestProto = decode(bytes)?;
                let index = self.verify_attempt(owner, request.application_attempt_id.as_ref())?;
                let containers = self.db.apps[index]
                    .containers
                    .iter()
                    .filter(|c| c.allocated)
                    .map(|c| self.container_report(index, c))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(GetContainersResponseProto { containers }.encode_to_vec())
            }
            (AM_PROTOCOL, "registerApplicationMaster") => {
                let request: RegisterApplicationMasterRequestProto = decode(bytes)?;
                if !request.placement_constraints.is_empty() {
                    return Err(invalid("placement constraints unsupported"));
                }
                let index = self.current(owner)?;
                if self.db.apps[index].state == 5
                    && self.db.apps[index].am_client == client_id
                    && !self.db.apps[index].registration_response.is_empty()
                {
                    return Ok(self.db.apps[index].registration_response.clone());
                }
                if self.db.apps[index].state != 4
                    && !(self.db.apps[index].state == 5
                        && self.db.apps[index].am_client == client_id)
                {
                    return Err(invalid(
                        "application is not submitted, or this AM is already registered",
                    ));
                }
                let app = &mut self.db.apps[index];
                app.state = 5;
                app.last_ms = now_ms();
                app.response_id = 0;
                app.response.clear();
                app.am_client = client_id.to_vec();
                let app = &self.db.apps[index];
                let snapshot = self.scheduler.snapshot();
                let previous = app
                    .containers
                    .iter()
                    .filter(|c| {
                        c.allocated
                            && snapshot
                                .jobs
                                .iter()
                                .any(|j| j.id == c.job_id && !terminal(&j.state))
                    })
                    .map(|c| self.container_proto(index, c))
                    .collect();
                let response = RegisterApplicationMasterResponseProto {
                    maximum_capability: Some(resource(self.scheduler.rest_snapshot().memory_mb)),
                    queue: Some(self.db.apps[index].queue.clone()),
                    containers_from_previous_attempts: previous,
                    ..Default::default()
                }
                .encode_to_vec();
                self.db.apps[index].registration_response = response.clone();
                Ok(response)
            }
            (AM_PROTOCOL, "allocate") => self
                .allocate(owner, decode(bytes)?)
                .map(|response| response.encode_to_vec()),
            (AM_PROTOCOL, "finishApplicationMaster") => {
                let request: FinishApplicationMasterRequestProto = decode(bytes)?;
                let index = self.current(owner)?;
                if self.db.apps[index].state >= 6 {
                    return Ok(FinishApplicationMasterResponseProto {
                        is_unregistered: Some(true),
                    }
                    .encode_to_vec());
                }
                if self.db.apps[index].state != 5 {
                    return Err(invalid("AM not registered"));
                }
                let state = match request.final_application_status {
                    Some(1) => 6,
                    Some(2) => 7,
                    Some(3) => 8,
                    _ => return Err(invalid("terminal final status required")),
                };
                self.cancel_app(index, state, &request.diagnostics.unwrap_or_default())?;
                self.scheduler
                    .schedule_remote()
                    .map_err(|e| invalid(e.to_string()))?;
                Ok(FinishApplicationMasterResponseProto {
                    is_unregistered: Some(true),
                }
                .encode_to_vec())
            }
            (NM_PROTOCOL, "startContainers") => {
                self.start(owner, decode(bytes)?).map(|r| r.encode_to_vec())
            }
            (NM_PROTOCOL, "stopContainers") => {
                let request: StopContainersRequestProto = decode(bytes)?;
                let mut response = StopContainersResponseProto::default();
                for id in request.container_id {
                    let result = self.container_owner(owner, &id).and_then(|index| {
                        let c = self.find_container(index, &id)?;
                        if let Some(job) = self
                            .scheduler
                            .snapshot()
                            .jobs
                            .into_iter()
                            .find(|job| job.id == c.job_id && terminal(&job.state))
                        {
                            return Ok(job);
                        }
                        self.scheduler
                            .cancel(&c.job_id)
                            .map_err(|e| invalid(e.to_string()))
                    });
                    match result {
                        Ok(_) => response.succeeded_requests.push(id),
                        Err(_) => response.failed_requests.push(container_failure(
                            id,
                            "container unavailable, not owned, or cancellation failed",
                        )),
                    }
                }
                self.scheduler
                    .schedule_remote()
                    .map_err(|e| invalid(e.to_string()))?;
                Ok(response.encode_to_vec())
            }
            (NM_PROTOCOL, "getContainerStatuses") => {
                let request: GetContainerStatusesRequestProto = decode(bytes)?;
                let snapshot = self.scheduler.snapshot();
                let mut response = GetContainerStatusesResponseProto::default();
                for id in request.container_id {
                    let result = self.container_owner(owner, &id).and_then(|index| {
                        let c = self.find_container(index, &id)?;
                        let job = snapshot
                            .jobs
                            .iter()
                            .find(|j| j.id == c.job_id)
                            .ok_or_else(|| invalid("container job missing"))?;
                        Ok(container_status(self.cluster, &self.db.apps[index], c, job))
                    });
                    match result {
                        Ok(status) => response.status.push(status),
                        Err(_) => response
                            .failed_requests
                            .push(container_failure(id, "container unavailable or not owned")),
                    }
                }
                Ok(response.encode_to_vec())
            }
            (AM_PROTOCOL | CLIENT_PROTOCOL | NM_PROTOCOL, _) => {
                Err(RpcError::no_such_method(method))
            }
            _ => Err(RpcError::new(
                "org.apache.hadoop.ipc.RpcNoSuchProtocolException",
                protocol,
            )),
        }
    }
    fn find_container(&self, index: usize, id: &ContainerIdProto) -> Result<&Container, RpcError> {
        let app = &self.db.apps[index];
        self.db.apps[index]
            .containers
            .iter()
            .find(|c| container_id(self.cluster, app, c) == *id)
            .ok_or_else(|| invalid("container does not belong to current application attempt"))
    }
    fn container_proto(&self, index: usize, c: &Container) -> ContainerProto {
        let app = &self.db.apps[index];
        let spec = &self.config.applications[&app.owner].jobs[c.index];
        ContainerProto {
            id: Some(container_id(self.cluster, app, c)),
            node_id: Some(NodeIdProto {
                host: Some(self.advertise.ip().to_string()),
                port: Some(self.advertise.port() as i32),
            }),
            resource: Some(resource(spec.memory_mb)),
            priority: Some(PriorityProto { priority: Some(0) }),
            container_token: Some(token(self.cluster, self.advertise, app, c, spec.memory_mb)),
            allocation_tags: vec![format!(
                "native-worker={}",
                self.scheduler.container_node(&c.job_id).unwrap_or_default()
            )],
            allocation_request_id: Some(c.request_id),
            ..Default::default()
        }
    }
    fn allocate(
        &mut self,
        owner: &str,
        request: AllocateRequestProto,
    ) -> Result<AllocateResponseProto, RpcError> {
        let index = self.current(owner)?;
        if self.db.apps[index].state != 5 {
            return Err(RpcError::new(
                "org.apache.hadoop.yarn.exceptions.ApplicationMasterNotRegisteredException",
                "register AM before allocate",
            ));
        }
        let app = &mut self.db.apps[index];
        app.last_ms = now_ms();
        let id = request.response_id.unwrap_or(0);
        if id == app.response_id - 1 && !app.response.is_empty() {
            return decode(&app.response);
        }
        if id != app.response_id {
            return Err(invalid("allocate response_id out of sequence"));
        }
        if !request.scheduling_requests.is_empty()
            || !request.update_requests.is_empty()
            || request.blacklist_request.is_some()
        {
            return Err(invalid("scheduling updates and blacklists unsupported"));
        }
        for ask in request.ask {
            if ask.resource_name.as_deref() != Some("*") {
                if ask.relax_locality == Some(false) {
                    return Err(invalid("strict host locality unsupported"));
                }
                continue;
            }
            if ask
                .node_label_expression
                .as_ref()
                .is_some_and(|label| !label.is_empty())
            {
                return Err(invalid("node labels unsupported"));
            }
            let capability = ask
                .capability
                .ok_or_else(|| invalid("resource capability required"))?;
            let mut memory = capability.memory.unwrap_or(0);
            let mut cores = capability.virtual_cores.unwrap_or(1) as i64;
            for entry in &capability.resource_value_map {
                if entry.r#type.is_some_and(|kind| kind != 0) {
                    return Err(invalid("uncountable resources unsupported"));
                }
                match entry.key.as_str() {
                    "memory-mb" => {
                        if entry
                            .units
                            .as_ref()
                            .is_some_and(|u| u != "Mi" && !u.is_empty())
                        {
                            return Err(invalid("memory units must be MiB"));
                        }
                        let value = entry.value.unwrap_or(0);
                        if capability.memory.is_some_and(|m| m != value) {
                            return Err(invalid("inconsistent memory resources"));
                        }
                        memory = value;
                    }
                    "vcores" => {
                        if entry.units.as_ref().is_some_and(|u| !u.is_empty()) {
                            return Err(invalid("vcore units unsupported"));
                        }
                        let value = entry.value.unwrap_or(0);
                        if capability
                            .virtual_cores
                            .is_some_and(|c| i64::from(c) != value)
                        {
                            return Err(invalid("inconsistent vcore resources"));
                        }
                        cores = value;
                    }
                    _ => return Err(invalid("custom resources unsupported")),
                }
            }
            if cores != 1 {
                return Err(invalid("native containers admit one worker slot"));
            }
            if ask
                .execution_type_request
                .as_ref()
                .and_then(|e| e.execution_type)
                .is_some_and(|e| e != 1)
            {
                return Err(invalid("opportunistic execution unsupported"));
            }
            if ask.priority.as_ref().and_then(|p| p.priority).unwrap_or(0) != 0 {
                return Err(invalid("only priority zero is supported"));
            }
            let count = ask.num_containers.unwrap_or(0);
            if !(32..=65536).contains(&memory) || !(0..=64).contains(&count) {
                return Err(invalid("resource request outside native admission bounds"));
            }
            self.db.apps[index].pending = count as u32;
            self.db.apps[index].requested_memory = memory as u64;
            self.db.apps[index].requested_id = ask.allocation_request_id.unwrap_or(-1);
        }
        for id in request.release {
            let c = self.find_container(index, &id)?;
            let _ = self.scheduler.cancel(&c.job_id);
        }
        let policy = self.config.applications[owner].clone();
        while self.db.apps[index].pending > 0 && self.db.apps[index].next < policy.jobs.len() {
            let task = self.db.apps[index].next;
            if self.db.apps[index].finished_indices.contains(&task) {
                self.db.apps[index].next += 1;
                continue;
            }
            if policy.jobs[task].memory_mb != self.db.apps[index].requested_memory {
                return Err(invalid("requested memory must match approved native job"));
            }
            let password = random_password().map_err(|e| invalid(e.to_string()))?;
            let job = self
                .scheduler
                .submit_held(policy.jobs[task].clone())
                .map_err(|e| invalid(format!("{e:#}")))?;
            self.db.next_container = self
                .db
                .next_container
                .checked_add(1)
                .ok_or_else(|| invalid("container ids exhausted"))?;
            let app = &mut self.db.apps[index];
            app.next += 1;
            app.pending -= 1;
            app.containers.push(Container {
                number: self.db.next_container,
                index: task,
                job_id: job.id,
                password,
                allocated: false,
                completed: false,
                request_id: app.requested_id,
            });
        }
        self.scheduler
            .schedule_remote()
            .map_err(|e| invalid(e.to_string()))?;
        let snapshot = self.scheduler.snapshot();
        let mut response = AllocateResponseProto::default();
        for ci in 0..self.db.apps[index].containers.len() {
            let c = &self.db.apps[index].containers[ci];
            let Some(job) = snapshot.jobs.iter().find(|j| j.id == c.job_id) else {
                continue;
            };
            if !c.allocated && job.state == JobState::Running {
                response
                    .allocated_containers
                    .push(self.container_proto(index, c));
                self.db.apps[index].containers[ci].allocated = true;
            }
            let c = &self.db.apps[index].containers[ci];
            if !c.completed && terminal(&job.state) {
                response.completed_container_statuses.push(container_status(
                    self.cluster,
                    &self.db.apps[index],
                    c,
                    job,
                ));
                self.db.apps[index].containers[ci].completed = true;
                if job.state == JobState::Succeeded {
                    let task_index = self.db.apps[index].containers[ci].index;
                    self.db.apps[index].finished_indices.insert(task_index);
                }
            }
        }
        let resources = self.scheduler.rest_snapshot();
        response.limit = Some(resource(
            resources.memory_mb.saturating_sub(
                resources
                    .db
                    .jobs
                    .iter()
                    .filter(|j| j.state == JobState::Running)
                    .map(|j| j.spec.memory_mb)
                    .sum(),
            ),
        ));
        response.num_cluster_nodes = Some(
            resources
                .nodes
                .iter()
                .filter(|n| n.state == "RUNNING")
                .count() as i32,
        );
        let app = &mut self.db.apps[index];
        app.response_id = app
            .response_id
            .checked_add(1)
            .ok_or_else(|| invalid("response ids exhausted"))?;
        response.response_id = Some(app.response_id);
        app.response = response.encode_to_vec();
        Ok(response)
    }
    fn start(
        &mut self,
        owner: &str,
        request: StartContainersRequestProto,
    ) -> Result<StartContainersResponseProto, RpcError> {
        let index = self.current(owner)?;
        if self.db.apps[index].state != 5 {
            return Err(invalid("AM not registered"));
        }
        let mut response = StartContainersResponseProto::default();
        for request in request.start_container_request {
            let supplied = request
                .container_token
                .ok_or_else(|| invalid("container token required"))?;
            let identifier: ContainerTokenIdentifierProto = decode(&supplied.identifier)?;
            let id = identifier
                .container_id
                .ok_or_else(|| invalid("token omitted container id"))?;
            let c = self.find_container(index, &id)?;
            let expected = token(
                self.cluster,
                self.advertise,
                &self.db.apps[index],
                c,
                self.config.applications[owner].jobs[c.index].memory_mb,
            );
            let matches = supplied.password.len() == expected.password.len()
                && supplied
                    .password
                    .iter()
                    .zip(&expected.password)
                    .fold(0u8, |n, (a, b)| n | (a ^ b))
                    == 0;
            if !matches
                || supplied.identifier != expected.identifier
                || supplied.service != expected.service
                || supplied.kind != expected.kind
            {
                return Err(RpcError::new(
                    "org.apache.hadoop.security.AccessControlException",
                    "invalid container capability",
                ));
            }
            let context = request.container_launch_context.unwrap_or_default();
            if !context.command.is_empty()
                || !context.local_resources.is_empty()
                || !context.environment.is_empty()
                || context.tokens.is_some()
            {
                return Err(invalid(
                    "only approved built-in jobs are supported; commands, environment, localization and credentials are rejected",
                ));
            }
            if !c.allocated {
                return Err(invalid("container not allocated yet"));
            }
            let job = self
                .scheduler
                .snapshot()
                .jobs
                .into_iter()
                .find(|job| job.id == c.job_id)
                .ok_or_else(|| invalid("container missing"))?;
            if !terminal(&job.state) {
                self.scheduler
                    .start_container(&c.job_id)
                    .map_err(|e| invalid(e.to_string()))?;
            } else if job.state != JobState::Succeeded {
                return Err(invalid("cancelled or failed container cannot be restarted"));
            }
            response.succeeded_requests.push(id);
        }
        Ok(response)
    }
}

pub struct ListenerGuard {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
    connections: Arc<Mutex<BTreeMap<u64, TcpStream>>>,
    service: Service,
}
impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for socket in self.connections.lock().unwrap().values() {
            let _ = socket.shutdown(Shutdown::Both);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        // Wait for any callback that entered before shutdown before releasing the RM root lock.
        drop(self.service.0.lock().unwrap());
    }
}
pub fn listen(service: Service, options: ProtocolOptions) -> Result<ListenerGuard> {
    ensure!(
        options.tls_dir.is_some()
            || (options.allow_simple_loopback && options.listen.ip().is_loopback()),
        "YARN RPC requires mTLS; SIMPLE is available only through explicit loopback test mode"
    );
    let tls = options
        .tls_dir
        .as_ref()
        .map(hadoop_ipc::tls::ServerIdentity::from_dir)
        .transpose()?;
    let listener = TcpListener::bind(options.listen).context("binding YARN protobuf endpoint")?;
    listener.set_nonblocking(true)?;
    let stop = service.1.clone();
    let signal = stop.clone();
    let connections = Arc::new(Mutex::new(BTreeMap::<u64, TcpStream>::new()));
    let active_connections = connections.clone();
    let guarded_service = service.clone();
    let thread = thread::spawn(move || {
        let mut next_connection = 0u64;
        while !signal.load(Ordering::Acquire) {
            let _ = service.expire();
            match listener.accept() {
                Ok((stream, _)) => {
                    if stream.set_nonblocking(false).is_err() {
                        continue;
                    }
                    let mut sockets = active_connections.lock().unwrap();
                    if signal.load(Ordering::Acquire) || sockets.len() >= 32 {
                        continue;
                    }
                    let Ok(socket) = stream.try_clone() else {
                        continue;
                    };
                    next_connection = next_connection.wrapping_add(1);
                    let connection_id = next_connection;
                    sockets.insert(connection_id, socket);
                    drop(sockets);
                    let service = service.clone();
                    let tls = tls.clone();
                    let connections = active_connections.clone();
                    thread::spawn(move || {
                        let handler = |request| service.handle(request);
                        if let Some(identity) = tls {
                            let _ = hadoop_ipc::tls::serve_tls_connection(
                                stream,
                                &hadoop_ipc::ServerConfig::default(),
                                &identity,
                                handler,
                            );
                        } else {
                            let _ = hadoop_ipc::serve_connection(
                                stream,
                                &hadoop_ipc::ServerConfig::default(),
                                handler,
                            );
                        }
                        connections.lock().unwrap().remove(&connection_id);
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(50))
                }
                Err(_) => break,
            }
        }
    });
    Ok(ListenerGuard {
        stop,
        thread: Some(thread),
        connections,
        service: guarded_service,
    })
}
