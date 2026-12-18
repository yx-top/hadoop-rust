//! Read-only ResourceManager REST projections of the real local scheduler.
use crate::scheduler::{Job, JobState, RestSnapshot, Scheduler, now_ms};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};
type Error = (StatusCode, Json<Value>);
fn error(status: StatusCode, message: &str) -> Error {
    (
        status,
        Json(
            json!({"RemoteException":{"exception":if status==StatusCode::NOT_FOUND{"NotFoundException"}else{"BadRequestException"},"javaClassName":null,"message":message}}),
        ),
    )
}
fn state(job: &Job) -> (&'static str, &'static str) {
    match job.state {
        JobState::Queued => ("ACCEPTED", "UNDEFINED"),
        JobState::Running => ("RUNNING", "UNDEFINED"),
        JobState::Succeeded => ("FINISHED", "SUCCEEDED"),
        JobState::Failed => ("FAILED", "FAILED"),
        JobState::Cancelled => ("KILLED", "KILLED"),
    }
}
fn app_id(snapshot: &RestSnapshot, index: usize) -> String {
    format!("application_{}_{:04}", snapshot.cluster_id, index + 1)
}
fn app(snapshot: &RestSnapshot, index: usize, job: &Job) -> Value {
    let (state, final_status) = state(job);
    let elapsed = job
        .submitted_at
        .map(|time| job.finished_at.unwrap_or_else(now_ms).saturating_sub(time));
    json!({"id":app_id(snapshot,index),"user":job.user,"name":format!("{:?}",job.spec.kind).to_lowercase(),"queue":job.spec.queue,
        "state":state,"finalStatus":final_status,"progress":match job.state{JobState::Queued=>Some(0),JobState::Succeeded=>Some(100),_=>None},
        "applicationType":"MAPREDUCE","applicationTags":"","priority":0,"trackingUI":null,"trackingUrl":null,"amContainerLogs":null,"amHostHttpAddress":null,
        "diagnostics":job.message,"clusterId":snapshot.cluster_id,"startedTime":job.started_at,"finishedTime":job.finished_at,"elapsedTime":elapsed,
        "allocatedMB":if job.state==JobState::Running{job.spec.memory_mb}else{0},"allocatedVCores":null,"runningContainers":null,"memorySeconds":null,"vcoreSeconds":null,
        "nativeJobId":job.id,"nativeSubmittedTime":job.submitted_at,"nativeAttempts":job.attempts,"nativeCounters":job.counters,
        "nativeExecutionMode":if snapshot.remote {"remote-native-shared-filesystem"} else {"local-native-process"},"nativeWorkersRunning":usize::from(job.state==JobState::Running),"nativeMemoryAccounting":"admitted memory; not measured RSS"})
}
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Filter {
    states: Option<String>,
    state: Option<String>,
    final_status: Option<String>,
    queue: Option<String>,
    user: Option<String>,
    application_types: Option<String>,
    limit: Option<usize>,
    started_time_begin: Option<u64>,
    started_time_end: Option<u64>,
    finished_time_begin: Option<u64>,
    finished_time_end: Option<u64>,
}
async fn apps(
    State(scheduler): State<Scheduler>,
    Query(filter): Query<Filter>,
) -> Result<Json<Value>, Error> {
    let snapshot = scheduler.rest_snapshot();
    let states = filter.states.or(filter.state).map(|value| {
        value
            .split(',')
            .map(|s| s.trim().to_uppercase())
            .collect::<Vec<_>>()
    });
    if states.as_ref().is_some_and(|values| {
        values.iter().any(|s| {
            ![
                "NEW",
                "NEW_SAVING",
                "SUBMITTED",
                "ACCEPTED",
                "RUNNING",
                "FINISHED",
                "FAILED",
                "KILLED",
            ]
            .contains(&s.as_str())
        })
    }) {
        return Err(error(StatusCode::BAD_REQUEST, "unknown application state"));
    }
    if filter.limit == Some(0) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "limit must be greater than zero",
        ));
    }
    if filter
        .started_time_begin
        .zip(filter.started_time_end)
        .is_some_and(|(a, b)| a > b)
        || filter
            .finished_time_begin
            .zip(filter.finished_time_end)
            .is_some_and(|(a, b)| a > b)
    {
        return Err(error(StatusCode::BAD_REQUEST, "invalid time range"));
    }
    if filter
        .final_status
        .as_ref()
        .is_some_and(|s| !["UNDEFINED", "SUCCEEDED", "FAILED", "KILLED"].contains(&s.as_str()))
    {
        return Err(error(StatusCode::BAD_REQUEST, "unknown finalStatus"));
    }
    let matches_time = |time: Option<u64>, begin: Option<u64>, end: Option<u64>| {
        begin.is_none_or(|min| time.is_some_and(|t| t >= min))
            && end.is_none_or(|max| time.is_some_and(|t| t <= max))
    };
    let selected = snapshot
        .db
        .jobs
        .iter()
        .enumerate()
        .filter(|(_, job)| {
            let (status, final_status) = state(job);
            states
                .as_ref()
                .is_none_or(|values| values.iter().any(|s| s == status))
                && filter
                    .final_status
                    .as_ref()
                    .is_none_or(|s| s == final_status)
                && filter.queue.as_ref().is_none_or(|s| s == &job.spec.queue)
                && filter
                    .user
                    .as_ref()
                    .is_none_or(|s| job.user.as_ref() == Some(s))
                && filter.application_types.as_ref().is_none_or(|s| {
                    s.split(',')
                        .any(|kind| kind.trim().eq_ignore_ascii_case("MAPREDUCE"))
                })
                && matches_time(
                    job.started_at,
                    filter.started_time_begin,
                    filter.started_time_end,
                )
                && matches_time(
                    job.finished_at,
                    filter.finished_time_begin,
                    filter.finished_time_end,
                )
        })
        .take(filter.limit.unwrap_or(usize::MAX))
        .map(|(index, job)| app(&snapshot, index, job))
        .collect::<Vec<_>>();
    Ok(Json(json!({"apps":{"app":selected}})))
}
async fn application(
    State(scheduler): State<Scheduler>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Error> {
    let snapshot = scheduler.rest_snapshot();
    snapshot
        .db
        .jobs
        .iter()
        .enumerate()
        .find(|(index, job)| app_id(&snapshot, *index) == id || job.id == id)
        .map(|(index, job)| Json(json!({"app":app(&snapshot,index,job)})))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "application not found"))
}
async fn metrics(State(scheduler): State<Scheduler>) -> Json<Value> {
    let s = scheduler.rest_snapshot();
    let count = |state| s.db.jobs.iter().filter(|job| job.state == state).count();
    let memory =
        s.db.jobs
            .iter()
            .filter(|job| job.state == JobState::Running)
            .map(|job| job.spec.memory_mb)
            .sum::<u64>();
    Json(
        json!({"clusterMetrics":{"appsSubmitted":s.db.jobs.len(),"appsCompleted":count(JobState::Succeeded),"appsPending":count(JobState::Queued),"appsRunning":count(JobState::Running),"appsFailed":count(JobState::Failed),"appsKilled":count(JobState::Cancelled),"allocatedMB":memory,"availableMB":s.memory_mb.saturating_sub(memory),"totalMB":s.memory_mb,"reservedMB":0,"allocatedVirtualCores":null,"availableVirtualCores":null,"totalVirtualCores":null,"containersAllocated":null,"containersReserved":null,"containersPending":null,"totalNodes":s.nodes.len(),"activeNodes":s.nodes.iter().filter(|n|n.state=="RUNNING").count(),"lostNodes":s.nodes.iter().filter(|n|n.state=="LOST").count(),"unhealthyNodes":0,"decommissionedNodes":0,"rebootedNodes":0,"shutdownNodes":0,"nativeWorkerHostCount":if s.remote {None::<usize>} else {Some(1)},"nativeWorkerSlots":s.max_running,"nativeWorkersRunning":count(JobState::Running),"nativeMode":if s.remote {"remote-shared-filesystem"} else {"single-host"},"nativeMemoryAccounting":"admitted memory; not measured RSS","nativeNodeManagersRegistered":s.nodes.len()}}),
    )
}
async fn application_state(
    State(scheduler): State<Scheduler>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Error> {
    let snapshot = scheduler.rest_snapshot();
    snapshot
        .db
        .jobs
        .iter()
        .enumerate()
        .find(|(index, job)| app_id(&snapshot, *index) == id || job.id == id)
        .map(|(_, job)| Json(json!({"state":state(job).0})))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "application not found"))
}
async fn info(State(scheduler): State<Scheduler>) -> Json<Value> {
    let s = scheduler.rest_snapshot();
    Json(
        json!({"clusterInfo":{"id":s.cluster_id,"startedOn":s.started_on,"state":"STARTED","haState":null,"resourceManagerVersion":env!("CARGO_PKG_VERSION"),"resourceManagerBuildVersion":env!("CARGO_PKG_VERSION"),"resourceManagerVersionBuiltOn":null,"hadoopVersion":null,"hadoopBuildVersion":null,"hadoopVersionBuiltOn":null,"nativeImplementation":"hadoop-jobs","nativeMode":if s.remote {"remote-shared-filesystem"} else {"single-host"},"nativeNodeManagersRegistered":s.nodes.len(),"nativeUnknownFields":"null means unavailable; no Hadoop version, YARN containers or NodeManagers are fabricated"}}),
    )
}
async fn queues(State(scheduler): State<Scheduler>) -> Json<Value> {
    let s = scheduler.rest_snapshot();
    let queues=s.db.queues.iter().map(|(name,quota)|{let jobs=s.db.jobs.iter().filter(|job|job.spec.queue==*name).collect::<Vec<_>>();let running=jobs.iter().filter(|job|job.state==JobState::Running).count();let memory=jobs.iter().filter(|job|job.state==JobState::Running).map(|job|job.spec.memory_mb).sum::<u64>();json!({"queueName":name,"state":"RUNNING","numApplications":jobs.len(),"numActiveApplications":running,"numPendingApplications":jobs.iter().filter(|job|job.state==JobState::Queued).count(),"resourcesUsed":{"memory":memory,"vCores":null},"capacity":null,"usedCapacity":null,"maxCapacity":null,"nativeMaxRunning":quota.max_running,"nativeMemoryQuotaMB":quota.memory_mb,"nativeMaxPending":quota.max_pending})}).collect::<Vec<_>>();
    Json(
        json!({"scheduler":{"schedulerInfo":{"type":if s.remote {"nativeRemoteScheduler"} else {"nativeLocalScheduler"},"queueName":"root","queues":{"queue":queues},"nativeWorkerSlots":s.max_running,"nativeMemoryQuotaMB":s.memory_mb,"nativeMode":if s.remote {"remote-shared-filesystem"} else {"single-host"},"nativeNotes":"independent queue admission limits; not CapacityScheduler percentages"}}}),
    )
}
async fn nodes(State(scheduler): State<Scheduler>) -> Json<Value> {
    let s = scheduler.rest_snapshot();
    Json(
        json!({"nodes":{"node":s.nodes},"nativeNote":"native authenticated protocol; not Hadoop NodeManager RPC; physical host count unknown"}),
    )
}
pub(crate) fn routes() -> Router<Scheduler> {
    Router::new()
        .route("/ws/v1/cluster", get(info))
        .route("/ws/v1/cluster/info", get(info))
        .route("/ws/v1/cluster/apps", get(apps))
        .route("/ws/v1/cluster/apps/{id}", get(application))
        .route("/ws/v1/cluster/apps/{id}/state", get(application_state))
        .route("/ws/v1/cluster/metrics", get(metrics))
        .route("/ws/v1/cluster/scheduler", get(queues))
        .route("/ws/v1/cluster/nodes", get(nodes))
}
