use anyhow::Result;
use hadoop_jobs::{
    JobKind, JobSpec,
    scheduler::{Queue, Scheduler},
};
use serde_json::Value;
use std::{fs, path::PathBuf};

#[tokio::test]
async fn read_only_yarn_views_share_jobs_queues_and_stable_application_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("input"), "one two")?;
    let scheduler = Scheduler::open(dir.path(), 3, 512, PathBuf::from("unused-worker"))?;
    scheduler.set_queue(
        "analytics".into(),
        Queue {
            max_running: 1,
            memory_mb: 256,
            max_pending: 9,
        },
    )?;
    let first = scheduler.submit(JobSpec::new(
        JobKind::Wordcount,
        "input".into(),
        "first".into(),
        1,
    ))?;
    let second = scheduler.submit(JobSpec::new(
        JobKind::Terasort,
        "input".into(),
        "second".into(),
        2,
    ))?;
    let cancelled = scheduler.cancel(&second.id)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(
        axum::serve(listener, hadoop_jobs::scheduler::router(scheduler.clone())).into_future(),
    );
    let client = reqwest::Client::new();
    let base = format!("http://{addr}/ws/v1/cluster");
    let apps: Value = client
        .get(format!("{base}/apps"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(apps["apps"]["app"].as_array().unwrap().len(), 2);
    let id = apps["apps"]["app"][0]["id"].as_str().unwrap();
    assert!(id.starts_with("application_"));
    assert_eq!(apps["apps"]["app"][0]["nativeJobId"], first.id);
    assert_eq!(apps["apps"]["app"][0]["state"], "ACCEPTED");
    assert_eq!(apps["apps"]["app"][1]["state"], "KILLED");
    assert_eq!(apps["apps"]["app"][1]["finalStatus"], "KILLED");
    assert!(apps["apps"]["app"][0]["startedTime"].is_null());
    let one: Value = client
        .get(format!("{base}/apps/{id}"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(one["app"]["nativeJobId"], first.id);
    let state: Value = client
        .get(format!("{base}/apps/{id}/state"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(state["state"], "ACCEPTED");
    assert_eq!(
        client
            .put(format!("{base}/apps/{id}/state"))
            .json(&serde_json::json!({"state":"KILLED"}))
            .send()
            .await?
            .status(),
        405
    );
    let killed: Value = client
        .get(format!("{base}/apps?states=KILLED&limit=1"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(killed["apps"]["app"][0]["nativeJobId"], second.id);
    let empty: Value = client
        .get(format!("{base}/apps?queue=analytics"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(empty["apps"]["app"].as_array().unwrap().is_empty());
    for query in [
        "limit=0",
        "states=bogus",
        "startedTimeBegin=10&startedTimeEnd=2",
        "finalStatus=bogus",
    ] {
        assert_eq!(
            client
                .get(format!("{base}/apps?{query}"))
                .send()
                .await?
                .status(),
            400
        );
    }
    assert_eq!(
        client
            .get(format!("{base}/apps/application_missing"))
            .send()
            .await?
            .status(),
        404
    );
    assert_eq!(
        client
            .put(format!("{base}/apps/{id}"))
            .json(&serde_json::json!({"state":"KILLED"}))
            .send()
            .await?
            .status(),
        405
    );
    let metrics: Value = client
        .get(format!("{base}/metrics"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(metrics["clusterMetrics"]["appsSubmitted"], 2);
    assert_eq!(metrics["clusterMetrics"]["appsPending"], 1);
    assert_eq!(metrics["clusterMetrics"]["appsKilled"], 1);
    assert_eq!(metrics["clusterMetrics"]["totalMB"], 512);
    assert_eq!(metrics["clusterMetrics"]["nativeWorkerSlots"], 3);
    assert_eq!(metrics["clusterMetrics"]["totalNodes"], 0);
    assert_eq!(metrics["clusterMetrics"]["nativeWorkerHostCount"], 1);
    assert!(metrics["clusterMetrics"]["totalVirtualCores"].is_null());
    let queues: Value = client
        .get(format!("{base}/scheduler"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        queues["scheduler"]["schedulerInfo"]["type"],
        "nativeLocalScheduler"
    );
    let analytics = &queues["scheduler"]["schedulerInfo"]["queues"]["queue"][0];
    assert_eq!(analytics["queueName"], "analytics");
    assert_eq!(analytics["nativeMemoryQuotaMB"], 256);
    assert_eq!(analytics["nativeMaxPending"], 9);
    let nodes: Value = client
        .get(format!("{base}/nodes"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(nodes["nodes"]["node"].as_array().unwrap().is_empty());
    let info: Value = client
        .get(format!("{base}/info"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(info["clusterInfo"]["nativeMode"], "single-host");
    assert!(info["clusterInfo"]["hadoopVersion"].is_null());
    task.abort();
    let _ = task.await;
    drop(scheduler);
    let recovered = Scheduler::open(dir.path(), 3, 512, PathBuf::from("worker"))?;
    assert_eq!(
        recovered.snapshot().jobs[1].finished_at,
        cancelled.finished_at
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let restarted = tokio::spawn(
        axum::serve(listener, hadoop_jobs::scheduler::router(recovered)).into_future(),
    );
    let restored: Value = client
        .get(format!("http://{addr}/ws/v1/cluster/apps/{id}"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(restored["app"]["nativeJobId"], first.id);
    restarted.abort();
    Ok(())
}

#[test]
fn legacy_jobs_keep_unknown_timestamps_and_user() -> Result<()> {
    let value = serde_json::json!({"id":"old-job","spec":JobSpec::new(JobKind::Wordcount,"in".into(),"out".into(),1),"state":"succeeded","attempts":1,"message":"completed","counters":null});
    let job: hadoop_jobs::scheduler::Job = serde_json::from_value(value)?;
    assert!(
        job.submitted_at.is_none()
            && job.started_at.is_none()
            && job.finished_at.is_none()
            && job.user.is_none()
    );
    Ok(())
}
