use anyhow::{Result, ensure};
use hadoop_jobs::scheduler::{Job, JobState, Scheduler};
use hadoop_jobs::{JobKind, JobSpec, read_output};
use std::{
    fs,
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn mapred_cli_commits_and_refuses_overwrite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("in");
    let output = dir.path().join("out");
    fs::write(&input, "alpha beta alpha\n")?;
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_mapred"))
            .args(["wordcount", "--input"])
            .arg(&input)
            .arg("--output")
            .arg(&output)
            .args(["--reducers", "2"])
            .output()
    };
    ensure!(run()?.status.success(), "CLI job failed");
    assert_eq!(read_output(&output)?["alpha"], 2);
    assert!(!run()?.status.success());
    Ok(())
}

#[tokio::test]
async fn yarn_recovers_persisted_job_executes_process_and_reports_retry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("in"), "one two one\n")?;
    let scheduler = Scheduler::open(
        dir.path(),
        2,
        512,
        PathBuf::from(env!("CARGO_BIN_EXE_yarn")),
    )?;
    let queued = scheduler.submit(JobSpec::new(
        JobKind::Wordcount,
        "in".into(),
        "out".into(),
        2,
    ))?;
    drop(scheduler);
    let socket = TcpListener::bind("127.0.0.1:0")?;
    let address = socket.local_addr()?;
    drop(socket);
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_yarn"))
            .arg("serve")
            .arg("--root")
            .arg(dir.path())
            .arg("--listen")
            .arg(address.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let base = format!("http://{address}");
    let mut ready = false;
    for _ in 0..200 {
        if client.get(format!("{base}/health")).send().await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    ensure!(ready, "server did not become ready");
    async fn terminal(client: &reqwest::Client, base: &str, id: &str) -> Result<Job> {
        for _ in 0..400 {
            let job = client
                .get(format!("{base}/v1/jobs/{id}"))
                .send()
                .await?
                .error_for_status()?
                .json::<Job>()
                .await?;
            if matches!(
                job.state,
                JobState::Succeeded | JobState::Failed | JobState::Cancelled
            ) {
                return Ok(job);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        anyhow::bail!("job did not terminate")
    }
    let completed = terminal(&client, &base, &queued.id).await?;
    assert_eq!(completed.state, JobState::Succeeded);
    assert_eq!(completed.counters.unwrap().map_records, 3);
    assert_eq!(read_output(&dir.path().join("out"))?["one"], 2);
    fs::write(dir.path().join("bad"), [255])?;
    let response = client
        .post(format!("{base}/v1/jobs"))
        .json(&JobSpec::new(
            JobKind::Wordcount,
            "bad".into(),
            "bad-out".into(),
            1,
        ))
        .send()
        .await?
        .error_for_status()?;
    let bad = response.json::<Job>().await?;
    let failed = terminal(&client, &base, &bad.id).await?;
    assert_eq!(failed.state, JobState::Failed);
    assert_eq!(failed.attempts, 2);
    assert!(!dir.path().join("bad-out").exists());
    let escape = client
        .post(format!("{base}/v1/jobs"))
        .json(&JobSpec::new(
            JobKind::Wordcount,
            "../secret".into(),
            "escaped".into(),
            1,
        ))
        .send()
        .await?;
    assert_eq!(escape.status(), reqwest::StatusCode::BAD_REQUEST);
    let cli = Command::new(env!("CARGO_BIN_EXE_yarn"))
        .args(["status", "--server", &base, "--id", &queued.id])
        .output()?;
    ensure!(cli.status.success(), "status CLI failed");
    let reported: Job = serde_json::from_slice(&cli.stdout)?;
    assert_eq!(reported.state, JobState::Succeeded);
    let apps: serde_json::Value = client
        .get(format!("{base}/ws/v1/cluster/apps?states=FINISHED"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let application = &apps["apps"]["app"][0];
    assert_eq!(application["nativeJobId"], queued.id);
    assert_eq!(application["state"], "FINISHED");
    assert_eq!(application["finalStatus"], "SUCCEEDED");
    assert_eq!(application["nativeCounters"]["map_records"], 3);
    assert!(application["startedTime"].is_u64() && application["finishedTime"].is_u64());
    let metrics: serde_json::Value = client
        .get(format!("{base}/ws/v1/cluster/metrics"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(metrics["clusterMetrics"]["appsCompleted"], 1);
    assert_eq!(metrics["clusterMetrics"]["appsFailed"], 1);
    let failed_view: serde_json::Value = client
        .get(format!("{base}/ws/v1/cluster/apps/{}", bad.id))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(failed_view["app"]["state"], "FAILED");
    assert_eq!(failed_view["app"]["finalStatus"], "FAILED");
    Ok(())
}

#[tokio::test]
async fn yarn_memory_quota_blocks_second_worker_until_cancellation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("in"), "quota quota\n")?;
    let scheduler = Scheduler::open(
        dir.path(),
        2,
        128,
        PathBuf::from(env!("CARGO_BIN_EXE_yarn")),
    )?;
    let first = scheduler.submit(JobSpec::new(
        JobKind::Wordcount,
        "in".into(),
        "first".into(),
        1,
    ))?;
    let second = scheduler.submit(JobSpec::new(
        JobKind::Wordcount,
        "in".into(),
        "second".into(),
        1,
    ))?;
    let held = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(
            dir.path()
                .join(".yarn")
                .join(format!("{}.worker.lock", first.id)),
        )?;
    fs2::FileExt::lock_exclusive(&held)?;
    drop(scheduler);
    let socket = TcpListener::bind("127.0.0.1:0")?;
    let address = socket.local_addr()?;
    drop(socket);
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_yarn"))
            .arg("serve")
            .arg("--root")
            .arg(dir.path())
            .args([
                "--listen",
                &address.to_string(),
                "--max-running",
                "2",
                "--memory-mb",
                "128",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let base = format!("http://{address}");
    let mut running = false;
    for _ in 0..300 {
        let Ok(response) = client
            .get(format!("{base}/v1/jobs/{}", first.id))
            .send()
            .await
        else {
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        };
        if response.json::<Job>().await?.state == JobState::Running {
            running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    ensure!(running, "first worker not running");
    let blocked = client
        .get(format!("{base}/v1/jobs/{}", second.id))
        .send()
        .await?
        .json::<Job>()
        .await?;
    assert_eq!(blocked.state, JobState::Queued);
    let running_view: serde_json::Value = client
        .get(format!("{base}/ws/v1/cluster/apps?states=RUNNING"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(running_view["apps"]["app"][0]["nativeJobId"], first.id);
    assert_eq!(running_view["apps"]["app"][0]["allocatedMB"], 128);
    assert!(running_view["apps"]["app"][0]["progress"].is_null());
    let usage: serde_json::Value = client
        .get(format!("{base}/ws/v1/cluster/metrics"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(usage["clusterMetrics"]["allocatedMB"], 128);
    assert_eq!(usage["clusterMetrics"]["appsRunning"], 1);
    assert_eq!(usage["clusterMetrics"]["appsPending"], 1);
    client
        .post(format!("{base}/v1/jobs/{}/cancel", first.id))
        .send()
        .await?
        .error_for_status()?;
    let mut completed = false;
    for _ in 0..300 {
        let job = client
            .get(format!("{base}/v1/jobs/{}", second.id))
            .send()
            .await?
            .json::<Job>()
            .await?;
        if job.state == JobState::Succeeded {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    ensure!(completed, "quota was not released after cancellation");
    assert!(!dir.path().join("first").exists());
    assert_eq!(read_output(&dir.path().join("second"))?["quota"], 2);
    Ok(())
}

#[test]
fn binary_cli_generates_sorts_and_validates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let generated = dir.path().join("generated");
    let sorted = dir.path().join("sorted");
    let generation = Command::new(env!("CARGO_BIN_EXE_mapred"))
        .args(["teragen", "--rows", "1000", "--output"])
        .arg(&generated)
        .output()?;
    ensure!(
        generation.status.success(),
        "teragen failed: {}",
        String::from_utf8_lossy(&generation.stderr)
    );
    assert_eq!(
        &fs::read(generated.join("part-m-00000"))?[..10],
        b"JimGrayRIP"
    );
    let generation_counters: serde_json::Value = serde_json::from_slice(&generation.stdout)?;
    let sorting = Command::new(env!("CARGO_BIN_EXE_mapred"))
        .args(["terasort-binary", "--input"])
        .arg(&generated)
        .arg("--output")
        .arg(&sorted)
        .args(["--reducers", "4"])
        .output()?;
    ensure!(
        sorting.status.success(),
        "binary sorting failed: {}",
        String::from_utf8_lossy(&sorting.stderr)
    );
    let validation = Command::new(env!("CARGO_BIN_EXE_mapred"))
        .args(["teravalidate", "--input"])
        .arg(sorted)
        .output()?;
    ensure!(validation.status.success(), "validation failed");
    let value: serde_json::Value = serde_json::from_slice(&validation.stdout)?;
    assert_eq!(value["records"], 1000);
    assert_eq!(value["checksum"], generation_counters["hadoop_checksum"]);
    assert_eq!(
        value["checksum_counter"],
        generation_counters["hadoop_checksum_counter"]
    );
    Ok(())
}
