use anyhow::{Result, bail};
use hadoop_jobs::{
    JobKind, JobSpec,
    scheduler::{
        Job, JobState,
        remote::{Completion, Registered, Registration},
    },
};
use serde_json::{Value, json};
use std::{
    fs,
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const ADMIN: &str = "admin-012345678901234567890123456789";
const A: &str = "node-a-012345678901234567890123456789";
const B: &str = "node-b-012345678901234567890123456789";
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(args: &[&str]) -> Result<Process> {
    Ok(Process(
        Command::new(env!("CARGO_BIN_EXE_yarn"))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?,
    ))
}
fn node(root: &Path, base: &str, id: &str) -> Result<Process> {
    spawn(&[
        "node",
        "--server",
        base,
        "--id",
        id,
        "--root",
        root.to_str().unwrap(),
        "--token-file",
        root.join(format!("{id}.token")).to_str().unwrap(),
        "--memory-mb",
        "128",
    ])
}
async fn job(client: &reqwest::Client, base: &str, id: &str) -> Result<Job> {
    Ok(client
        .get(format!("{base}/v1/jobs/{id}"))
        .bearer_auth(ADMIN)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}
async fn wait_job(client: &reqwest::Client, base: &str, id: &str, terminal: bool) -> Result<Job> {
    let start = Instant::now();
    loop {
        let job = job(client, base, id).await?;
        if if terminal {
            matches!(
                job.state,
                JobState::Succeeded | JobState::Failed | JobState::Cancelled
            )
        } else {
            job.state == JobState::Running
        } {
            return Ok(job);
        }
        if start.elapsed() > Duration::from_secs(40) {
            bail!("job deadline: {job:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
async fn submit(client: &reqwest::Client, base: &str, input: &str, output: &str) -> Result<Job> {
    Ok(client
        .post(format!("{base}/v1/jobs"))
        .bearer_auth(ADMIN)
        .json(&JobSpec::new(
            JobKind::Wordcount,
            input.into(),
            output.into(),
            1,
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

#[tokio::test]
async fn authenticated_two_process_execution_retry_loss_and_fencing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    fs::write(root.join("a.token"), A)?;
    fs::write(root.join("b.token"), B)?;
    fs::write(
        root.join("remote.json"),
        serde_json::to_vec(&json!({"api_token":ADMIN,"nodes":{"a":A,"b":B},"lease_secs":1}))?,
    )?;
    fs::write(root.join("input"), "one two one\n")?;
    fs::write(root.join("invalid"), [255u8])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    drop(listener);
    let base = format!("http://{addr}");
    let _rm = spawn(&[
        "serve",
        "--root",
        root.to_str().unwrap(),
        "--listen",
        &addr.to_string(),
        "--remote-config",
        root.join("remote.json").to_str().unwrap(),
    ])?;
    let client = reqwest::Client::new();
    let start = Instant::now();
    loop {
        if client
            .get(format!("{base}/v1/jobs"))
            .bearer_auth(ADMIN)
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        client.get(format!("{base}/v1/jobs")).send().await?.status(),
        401
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/nodes/register"))
            .bearer_auth(A)
            .header("x-native-node", "b")
            .json(&json!({"node_id":"b","slots":1,"memory_mb":128,"cluster_id":0}))
            .send()
            .await?
            .status(),
        401
    );
    let mut a = node(root, &base, "a")?;
    let b = node(root, &base, "b")?;
    let start = Instant::now();
    loop {
        let nodes: Value = client
            .get(format!("{base}/ws/v1/cluster/nodes"))
            .bearer_auth(ADMIN)
            .send()
            .await?
            .json()
            .await?;
        if nodes["nodes"]["node"].as_array().unwrap().len() == 2 {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let first = submit(&client, &base, "input", "success").await?;
    assert_eq!(
        wait_job(&client, &base, &first.id, true).await?.state,
        JobState::Succeeded
    );
    assert_eq!(
        fs::read_to_string(root.join("success/part-r-00000"))?,
        "one\t2\ntwo\t1\n"
    );
    let bad = submit(&client, &base, "invalid", "failed").await?;
    let bad = wait_job(&client, &base, &bad.id, true).await?;
    assert_eq!(bad.state, JobState::Failed);
    assert_eq!(bad.attempts, 2);
    assert!(!root.join("failed").exists());
    // Leave exactly one live real NM, then kill it after an assignment is durable.
    drop(b);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    fs::write(root.join("large"), "alpha beta gamma\n".repeat(2_000_000))?;
    let before = fs::read_dir(root.join(".yarn/attempts"))?
        .map(|e| e.unwrap().file_name())
        .collect::<Vec<_>>();
    let lost = submit(&client, &base, "large", "recovered").await?;
    let active = wait_job(&client, &base, &lost.id, false).await?;
    assert!(active.message.contains("worker a"));
    a.0.kill()?;
    a.0.wait()?;
    let old = fs::read_dir(root.join(".yarn/attempts"))?
        .map(|e| e.unwrap().file_name())
        .find(|n| !before.contains(n))
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let _b = node(root, &base, "b")?;
    let recovered = wait_job(&client, &base, &lost.id, true).await?;
    assert_eq!(recovered.state, JobState::Succeeded);
    assert_eq!(recovered.attempts, 2);
    let marker = fs::read_to_string(root.join("recovered/_SUCCESS"))?;
    let registered: Registered = client
        .post(format!("{base}/v1/nodes/register"))
        .bearer_auth(A)
        .header("x-native-node", "a")
        .json(&Registration {
            node_id: "a".into(),
            slots: 1,
            memory_mb: 128,
            cluster_id: hadoop_jobs::read_json(&root.join(".yarn/cluster.json"))?,
        })
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let stale = client
        .post(format!("{base}/v1/nodes/complete"))
        .bearer_auth(A)
        .header("x-native-node", "a")
        .json(&Completion {
            node_id: "a".into(),
            session: registered.session,
            job_id: lost.id,
            token: old,
            success: true,
            message: "late result".into(),
        })
        .send()
        .await?;
    assert_eq!(stale.status(), 409);
    assert_eq!(fs::read_to_string(root.join("recovered/_SUCCESS"))?, marker);
    Ok(())
}
