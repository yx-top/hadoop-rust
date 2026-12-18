//! Native worker supervisor. Only enum-defined jobs are accepted from the manager.
use super::{Completion, Heartbeat, Registered, Registration, Task, Work, workspace};
use crate::{atomic_json, confined_path, read_json};
use anyhow::{Result, ensure};
use reqwest::{
    Client,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};
use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    process::Stdio,
    time::{Duration, SystemTime},
};
use tokio::process::{Child, Command};

struct Running {
    task: Task,
    child: Child,
    done: Option<(bool, String)>,
}
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

pub async fn run_node(
    server: String,
    id: String,
    token_file: PathBuf,
    root: PathBuf,
    slots: usize,
    memory_mb: u64,
) -> Result<()> {
    ensure!(super::valid_id(&id), "invalid node id");
    ensure!(
        (1..=64).contains(&slots) && (32..=65536).contains(&memory_mb),
        "invalid node capacity"
    );
    let root = root.canonicalize()?;
    let cluster_id: u64 = read_json(&root.join(".yarn/cluster.json"))?;
    let token = fs::read_to_string(token_file)?;
    let mut headers = HeaderMap::new();
    let mut auth = HeaderValue::from_str(&format!("Bearer {}", token.trim()))?;
    auth.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth);
    headers.insert("x-native-node", HeaderValue::from_str(&id)?);
    let client = Client::builder()
        .default_headers(headers)
        .timeout(Duration::from_secs(2))
        .build()?;
    let server = server.trim_end_matches('/');
    let mut session: Option<Registered> = None;
    let mut running: HashMap<String, Running> = HashMap::new();
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(Duration::from_millis(150)) => {}
        }
        if session.is_none() {
            let response = client
                .post(format!("{server}/v1/nodes/register"))
                .json(&Registration {
                    node_id: id.clone(),
                    slots,
                    memory_mb,
                    cluster_id,
                })
                .send()
                .await;
            match response {
                Ok(response) if response.status().is_success() => {
                    session = Some(response.json().await?)
                }
                Ok(response) if response.status() == reqwest::StatusCode::UNAUTHORIZED => {
                    anyhow::bail!("node authentication rejected")
                }
                _ => continue,
            }
        }
        let current = session.as_ref().unwrap();
        let response = client
            .post(format!("{server}/v1/nodes/heartbeat"))
            .json(&Heartbeat {
                node_id: id.clone(),
                session: current.session.clone(),
            })
            .send()
            .await;
        let work: Work = match response {
            Ok(response) if response.status().is_success() => response.json().await?,
            _ => {
                for (_, mut active) in running.drain() {
                    let _ = active.child.kill().await;
                }
                session = None;
                continue;
            }
        };
        let stale = running
            .keys()
            .filter(|token| !work.tasks.iter().any(|task| &task.token == *token))
            .cloned()
            .collect::<Vec<_>>();
        for token in stale {
            if let Some(mut active) = running.remove(&token) {
                let _ = active.child.kill().await;
            }
        }
        for task in work.tasks {
            ensure!(
                !task.token.is_empty()
                    && task.token.len() <= 128
                    && task
                        .token
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                "invalid attempt token"
            );
            let dir = workspace(&root, &task.token);
            let lease = dir.join("lease");
            if !running.contains_key(&task.token) {
                task.spec.validate()?;
                let mut spec = task.spec.clone();
                spec.input = confined_path(&root, &spec.input, true)?;
                spec.output = dir.join("result");
                atomic_json(&dir.join("spec.json"), &spec)?;
                fs::write(&lease, &task.token)?;
                let child = Command::new(std::env::current_exe()?)
                    .arg("__worker")
                    .arg("--spec")
                    .arg(dir.join("spec.json"))
                    .arg("--id")
                    .arg(&task.token)
                    .arg("--lease")
                    .arg(&lease)
                    .arg("--lease-token")
                    .arg(&task.token)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn()?;
                running.insert(
                    task.token.clone(),
                    Running {
                        task: task.clone(),
                        child,
                        done: None,
                    },
                );
            }
            let active = running.get_mut(&task.token).unwrap();
            // Touch without truncation: the worker may read concurrently.
            if let Ok(file) = fs::File::options().write(true).open(&lease) {
                file.set_modified(SystemTime::now())?;
            }
            if active.done.is_none()
                && let Some(status) = active.child.try_wait()?
            {
                active.done = Some((status.success(), format!("native worker exit {status}")));
            }
            if let Some((success, message)) = &active.done {
                let response = client
                    .post(format!("{server}/v1/nodes/complete"))
                    .json(&Completion {
                        node_id: id.clone(),
                        session: current.session.clone(),
                        job_id: active.task.job_id.clone(),
                        token: task.token.clone(),
                        success: *success,
                        message: message.clone(),
                    })
                    .send()
                    .await;
                if response.is_ok_and(|r| {
                    r.status().is_success() || r.status() == reqwest::StatusCode::CONFLICT
                }) {
                    running.remove(&task.token);
                }
            }
        }
    }
    for (_, mut active) in running.drain() {
        let _ = active.child.kill().await;
    }
    Ok(())
}
