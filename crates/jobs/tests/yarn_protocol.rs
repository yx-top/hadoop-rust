use anyhow::{Result, bail};
use hadoop_ipc::{Client, ClientConfig, tls::ClientIdentity};
use hadoop_jobs::yarn_protocol::hadoop::yarn::*;
use prost::Message;
use serde_json::json;
use std::{
    fs,
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
const AM: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
const CM: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";
const CLIENT: &str = "org.apache.hadoop.yarn.api.ApplicationClientProtocolPB";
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
fn port() -> Result<String> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string())
}
fn call<Q: Message, R: Message + Default>(
    client: &mut Client,
    method: &str,
    request: Q,
) -> Result<R> {
    Ok(R::decode(
        client.call(method, &request.encode_to_vec())?.as_slice(),
    )?)
}
fn wait(address: &str) -> Result<()> {
    let start = Instant::now();
    loop {
        if TcpStream::connect(address).is_ok() {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(20) {
            bail!("listener deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
fn config(root: &Path, lease: u64) -> Result<()> {
    fs::write(
        root.join("remote.json"),
        serde_json::to_vec(
            &json!({"api_token":"admin-00000000000000000000000000000000","nodes":{"a":"node-a-00000000000000000000000000000000","b":"node-b-00000000000000000000000000000000"},"lease_secs":2}),
        )?,
    )?;
    fs::write(
        root.join("a.token"),
        "node-a-00000000000000000000000000000000",
    )?;
    fs::write(
        root.join("b.token"),
        "node-b-00000000000000000000000000000000",
    )?;
    fs::write(root.join("input"), "one two one\n")?;
    fs::write(root.join("invalid"), [255u8])?;
    let job = |input: &str, output: &str| json!({"kind":"wordcount","input":input,"output":output,"memory_mb":128,"queue":"default","max_attempts":2});
    fs::write(
        root.join("am.json"),
        serde_json::to_vec(
            &json!({"lease_secs":lease,"applications":{"alice":{"queue":"default","jobs":[job("input","success"),job("invalid","failed")]}}}),
        )?,
    )?;
    Ok(())
}
fn submit(client: &mut Client) -> Result<ApplicationIdProto> {
    let new: GetNewApplicationResponseProto = call(
        client,
        "getNewApplication",
        GetNewApplicationRequestProto {},
    )?;
    let id = new.application_id.unwrap();
    let _: SubmitApplicationResponseProto = call(
        client,
        "submitApplication",
        SubmitApplicationRequestProto {
            application_submission_context: Some(ApplicationSubmissionContextProto {
                application_id: Some(id),
                queue: Some("default".into()),
                unmanaged_am: Some(true),
                ..Default::default()
            }),
        },
    )?;
    Ok(id)
}
fn ask(id: i32, count: i32) -> AllocateRequestProto {
    AllocateRequestProto {
        response_id: Some(id),
        ask: vec![ResourceRequestProto {
            resource_name: Some("*".into()),
            num_containers: Some(count),
            capability: Some(ResourceProto {
                memory: Some(128),
                virtual_cores: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn actual_mtls_am_allocates_two_native_nodes_validates_tokens_and_finishes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    config(root, 5)?;
    let tls = root.join("tls");
    fs::create_dir(&tls)?;
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../ipc/tests/fixtures");
    for (from, to) in [
        ("ca.pem", "ca.pem"),
        ("server.pem", "cert.pem"),
        ("server.key", "key.pem"),
    ] {
        fs::copy(fixture.join(from), tls.join(to))?;
    }
    let fingerprint = hadoop_ipc::tls::pem_fingerprint(&fs::read(fixture.join("alice.pem"))?)?;
    fs::write(
        tls.join("principals"),
        format!(
            "{} alice\n",
            fingerprint
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ),
    )?;
    let http = port()?;
    let rpc = port()?;
    let _rm = spawn(&[
        "serve",
        "--root",
        root.to_str().unwrap(),
        "--listen",
        &http,
        "--remote-config",
        root.join("remote.json").to_str().unwrap(),
        "--am-listen",
        &rpc,
        "--am-config",
        root.join("am.json").to_str().unwrap(),
        "--am-tls-dir",
        tls.to_str().unwrap(),
    ])?;
    wait(&http)?;
    wait(&rpc)?;
    let _a = spawn(&[
        "node",
        "--server",
        &format!("http://{http}"),
        "--id",
        "a",
        "--root",
        root.to_str().unwrap(),
        "--token-file",
        root.join("a.token").to_str().unwrap(),
        "--memory-mb",
        "128",
    ])?;
    let _b = spawn(&[
        "node",
        "--server",
        &format!("http://{http}"),
        "--id",
        "b",
        "--root",
        root.to_str().unwrap(),
        "--token-file",
        root.join("b.token").to_str().unwrap(),
        "--memory-mb",
        "128",
    ])?;
    let identity = ClientIdentity::from_pem(
        &fs::read(fixture.join("ca.pem"))?,
        &fs::read(fixture.join("alice.pem"))?,
        &fs::read(fixture.join("alice.key"))?,
        "localhost",
    )?;
    let connect = |protocol: &str| {
        Client::connect_tls(&rpc, protocol, "alice", ClientConfig::default(), &identity)
    };
    let mut client = connect(CLIENT)?;
    let application = submit(&mut client)?;
    let mut am = connect(AM)?;
    let _: RegisterApplicationMasterResponseProto = call(
        &mut am,
        "registerApplicationMaster",
        RegisterApplicationMasterRequestProto::default(),
    )?;
    let mut allocations: Vec<ContainerProto> = Vec::new();
    let request = ask(0, 2);
    let first: AllocateResponseProto = call(&mut am, "allocate", request.clone())?;
    let _: RegisterApplicationMasterResponseProto = call(
        &mut am,
        "registerApplicationMaster",
        RegisterApplicationMasterRequestProto::default(),
    )?;
    let replay: AllocateResponseProto = call(&mut am, "allocate", request)?;
    assert_eq!(first, replay);
    let mut response_id = first.response_id.unwrap();
    allocations.extend(first.allocated_containers);
    let start = Instant::now();
    while allocations.len() < 2 {
        let response: AllocateResponseProto = call(
            &mut am,
            "allocate",
            AllocateRequestProto {
                response_id: Some(response_id),
                ..Default::default()
            },
        )?;
        response_id = response.response_id.unwrap();
        allocations.extend(response.allocated_containers);
        if start.elapsed() > Duration::from_secs(15) {
            bail!("allocation deadline");
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    assert_ne!(
        allocations[0].allocation_tags,
        allocations[1].allocation_tags
    );
    assert!(!root.join("success").exists()); // Allocated resources do not execute before StartContainers.
    let mut nm = connect(CM)?;
    let mut forged = allocations[0].container_token.clone().unwrap();
    forged.password.push(0);
    assert!(
        call::<_, StartContainersResponseProto>(
            &mut nm,
            "startContainers",
            StartContainersRequestProto {
                start_container_request: vec![StartContainerRequestProto {
                    container_token: Some(forged),
                    ..Default::default()
                }]
            }
        )
        .is_err()
    );
    let started: StartContainersResponseProto = call(
        &mut nm,
        "startContainers",
        StartContainersRequestProto {
            start_container_request: allocations
                .iter()
                .map(|c| StartContainerRequestProto {
                    container_token: c.container_token.clone(),
                    ..Default::default()
                })
                .collect(),
        },
    )?;
    assert_eq!(started.succeeded_requests.len(), 2);
    let mut complete = Vec::new();
    let start = Instant::now();
    while complete.len() < 2 {
        let response: AllocateResponseProto = call(
            &mut am,
            "allocate",
            AllocateRequestProto {
                response_id: Some(response_id),
                ..Default::default()
            },
        )?;
        response_id = response.response_id.unwrap();
        complete.extend(response.completed_container_statuses);
        if start.elapsed() > Duration::from_secs(30) {
            bail!("completion deadline");
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    assert!(complete.iter().any(|c| c.exit_status == Some(0)));
    assert!(complete.iter().any(|c| c.exit_status == Some(1)));
    assert_eq!(
        fs::read_to_string(root.join("success/part-r-00000"))?,
        "one\t2\ntwo\t1\n"
    );
    assert!(!root.join("failed").exists());
    let _: FinishApplicationMasterResponseProto = call(
        &mut am,
        "finishApplicationMaster",
        FinishApplicationMasterRequestProto {
            final_application_status: Some(2),
            ..Default::default()
        },
    )?;
    let report: GetApplicationReportResponseProto = call(
        &mut client,
        "getApplicationReport",
        GetApplicationReportRequestProto {
            application_id: Some(application),
        },
    )?;
    assert_eq!(
        report.application_report.unwrap().yarn_application_state,
        Some(7)
    );
    let _: KillApplicationResponseProto = call(
        &mut client,
        "forceKillApplication",
        KillApplicationRequestProto {
            application_id: Some(application),
            ..Default::default()
        },
    )?;
    let report: GetApplicationReportResponseProto = call(
        &mut client,
        "getApplicationReport",
        GetApplicationReportRequestProto {
            application_id: Some(application),
        },
    )?;
    assert_eq!(
        report.application_report.unwrap().yarn_application_state,
        Some(7),
        "kill must preserve an already terminal failure"
    );
    assert!(
        Client::connect_tls(&rpc, AM, "root", ClientConfig::default(), &identity)
            .and_then(|mut client| client.call("registerApplicationMaster", &[]))
            .is_err()
    );
    Ok(())
}

#[test]
fn held_container_stop_reports_per_item_errors_and_kill_preserves_terminal_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    config(root, 30)?;
    let http = port()?;
    let rpc = port()?;
    let _rm = spawn(&[
        "serve",
        "--root",
        root.to_str().unwrap(),
        "--listen",
        &http,
        "--remote-config",
        root.join("remote.json").to_str().unwrap(),
        "--am-listen",
        &rpc,
        "--am-config",
        root.join("am.json").to_str().unwrap(),
        "--am-allow-simple-loopback",
    ])?;
    wait(&rpc)?;
    let _node = spawn(&[
        "node",
        "--server",
        &format!("http://{http}"),
        "--root",
        root.to_str().unwrap(),
        "--id",
        "a",
        "--token-file",
        root.join("a.token").to_str().unwrap(),
        "--memory-mb",
        "128",
    ])?;
    let mut client = Client::connect(&rpc, CLIENT, "alice", ClientConfig::default())?;
    let application = submit(&mut client)?;
    let mut am = Client::connect(&rpc, AM, "alice", ClientConfig::default())?;
    let _: RegisterApplicationMasterResponseProto = call(
        &mut am,
        "registerApplicationMaster",
        RegisterApplicationMasterRequestProto::default(),
    )?;
    let mut response: AllocateResponseProto = call(&mut am, "allocate", ask(0, 1))?;
    let start = Instant::now();
    while response.allocated_containers.is_empty() {
        response = call(
            &mut am,
            "allocate",
            AllocateRequestProto {
                response_id: response.response_id,
                ..Default::default()
            },
        )?;
        if start.elapsed() > Duration::from_secs(10) {
            bail!("allocation deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let container = response.allocated_containers[0].clone();
    let id = container.id.unwrap();
    let attempt = id.app_attempt_id.unwrap();
    let attempt_report: GetApplicationAttemptReportResponseProto = call(
        &mut client,
        "getApplicationAttemptReport",
        GetApplicationAttemptReportRequestProto {
            application_attempt_id: Some(attempt),
        },
    )?;
    assert_eq!(
        attempt_report
            .application_attempt_report
            .unwrap()
            .yarn_application_attempt_state,
        Some(8)
    );
    let all: GetContainersResponseProto = call(
        &mut client,
        "getContainers",
        GetContainersRequestProto {
            application_attempt_id: Some(attempt),
        },
    )?;
    assert_eq!(all.containers.len(), 1);
    assert_eq!(all.containers[0].container_state, Some(1));
    let mut foreign = id;
    foreign.id = Some(id.id.unwrap() + 999);
    assert!(
        call::<_, GetContainerReportResponseProto>(
            &mut client,
            "getContainerReport",
            GetContainerReportRequestProto {
                container_id: Some(foreign)
            }
        )
        .is_err()
    );
    let mut cm = Client::connect(&rpc, CM, "alice", ClientConfig::default())?;
    let statuses: GetContainerStatusesResponseProto = call(
        &mut cm,
        "getContainerStatuses",
        GetContainerStatusesRequestProto {
            container_id: vec![foreign, id],
        },
    )?;
    assert_eq!(statuses.status.len(), 1);
    assert_eq!(statuses.failed_requests.len(), 1);
    assert!(statuses.failed_requests[0].exception.is_some());
    let stopped: StopContainersResponseProto = call(
        &mut cm,
        "stopContainers",
        StopContainersRequestProto {
            container_id: vec![foreign, id],
        },
    )?;
    assert_eq!(stopped.succeeded_requests, vec![id]);
    assert_eq!(stopped.failed_requests.len(), 1);
    let repeated: StopContainersResponseProto = call(
        &mut cm,
        "stopContainers",
        StopContainersRequestProto {
            container_id: vec![id],
        },
    )?;
    assert_eq!(repeated.succeeded_requests, vec![id]);
    assert!(repeated.failed_requests.is_empty());
    let report: GetContainerReportResponseProto = call(
        &mut client,
        "getContainerReport",
        GetContainerReportRequestProto {
            container_id: Some(id),
        },
    )?;
    let report = report.container_report.unwrap();
    assert_eq!(report.container_state, Some(3));
    assert_eq!(report.container_exit_status, Some(-105));
    assert!(!root.join("success").exists());
    assert!(
        call::<_, StartContainersResponseProto>(
            &mut cm,
            "startContainers",
            StartContainersRequestProto {
                start_container_request: vec![StartContainerRequestProto {
                    container_token: container.container_token,
                    ..Default::default()
                }]
            }
        )
        .is_err()
    );
    for _ in 0..2 {
        let killed: KillApplicationResponseProto = call(
            &mut client,
            "forceKillApplication",
            KillApplicationRequestProto {
                application_id: Some(application),
                ..Default::default()
            },
        )?;
        assert_eq!(killed.is_kill_completed, Some(true));
    }
    assert!(
        call::<_, AllocateResponseProto>(
            &mut am,
            "allocate",
            AllocateRequestProto {
                response_id: response.response_id,
                ..Default::default()
            }
        )
        .is_err()
    );
    let report: GetApplicationAttemptReportResponseProto = call(
        &mut client,
        "getApplicationAttemptReport",
        GetApplicationAttemptReportRequestProto {
            application_attempt_id: Some(attempt),
        },
    )?;
    assert_eq!(
        report
            .application_attempt_report
            .unwrap()
            .yarn_application_attempt_state,
        Some(11)
    );
    let _next = submit(&mut client)?;
    let statuses: GetContainerStatusesResponseProto = call(
        &mut cm,
        "getContainerStatuses",
        GetContainerStatusesRequestProto {
            container_id: vec![id],
        },
    )?;
    assert_eq!(
        statuses.status[0].exit_status,
        Some(-105),
        "owned previous application remains queryable"
    );
    Ok(())
}

#[test]
fn actual_am_lease_fences_old_client_and_retries_with_fresh_client() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    config(root, 1)?;
    let http = port()?;
    let rpc = port()?;
    let _rm = spawn(&[
        "serve",
        "--root",
        root.to_str().unwrap(),
        "--listen",
        &http,
        "--remote-config",
        root.join("remote.json").to_str().unwrap(),
        "--am-listen",
        &rpc,
        "--am-config",
        root.join("am.json").to_str().unwrap(),
        "--am-allow-simple-loopback",
    ])?;
    wait(&rpc)?;
    let _node = spawn(&[
        "node",
        "--server",
        &format!("http://{http}"),
        "--root",
        root.to_str().unwrap(),
        "--id",
        "a",
        "--token-file",
        root.join("a.token").to_str().unwrap(),
        "--memory-mb",
        "128",
    ])?;
    let mut client = Client::connect(&rpc, CLIENT, "alice", ClientConfig::default())?;
    let id = submit(&mut client)?;
    let mut old = Client::connect(&rpc, AM, "alice", ClientConfig::default())?;
    let _: RegisterApplicationMasterResponseProto = call(
        &mut old,
        "registerApplicationMaster",
        RegisterApplicationMasterRequestProto::default(),
    )?;
    let mut response: AllocateResponseProto = call(&mut old, "allocate", ask(0, 1))?;
    let start = Instant::now();
    while response.allocated_containers.is_empty() {
        response = call(
            &mut old,
            "allocate",
            AllocateRequestProto {
                response_id: response.response_id,
                ..Default::default()
            },
        )?;
        if start.elapsed() > Duration::from_secs(10) {
            bail!("held container deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!root.join("success").exists());
    std::thread::sleep(Duration::from_millis(1300));
    assert!(call::<_, AllocateResponseProto>(&mut old, "allocate", ask(0, 0)).is_err());
    assert!(
        call::<_, RegisterApplicationMasterResponseProto>(
            &mut old,
            "registerApplicationMaster",
            RegisterApplicationMasterRequestProto::default()
        )
        .is_err()
    );
    let mut new = Client::connect(&rpc, AM, "alice", ClientConfig::default())?;
    let _: RegisterApplicationMasterResponseProto = call(
        &mut new,
        "registerApplicationMaster",
        RegisterApplicationMasterRequestProto::default(),
    )?;
    assert!(
        call::<_, GetContainersResponseProto>(
            &mut client,
            "getContainers",
            GetContainersRequestProto {
                application_attempt_id: Some(ApplicationAttemptIdProto {
                    application_id: Some(id),
                    attempt_id: Some(1)
                })
            }
        )
        .is_err(),
        "expired attempt must not be presented as current"
    );
    let native: hadoop_jobs::scheduler::Database = reqwest::blocking::Client::new()
        .get(format!("http://{http}/v1/jobs"))
        .bearer_auth("admin-00000000000000000000000000000000")
        .send()?
        .error_for_status()?
        .json()?;
    assert!(
        native
            .jobs
            .iter()
            .all(|job| job.state == hadoop_jobs::scheduler::JobState::Cancelled)
    );
    let retry: AllocateResponseProto = call(&mut new, "allocate", ask(0, 1))?;
    assert_eq!(retry.allocated_containers.len(), 1);
    let mut nm = Client::connect(&rpc, CM, "alice", ClientConfig::default())?;
    let _: StartContainersResponseProto = call(
        &mut nm,
        "startContainers",
        StartContainersRequestProto {
            start_container_request: vec![StartContainerRequestProto {
                container_token: retry.allocated_containers[0].container_token.clone(),
                ..Default::default()
            }],
        },
    )?;
    let mut response_id = retry.response_id;
    let start = Instant::now();
    loop {
        let response: AllocateResponseProto = call(
            &mut new,
            "allocate",
            AllocateRequestProto {
                response_id,
                ..Default::default()
            },
        )?;
        response_id = response.response_id;
        if !response.completed_container_statuses.is_empty() {
            assert_eq!(
                response.completed_container_statuses[0].exit_status,
                Some(0)
            );
            break;
        }
        if start.elapsed() > Duration::from_secs(15) {
            bail!("AM retry completion deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let report: GetApplicationReportResponseProto = call(
        &mut client,
        "getApplicationReport",
        GetApplicationReportRequestProto {
            application_id: Some(id),
        },
    )?;
    assert_eq!(
        report
            .application_report
            .unwrap()
            .current_application_attempt_id
            .unwrap()
            .attempt_id,
        Some(2)
    );
    let _: FinishApplicationMasterResponseProto = call(
        &mut new,
        "finishApplicationMaster",
        FinishApplicationMasterRequestProto {
            final_application_status: Some(1),
            ..Default::default()
        },
    )?;
    Ok(())
}
