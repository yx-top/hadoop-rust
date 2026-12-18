use anyhow::{Result, bail};
use hadoop_jobs::shuffle::{Config, Grant, Manifest, ReduceManifest, Source};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn map(root: &Path, text: &str) -> Result<String> {
    fs::create_dir_all(root)?;
    fs::write(root.join("input"), text)?;
    assert!(
        Command::new(env!("CARGO_BIN_EXE_mapred"))
            .args([
                "wordcount",
                "--input",
                root.join("input").to_str().unwrap(),
                "--output",
                root.join("map").to_str().unwrap(),
                "--reducers",
                "2"
            ])
            .stdout(Stdio::null())
            .status()?
            .success()
    );
    Ok(fs::read_to_string(root.join("map/_SUCCESS"))?.trim().into())
}
fn producer(root: &Path, id: &str, key: &str) -> Result<(Process, String)> {
    fs::write(
        root.join("grants.json"),
        serde_json::to_vec(&Config {
            jobs: BTreeMap::from([(
                id.into(),
                Grant {
                    output: "map".into(),
                    token: key.into(),
                    partitions: 2,
                },
            )]),
        })?,
    )?;
    let socket = TcpListener::bind("127.0.0.1:0")?;
    let address = socket.local_addr()?;
    drop(socket);
    let child = Process(
        Command::new(env!("CARGO_BIN_EXE_yarn"))
            .args([
                "shuffle-serve",
                "--root",
                root.to_str().unwrap(),
                "--listen",
                &address.to_string(),
                "--config",
                root.join("grants.json").to_str().unwrap(),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?,
    );
    let endpoint = format!("http://{address}");
    let start = Instant::now();
    let client = reqwest::blocking::Client::new();
    loop {
        if client
            .get(format!("{endpoint}/v1/shuffle/{id}/manifest"))
            .bearer_auth(key)
            .send()
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        if start.elapsed() > Duration::from_secs(10) {
            bail!("shuffle producer deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok((child, endpoint))
}
fn reduce(root: &Path, manifest: &ReduceManifest, name: &str) -> Result<bool> {
    fs::create_dir_all(root)?;
    let input = root.join(format!("{name}.json"));
    fs::write(&input, serde_json::to_vec(manifest)?)?;
    Ok(Command::new(env!("CARGO_BIN_EXE_mapred"))
        .args([
            "shuffle-reduce",
            "--input",
            input.to_str().unwrap(),
            "--output",
            root.join(name).to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?
        .success())
}

#[test]
fn two_isolated_producer_processes_shuffle_sorted_hash_partitions_over_authenticated_tcp()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let a = dir.path().join("host-a");
    let b = dir.path().join("host-b");
    let c = dir.path().join("host-c");
    let a_id = map(&a, "one two one shared\n")?;
    let b_id = map(&b, "two three shared shared\n")?;
    let key_a = "shuffle-a-00000000000000000000000000000000";
    let key_b = "shuffle-b-00000000000000000000000000000000";
    let (_pa, url_a) = producer(&a, &a_id, key_a)?;
    let (_pb, url_b) = producer(&b, &b_id, key_b)?;
    let client = reqwest::blocking::Client::new();
    assert_eq!(
        client
            .get(format!("{url_a}/v1/shuffle/{a_id}/0"))
            .send()?
            .status(),
        401
    );
    assert_eq!(
        client
            .get(format!("{url_a}/v1/shuffle/{a_id}/0"))
            .bearer_auth(key_b)
            .send()?
            .status(),
        401
    );
    assert_eq!(
        client
            .get(format!("{url_a}/v1/shuffle/{b_id}/0"))
            .bearer_auth(key_a)
            .send()?
            .status(),
        403
    );
    assert!(
        !client
            .get(format!("{url_a}/v1/shuffle/{a_id}/../../input"))
            .bearer_auth(key_a)
            .send()?
            .status()
            .is_success()
    );
    assert_eq!(
        client
            .get(format!("{url_a}/v1/shuffle/{a_id}/2"))
            .bearer_auth(key_a)
            .send()?
            .status(),
        409
    );
    let manifest_a: Manifest = client
        .get(format!("{url_a}/v1/shuffle/{a_id}/manifest"))
        .bearer_auth(key_a)
        .send()?
        .error_for_status()?
        .json()?;
    let manifest_b: Manifest = client
        .get(format!("{url_b}/v1/shuffle/{b_id}/manifest"))
        .bearer_auth(key_b)
        .send()?
        .error_for_status()?
        .json()?;
    let mut totals = BTreeMap::new();
    for partition in 0..2 {
        let sources = vec![
            Source {
                endpoint: url_a.clone(),
                job_id: a_id.clone(),
                token: key_a.into(),
                bytes: manifest_a.partitions[partition].bytes,
                sha256: manifest_a.partitions[partition].sha256.clone(),
            },
            Source {
                endpoint: url_b.clone(),
                job_id: b_id.clone(),
                token: key_b.into(),
                bytes: manifest_b.partitions[partition].bytes,
                sha256: manifest_b.partitions[partition].sha256.clone(),
            },
        ];
        let mut manifest = ReduceManifest {
            partition,
            partitions: 2,
            sources,
        };
        assert!(reduce(&c, &manifest, &format!("reduce-{partition}"))?);
        for (word, count) in hadoop_jobs::read_output(&c.join(format!("reduce-{partition}")))? {
            assert!(totals.insert(word, count).is_none());
        }
        manifest.sources[0].sha256 = "0".repeat(64);
        assert!(!reduce(&c, &manifest, &format!("corrupt-{partition}"))?);
        assert!(!c.join(format!("corrupt-{partition}")).exists());
        manifest.sources[0].sha256 = manifest_a.partitions[partition].sha256.clone();
        manifest.sources[0].token = key_b.into();
        assert!(!reduce(
            &c,
            &manifest,
            &format!("unauthorized-{partition}")
        )?);
    }
    assert_eq!(
        totals,
        BTreeMap::from([
            ("one".into(), 2),
            ("two".into(), 2),
            ("three".into(), 1),
            ("shared".into(), 3)
        ])
    );
    // Run the same pinned TCP manifests through real remote NM child workers. Producer
    // roots remain private to their two HTTP processes; reducers only share coordinator state.
    let admin = "admin-00000000000000000000000000000000";
    fs::write(
        c.join("remote.json"),
        serde_json::to_vec(
            &serde_json::json!({"api_token":admin,"nodes":{"a":key_a,"b":key_b},"lease_secs":5}),
        )?,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    let _rm = Process(
        Command::new(env!("CARGO_BIN_EXE_yarn"))
            .args([
                "serve",
                "--root",
                c.to_str().unwrap(),
                "--listen",
                &address.to_string(),
                "--remote-config",
                c.join("remote.json").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?,
    );
    let base = format!("http://{address}");
    let start = Instant::now();
    loop {
        if client
            .get(format!("{base}/v1/jobs"))
            .bearer_auth(admin)
            .send()
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        if start.elapsed() > Duration::from_secs(10) {
            bail!("remote reducer RM deadline");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut nodes = Vec::new();
    for (id, key) in [("a", key_a), ("b", key_b)] {
        let secret = c.join(format!("{id}.token"));
        fs::write(&secret, key)?;
        nodes.push(Process(
            Command::new(env!("CARGO_BIN_EXE_yarn"))
                .args([
                    "node",
                    "--root",
                    c.to_str().unwrap(),
                    "--server",
                    &base,
                    "--id",
                    id,
                    "--token-file",
                    secret.to_str().unwrap(),
                    "--memory-mb",
                    "128",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()?,
        ));
    }
    let mut remote_jobs = Vec::new();
    for partition in 0..2 {
        let spec = hadoop_jobs::JobSpec::new(
            hadoop_jobs::JobKind::ShuffleReduce,
            format!("reduce-{partition}.json").into(),
            format!("remote-{partition}").into(),
            1,
        );
        let job: hadoop_jobs::scheduler::Job = client
            .post(format!("{base}/v1/jobs"))
            .bearer_auth(admin)
            .json(&spec)
            .send()?
            .error_for_status()?
            .json()?;
        remote_jobs.push(job.id);
    }
    for id in remote_jobs {
        let start = Instant::now();
        loop {
            let job: hadoop_jobs::scheduler::Job = client
                .get(format!("{base}/v1/jobs/{id}"))
                .bearer_auth(admin)
                .send()?
                .error_for_status()?
                .json()?;
            if job.state == hadoop_jobs::scheduler::JobState::Succeeded {
                break;
            }
            assert_ne!(
                job.state,
                hadoop_jobs::scheduler::JobState::Failed,
                "{}",
                job.message
            );
            if start.elapsed() > Duration::from_secs(40) {
                bail!("remote reducer task deadline");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    for partition in 0..2 {
        assert_eq!(
            hadoop_jobs::read_output(&c.join(format!("remote-{partition}")))?,
            hadoop_jobs::read_output(&c.join(format!("reduce-{partition}")))?
        );
    }
    // A grant to a foreign owner is rejected even with the correct capability.
    fs::write(a.join("map/_SUCCESS"), "foreign-job\n")?;
    assert_eq!(
        client
            .get(format!("{url_a}/v1/shuffle/{a_id}/0"))
            .bearer_auth(key_a)
            .send()?
            .status(),
        409
    );
    Ok(())
}

#[test]
fn reducer_rejects_body_corruption_even_when_length_and_digest_headers_are_spoofed() -> Result<()> {
    use sha2::{Digest, Sha256};
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    let expected = format!("{:x}", Sha256::digest(b"one\t2\n"));
    let digest = expected.clone();
    let thread = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
            assert!(request.len() < 8192);
        }
        write!(stream,"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nx-native-shuffle-job: map-source\r\nx-native-shuffle-partition: 0\r\nx-native-shuffle-sha256: {digest}\r\nConnection: close\r\n\r\none\t9\n").unwrap();
    });
    let dir = tempfile::tempdir()?;
    let manifest = ReduceManifest {
        partition: 0,
        partitions: 1,
        sources: vec![Source {
            endpoint: format!("http://{address}"),
            job_id: "map-source".into(),
            token: "token-00000000000000000000000000000000".into(),
            bytes: 6,
            sha256: expected,
        }],
    };
    assert!(!reduce(dir.path(), &manifest, "corrupted")?);
    assert!(!dir.path().join("corrupted").exists());
    thread.join().unwrap();
    Ok(())
}
