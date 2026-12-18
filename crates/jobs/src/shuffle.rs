//! Authenticated immutable map partitions over HTTP, with pinned SHA-256 and bounded merges.
use crate::{Counters, JobSpec, confined_path, merge_runs, text_hash};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path as UrlPath, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Read, Seek, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub output: PathBuf,
    pub token: String,
    pub partitions: usize,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub jobs: BTreeMap<String, Grant>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    pub partition: usize,
    pub bytes: u64,
    pub sha256: String,
}
#[derive(Serialize, Deserialize)]
pub struct Manifest {
    pub job_id: String,
    pub partitions: Vec<Partition>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub endpoint: String,
    pub job_id: String,
    pub token: String,
    pub bytes: u64,
    pub sha256: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReduceManifest {
    pub partition: usize,
    pub partitions: usize,
    pub sources: Vec<Source>,
}
#[derive(Clone)]
struct Server {
    root: PathBuf,
    config: Config,
}
fn valid_job(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}
fn authorized(headers: &HeaderMap, secret: &str) -> bool {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .unwrap_or("");
    supplied.len() == secret.len()
        && supplied
            .bytes()
            .zip(secret.bytes())
            .fold(0u8, |n, (a, b)| n | (a ^ b))
            == 0
}
fn lookup<'a>(
    server: &'a Server,
    job: &str,
    headers: &HeaderMap,
) -> Result<&'a Grant, (StatusCode, &'static str)> {
    let grant = server
        .config
        .jobs
        .get(job)
        .ok_or((StatusCode::FORBIDDEN, "shuffle job not authorized"))?;
    if !authorized(headers, &grant.token) {
        return Err((StatusCode::UNAUTHORIZED, "invalid shuffle capability"));
    }
    Ok(grant)
}
fn open_partition(
    server: &Server,
    job: &str,
    grant: &Grant,
    partition: usize,
) -> Result<(File, Partition)> {
    ensure!(partition < grant.partitions, "partition outside grant");
    let directory = confined_path(&server.root, &grant.output, true)?.canonicalize()?;
    ensure!(
        fs::read_to_string(directory.join("_SUCCESS"))?.trim() == job,
        "shuffle output is incomplete or belongs to another job"
    );
    let path = confined_path(
        &server.root,
        &grant.output.join(format!("part-r-{partition:05}")),
        true,
    )?
    .canonicalize()?;
    ensure!(
        path.parent() == Some(directory.as_path()),
        "partition escapes granted output"
    );
    let mut file = File::open(path)?;
    ensure!(
        file.metadata()?.is_file(),
        "partition is not a regular file"
    );
    let mut digest = Sha256::new();
    let mut bytes = 0;
    let mut buffer = [0u8; 65536];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
        bytes += n as u64;
    }
    file.rewind()?;
    Ok((
        file,
        Partition {
            partition,
            bytes,
            sha256: format!("{:x}", digest.finalize()),
        },
    ))
}
async fn manifest(
    State(server): State<Arc<Server>>,
    UrlPath(job): UrlPath<String>,
    headers: HeaderMap,
) -> Response {
    let grant = match lookup(&server, &job, &headers) {
        Ok(grant) => grant.clone(),
        Err(error) => return error.into_response(),
    };
    let result = tokio::task::spawn_blocking(move || -> Result<Manifest> {
        let partitions = (0..grant.partitions)
            .map(|p| open_partition(&server, &job, &grant, p).map(|(_, m)| m))
            .collect::<Result<Vec<_>>>()?;
        Ok(Manifest {
            job_id: job,
            partitions,
        })
    })
    .await;
    match result {
        Ok(Ok(manifest)) => Json(manifest).into_response(),
        _ => (
            StatusCode::CONFLICT,
            "committed shuffle manifest unavailable",
        )
            .into_response(),
    }
}
async fn partition(
    State(server): State<Arc<Server>>,
    UrlPath((job, partition)): UrlPath<(String, usize)>,
    headers: HeaderMap,
) -> Response {
    let grant = match lookup(&server, &job, &headers) {
        Ok(grant) => grant.clone(),
        Err(error) => return error.into_response(),
    };
    let owner = job.clone();
    let result =
        tokio::task::spawn_blocking(move || open_partition(&server, &owner, &grant, partition))
            .await;
    match result {
        Ok(Ok((file, metadata))) => {
            let stream = tokio_util::io::ReaderStream::new(tokio::fs::File::from_std(file));
            (
                [
                    (
                        header::CONTENT_TYPE.as_str(),
                        "application/octet-stream".to_owned(),
                    ),
                    (header::CONTENT_LENGTH.as_str(), metadata.bytes.to_string()),
                    ("x-native-shuffle-job", job),
                    ("x-native-shuffle-partition", partition.to_string()),
                    ("x-native-shuffle-sha256", metadata.sha256),
                ],
                Body::from_stream(stream),
            )
                .into_response()
        }
        _ => (
            StatusCode::CONFLICT,
            "committed shuffle partition unavailable",
        )
            .into_response(),
    }
}
pub async fn serve(root: PathBuf, listen: SocketAddr, config: PathBuf) -> Result<()> {
    let config: Config = serde_json::from_reader(File::open(config)?)?;
    ensure!(
        !config.jobs.is_empty() && config.jobs.len() <= 10000,
        "invalid shuffle grant count"
    );
    let root = root.canonicalize()?;
    for (job, grant) in &config.jobs {
        ensure!(
            valid_job(job) && (1..=64).contains(&grant.partitions),
            "invalid shuffle job/partition grant"
        );
        ensure!(
            (32..=256).contains(&grant.token.len())
                && grant.token.bytes().all(|b| b.is_ascii_graphic()),
            "shuffle capability must be 32..256 printable bytes"
        );
        confined_path(&root, &grant.output, true)?;
    }
    let router = Router::new()
        .route("/v1/shuffle/{job}/manifest", get(manifest))
        .route("/v1/shuffle/{job}/{partition}", get(partition))
        .with_state(Arc::new(Server { root, config }));
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
fn source_url(source: &Source, partition: usize) -> Result<reqwest::Url> {
    ensure!(valid_job(&source.job_id), "invalid shuffle source job");
    ensure!(
        (32..=256).contains(&source.token.len())
            && source.token.bytes().all(|b| b.is_ascii_graphic()),
        "invalid shuffle capability"
    );
    let mut url = reqwest::Url::parse(&source.endpoint)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && url.host_str().is_some()
            && matches!(url.path(), "" | "/")
            && url.query().is_none()
            && url.fragment().is_none(),
        "shuffle endpoint must be an HTTP(S) origin without credentials or path"
    );
    ensure!(
        source.bytes <= 1 << 40
            && source.sha256.len() == 64
            && source.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid pinned shuffle size/hash"
    );
    url.set_path(&format!("/v1/shuffle/{}/{}", source.job_id, partition));
    Ok(url)
}
fn download(
    client: &reqwest::blocking::Client,
    source: &Source,
    partition: usize,
    path: &Path,
) -> Result<()> {
    let mut response = client
        .get(source_url(source, partition)?)
        .bearer_auth(&source.token)
        .send()?
        .error_for_status()?;
    ensure!(
        response.content_length() == Some(source.bytes),
        "shuffle length header mismatch"
    );
    ensure!(
        response
            .headers()
            .get("x-native-shuffle-job")
            .and_then(|h| h.to_str().ok())
            == Some(source.job_id.as_str()),
        "shuffle job header mismatch"
    );
    ensure!(
        response
            .headers()
            .get("x-native-shuffle-partition")
            .and_then(|h| h.to_str().ok())
            == Some(partition.to_string().as_str()),
        "shuffle partition header mismatch"
    );
    ensure!(
        response
            .headers()
            .get("x-native-shuffle-sha256")
            .and_then(|h| h.to_str().ok())
            .is_some_and(|h| h.eq_ignore_ascii_case(&source.sha256)),
        "shuffle digest header mismatch"
    );
    let mut writer = BufWriter::new(File::create(path)?);
    let mut hash = Sha256::new();
    let mut bytes = 0u64;
    let mut buffer = [0u8; 65536];
    loop {
        let n = response.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        bytes += n as u64;
        ensure!(
            bytes <= source.bytes,
            "shuffle source exceeded pinned length"
        );
        hash.update(&buffer[..n]);
        writer.write_all(&buffer[..n])?;
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    ensure!(
        bytes == source.bytes
            && format!("{:x}", hash.finalize()).eq_ignore_ascii_case(&source.sha256),
        "shuffle content checksum/length mismatch"
    );
    Ok(())
}
fn verify_run(path: &Path, partition: usize, partitions: usize, max_line: usize) -> Result<u64> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut previous = String::new();
    let mut records = 0;
    let mut row = Vec::new();
    loop {
        row.clear();
        let n = reader
            .by_ref()
            .take(max_line as u64 + 1)
            .read_until(b'\n', &mut row)?;
        if n == 0 {
            break;
        }
        ensure!(
            n <= max_line && row.last() == Some(&b'\n'),
            "shuffle record too long or truncated"
        );
        let row = std::str::from_utf8(&row)?;
        let (key, count) = crate::shuffle_record(row, true)?;
        ensure!(
            count > 0 && (records == 0 || key > previous),
            "shuffle records must be strictly sorted combined keys with positive counts"
        );
        ensure!(
            text_hash(key.as_bytes()) % partitions == partition,
            "shuffle key belongs to another partition"
        );
        previous = key;
        records += 1;
    }
    Ok(records)
}
pub(crate) fn reduce_staged(spec: &JobSpec, staging: &Path) -> Result<Counters> {
    ensure!(
        spec.reducers == 1,
        "each shuffle reducer emits exactly one selected partition"
    );
    let manifest: ReduceManifest =
        serde_json::from_reader(File::open(&spec.input)?.take(1024 * 1024))?;
    ensure!(
        (1..=64).contains(&manifest.partitions) && manifest.partition < manifest.partitions,
        "invalid reducer partition"
    );
    ensure!(
        !manifest.sources.is_empty() && manifest.sources.len() <= 1024,
        "shuffle requires 1..1024 pinned sources"
    );
    let mut seen = HashSet::new();
    for source in &manifest.sources {
        ensure!(
            seen.insert((&source.endpoint, &source.job_id)),
            "duplicate shuffle source"
        );
        source_url(source, manifest.partition)?;
    }
    let scratch = staging.join(".shuffle");
    fs::create_dir(&scratch)?;
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(120))
        .build()?;
    // A maximum-size mapper key gains a tab, up to 20 count digits and newline.
    let max_line = (spec.memory_mb as usize * 1024 * 1024 / 8).min(8 * 1024 * 1024) / 64 + 32;
    let mut paths = Vec::new();
    let mut counters = Counters::default();
    for (index, source) in manifest.sources.iter().enumerate() {
        let path = scratch.join(format!("source-{index}.run"));
        download(&client, source, manifest.partition, &path).with_context(|| {
            format!(
                "fetching pinned shuffle job {} partition {}",
                source.job_id, manifest.partition
            )
        })?;
        counters.input_records +=
            verify_run(&path, manifest.partition, manifest.partitions, max_line)?;
        paths.push(path);
    }
    let mut generation = 0;
    while paths.len() > 32 {
        let mut next = Vec::new();
        for (index, chunk) in paths.chunks(32).enumerate() {
            let path = scratch.join(format!("merge-{generation}-{index}"));
            merge_runs(chunk, &path, true)?;
            for old in chunk {
                fs::remove_file(old)?;
            }
            next.push(path);
        }
        paths = next;
        generation += 1;
    }
    counters.map_records = counters.input_records;
    counters.output_records = merge_runs(&paths, &staging.join("part-r-00000"), true)?;
    fs::remove_dir_all(scratch)?;
    Ok(counters)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn verifies_sort_partition_boundaries_and_manifest_origins() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("part");
        fs::write(&file, "z\t1\na\t1\n")?;
        assert!(verify_run(&file, 0, 1, 100).is_err());
        fs::write(&file, "one\t1\n")?;
        assert!(verify_run(&file, 1 - text_hash(b"one") % 2, 2, 100).is_err());
        fs::write(&file, "one\t0\n")?;
        assert!(verify_run(&file, 0, 1, 100).is_err());
        fs::write(&file, "one\t1")?;
        assert!(verify_run(&file, 0, 1, 100).is_err());
        let source = Source {
            endpoint: "http://127.0.0.1/private/path".into(),
            job_id: "job-a".into(),
            token: "token-00000000000000000000000000000000".into(),
            bytes: 0,
            sha256: "0".repeat(64),
        };
        assert!(source_url(&source, 0).is_err());
        Ok(())
    }
}
