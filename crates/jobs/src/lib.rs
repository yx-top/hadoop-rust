//! Native, bounded-memory MapReduce execution and a persistent local YARN scheduler.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

pub mod binary;
mod gensort;
pub mod hdfs;
pub mod scheduler;
pub mod shuffle;
pub mod streaming;
pub mod yarn_protocol;
mod yarn_rest;

static SEQUENCE: AtomicU64 = AtomicU64::new(0);
pub fn new_id() -> String {
    format!(
        "job-{}-{}-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, clap::ValueEnum, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum JobKind {
    Wordcount,
    Terasort,
    #[serde(rename = "terasort-binary")]
    TerasortBinary,
    #[serde(rename = "shuffle-reduce")]
    ShuffleReduce,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSpec {
    pub kind: JobKind,
    pub input: PathBuf,
    pub output: PathBuf,
    #[serde(default = "one")]
    pub reducers: usize,
    #[serde(default = "default_memory")]
    pub memory_mb: u64,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_timeout")]
    pub timeout_secs: u64,
}
fn one() -> usize {
    1
}
fn default_memory() -> u64 {
    128
}
fn default_queue() -> String {
    "default".into()
}
fn default_attempts() -> u32 {
    2
}
fn default_timeout() -> u64 {
    3600
}
impl JobSpec {
    pub fn new(kind: JobKind, input: PathBuf, output: PathBuf, reducers: usize) -> Self {
        Self {
            kind,
            input,
            output,
            reducers,
            memory_mb: 128,
            queue: default_queue(),
            max_attempts: 2,
            timeout_secs: 3600,
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!((1..=64).contains(&self.reducers), "reducers must be 1..64");
        ensure!(
            (32..=65536).contains(&self.memory_mb),
            "memory_mb must be 32..65536"
        );
        ensure!(
            (1..=10).contains(&self.max_attempts),
            "max_attempts must be 1..10"
        );
        ensure!(
            (1..=86400).contains(&self.timeout_secs),
            "timeout_secs must be 1..86400"
        );
        Ok(())
    }
}

/// Resolve an existing input or a new output below root; reject traversal and symlink escape.
pub fn confined_path(root: &Path, relative: &Path, existing: bool) -> Result<PathBuf> {
    ensure!(!relative.as_os_str().is_empty(), "path is empty");
    ensure!(
        relative
            .components()
            .all(|c| matches!(c, Component::Normal(_))),
        "path must be relative without traversal"
    );
    ensure!(
        relative.components().all(|c| {
            let s = c.as_os_str().to_string_lossy();
            !s.contains([':', '\\']) && !s.ends_with(['.', ' '])
        }),
        "invalid path component"
    );
    ensure!(
        relative.components().next().is_some_and(|c| !c
            .as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(".yarn")),
        "reserved path"
    );
    let root = root.canonicalize()?;
    let joined = root.join(relative);
    let checked = if existing {
        joined.canonicalize()?
    } else {
        ensure!(!joined.exists(), "output already exists");
        joined
            .parent()
            .context("output has no parent")?
            .canonicalize()?
    };
    ensure!(checked.starts_with(&root), "path escapes service root");
    ensure!(
        !checked
            .strip_prefix(&root)?
            .components()
            .next()
            .is_some_and(|c| c
                .as_os_str()
                .to_string_lossy()
                .eq_ignore_ascii_case(".yarn")),
        "reserved path"
    );
    Ok(joined)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Counters {
    pub input_records: u64,
    pub map_records: u64,
    pub output_records: u64,
    pub spills: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hadoop_checksum: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hadoop_checksum_counter: Option<i64>,
}

fn input_files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }
    ensure!(path.is_dir(), "input does not exist");
    let mut files = Vec::new();
    for item in fs::read_dir(path)? {
        let item = item?;
        let name = item.file_name();
        if name.to_string_lossy().starts_with(['.', '_']) {
            continue;
        }
        ensure!(
            item.file_type()?.is_file(),
            "input directory must contain regular files only"
        );
        files.push(item.path());
    }
    files.sort();
    Ok(files)
}

fn hash(word: &str) -> usize {
    text_hash(word.as_bytes())
}
/// Hadoop Text.hashCode / HashPartitioner, including signed Java byte semantics.
fn text_hash(bytes: &[u8]) -> usize {
    (bytes.iter().fold(1i32, |h, b| {
        h.wrapping_mul(31).wrapping_add(i32::from(*b as i8))
    }) & i32::MAX) as usize
}
fn write_spill(records: &mut Vec<String>, path: &Path, combine: bool) -> Result<()> {
    records.sort_unstable();
    let mut out = BufWriter::new(File::create(path)?);
    if combine {
        let mut i = 0;
        while i < records.len() {
            let mut j = i + 1;
            while j < records.len() && records[j] == records[i] {
                j += 1;
            }
            writeln!(out, "{}\t{}", records[i], j - i)?;
            i = j;
        }
    } else {
        for row in records.iter() {
            writeln!(out, "{row}")?;
        }
    }
    out.flush()?;
    records.clear();
    records.shrink_to_fit();
    Ok(())
}

fn merge_runs(paths: &[PathBuf], output: &Path, combine: bool) -> Result<u64> {
    let mut readers = paths
        .iter()
        .map(|p| File::open(p).map(BufReader::new))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::<Reverse<(String, usize, u64)>>::new();
    for (i, r) in readers.iter_mut().enumerate() {
        let mut line = String::new();
        if r.read_line(&mut line)? > 0 {
            let (key, count) = shuffle_record(&line, combine)?;
            heap.push(Reverse((key, i, count)));
        }
    }
    let mut writer = BufWriter::new(File::create(output)?);
    let mut previous = String::new();
    let mut count = 0u64;
    let mut written = 0;
    while let Some(Reverse((row, index, value))) = heap.pop() {
        if combine {
            let key = row.as_str();
            if count > 0 && key != previous {
                writeln!(writer, "{previous}\t{count}")?;
                written += 1;
                count = 0;
            }
            previous = key.to_owned();
            count = count.checked_add(value).context("count overflow")?;
        } else {
            writeln!(writer, "{row}")?;
            written += 1;
        }
        let mut next = String::new();
        if readers[index].read_line(&mut next)? > 0 {
            let (key, count) = shuffle_record(&next, combine)?;
            heap.push(Reverse((key, index, count)));
        }
    }
    if combine && count > 0 {
        writeln!(writer, "{previous}\t{count}")?;
        written += 1;
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(written)
}
fn shuffle_record(line: &str, combine: bool) -> Result<(String, u64)> {
    let row = line.trim_end_matches('\n');
    if combine {
        let (key, count) = row.rsplit_once('\t').context("corrupt shuffle record")?;
        Ok((key.to_owned(), count.parse()?))
    } else {
        Ok((row.to_owned(), 0))
    }
}

/// Executes built-in text jobs with disk shuffle, bounded spills and a directory rename commit.
pub fn execute(spec: &JobSpec, id: &str) -> Result<Counters> {
    spec.validate()?;
    ensure!(!id.is_empty() && id.len() <= 128, "invalid job id length");
    ensure!(
        id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid job id"
    );
    if spec.output.exists() {
        let marker = fs::read_to_string(spec.output.join("_SUCCESS")).unwrap_or_default();
        ensure!(marker.trim() == id, "output already exists");
        return Ok(serde_json::from_reader(File::open(
            spec.output.join("_COUNTERS.json"),
        )?)?);
    }
    let parent = spec
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let staging = parent.join(format!(".{id}.staging"));
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    fs::create_dir(&staging)?;
    let result = execute_staged(spec, id, &staging);
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result
}

fn execute_staged(spec: &JobSpec, id: &str, staging: &Path) -> Result<Counters> {
    if spec.kind == JobKind::ShuffleReduce {
        let counters = shuffle::reduce_staged(spec, staging)?;
        commit_output(staging, &spec.output, id, &counters)?;
        return Ok(counters);
    }
    if spec.kind == JobKind::TerasortBinary {
        let counters = binary::sort_staged(spec, staging)?;
        commit_output(staging, &spec.output, id, &counters)?;
        return Ok(counters);
    }
    let shuffle = staging.join(".shuffle");
    fs::create_dir(&shuffle)?;
    let mut buffers = vec![Vec::<String>::new(); spec.reducers];
    let mut runs = vec![Vec::<PathBuf>::new(); spec.reducers];
    let mut counters = Counters::default();
    // Keep text payload below a fraction of the admitted memory, leaving room for sorting and readers.
    let budget = (spec.memory_mb as usize * 1024 * 1024 / 8).min(8 * 1024 * 1024);
    let max_line = budget / 64;
    let mut buffered = 0usize;
    let flush = |buffers: &mut Vec<Vec<String>>,
                 runs: &mut Vec<Vec<PathBuf>>,
                 counters: &mut Counters|
     -> Result<()> {
        for (partition, records) in buffers.iter_mut().enumerate() {
            if records.is_empty() {
                continue;
            }
            let path = shuffle.join(format!("p{partition}-{}.run", runs[partition].len()));
            write_spill(records, &path, spec.kind == JobKind::Wordcount)?;
            runs[partition].push(path);
            counters.spills += 1;
        }
        Ok(())
    };
    for input in input_files(&spec.input)? {
        let mut reader = BufReader::new(File::open(input)?);
        loop {
            let mut raw = Vec::new();
            // A bounded read prevents one malicious line from consuming all memory.
            let read = std::io::Read::take(&mut reader, (max_line + 1) as u64)
                .read_until(b'\n', &mut raw)?;
            if read == 0 {
                break;
            }
            ensure!(
                raw.len() <= max_line,
                "input line exceeds bounded record limit ({max_line} bytes)"
            );
            let line = String::from_utf8(raw).context("input must be UTF-8 text")?;
            let line = line.trim_end_matches(['\r', '\n']);
            counters.input_records += 1;
            match spec.kind {
                JobKind::Wordcount => {
                    for word in line.split_whitespace() {
                        let p = hash(word) % spec.reducers;
                        buffered += word.len() + 32;
                        buffers[p].push(word.to_owned());
                        counters.map_records += 1;
                        if buffered >= budget {
                            flush(&mut buffers, &mut runs, &mut counters)?;
                            buffered = 0;
                        }
                    }
                }
                JobKind::TerasortBinary | JobKind::ShuffleReduce => {
                    unreachable!("handled by specialized engine")
                }
                JobKind::Terasort => {
                    let p = usize::from(line.as_bytes().first().copied().unwrap_or(0))
                        * spec.reducers
                        / 256;
                    buffered += line.len() + 32;
                    buffers[p].push(line.to_owned());
                    counters.map_records += 1;
                }
            }
            if buffered >= budget {
                flush(&mut buffers, &mut runs, &mut counters)?;
                buffered = 0;
            }
        }
    }
    flush(&mut buffers, &mut runs, &mut counters)?;
    for (p, partition) in runs.iter_mut().enumerate() {
        // Multi-pass fan-in bounds open file descriptors regardless of input size.
        let mut generation = 0;
        while partition.len() > 32 {
            let mut next = Vec::new();
            for (chunk_id, chunk) in partition.chunks(32).enumerate() {
                let path = shuffle.join(format!("merge-{p}-{generation}-{chunk_id}"));
                merge_runs(chunk, &path, spec.kind == JobKind::Wordcount)?;
                for old in chunk {
                    fs::remove_file(old)?;
                }
                next.push(path);
            }
            *partition = next;
            generation += 1;
        }
        counters.output_records += merge_runs(
            partition,
            &staging.join(format!("part-r-{p:05}")),
            spec.kind == JobKind::Wordcount,
        )?;
    }
    fs::remove_dir_all(shuffle)?;
    commit_output(staging, &spec.output, id, &counters)?;
    Ok(counters)
}

fn commit_output(staging: &Path, output: &Path, id: &str, counters: &Counters) -> Result<()> {
    atomic_json(&staging.join("_COUNTERS.json"), counters)?;
    let mut marker = File::create(staging.join("_SUCCESS"))?;
    writeln!(marker, "{id}")?;
    marker.sync_all()?;
    drop(marker);
    fs::rename(staging, output).context("atomic output commit failed")?;
    Ok(())
}

pub fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let temp = path.with_extension("json.tmp");
    let mut file = File::create(&temp)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.sync_all()?;
    // On Windows rename cannot replace an existing file. Backup preserves recovery across the gap.
    let backup = path.with_extension("json.bak");
    if path.exists() {
        if backup.exists() {
            fs::remove_file(&backup)?;
        }
        fs::rename(path, &backup)?;
        sync_directory(path.parent().context("JSON path has no parent")?)?;
    }
    fs::rename(&temp, path)?;
    sync_directory(path.parent().context("JSON path has no parent")?)?;
    Ok(())
}

/// Persist directory entries on Unix. Windows provides no equivalent safe std API.
pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    })?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let file = File::open(path).or_else(|_| File::open(path.with_extension("json.bak")))?;
    Ok(serde_json::from_reader(file)?)
}

pub fn read_output(path: &Path) -> Result<HashMap<String, u64>> {
    let mut values = HashMap::new();
    for file in input_files(path)? {
        for line in BufReader::new(File::open(file)?).lines() {
            let line = line?;
            let Some((key, count)) = line.rsplit_once('\t') else {
                bail!("invalid output record")
            };
            values.insert(key.to_owned(), count.parse()?);
        }
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wordcount_and_idempotent_commit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "red blue red\nblue green\n")?;
        let spec = JobSpec::new(
            JobKind::Wordcount,
            dir.path().join("input"),
            dir.path().join("out"),
            3,
        );
        let counters = execute(&spec, "test-job")?;
        assert_eq!(counters.map_records, 5);
        assert_eq!(
            read_output(&spec.output)?,
            HashMap::from([("red".into(), 2), ("blue".into(), 2), ("green".into(), 1)])
        );
        assert_eq!(execute(&spec, "test-job")?.map_records, 5);
        assert!(execute(&spec, "other-job").is_err());
        Ok(())
    }
    #[test]
    fn terasort_is_globally_ordered() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(
            dir.path().join("input"),
            "zebra\naardvark\n中\napple\nzebra\n",
        )?;
        let spec = JobSpec::new(
            JobKind::Terasort,
            dir.path().join("input"),
            dir.path().join("out"),
            4,
        );
        execute(&spec, "sort-job")?;
        let mut rows = Vec::new();
        for p in 0..4 {
            rows.extend(
                fs::read_to_string(spec.output.join(format!("part-r-{p:05}")))?
                    .lines()
                    .map(str::to_owned),
            );
        }
        assert_eq!(rows, vec!["aardvark", "apple", "zebra", "zebra", "中"]);
        Ok(())
    }
    #[test]
    fn rejects_escape_and_leaves_no_partial_output() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert!(confined_path(dir.path(), Path::new("../bad"), false).is_err());
        assert!(confined_path(dir.path(), Path::new(".YARN/state.json"), true).is_err());
        fs::write(dir.path().join("input"), [255])?;
        let spec = JobSpec::new(
            JobKind::Wordcount,
            dir.path().join("input"),
            dir.path().join("out"),
            1,
        );
        assert!(execute(&spec, "failed-job").is_err());
        assert!(!spec.output.exists());
        assert!(!dir.path().join(".failed-job.staging").exists());
        Ok(())
    }
    #[test]
    fn multiple_spills_merge_keys_with_control_bytes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("input"), "a a\0 a! b\n".repeat(150_000))?;
        let mut spec = JobSpec::new(
            JobKind::Wordcount,
            dir.path().join("input"),
            dir.path().join("out"),
            1,
        );
        spec.memory_mb = 32;
        let counters = execute(&spec, "spill-job")?;
        assert!(counters.spills > 1);
        assert_eq!(
            read_output(&spec.output)?,
            HashMap::from([
                ("a".into(), 150_000),
                ("a\0".into(), 150_000),
                ("a!".into(), 150_000),
                ("b".into(), 150_000)
            ])
        );
        Ok(())
    }
}
