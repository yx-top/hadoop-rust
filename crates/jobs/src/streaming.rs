//! Local-only Hadoop Streaming text protocol. Commands are explicit executables and argv, never shell strings.
use crate::{Counters, commit_output, input_files, new_id};
use anyhow::{Context, Result, ensure};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
#[derive(Clone, Debug)]
pub struct Program {
    pub executable: PathBuf,
    pub args: Vec<String>,
}
#[derive(Clone, Debug)]
pub struct StreamingSpec {
    pub input: PathBuf,
    pub output: PathBuf,
    pub mapper: Program,
    pub reducer: Option<Program>,
    pub reducers: usize,
    pub timeout: Duration,
    pub max_output_bytes: u64,
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn run(
    program: &Program,
    input: &Path,
    output: &Path,
    log: &Path,
    timeout: Duration,
    limit: u64,
) -> Result<()> {
    ensure!(
        timeout > Duration::ZERO && limit > 0,
        "invalid execution limits"
    );
    let mut process = Process(
        Command::new(&program.executable)
            .args(&program.args)
            .stdin(Stdio::from(File::open(input)?))
            .stdout(Stdio::from(File::create(output)?))
            .stderr(Stdio::from(File::create(log)?))
            .spawn()
            .with_context(|| format!("launch {}", program.executable.display()))?,
    );
    let started = Instant::now();
    loop {
        ensure!(started.elapsed() < timeout, "streaming process timeout");
        ensure!(
            fs::metadata(output)?.len() <= limit,
            "streaming process exceeded output quota"
        );
        ensure!(
            fs::metadata(log)?.len() <= limit,
            "streaming process exceeded stderr quota"
        );
        if let Some(status) = process.0.try_wait()? {
            let mut detail = String::new();
            Read::take(File::open(log)?, 4096)
                .read_to_string(&mut detail)
                .ok();
            ensure!(
                status.success(),
                "streaming process exited {status}: {detail}"
            );
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}
fn record(reader: &mut impl BufRead) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    let mut row = Vec::new();
    let size = Read::take(reader, 128 * 1024 + 1).read_until(b'\n', &mut row)?;
    if size == 0 {
        return Ok(None);
    }
    ensure!(size <= 128 * 1024, "streaming record exceeds 128 KiB");
    if row.last() == Some(&b'\n') {
        row.pop();
    }
    if row.last() == Some(&b'\r') {
        row.pop();
    }
    let key = if let Some(i) = row.iter().position(|b| *b == b'\t') {
        row[..i].to_vec()
    } else {
        let key = row.clone();
        row.push(b'\t');
        key
    };
    Ok(Some((key, row)))
}
fn merge(paths: &[PathBuf], output: &Path) -> Result<u64> {
    let mut readers = paths
        .iter()
        .map(|p| File::open(p).map(BufReader::new))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::new();
    for (i, r) in readers.iter_mut().enumerate() {
        if let Some((key, row)) = record(r)? {
            heap.push(Reverse((key, row, i)));
        }
    }
    let mut out = BufWriter::new(File::create(output)?);
    let mut count = 0;
    while let Some(Reverse((_, row, i))) = heap.pop() {
        out.write_all(&row)?;
        out.write_all(b"\n")?;
        count += 1;
        if let Some((key, row)) = record(&mut readers[i])? {
            heap.push(Reverse((key, row, i)));
        }
    }
    out.flush()?;
    Ok(count)
}
pub fn execute(spec: &StreamingSpec) -> Result<Counters> {
    ensure!((1..=64).contains(&spec.reducers), "reducers must be 1..64");
    ensure!(!spec.output.exists(), "output already exists");
    let parent = spec
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let id = new_id();
    let staging = parent.join(format!(".{id}.staging"));
    fs::create_dir(&staging)?;
    let result = (|| -> Result<Counters> {
        let work = staging.join(".streaming");
        fs::create_dir(&work)?;
        let concat = work.join("input");
        let mut input = BufWriter::new(File::create(&concat)?);
        let mut counters = Counters::default();
        for path in input_files(&spec.input)? {
            let mut reader = BufReader::new(File::open(path)?);
            let mut line = Vec::new();
            loop {
                line.clear();
                let size = Read::take(&mut reader, 128 * 1024 + 1).read_until(b'\n', &mut line)?;
                if size == 0 {
                    break;
                }
                ensure!(size <= 128 * 1024, "input record exceeds 128 KiB");
                input.write_all(&line)?;
                if line.last() != Some(&b'\n') {
                    input.write_all(b"\n")?;
                }
                counters.input_records += 1;
            }
        }
        input.flush()?;
        drop(input);
        let mapped = work.join("mapped");
        run(
            &spec.mapper,
            &concat,
            &mapped,
            &work.join("mapper.stderr"),
            spec.timeout,
            spec.max_output_bytes,
        )?;
        let mut buffers = vec![Vec::<(Vec<u8>, Vec<u8>)>::new(); spec.reducers];
        let mut runs = vec![Vec::<PathBuf>::new(); spec.reducers];
        let mut buffered = 0;
        let flush = |buffers: &mut Vec<Vec<(Vec<u8>, Vec<u8>)>>,
                     runs: &mut Vec<Vec<PathBuf>>,
                     counters: &mut Counters|
         -> Result<()> {
            for (p, rows) in buffers.iter_mut().enumerate() {
                if rows.is_empty() {
                    continue;
                }
                rows.sort_unstable();
                let path = work.join(format!("p{p}-{}.run", runs[p].len()));
                let mut out = BufWriter::new(File::create(&path)?);
                for (_, row) in rows.iter() {
                    out.write_all(row)?;
                    out.write_all(b"\n")?;
                }
                out.flush()?;
                runs[p].push(path);
                rows.clear();
                rows.shrink_to_fit();
                counters.spills += 1;
            }
            Ok(())
        };
        let mut mapped = BufReader::new(File::open(mapped)?);
        while let Some((key, row)) = record(&mut mapped)? {
            let p = crate::text_hash(&key) % spec.reducers;
            buffered += key.len() + row.len() + 64;
            buffers[p].push((key, row));
            counters.map_records += 1;
            if buffered >= 8 * 1024 * 1024 {
                flush(&mut buffers, &mut runs, &mut counters)?;
                buffered = 0;
            }
        }
        flush(&mut buffers, &mut runs, &mut counters)?;
        for (p, paths) in runs.iter_mut().enumerate() {
            let mut generation = 0;
            while paths.len() > 32 {
                let mut next = Vec::new();
                for (i, chunk) in paths.chunks(32).enumerate() {
                    let path = work.join(format!("merge-{p}-{generation}-{i}"));
                    merge(chunk, &path)?;
                    for old in chunk {
                        fs::remove_file(old)?;
                    }
                    next.push(path);
                }
                *paths = next;
                generation += 1;
            }
            let partition = work.join(format!("sorted-{p}"));
            let count = merge(paths, &partition)?;
            let out = staging.join(format!("part-r-{p:05}"));
            if let Some(reducer) = &spec.reducer {
                run(
                    reducer,
                    &partition,
                    &out,
                    &work.join(format!("reducer-{p}.stderr")),
                    spec.timeout,
                    spec.max_output_bytes,
                )?;
                let mut reader = BufReader::new(File::open(&out)?);
                while record(&mut reader)?.is_some() {
                    counters.output_records += 1;
                }
            } else {
                fs::rename(partition, &out)?;
                counters.output_records += count;
            }
            File::options().write(true).open(out)?.sync_all()?;
        }
        fs::remove_dir_all(work)?;
        commit_output(&staging, &spec.output, &id, &counters)?;
        Ok(counters)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result
}
