//! Fixed-width Hadoop TeraSort format (10-byte key, 90-byte value).
use crate::{Counters, JobSpec, commit_output, input_files, new_id};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};
const WIDTH: usize = 100;
type Record = [u8; WIDTH];
fn next(reader: &mut impl Read) -> Result<Option<Record>> {
    let mut record = [0; WIDTH];
    let first = reader.read(&mut record[..1])?;
    if first == 0 {
        return Ok(None);
    }
    reader
        .read_exact(&mut record[1..])
        .context("truncated 100-byte TeraSort record")?;
    Ok(Some(record))
}
fn merge(paths: &[PathBuf], output: &Path) -> Result<u64> {
    let mut readers = paths
        .iter()
        .map(|p| File::open(p).map(BufReader::new))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::new();
    for (i, reader) in readers.iter_mut().enumerate() {
        if let Some(row) = next(reader)? {
            heap.push(Reverse((row, i)));
        }
    }
    let mut writer = BufWriter::new(File::create(output)?);
    let mut count = 0;
    while let Some(Reverse((row, i))) = heap.pop() {
        writer.write_all(&row)?;
        count += 1;
        if let Some(row) = next(&mut readers[i])? {
            heap.push(Reverse((row, i)));
        }
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(count)
}
pub(crate) fn sort_staged(spec: &JobSpec, staging: &Path) -> Result<Counters> {
    let shuffle = staging.join(".shuffle");
    fs::create_dir(&shuffle)?;
    let mut buffers = vec![Vec::<Record>::new(); spec.reducers];
    let mut runs = vec![Vec::<PathBuf>::new(); spec.reducers];
    let limit = (spec.memory_mb as usize * 1024 * 1024 / 4).min(16 * 1024 * 1024) / WIDTH;
    let mut buffered = 0;
    let mut counters = Counters::default();
    let mut checksum = 0u128;
    let flush = |buffers: &mut Vec<Vec<Record>>,
                 runs: &mut Vec<Vec<PathBuf>>,
                 counters: &mut Counters|
     -> Result<()> {
        for (p, rows) in buffers.iter_mut().enumerate() {
            if rows.is_empty() {
                continue;
            }
            rows.sort_unstable();
            let path = shuffle.join(format!("p{p}-{}.run", runs[p].len()));
            let mut out = BufWriter::new(File::create(&path)?);
            for row in rows.iter() {
                out.write_all(row)?;
            }
            out.flush()?;
            rows.clear();
            rows.shrink_to_fit();
            runs[p].push(path);
            counters.spills += 1;
        }
        Ok(())
    };
    for path in input_files(&spec.input)? {
        let mut reader = BufReader::new(File::open(path)?);
        while let Some(row) = next(&mut reader)? {
            checksum = checksum.wrapping_add(u128::from(crc32fast::hash(&row)));
            let p = usize::from(row[0]) * spec.reducers / 256;
            buffers[p].push(row);
            buffered += 1;
            counters.input_records += 1;
            counters.map_records += 1;
            if buffered >= limit {
                flush(&mut buffers, &mut runs, &mut counters)?;
                buffered = 0;
            }
        }
    }
    flush(&mut buffers, &mut runs, &mut counters)?;
    for (p, paths) in runs.iter_mut().enumerate() {
        let mut generation = 0;
        while paths.len() > 32 {
            let mut merged = Vec::new();
            for (i, chunk) in paths.chunks(32).enumerate() {
                let path = shuffle.join(format!("merge-{p}-{generation}-{i}"));
                merge(chunk, &path)?;
                for old in chunk {
                    fs::remove_file(old)?;
                }
                merged.push(path);
            }
            *paths = merged;
            generation += 1;
        }
        counters.output_records += merge(paths, &staging.join(format!("part-r-{p:05}")))?;
    }
    fs::remove_dir_all(shuffle)?;
    counters.hadoop_checksum = Some(format!("{checksum:x}"));
    counters.hadoop_checksum_counter = Some(checksum as u64 as i64);
    Ok(counters)
}
/// Apache Hadoop Random16/GenSort binary records; see THIRD_PARTY.md for provenance.
pub fn teragen(rows: u64, output: &Path, seed: u64) -> Result<Counters> {
    teragen_from(rows, output, u128::from(seed), 0)
}
pub fn teragen_from(rows: u64, output: &Path, seed: u128, start_row: u128) -> Result<Counters> {
    ensure!(
        rows == 0 || start_row.checked_add(u128::from(rows - 1)).is_some(),
        "record number exceeds 128 bits"
    );
    ensure!(!output.exists(), "output already exists");
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let id = new_id();
    let staging = parent.join(format!(".{id}.staging"));
    fs::create_dir(&staging)?;
    let result = (|| -> Result<Counters> {
        let mut writer = BufWriter::new(File::create(staging.join("part-m-00000"))?);
        let mut rng = crate::gensort::Random16::at(seed, start_row);
        let mut checksum = 0u128;
        for n in 0..rows {
            let row = crate::gensort::record(rng.next_value(), start_row + u128::from(n));
            checksum = checksum.wrapping_add(u128::from(crc32fast::hash(&row)));
            writer.write_all(&row)?;
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        let counters = Counters {
            input_records: rows,
            map_records: rows,
            output_records: rows,
            spills: 0,
            hadoop_checksum: Some(format!("{checksum:x}")),
            hadoop_checksum_counter: Some(checksum as u64 as i64),
        };
        commit_output(&staging, output, &id, &counters)?;
        Ok(counters)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(staging);
    }
    result
}
#[derive(Debug, Serialize)]
pub struct Validation {
    pub records: u64,
    pub files: usize,
    pub checksum: String,
    pub checksum_algorithm: &'static str,
    pub checksum_counter: i64,
}
/// Validate within files and across lexically ordered part-file boundaries.
pub fn teravalidate(input: &Path) -> Result<Validation> {
    let files = input_files(input)?;
    let mut previous: Option<[u8; 10]> = None;
    let mut records = 0;
    let mut checksum = 0u128;
    for path in &files {
        let mut reader = BufReader::new(File::open(path)?);
        while let Some(row) = next(&mut reader)? {
            let mut key = [0; 10];
            key.copy_from_slice(&row[..10]);
            ensure!(
                previous.is_none_or(|p| p <= key),
                "out-of-order key in {} at record {records}",
                path.display()
            );
            previous = Some(key);
            checksum = checksum.wrapping_add(u128::from(crc32fast::hash(&row)));
            records += 1;
        }
    }
    Ok(Validation {
        records,
        files: files.len(),
        checksum: format!("{checksum:x}"),
        checksum_algorithm: "hadoop-sum-crc32-ieee-128",
        checksum_counter: checksum as u64 as i64,
    })
}

pub fn unsigned128(text: &str) -> Result<u128> {
    if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Ok(u128::from_str_radix(hex, 16)?)
    } else {
        Ok(text.parse()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobKind, execute};
    #[test]
    fn binary_sort_roundtrip_and_truncation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("input");
        let generated = teragen(120_000, &input, 7)?;
        assert_eq!(fs::metadata(input.join("part-m-00000"))?.len(), 12_000_000);
        let mut spec = JobSpec::new(JobKind::TerasortBinary, input, dir.path().join("sorted"), 4);
        spec.memory_mb = 32;
        let counters = execute(&spec, "binary-job")?;
        assert!(counters.spills > 4);
        let validation = teravalidate(&spec.output)?;
        assert_eq!(validation.records, 120_000);
        assert_eq!(Some(validation.checksum), generated.hadoop_checksum);
        assert_eq!(counters.hadoop_checksum, generated.hadoop_checksum);
        fs::write(dir.path().join("bad"), [1; 99])?;
        spec.input = dir.path().join("bad");
        spec.output = dir.path().join("bad-out");
        assert!(execute(&spec, "truncated-job").is_err());
        assert!(!spec.output.exists());
        Ok(())
    }
    #[test]
    fn validator_rejects_boundary_disorder_and_partial_record() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("part-0"), [255; 100])?;
        fs::write(dir.path().join("part-1"), [0; 100])?;
        assert!(teravalidate(dir.path()).is_err());
        fs::write(dir.path().join("part-0"), [0; 99])?;
        assert!(teravalidate(dir.path()).is_err());
        Ok(())
    }
    #[test]
    fn records_and_checksums_match_unmodified_hadoop_java_vectors() -> Result<()> {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/teragen-hadoop-3.5.0.json"))?;
        for vector in fixture["vectors"].as_array().unwrap() {
            let dir = tempfile::tempdir()?;
            let output = dir.path().join("generated");
            let seed = u128::from_str_radix(vector["seed"].as_str().unwrap(), 16)?;
            let start = u128::from_str_radix(vector["start_row"].as_str().unwrap(), 16)?;
            let rows = vector["records"].as_array().unwrap();
            let counters = teragen_from(rows.len() as u64, &output, seed, start)?;
            let bytes = fs::read(output.join("part-m-00000"))?;
            let actual = bytes
                .chunks(100)
                .map(|record| {
                    record
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            let expected = rows
                .iter()
                .map(|row| row.as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{}", vector["name"]);
            assert_eq!(
                counters.hadoop_checksum.as_deref(),
                vector["checksum"].as_str()
            );
            assert_eq!(counters.hadoop_checksum_counter, vector["counter"].as_i64());
        }
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf43926);
        Ok(())
    }
    #[test]
    fn starting_row_matches_sequential_generation_and_overflow_is_rejected() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let full = dir.path().join("full");
        let slice = dir.path().join("slice");
        teragen_from(20, &full, 0, 0)?;
        teragen_from(7, &slice, 0, 13)?;
        assert_eq!(
            fs::read(slice.join("part-m-00000"))?,
            fs::read(full.join("part-m-00000"))?[1300..]
        );
        assert!(teragen_from(2, &dir.path().join("overflow"), 0, u128::MAX).is_err());
        assert!(!dir.path().join("overflow").exists());
        assert_eq!(
            unsigned128("0xffffffffffffffffffffffffffffffff")?,
            u128::MAX
        );
        assert!(unsigned128("340282366920938463463374607431768211456").is_err());
        Ok(())
    }
}
