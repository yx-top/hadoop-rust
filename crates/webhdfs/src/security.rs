//! Bounded admission control and structured audit. Never log query strings or tokens.
use serde::Serialize;
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
#[derive(Debug, Clone, Serialize)]
pub struct AuditEvent {
    pub request_id: String,
    pub phase: &'static str,
    pub timestamp_ms: u64,
    pub principal: Option<String>,
    pub peer: Option<String>,
    pub method: String,
    pub path: String,
    pub operation: Option<String>,
    pub status: Option<u16>,
    pub elapsed_ms: u64,
}
pub trait AuditSink: std::fmt::Debug + Send + Sync {
    fn record(&self, event: &AuditEvent) -> io::Result<()>;
}
#[derive(Debug)]
pub struct StderrAudit;
impl AuditSink for StderrAudit {
    fn record(&self, event: &AuditEvent) -> io::Result<()> {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        io::stderr().lock().write_all(&line)
    }
}
#[derive(Debug)]
pub struct FileAudit {
    file: Mutex<File>,
    max_bytes: u64,
}
impl FileAudit {
    pub fn open(path: impl AsRef<Path>, max_bytes: u64) -> io::Result<Self> {
        if max_bytes < 8192 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "audit capacity must be >=8192",
            ));
        }
        let mut options = OpenOptions::new();
        options.create(true).append(true).read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        file.try_lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(Self {
            file: Mutex::new(file),
            max_bytes,
        })
    }
}
impl AuditSink for FileAudit {
    fn record(&self, event: &AuditEvent) -> io::Result<()> {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        let mut file = self
            .file
            .lock()
            .map_err(|_| io::Error::other("audit lock poisoned"))?;
        if line.len() > 8192
            || file.metadata()?.len().saturating_add(line.len() as u64) > self.max_bytes
        {
            return Err(io::Error::other("audit capacity exceeded"));
        }
        file.write_all(&line)?;
        file.sync_data()
    }
}
#[derive(Debug, Clone)]
pub struct RateLimitPolicy {
    pub requests_per_second: u32,
    pub burst: u32,
    pub max_subjects: usize,
    pub idle_ttl: Duration,
}
impl Default for RateLimitPolicy {
    fn default() -> Self {
        Self {
            requests_per_second: 100,
            burst: 200,
            max_subjects: 10_000,
            idle_ttl: Duration::from_secs(300),
        }
    }
}
#[derive(Debug)]
struct Bucket {
    credit: u128,
    at: Instant,
}
#[derive(Debug)]
pub(crate) struct Limiter {
    policy: RateLimitPolicy,
    buckets: Mutex<HashMap<String, Bucket>>,
}
impl Limiter {
    pub(crate) fn new(policy: RateLimitPolicy) -> Self {
        Self {
            policy,
            buckets: Mutex::new(HashMap::new()),
        }
    }
    pub(crate) fn admit(&self, key: String) -> bool {
        if self.policy.requests_per_second == 0
            || self.policy.burst == 0
            || self.policy.max_subjects == 0
        {
            return false;
        }
        let Ok(mut buckets) = self.buckets.lock() else {
            return false;
        };
        let now = Instant::now();
        if !buckets.contains_key(&key) && buckets.len() >= self.policy.max_subjects {
            buckets.retain(|_, bucket| now.duration_since(bucket.at) < self.policy.idle_ttl);
            if buckets.len() >= self.policy.max_subjects {
                return false;
            }
        }
        let capacity = u128::from(self.policy.burst) * 1_000_000_000;
        let bucket = buckets.entry(key).or_insert(Bucket {
            credit: capacity,
            at: now,
        });
        bucket.credit = bucket
            .credit
            .saturating_add(
                now.duration_since(bucket.at)
                    .as_nanos()
                    .saturating_mul(u128::from(self.policy.requests_per_second)),
            )
            .min(capacity);
        bucket.at = now;
        if bucket.credit < 1_000_000_000 {
            false
        } else {
            bucket.credit -= 1_000_000_000;
            true
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn burst_refill_and_bounded_subjects() {
        let limiter = Limiter::new(RateLimitPolicy {
            requests_per_second: 1,
            burst: 2,
            max_subjects: 1,
            idle_ttl: Duration::from_secs(60),
        });
        assert!(limiter.admit("alice@127.0.0.1".into()));
        assert!(limiter.admit("alice@127.0.0.1".into()));
        assert!(!limiter.admit("alice@127.0.0.1".into()));
        assert!(!limiter.admit("bob@127.0.0.1".into()));
        limiter
            .buckets
            .lock()
            .unwrap()
            .get_mut("alice@127.0.0.1")
            .unwrap()
            .at -= Duration::from_secs(1);
        assert!(limiter.admit("alice@127.0.0.1".into()));
        assert!(!limiter.admit("alice@127.0.0.1".into()));
    }
    #[test]
    fn file_audit_lock_and_capacity_fail_closed() {
        let path = std::env::temp_dir().join(format!(
            "webhdfs-audit-{}-{}.jsonl",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let audit = FileAudit::open(&path, 8192).unwrap();
        assert!(FileAudit::open(&path, 8192).is_err());
        let mut event = AuditEvent {
            request_id: "one".into(),
            phase: "admit",
            timestamp_ms: 0,
            principal: Some("alice".into()),
            peer: None,
            method: "GET".into(),
            path: "/file".into(),
            operation: Some("OPEN".into()),
            status: None,
            elapsed_ms: 0,
        };
        audit.record(&event).unwrap();
        event.path = "x".repeat(8192);
        assert!(audit.record(&event).is_err());
        drop(audit);
        let saved = std::fs::read_to_string(&path).unwrap();
        assert_eq!(saved.lines().count(), 1);
        let value: serde_json::Value = serde_json::from_str(saved.trim()).unwrap();
        assert_eq!(value["principal"], "alice");
        std::fs::remove_file(path).unwrap();
    }
}
