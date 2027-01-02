#![allow(non_local_definitions)] // PyO3 0.20 macro; keep CPython 3.7 compatibility.
use super::error::{Error, Kind, Result};
use pyo3::prelude::*;
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub const MIB: usize = 1024 * 1024;
const GLOBAL_MIB: usize = 256;
static GLOBAL: OnceLock<Arc<Semaphore>> = OnceLock::new();
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// One-shot cooperative cancellation token shared between Python threads.
#[pyclass]
#[derive(Clone, Default)]
pub(crate) struct CancellationToken {
    flag: Arc<AtomicBool>,
}
#[pymethods]
impl CancellationToken {
    #[new]
    fn new() -> Self {
        Self::default()
    }
    /// Request cooperative cancellation.
    fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }
    /// Whether cancellation has been requested.
    #[getter]
    fn cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Sample {
    limit: Option<u64>,
    usage: Option<u64>,
    working: Option<u64>,
    cpu: Option<f64>,
    cpu_usage_us: Option<u64>,
    throttled_us: Option<u64>,
    rss_bytes: Option<u64>,
}

fn number(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}
fn stat_value(path: &Path, keys: &[&str]) -> Option<u64> {
    let content = fs::read_to_string(path).unwrap_or_default();
    for key in keys {
        if let Some(val) = content.lines().find_map(|line| {
            let (k, v) = line.split_once(' ')?;
            (k == *key).then(|| v.trim().parse::<u64>().ok()).flatten()
        }) {
            return Some(val);
        }
    }
    None
}
// Resolve process membership relative to the cgroup mount root; walk ancestors
// because a Podman child may inherit a stricter parent limit.
fn cgroups() -> Vec<(PathBuf, PathBuf, bool, bool, bool)> {
    let membership = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    parse_cgroups(&membership, &mounts)
}
fn parse_cgroups(membership: &str, mounts: &str) -> Vec<(PathBuf, PathBuf, bool, bool, bool)> {
    let mut out = Vec::new();
    for line in mounts.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let l: Vec<_> = left.split_whitespace().collect();
        let r: Vec<_> = right.split_whitespace().collect();
        if l.len() < 5 || r.len() < 3 {
            continue;
        }
        let v2 = r[0] == "cgroup2";
        if !v2 && r[0] != "cgroup" {
            continue;
        }
        let memory = v2 || r[2].split(',').any(|x| x == "memory");
        let cpu = v2 || r[2].split(',').any(|x| x == "cpu");
        if !memory && !cpu {
            continue;
        }
        for entry in membership.lines() {
            let mut parts = entry.splitn(3, ':');
            let _ = parts.next();
            let controllers = parts.next().unwrap_or("");
            let process = parts.next().unwrap_or("");
            if (v2 && controllers.is_empty())
                || (!v2
                    && controllers
                        .split(',')
                        .any(|c| (c == "memory" && memory) || (c == "cpu" && cpu)))
            {
                if process.is_empty() {
                    continue;
                }
                let mount = PathBuf::from(l[4]);
                let root = Path::new(l[3]);
                let relative = Path::new(process)
                    .strip_prefix(root)
                    .or_else(|_| Path::new(process).strip_prefix("/"));
                if let Ok(relative) = relative {
                    out.push((mount.join(relative), mount, v2, memory, cpu));
                }
            }
        }
    }
    out
}
fn sample() -> Sample {
    let mut groups = cgroups();
    if groups.is_empty() && Path::new("/sys/fs/cgroup/cgroup.controllers").exists() {
        let p = PathBuf::from("/sys/fs/cgroup");
        groups.push((p.clone(), p, true, true, true));
    }
    read_groups(groups)
}
fn read_groups(groups: Vec<(PathBuf, PathBuf, bool, bool, bool)>) -> Sample {
    let mut s = Sample::default();
    s.rss_bytes = fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|data| {
            data.lines().find_map(|line| {
                line.strip_prefix("VmRSS:")
                    .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
                    .map(|kb| kb * 1024)
            })
        });
    let mut pressure = -1.0_f64;
    for (mut path, mount, v2, memory, cpu) in groups {
        loop {
            if memory {
                let max = number(&path.join(if v2 {
                    "memory.max"
                } else {
                    "memory.limit_in_bytes"
                }))
                .filter(|n| *n > 0 && *n < (1u64 << 60));
                let usage = number(&path.join(if v2 {
                    "memory.current"
                } else {
                    "memory.usage_in_bytes"
                }));
                if let (Some(limit), Some(used)) = (max, usage) {
                    let inactive = stat_value(
                        &path.join("memory.stat"),
                        if v2 {
                            &["inactive_file"]
                        } else {
                            &["total_inactive_file", "inactive_file"]
                        },
                    )
                    .unwrap_or(0);
                    let working = used.saturating_sub(inactive);
                    let ratio = working as f64 / limit as f64;
                    if ratio > pressure {
                        pressure = ratio;
                        s.limit = Some(limit);
                        s.usage = Some(used);
                        s.working = Some(working);
                    }
                }
            }
            if cpu {
                let quota = if v2 {
                    fs::read_to_string(path.join("cpu.max")).ok().and_then(|v| {
                        let mut p = v.split_whitespace();
                        Some(p.next()?.parse::<f64>().ok()? / p.next()?.parse::<f64>().ok()?)
                    })
                } else {
                    number(&path.join("cpu.cfs_quota_us"))
                        .zip(number(&path.join("cpu.cfs_period_us")))
                        .map(|(q, p)| q as f64 / p as f64)
                };
                if let Some(q) = quota.filter(|q| q.is_finite() && *q > 0.0) {
                    if s.cpu.map_or(true, |old| q <= old) {
                        s.cpu = Some(q);
                        s.cpu_usage_us = if v2 {
                            stat_value(&path.join("cpu.stat"), &["usage_usec"])
                        } else {
                            number(&path.join("cpuacct.usage")).map(|v| v / 1000)
                        };
                        s.throttled_us = if v2 {
                            stat_value(&path.join("cpu.stat"), &["throttled_usec"])
                        } else {
                            stat_value(&path.join("cpu.stat"), &["throttled_time"])
                                .map(|v| v / 1000)
                        };
                    }
                }
            }
            if path == mount || !path.pop() || !path.starts_with(&mount) {
                break;
            }
        }
    }
    s
}

struct State {
    active: usize,
    reserved: usize,
    target: usize,
    window: usize,
    last: Instant,
    sampled: Sample,
    low: u8,
    cpu_throttle_ratio: Option<f64>,
}
pub(crate) struct Operation {
    pub token: CancellationToken,
    pub budget: usize,
    pub adaptive: bool,
    pub retries: usize,
    pub json_logs: bool,
    id: u64,
    start: Instant,
    max: usize,
    state: Mutex<State>,
}
impl Operation {
    pub fn new(
        budget_mb: usize,
        adaptive: bool,
        retries: usize,
        json_logs: bool,
        token: Option<CancellationToken>,
        concurrency: usize,
    ) -> Result<Arc<Self>> {
        if !(1..=GLOBAL_MIB).contains(&budget_mb) || retries > 10 {
            return Err(Error::new(
                Kind::Resource,
                "memory_budget_mb must be 1..256; download_retries must be 0..10",
            ));
        }
        let sampled = if adaptive || json_logs {
            sample()
        } else {
            Sample::default()
        };
        let concurrency = concurrency.min(64);
        let cap = if adaptive && sampled.cpu.is_some_and(|q| q <= 1.0) {
            concurrency.min(2)
        } else {
            concurrency
        };
        let target = if adaptive && pressure(&sampled) >= 0.80 {
            1
        } else {
            cap
        };
        let op = Arc::new(Self {
            token: token.unwrap_or_default(),
            budget: budget_mb * MIB,
            adaptive,
            retries,
            json_logs,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            start: Instant::now(),
            max: concurrency.min(64),
            state: Mutex::new(State {
                active: 0,
                reserved: 0,
                target,
                window: if adaptive && pressure(&sampled) >= 0.90 {
                    (budget_mb * MIB / 4).max(MIB)
                } else if adaptive && pressure(&sampled) >= 0.80 {
                    (budget_mb * MIB / 2).max(MIB)
                } else {
                    budget_mb * MIB
                },
                last: Instant::now(),
                sampled,
                low: 0,
                cpu_throttle_ratio: None,
            }),
        });
        op.report("operation_start");
        Ok(op)
    }
    pub fn check(&self) -> Result<()> {
        if self.token.cancelled() {
            Err(Error::cancelled())
        } else {
            Ok(())
        }
    }
    pub fn cancel(&self) {
        self.token.cancel();
    }
    pub async fn cancelled(&self) {
        while !self.token.cancelled() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    pub async fn interruptible<T>(
        &self,
        f: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        self.check()?;
        tokio::select! { biased; _ = self.cancelled() => Err(Error::cancelled()), result = f => result }
    }
    pub async fn retry_read<T, F, Fut>(
        &self,
        stage: &str,
        offset: Option<u64>,
        mut read: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        for attempt in 0..=self.retries {
            match self.interruptible(read()).await {
                Ok(value) => return Ok(value),
                Err(e) if e.retryable && attempt < self.retries => {
                    let jitter = (self.id ^ offset.unwrap_or(0) ^ (attempt as u64 * 37)) % 101;
                    let ms = (200u64 << attempt.min(5)) + jitter;
                    self.log("hdfs_retry",json!({"stage":stage,"offset":offset,"attempt":attempt+1,"kind":format!("{:?}",e.kind),"delay_ms":ms}));
                    self.interruptible(async {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        Ok(())
                    })
                    .await?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
    pub fn log(&self, event: &str, details: serde_json::Value) {
        if self.json_logs {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr().lock(),
                "{}",
                json!({"component":"hdfs_fast_dl","operation_id":self.id,"event":event,"elapsed_ms":self.start.elapsed().as_millis() as u64,"details":details})
            );
        }
    }
    fn report(&self, event: &str) {
        if !self.json_logs {
            return;
        }
        let s = self.state.lock().unwrap();
        self.log(event, json!({"budget_bytes":self.budget,"adaptive_window_bytes":s.window,"reserved_bytes":s.reserved,"active":s.active,"target_concurrency":s.target,
            "cgroup_limit_bytes":s.sampled.limit,"cgroup_usage_bytes":s.sampled.usage,"cgroup_working_estimate_bytes":s.sampled.working,"cpu_quota":s.sampled.cpu,"cpu_usage_us":s.sampled.cpu_usage_us,"cpu_throttled_us":s.sampled.throttled_us,"cpu_throttle_ratio_estimate":s.cpu_throttle_ratio,"process_rss_bytes":s.sampled.rss_bytes}));
    }
    pub async fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Lease> {
        let rounded = bytes.max(1).div_ceil(MIB) * MIB;
        if rounded > self.budget {
            return Err(Error::new(
                Kind::Resource,
                "Requested buffer exceeds memory_budget_mb",
            ));
        }
        loop {
            self.check()?;
            let mut admitted = false;
            self.refresh();
            {
                let mut s = self.state.lock().unwrap();
                // Window is a soft adaptive target. Admit one chunk when idle,
                // even if larger than the window, without exceeding hard budget.
                if s.active < s.target
                    && rounded <= self.budget - s.reserved
                    && (s.active == 0 || rounded <= s.window.saturating_sub(s.reserved))
                {
                    s.active += 1;
                    s.reserved += rounded;
                    admitted = true;
                }
            }
            if admitted {
                let mut lease = Lease {
                    op: self.clone(),
                    bytes: rounded,
                    _global: None,
                };
                let sem = GLOBAL
                    .get_or_init(|| Arc::new(Semaphore::new(GLOBAL_MIB)))
                    .clone();
                let p = self
                    .interruptible(async {
                        sem.acquire_many_owned((rounded / MIB) as u32)
                            .await
                            .map_err(|_| Error::new(Kind::Resource, "Global buffer budget closed"))
                    })
                    .await?;
                lease._global = Some(p);
                return Ok(lease);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    pub fn refresh(&self) {
        let mut changed = false;
        let sampled;
        {
            let mut s = self.state.lock().unwrap();
            sampled =
                (self.adaptive || self.json_logs) && s.last.elapsed() >= Duration::from_secs(1);
            if sampled {
                let next = sample();
                let elapsed = s.last.elapsed().as_secs_f64() * 1_000_000.0;
                s.cpu_throttle_ratio = next
                    .throttled_us
                    .zip(s.sampled.throttled_us)
                    .and_then(|(new, old)| new.checked_sub(old))
                    .map(|delta| delta as f64 / elapsed);
                s.sampled = next;
                s.last = Instant::now();
                let old = (s.target, s.window);
                if self.adaptive {
                    adapt(&mut s, self.max, self.budget);
                }
                changed = old != (s.target, s.window);
            }
        }
        if sampled {
            self.report(if changed {
                "adaptive_adjustment"
            } else {
                "resource_sample"
            });
        }
    }
    pub fn finish(&self) {
        self.report("operation_finish");
    }
}
fn adapt(s: &mut State, max: usize, budget: usize) {
    let cap = if s.sampled.cpu.is_some_and(|q| q <= 1.0) {
        max.min(2)
    } else {
        max
    };
    s.target = s.target.min(cap);
    let ratio = pressure(&s.sampled);
    if ratio >= 0.90 {
        s.target = 1;
        s.window = (budget / 4).max(MIB);
        s.low = 0;
    } else if ratio >= 0.80 {
        s.target = (s.target / 2).max(1);
        s.window = (s.window / 2).max(MIB);
        s.low = 0;
    } else if s.cpu_throttle_ratio.is_some_and(|r| r >= 0.20) {
        s.target = 1;
        s.low = 0;
    } else if ratio < 0.70 && s.cpu_throttle_ratio.map_or(true, |r| r < 0.05) {
        s.low += 1;
        if s.low >= 3 {
            s.target = (s.target + 1).min(cap);
            s.window = (s.window + budget / 4).min(budget);
            s.low = 0;
        }
    } else {
        s.low = 0;
    }
    if s.cpu_throttle_ratio.is_some_and(|r| r >= 0.20) {
        s.target = 1;
        s.low = 0;
    }
}
/// Return cgroup and process resource counters; unavailable values are None.
#[pyfunction]
pub(crate) fn resource_snapshot(py: Python<'_>) -> PyResult<PyObject> {
    let s = sample();
    let d = pyo3::types::PyDict::new(py);
    d.set_item("memory_limit_bytes", s.limit)?;
    d.set_item("memory_current_bytes", s.usage)?;
    d.set_item("memory_working_estimate_bytes", s.working)?;
    d.set_item("cpu_quota", s.cpu)?;
    d.set_item("cpu_usage_us", s.cpu_usage_us)?;
    d.set_item("cpu_throttled_us", s.throttled_us)?;
    d.set_item("process_rss_bytes", s.rss_bytes)?;
    Ok(d.into_py(py))
}
fn pressure(s: &Sample) -> f64 {
    s.working
        .zip(s.limit)
        .map_or(0.0, |(w, l)| w as f64 / l as f64)
}
pub(crate) struct Lease {
    op: Arc<Operation>,
    bytes: usize,
    _global: Option<OwnedSemaphorePermit>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut s = self.op.state.lock().unwrap();
        s.reserved -= self.bytes;
        s.active -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cgroup_v2_nested_limits_and_cpu() {
        let folder = tempfile::tempdir().unwrap();
        let parent = folder.path().to_path_buf();
        let child = parent.join("child");
        fs::create_dir(&child).unwrap();
        fs::write(parent.join("memory.max"), "1500000000").unwrap();
        fs::write(parent.join("memory.current"), "1100000000").unwrap();
        fs::write(parent.join("memory.stat"), "inactive_file 100000000\n").unwrap();
        fs::write(parent.join("cpu.max"), "50000 100000").unwrap();
        fs::write(
            parent.join("cpu.stat"),
            "usage_usec 100000\nthrottled_usec 50000\n",
        )
        .unwrap();
        fs::write(child.join("memory.max"), "max").unwrap();
        fs::write(child.join("cpu.max"), "max 100000").unwrap();
        let mount = format!("11 9 0:3 /pod {} rw - cgroup2 cgroup rw", parent.display());
        let groups = parse_cgroups("0::/pod/child", &mount);
        assert_eq!(groups[0].0, child);
        let s = read_groups(groups);
        assert_eq!(s.limit, Some(1500000000));
        assert_eq!(s.working, Some(1000000000));
        assert_eq!(s.cpu, Some(0.5));
        assert_eq!(s.cpu_usage_us, Some(100000));
    }
    #[test]
    fn cgroup_v1_fixture_and_hysteresis() {
        let folder = tempfile::tempdir().unwrap();
        let parent = folder.path().to_path_buf();
        for (name, value) in [
            ("memory.limit_in_bytes", "1000"),
            ("memory.usage_in_bytes", "950"),
            ("memory.stat", "total_inactive_file 20"),
            ("cpu.cfs_quota_us", "50000"),
            ("cpu.cfs_period_us", "100000"),
        ] {
            fs::write(parent.join(name), value).unwrap();
        }
        let groups = vec![(parent.clone(), parent, false, true, true)];
        let s = read_groups(groups);
        assert_eq!(s.working, Some(930));
        assert_eq!(s.cpu, Some(0.5));
        let mut s = State {
            active: 0,
            reserved: 0,
            target: 8,
            window: 64 * MIB,
            last: Instant::now(),
            sampled: s,
            low: 0,
            cpu_throttle_ratio: None,
        };
        adapt(&mut s, 8, 64 * MIB);
        assert_eq!(s.target, 1);
        assert_eq!(s.window, 16 * MIB);
        s.sampled.working = Some(500);
        for _ in 0..2 {
            adapt(&mut s, 8, 64 * MIB);
            assert_eq!(s.target, 1);
        }
        adapt(&mut s, 8, 64 * MIB);
        assert_eq!(s.target, 2);
        assert_eq!(s.window, 32 * MIB);
    }
    #[tokio::test]
    async fn bounds_and_cancel_release() {
        let op = Operation::new(2, false, 0, false, None, 8).unwrap();
        let a = op.reserve(MIB * 2).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(70), op.reserve(1))
                .await
                .is_err()
        );
        drop(a);
        let b = op.reserve(MIB).await.unwrap();
        drop(b);
        assert!(op.reserve(3 * MIB).await.is_err());
        op.cancel();
        assert_eq!(op.reserve(1).await.err().unwrap().kind, Kind::Cancelled);
    }
}
