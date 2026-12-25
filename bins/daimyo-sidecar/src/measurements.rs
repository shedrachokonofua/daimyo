//! What the sidecar measures about itself, as structured log records.
//!
//! Both records are `info` events of the sidecar's JSON log. The formatter
//! adds `timestamp`; the node's log collector adds the namespace, pod,
//! container instance and node. Neither carries a path, file content,
//! credential or error text, and neither inherits fields from a span.
//!
//! `unavailable_fields` is the text of a JSON array of field names (`"[]"`
//! when nothing is missing), because the shared formatter has no array values.
//! A measurement that could not be taken is named there and left out of the
//! record, so a `0` is always a real zero.
//!
//! # `event = "sidecar_cpu_stat"`
//!
//! The sidecar's own cgroup `cpu.stat`, every five seconds while it serves.
//! The counters are cumulative and belong to one container instance: take
//! differences only between ordered records of that instance, and reject
//! resets, duplicates and gaps. They are what the sidecar's kernel counts.
//! Inside a sandbox VM they do not show throttling the host applies to the
//! whole pod.
//!
//! | field | meaning |
//! |---|---|
//! | `availability` | `complete`, `partial` or `unavailable` |
//! | `nr_periods` | CPU enforcement periods |
//! | `nr_throttled` | periods in which the cgroup was throttled |
//! | `throttled_usec` | total throttled time in microseconds |
//! | `unavailable_fields` | the counters this sample could not read |
//!
//! # `event = "workspace_save"`
//!
//! One record when a journal save that found work to do ends, at the event's
//! timestamp. A scan that finds nothing to archive records nothing. A save
//! whose caller stopped waiting, such as a client that closed its request, is a
//! `failure` in the stage it had reached. It is recorded even during the scan,
//! before it is known whether there was work, and without `cpu_us` if blocking
//! work was still running. A save cut off by the process being killed records
//! nothing.
//!
//! | field | meaning |
//! |---|---|
//! | `outcome` | `success` or `failure` |
//! | `failure_stage` | on failure: `scan`, `pack`, `upload` or `manifest` |
//! | `save_kind` | `full`, `incremental`, or `unknown` if the scan failed |
//! | `duration_us` | from the start of the workspace scan to the end, waits included |
//! | `cpu_us` | thread CPU time of the blocking scan and pack work |
//! | `cpu_scope` | `scan_pack_threads`: not upload, manifest or other CPU work |
//! | `files_scanned` | workspace file and symlink entries the scan found |
//! | `bytes_packed` | size of the compressed archive |
//! | `unavailable_fields` | the measurements this save could not produce |

use std::fmt;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustix::time::{ClockId, DynamicClockId, clock_gettime_dynamic};
use tokio::task::JoinError;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

/// The time between two CPU counter samples.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// Runs `service`, sampling this process's CPU counters until it returns or
/// `shutdown` is cancelled. `proc_self` is `/proc/self`.
pub async fn while_sampling<F: Future>(
    proc_self: &Path,
    shutdown: &CancellationToken,
    service: F,
) -> F::Output {
    let stop = shutdown.child_token();
    let sampler = tokio::spawn(sample_cpu(proc_self.to_path_buf(), stop.clone()));
    let output = service.await;
    stop.cancel();
    if let Err(error) = sampler.await {
        tracing::warn!(%error, "the CPU sampler failed");
    }
    output
}

async fn sample_cpu(proc_self: PathBuf, stop: CancellationToken) {
    let mut tick = tokio::time::interval(SAMPLE_INTERVAL);
    // A late sample is followed by a full interval, never by a burst.
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        let proc_self = proc_self.clone();
        let read = tokio::task::spawn_blocking(move || CpuStat::read(&proc_self));
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            stat = read => stat.unwrap_or_default().record(),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct CpuStat {
    nr_periods: Option<u64>,
    nr_throttled: Option<u64>,
    throttled_usec: Option<u64>,
}

/// The cgroup version whose `cpu` controller accounts for this process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cgroup {
    V1,
    V2,
}

impl CpuStat {
    /// Reads the counters of the process described by `proc_self`. Whatever
    /// cannot be read is `None`; the next call resolves everything again.
    fn read(proc_self: &Path) -> Self {
        cpu_stat_file(proc_self)
            .and_then(|(file, version)| {
                let text = std::fs::read_to_string(file).ok()?;
                Some(Self::parse(&text, version))
            })
            .unwrap_or_default()
    }

    fn parse(text: &str, version: Cgroup) -> Self {
        // A key that is absent, repeated or not one number is unavailable.
        let counter = |key: &str| {
            let mut values = text.lines().filter_map(|line| {
                let mut words = line.split_whitespace();
                (words.next() == Some(key)).then(|| match (words.next(), words.next()) {
                    (Some(value), None) => value.parse::<u64>().ok(),
                    _ => None,
                })
            });
            match (values.next(), values.next()) {
                (Some(value), None) => value,
                _ => None,
            }
        };
        Self {
            nr_periods: counter("nr_periods"),
            nr_throttled: counter("nr_throttled"),
            throttled_usec: match version {
                Cgroup::V1 => counter("throttled_time").map(|nanos| nanos / 1_000),
                Cgroup::V2 => counter("throttled_usec"),
            },
        }
    }

    fn record(&self) {
        let missing = missing(&[
            ("nr_periods", self.nr_periods.is_none()),
            ("nr_throttled", self.nr_throttled.is_none()),
            ("throttled_usec", self.throttled_usec.is_none()),
        ]);
        let availability = match missing.len() {
            0 => "complete",
            3 => "unavailable",
            _ => "partial",
        };
        tracing::info!(
            parent: None,
            event = "sidecar_cpu_stat",
            availability,
            nr_periods = self.nr_periods,
            nr_throttled = self.nr_throttled,
            throttled_usec = self.throttled_usec,
            unavailable_fields = %json_names(&missing),
        );
    }
}

fn missing(fields: &[(&'static str, bool)]) -> Vec<&'static str> {
    fields
        .iter()
        .filter_map(|(name, absent)| absent.then_some(*name))
        .collect()
}

fn json_names(names: &[&str]) -> String {
    serde_json::Value::from(names).to_string()
}

/// One line of `mountinfo`.
struct Mount<'a> {
    root: PathBuf,
    point: PathBuf,
    fstype: &'a str,
    options: &'a str,
}

impl<'a> Mount<'a> {
    fn parse(line: &'a str) -> Option<Self> {
        let (mount, filesystem) = line.split_once(" - ")?;
        let mut mount = mount.split(' ').skip(3);
        let root = unescape(mount.next()?);
        let point = unescape(mount.next()?);
        let mut filesystem = filesystem.split(' ');
        let fstype = filesystem.next()?;
        let options = filesystem.nth(1)?;
        Some(Self {
            root,
            point,
            fstype,
            options,
        })
    }
}

/// `mountinfo` writes space, tab, newline and backslash as `\ooo`.
fn unescape(field: &str) -> PathBuf {
    let mut parts = field.split('\\');
    let mut path = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        match part
            .get(..3)
            .and_then(|octal| u8::from_str_radix(octal, 8).ok())
        {
            Some(byte) => {
                path.push(char::from(byte));
                path.push_str(&part[3..]);
            }
            None => {
                path.push('\\');
                path.push_str(part);
            }
        }
    }
    PathBuf::from(path)
}

/// The `cpu.stat` of the process's own cgroup, or `None` if the mounted
/// hierarchy does not show it. A parent's file is never an answer: it counts
/// other processes' throttling.
fn cpu_stat_file(proc_self: &Path) -> Option<(PathBuf, Cgroup)> {
    let membership = std::fs::read_to_string(proc_self.join("cgroup")).ok()?;
    let mounts = std::fs::read_to_string(proc_self.join("mountinfo")).ok()?;
    // Lines are `id:controllers:path`. A v1 `cpu` controller, where there is
    // one, is absent from the unified (v2) hierarchy.
    let v1 = membership.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':').skip(1);
        let controllers = fields.next()?;
        controllers
            .split(',')
            .any(|name| name == "cpu")
            .then(|| fields.next())?
    });
    let (cgroup, version) = match v1 {
        Some(path) => (path, Cgroup::V1),
        None => (
            membership
                .lines()
                .find_map(|line| line.strip_prefix("0::"))?,
            Cgroup::V2,
        ),
    };
    // `..` means a cgroup outside this namespace, which no path here names.
    let outside = |path: &Path| path.components().any(|part| part == Component::ParentDir);
    let cgroup = Path::new(cgroup);
    if outside(cgroup) {
        return None;
    }
    let mounts: Vec<Mount<'_>> = mounts.lines().filter_map(Mount::parse).collect();
    mounts
        .iter()
        .enumerate()
        .filter(|(_, mount)| match version {
            Cgroup::V1 => {
                mount.fstype == "cgroup" && mount.options.split(',').any(|name| name == "cpu")
            }
            Cgroup::V2 => mount.fstype == "cgroup2",
        })
        .filter_map(|(index, mount)| {
            if outside(&mount.root) {
                return None;
            }
            let below = cgroup.strip_prefix(&mount.root).ok()?;
            let file = mount.point.join(below).join("cpu.stat");
            // Another mount over this path would answer for another cgroup.
            let serving = mounts
                .iter()
                .enumerate()
                .filter(|(_, other)| file.starts_with(&other.point))
                .max_by_key(|(index, other)| (other.point.components().count(), *index))?;
            (serving.0 == index).then_some(file)
        })
        .next()
        .map(|file| (file, version))
}

/// The clocks a workspace save is measured with.
pub(crate) trait SaveClock: Send + Sync {
    fn now(&self) -> Instant;
    /// CPU time the calling thread has used.
    fn thread_cpu(&self) -> Option<Duration>;
}

/// The process's real clocks.
pub(crate) struct SystemClock;

impl SaveClock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn thread_cpu(&self) -> Option<Duration> {
        let time = clock_gettime_dynamic(DynamicClockId::Known(ClockId::ThreadCPUTime)).ok()?;
        Some(Duration::new(
            time.tv_sec.try_into().ok()?,
            time.tv_nsec.try_into().ok()?,
        ))
    }
}

/// The step a workspace save is in.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SaveStage {
    Scan,
    Pack,
    Upload,
    Manifest,
}

impl fmt::Display for SaveStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Scan => "scan",
            Self::Pack => "pack",
            Self::Upload => "upload",
            Self::Manifest => "manifest",
        })
    }
}

/// What is known about one workspace save, filled in as it advances so that a
/// failure keeps everything measured before it.
pub(crate) struct SaveMeasurement {
    clock: Arc<dyn SaveClock>,
    started: Instant,
    /// `None` while a blocking step runs, and from then on if its CPU time
    /// could not be measured.
    cpu: Option<Duration>,
    /// Whether dropping this still owes a record.
    open: bool,
    pub(crate) stage: SaveStage,
    pub(crate) files_scanned: Option<u64>,
    /// Whether the archive decided on is a full one.
    pub(crate) full: Option<bool>,
    pub(crate) bytes_packed: Option<u64>,
}

impl SaveMeasurement {
    /// Starts timing; call before the workspace scan.
    pub(crate) fn start(clock: Arc<dyn SaveClock>) -> Self {
        Self {
            started: clock.now(),
            clock,
            cpu: Some(Duration::ZERO),
            open: true,
            stage: SaveStage::Scan,
            files_scanned: None,
            full: None,
            bytes_packed: None,
        }
    }

    /// Runs `work` on a blocking thread and adds the CPU time that thread
    /// spent on it.
    pub(crate) async fn blocking<T: Send + 'static>(
        &mut self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, JoinError> {
        let clock = Arc::clone(&self.clock);
        let total = self.cpu.take();
        let joined = tokio::task::spawn_blocking(move || {
            let before = clock.thread_cpu();
            let output = work();
            let spent = clock
                .thread_cpu()
                .zip(before)
                .and_then(|(after, before)| after.checked_sub(before));
            (output, spent)
        })
        .await;
        let spent = joined.as_ref().ok().and_then(|(_, spent)| *spent);
        self.cpu = total.zip(spent).map(|(total, spent)| total + spent);
        joined.map(|(output, _)| output)
    }

    /// Ends the save and writes its record. `worked` is `Some(false)` if there
    /// was nothing to archive, which records nothing, and `None` if the save
    /// failed in the current stage. A measurement dropped without this call
    /// records a failure.
    pub(crate) fn end(mut self, worked: Option<bool>) {
        self.open = false;
        match worked {
            Some(false) => {}
            Some(true) => self.record(true),
            None => self.record(false),
        }
    }

    fn record(&self, succeeded: bool) {
        let micros = |time: Duration| u64::try_from(time.as_micros()).unwrap_or(u64::MAX);
        let cpu_us = self.cpu.map(micros);
        let missing = missing(&[
            ("cpu_us", cpu_us.is_none()),
            ("files_scanned", self.files_scanned.is_none()),
            ("bytes_packed", self.bytes_packed.is_none()),
        ]);
        tracing::info!(
            parent: None,
            event = "workspace_save",
            outcome = if succeeded { "success" } else { "failure" },
            failure_stage = (!succeeded).then(|| tracing::field::display(self.stage)),
            save_kind = match self.full {
                Some(true) => "full",
                Some(false) => "incremental",
                None => "unknown",
            },
            duration_us = micros(self.clock.now().saturating_duration_since(self.started)),
            cpu_us,
            cpu_scope = "scan_pack_threads",
            files_scanned = self.files_scanned,
            bytes_packed = self.bytes_packed,
            unavailable_fields = %json_names(&missing),
        );
    }
}

impl Drop for SaveMeasurement {
    fn drop(&mut self) {
        if self.open {
            self.record(false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V2: &str = "usage_usec 9\nnr_periods 1200\nnr_throttled 24\nthrottled_usec 81000\n";

    fn stat(periods: Option<u64>, throttled: Option<u64>, usec: Option<u64>) -> CpuStat {
        CpuStat {
            nr_periods: periods,
            nr_throttled: throttled,
            throttled_usec: usec,
        }
    }

    #[test]
    fn counters_are_read_by_name_and_never_guessed() {
        let all = stat(Some(1200), Some(24), Some(81000));
        assert_eq!(CpuStat::parse(V2, Cgroup::V2), all);
        let reordered = "throttled_usec 81000\nnr_throttled 24\nfuture_key 1 2\nnr_periods 1200";
        assert_eq!(CpuStat::parse(reordered, Cgroup::V2), all);
        assert_eq!(
            CpuStat::parse("nr_periods 1200\nnr_throttled 0\n", Cgroup::V2),
            stat(Some(1200), Some(0), None)
        );
        let malformed = "nr_periods -1\nnr_throttled 2 3\nthrottled_usec\n";
        assert_eq!(CpuStat::parse(malformed, Cgroup::V2), CpuStat::default());
        let repeated = "nr_periods 1\nnr_periods 2\nnr_throttled 99999999999999999999\n";
        assert_eq!(CpuStat::parse(repeated, Cgroup::V2), CpuStat::default());
        // v1 counts throttled time in nanoseconds under another name.
        let v1 = "nr_periods 1200\nnr_throttled 24\nthrottled_time 81000999\n";
        assert_eq!(CpuStat::parse(v1, Cgroup::V1), all);
    }

    /// A `/proc/self` and a mounted hierarchy under one temporary directory.
    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("dmy-cgroup-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(root.join("proc")).unwrap();
            Self(root)
        }

        fn proc(&self) -> PathBuf {
            self.0.join("proc")
        }

        fn process(&self, cgroup: &str, mounts: &[(&str, &str, &str, &str)]) {
            std::fs::write(self.proc().join("cgroup"), cgroup).unwrap();
            let lines: String = mounts
                .iter()
                .map(|(root, point, fstype, options)| {
                    let point = self
                        .0
                        .join(point)
                        .display()
                        .to_string()
                        .replace(' ', "\\040");
                    format!("30 23 0:26 {root} {point} rw shared:4 - {fstype} none {options}\n")
                })
                .collect();
            std::fs::write(self.proc().join("mountinfo"), lines).unwrap();
        }

        fn counters(&self, directory: &str, periods: u64) {
            let directory = self.0.join(directory);
            std::fs::create_dir_all(&directory).unwrap();
            let text = format!(
                "nr_periods {periods}\nnr_throttled 0\nthrottled_usec 0\nthrottled_time 0\n"
            );
            std::fs::write(directory.join("cpu.stat"), text).unwrap();
        }

        fn periods(&self) -> Option<u64> {
            CpuStat::read(&self.proc()).nr_periods
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_sampled_file_is_the_process_cgroup_and_never_a_parent() {
        let fixture = Fixture::new();
        // Nothing to read at all.
        assert_eq!(fixture.periods(), None);

        fixture.counters("cg", 1);
        fixture.counters("cg/pod", 2);
        fixture.process("0::/pod/sidecar\n", &[("/", "cg", "cgroup2", "rw")]);
        // The parent is readable; the sidecar's own cgroup is not there.
        assert_eq!(fixture.periods(), None);
        fixture.counters("cg/pod/sidecar", 3);
        assert_eq!(fixture.periods(), Some(3));

        // A cgroup namespace shows the process at the root.
        fixture.process("0::/\n", &[("/", "cg", "cgroup2", "rw")]);
        assert_eq!(fixture.periods(), Some(1));

        // A mount of a subtree, at a path with a space.
        fixture.counters("sub tree/sidecar", 4);
        fixture.process(
            "0::/pod/sidecar\n",
            &[("/pod", "sub tree", "cgroup2", "rw")],
        );
        assert_eq!(fixture.periods(), Some(4));

        // Cgroups the mounts cannot name.
        for (membership, root) in [
            ("0::/other\n", "/pod"),
            ("0::/podling\n", "/pod"),
            ("0::/../sidecar\n", "/"),
            ("0::/sidecar\n", "/.."),
        ] {
            fixture.process(membership, &[(root, "cg", "cgroup2", "rw")]);
            assert_eq!(fixture.periods(), None, "{membership} under {root}");
        }

        // A mount covered by a later one does not answer.
        fixture.process(
            "0::/pod/sidecar\n",
            &[
                ("/pod/sidecar", "cg", "cgroup2", "rw"),
                ("/", "cg", "cgroup2", "rw"),
            ],
        );
        assert_eq!(fixture.periods(), Some(3));

        // Hybrid: the v1 cpu controller accounts, not the unified hierarchy.
        fixture.counters("v1/pod/sidecar", 5);
        fixture.process(
            "3:cpuset:/other\n4:cpu,cpuacct:/pod/sidecar\n0::/pod/sidecar\n",
            &[
                ("/", "cg", "cgroup2", "rw"),
                ("/", "v1", "cgroup", "rw,cpu,cpuacct"),
            ],
        );
        assert_eq!(fixture.periods(), Some(5));
    }

    #[test]
    fn thread_cpu_time_leaves_out_other_threads() {
        let spent = |time: Duration| SystemClock.thread_cpu().unwrap() - time;
        let before = SystemClock.thread_cpu().unwrap();
        std::thread::spawn(|| {
            let start = SystemClock.thread_cpu().unwrap();
            while SystemClock.thread_cpu().unwrap() - start < Duration::from_millis(200) {
                std::hint::spin_loop();
            }
        })
        .join()
        .unwrap();
        assert!(spent(before) < Duration::from_millis(100));
    }
}
