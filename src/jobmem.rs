//! Learned per-job memory reservations.
//!
//! A class reserves one size for every job that asks for it, and most jobs
//! use a fraction of it: over two weeks of leases, light jobs used a third of
//! the memory-time their class held and medium jobs a fifth, while jobs
//! queued for hours behind "full" drones idling at a tenth of their CPU. A
//! few heavy jobs need more than the class reserves, and were placed beside
//! work their host had no memory for.
//!
//! The queen learns what each job needs from the leases that ran it. A job
//! is its repository, workflow, GitHub job name and class ([`JobRef`]), all
//! of which the queue poll gives a queued job. The workflow is part of it
//! because job names repeat: two workflows each had a job named `sweep`, one
//! peaking under 1 GiB and one at 18 to 22 GiB, and learned as one job the
//! large one reserved 960 MiB and was packed beside another 18 GiB build on
//! a 28 GiB host, which the kernel then OOM-killed. A lease whose workflow
//! was not recorded teaches nothing, and a job whose workflow is not known
//! keeps its class size.
//!
//! A job's reservation is a high percentile of its peak memory
//! (`percentile`, 95) times a margin (`margin_pct`, 125), at least
//! `floor_mib`, once it has `min_samples` finished leases in `window_days`,
//! and never less than the largest peak any of those leases reached: a
//! percentile says how most runs behave, and a job whose runs come in two
//! sizes (a cold build against a cached one) must be given room for the
//! large one, since nothing says in advance which a run will be. A lease
//! that was OOM-killed says the job needed more than it was seen to use: the
//! job then reserves at least its class size, and `oom_factor_pct` of what
//! the killed lease held (the peak itself where that was not reported).
//!
//! GitHub, not the queen, chooses which queued job a new runner takes, so a
//! reservation is applied in two steps:
//!
//! 1. **At mint** a runner reserves the most any queued job it could take is
//!    known to need ([`mint_mem`]): under the class size when they are all
//!    small, over it when one of them outgrows the class. A queued job
//!    nothing is known about counts at the class size, and a warm runner
//!    minted with nothing queued that it could take reserves it.
//!    That is the size counted for slots and capacity. Each grant itself
//!    is sized for one queued job a drone has room for, oldest first
//!    ([`mint_fits`], [`crate::allocator::MintFit`]), never more than
//!    [`MISPAIR_SLACK_MIB`] under what the largest job its runner could be
//!    handed can use, and a job passed over long enough holds a drone.
//! 2. **Once its job is known** (GitHub reports the job in progress on the
//!    lease's runner) the lease reserves what that job needs
//!    ([`JobMemoryProfiles::reserve_for`]): less than the class for most
//!    jobs, and more for the few that outgrow it, up to the lease's memory
//!    limit and its drone's budget. An unknown job goes back to the class
//!    size.
//!
//! The class still decides the vCPU share, the labels, the memory limit
//! (`lease_memory`) and which drones may host the job: a drone hosts a class
//! only if its budget fits the class size, whatever the queued jobs need.
//!
//! A lease's peak is read two ways. `peak_rss_mib` counts the active page
//! cache, which grows to whatever limit the lease has: a job given more room
//! caches more, is learned as needing more, and is given more again. On
//! 2026-12-28 the PR test shards reserved 36 to 64 GiB this way, and few
//! drones could host one. `peak_held_mib` leaves that cache out. The first
//! lease to report it caps earlier RSS-only readings; after `min_samples`
//! held readings those earlier observations no longer teach the job. RSS-only
//! observations finishing at or after the first held reading still count:
//! an older drone may have run a genuinely larger job during rollout. Before
//! any held reading, the heavy-class ceiling remains. Every heavy runner is minted for
//! the largest queued job, so one such reading had all of them reserve 42 GiB:
//! hetzner-ci-1 was booked full while it used 18 of 125 GiB, and the jobs
//! that would have reported a better reading waited for a runner.
//!
//! `enabled = false` restores class-sized reservations. `dry_run = true`
//! learns and reports ([`JobMemoryView`]) without changing a reservation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::allocator::MintMem;
use crate::classes::{Class, Classes, Scope};

/// Reservations are rounded up to this, MiB, so a percentile that drifts by
/// a few MiB between refreshes does not rewrite every lease.
const ROUND_MIB: u64 = 64;
/// The trailing window of finished leases the usage report covers.
pub(crate) const USAGE_WINDOW_SECS: i64 = 86_400;
/// When every drone had stopped reporting a job's peak as summed resident
/// memory (#34481, rolled out 2026-12-20 22:43Z). A lease that started before
/// may have counted a shared page once per process.
const CGROUP_PEAKS_SINCE: i64 = 1_797_806_580;
/// The jobs whose earlier readings no longer raise them above their class
/// size: repository, workflow id, job name. On 2026-12-21 one such reading
/// each made `(workspace-rest)` reserve 49,554 MiB (its later run peaked at
/// 15,632) and `(rest)` 31,552 (later runs: 21,516 at most), and hetzner-ci-1
/// was booked full while its host used 14 GiB. Other jobs keep every reading.
/// Dead once the readings leave the 14-day window, on 2027-01-03.
const RESUMMED_JOBS: [(&str, u64, &str); 2] = [
    (
        "dx-corp/mono",
        357_447_168,
        "full-rust-test-shard (workspace-rest)",
    ),
    ("dx-corp/mono", 348_974_717, "merge-gate-tests (rest)"),
];
/// Most learned jobs listed in `/status`, largest saving first.
const JOBS_SHOWN: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct JobMemorySettings {
    /// Learn per-job reservations. Off: every lease reserves its class size.
    pub enabled: bool,
    /// Learn and report, but reserve class sizes.
    pub dry_run: bool,
    /// Leases finished within this many days are the evidence.
    pub window_days: u32,
    /// Finished leases a job needs before its reservation is learned.
    pub min_samples: u32,
    /// The percentile of a job's peak memory its reservation covers.
    pub percentile: u32,
    /// Margin over that percentile, percent (125 reserves a quarter more).
    pub margin_pct: u32,
    /// The least a job reserves, MiB.
    pub floor_mib: u64,
    /// An OOM-killed lease reserves this percent of its peak (and at least
    /// the class size) for later runs of its job.
    pub oom_factor_pct: u32,
    /// Recompute at most this often.
    pub refresh_secs: u64,
}

impl Default for JobMemorySettings {
    fn default() -> Self {
        Self {
            enabled: true,
            dry_run: false,
            window_days: 14,
            min_samples: 5,
            percentile: 95,
            margin_pct: 125,
            floor_mib: 512,
            oom_factor_pct: 200,
            refresh_secs: 300,
        }
    }
}

impl JobMemorySettings {
    pub fn validate(&self) -> Result<(), String> {
        if self.window_days == 0 || self.min_samples == 0 || self.refresh_secs == 0 {
            return Err(
                "job_memory window_days, min_samples and refresh_secs must be positive".into(),
            );
        }
        if !(50..=100).contains(&self.percentile) {
            return Err("job_memory.percentile must be between 50 and 100".into());
        }
        if self.margin_pct < 100 || self.oom_factor_pct < 100 {
            return Err("job_memory margin_pct and oom_factor_pct must be at least 100".into());
        }
        Ok(())
    }

    /// Whether learned reservations are applied (on and not dry-run).
    pub(crate) fn applies(&self) -> bool {
        self.enabled && !self.dry_run
    }
}

/// A job as the learner tells jobs apart. Two jobs of one name in different
/// workflows are different jobs, and so is one job moved to another class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobRef<'a> {
    pub repo: &'a str,
    /// The id of the job's workflow, which renaming the workflow does not
    /// change; `None` when it is not known, and then nothing learned for a
    /// workflow applies.
    pub workflow_id: Option<u64>,
    pub job_name: &'a str,
    pub class: Class,
}

/// A job's identity as a stored key: [`JobRef`] with its workflow known and
/// its name as the store keeps it. Anything that groups finished leases or
/// telemetry by job (memory here, run times elsewhere) groups by this, never
/// by job name alone.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobKey {
    pub repo: String,
    pub workflow_id: u64,
    pub job_name: String,
    pub class: Class,
}

impl JobRef<'_> {
    /// This job's key; `None` when its workflow is not known or its name is
    /// empty, and then it is no job that can be told from another.
    pub fn key(self) -> Option<JobKey> {
        // Stored names went through the telemetry cleaner; key the same way.
        let job_name = crate::telemetry::clean_name(self.job_name);
        (!job_name.is_empty()).then_some(JobKey {
            repo: self.repo.to_owned(),
            workflow_id: self.workflow_id?,
            job_name,
            class: self.class,
        })
    }
}

/// One finished lease, as far as its job is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSample {
    /// The job's repository; `None` when no job is known for the lease.
    pub repo: Option<String>,
    /// The job's workflow; `None` for a lease whose job was never seen with
    /// one (and every lease from before workflows were recorded). Such a
    /// lease is evidence for no job; if it was OOM-killed it still counts,
    /// see [`JobMemoryProfiles`].
    pub workflow_id: Option<u64>,
    /// The workflow's display name, for `/status`.
    pub workflow: Option<String>,
    pub job_name: Option<String>,
    pub class: Class,
    /// The most memory the job used, with the active page cache, MiB; `None`
    /// when not measured.
    pub peak_rss_mib: Option<u64>,
    /// The most it held outside the droppable page cache, MiB; `None` from a
    /// drone that does not report it, or a lease without a cgroup.
    pub peak_held_mib: Option<u64>,
    pub oom_killed: bool,
    /// What the lease reserved when it ended, if not its class size.
    pub reserve_mib: Option<u64>,
    pub duration_secs: u64,
    pub finished_at: i64,
}

impl JobSample {
    /// The job's peak, MiB: without the droppable page cache where known.
    fn peak_mib(&self) -> Option<u64> {
        self.peak_held_mib.or(self.peak_rss_mib)
    }

    /// The job this lease ran; `None` for a lease recorded without its
    /// workflow, which is evidence for no job.
    pub fn key(&self) -> Option<JobKey> {
        JobRef {
            repo: self.repo.as_deref()?,
            workflow_id: self.workflow_id,
            job_name: self.job_name.as_deref()?,
            class: self.class,
        }
        .key()
    }
}

/// Whether `sample`, of the job `key`, is a reading that may not raise the job
/// above its class size: see [`RESUMMED_JOBS`].
fn summed_rss(key: &JobKey, sample: &JobSample) -> bool {
    let started = sample
        .finished_at
        .saturating_sub_unsigned(sample.duration_secs);
    started < CGROUP_PEAKS_SINCE
        && RESUMMED_JOBS.iter().any(|&(repo, id, name)| {
            (repo, id, name) == (&key.repo, key.workflow_id, &key.job_name)
        })
}

/// What one job is known to need.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobMemory {
    pub repo: String,
    pub workflow_id: u64,
    /// The workflow's display name on the job's newest lease, if recorded.
    pub workflow: Option<String>,
    pub job_name: String,
    pub class: Class,
    /// Leases with a memory reading in the window.
    pub samples: u32,
    /// The `percentile` of their peaks, MiB.
    pub peak_pctl_mib: u64,
    pub peak_max_mib: u64,
    pub oom_kills: u32,
    /// What a lease running this job reserves, MiB, before the lease's
    /// memory limit and its drone's budget cap it.
    pub reserve_mib: u64,
    /// What its class reserves, MiB.
    pub class_mem_mib: u64,
}

/// Every job with a learned reservation, and the OOM kills that could not be
/// given to one.
///
/// An OOM kill is evidence that something needed more memory even when the
/// lease's job is not known by its workflow: the job started and died
/// between two passes and its run ended with it, or the lease is from before
/// workflows were recorded. Dropping such a kill would let the retry run at
/// the size that was just killed. So it holds back what it can still name:
///
/// - with a job name (from telemetry), every job of that repository, name
///   and class, whatever its workflow, reserves at least its class size;
/// - with no job at all, every job of the lease's class does.
///
/// The hold lasts while the kill is in the window and ends when the queen
/// finds the lease's job (`resolve_killed_jobs` in the queen).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobMemoryProfiles {
    jobs: BTreeMap<JobKey, JobMemory>,
    /// Repository, job name and class of OOM kills with no workflow.
    oom_names: BTreeSet<(String, String, Class)>,
    /// Classes of OOM kills with no job at all.
    oom_classes: BTreeSet<Class>,
    /// Each class's size, MiB: what a held job reserves at least.
    class_mem: BTreeMap<Class, u64>,
    /// Reserved against used memory over the finished leases of the last day.
    pub(crate) usage: Vec<ClassUsage>,
}

/// Memory-time of one class's finished leases in the usage window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ClassUsage {
    pub class: Class,
    pub leases: u64,
    /// Of `leases`, those that ended on a learned reservation.
    pub learned_leases: u64,
    pub oom_kills: u64,
    /// MiB-seconds the leases reserved.
    pub reserved_mib_secs: u64,
    /// MiB-seconds their class sizes would have reserved.
    pub class_mib_secs: u64,
    /// MiB-seconds at their peak memory: an upper bound on what they used.
    pub used_mib_secs: u64,
}

/// The `pct`th percentile of `sorted` (ascending, not empty) by nearest rank.
pub(crate) fn percentile(sorted: &[u64], pct: u32) -> u64 {
    let n = sorted.len();
    let rank = (n * usize::try_from(pct).unwrap_or(100)).div_ceil(100);
    sorted[rank.clamp(1, n) - 1]
}

fn scaled(mib: u64, pct: u32) -> u64 {
    mib.saturating_mul(u64::from(pct)).div_ceil(100)
}

fn rounded(mib: u64) -> u64 {
    mib.div_ceil(ROUND_MIB).saturating_mul(ROUND_MIB)
}

/// Learn every job's reservation from `samples`. Deterministic.
pub fn build_job_memory(
    samples: &[JobSample],
    classes: &Classes,
    s: &JobMemorySettings,
    now: i64,
) -> JobMemoryProfiles {
    struct Acc {
        peaks: Vec<u64>,
        /// The peaks outside the droppable page cache, where reported.
        held: Vec<u64>,
        first_held_finish: Option<i64>,
        rss_only: Vec<(i64, u64)>,
        /// Of `peaks`, those that may raise the job above its class size,
        /// where some may not ([`summed_rss`]).
        unsummed: Vec<u64>,
        summed: bool,
        oom_kills: u32,
        /// The most an OOM-killed lease says the job needs.
        oom_need: u64,
        /// The workflow's display name on the newest lease that has one.
        workflow: Option<(i64, String)>,
    }
    let mut by: BTreeMap<JobKey, Acc> = BTreeMap::new();
    let mut oom_names = BTreeSet::new();
    let mut oom_classes = BTreeSet::new();
    let mut usage: BTreeMap<Class, ClassUsage> = BTreeMap::new();
    for sample in samples {
        let class_mem = classes.spec(sample.class).mem_mib;
        if now - sample.finished_at <= USAGE_WINDOW_SECS {
            let u = usage.entry(sample.class).or_insert(ClassUsage {
                class: sample.class,
                leases: 0,
                learned_leases: 0,
                oom_kills: 0,
                reserved_mib_secs: 0,
                class_mib_secs: 0,
                used_mib_secs: 0,
            });
            let secs = sample.duration_secs;
            u.leases += 1;
            u.learned_leases += u64::from(sample.reserve_mib.is_some());
            u.oom_kills += u64::from(sample.oom_killed);
            u.reserved_mib_secs = u
                .reserved_mib_secs
                .saturating_add(sample.reserve_mib.unwrap_or(class_mem).saturating_mul(secs));
            u.class_mib_secs = u
                .class_mib_secs
                .saturating_add(class_mem.saturating_mul(secs));
            u.used_mib_secs = u
                .used_mib_secs
                .saturating_add(sample.peak_mib().unwrap_or(0).saturating_mul(secs));
        }
        // Without its workflow a lease cannot be told from another
        // workflow's job of the same name: it is evidence for neither. Its
        // OOM kill still holds back what it can name.
        let Some(key) = sample.key() else {
            if sample.oom_killed {
                match (&sample.repo, &sample.job_name) {
                    (Some(repo), Some(name)) => {
                        let name = crate::telemetry::clean_name(name);
                        oom_names.insert((repo.clone(), name, sample.class));
                    }
                    _ => {
                        oom_classes.insert(sample.class);
                    }
                }
            }
            continue;
        };
        let summed = summed_rss(&key, sample);
        let acc = by.entry(key).or_insert(Acc {
            peaks: Vec::new(),
            held: Vec::new(),
            first_held_finish: None,
            rss_only: Vec::new(),
            unsummed: Vec::new(),
            summed: false,
            oom_kills: 0,
            oom_need: 0,
            workflow: None,
        });
        if let Some(name) = &sample.workflow
            && acc
                .workflow
                .as_ref()
                .is_none_or(|(at, _)| sample.finished_at > *at)
        {
            acc.workflow = Some((sample.finished_at, name.clone()));
        }
        if let Some(held) = sample.peak_held_mib {
            acc.held.push(held);
            acc.first_held_finish = Some(
                acc.first_held_finish
                    .map_or(sample.finished_at, |first| first.min(sample.finished_at)),
            );
        } else if let Some(peak) = sample.peak_rss_mib {
            acc.rss_only.push((sample.finished_at, peak));
        }
        if let Some(peak) = sample.peak_rss_mib {
            acc.peaks.push(peak);
            if summed {
                acc.summed = true;
            } else {
                acc.unsummed.push(peak);
            }
        }
        if sample.oom_killed {
            acc.oom_kills += 1;
            // A peak with cache in it is about the limit the lease was killed
            // at. Reserving that much gives the next run a limit half as large
            // again, and a kill there reports what the job held.
            let need = match sample.peak_held_mib {
                Some(held) => scaled(held, s.oom_factor_pct),
                None => sample.peak_mib().unwrap_or(0),
            }
            .max(class_mem);
            acc.oom_need = acc.oom_need.max(need);
        }
    }
    let min = usize::try_from(s.min_samples).unwrap_or(usize::MAX);
    let heavy_mem = classes.spec(Class::Heavy).mem_mib;
    let mut jobs = BTreeMap::new();
    for (key, mut acc) in by {
        // Keep same-second completions because their order is unknown.
        let current_rss = acc.rss_only.iter().filter_map(|&(finished, peak)| {
            acc.first_held_finish
                .filter(|&first| finished >= first)
                .map(|_| peak)
        });
        // With no held evidence, retain the heavy-class ceiling. Once held
        // evidence exists, cap the influence of earlier RSS-only readings
        // at the largest current observation (with margin) or an OOM kill.
        // After quorum, omit earlier RSS-only readings, but keep fresh
        // unknown observations alongside the held readings.
        let cap = if acc.held.len() >= min.max(1) {
            acc.peaks = std::mem::take(&mut acc.held);
            acc.peaks.extend(current_rss);
            acc.summed = false;
            u64::MAX
        } else {
            let seen = acc
                .held
                .iter()
                .copied()
                .chain(current_rss)
                .max()
                .map_or(heavy_mem, |peak| scaled(peak, s.margin_pct));
            seen.max(acc.oom_need).max(classes.spec(key.class).mem_mib)
        };
        acc.peaks.sort_unstable();
        let peak_max = acc.peaks.last().copied().unwrap_or(0);
        let learn = |peaks: &[u64]| {
            (peaks.len() >= min)
                .then(|| scaled(percentile(peaks, s.percentile), s.margin_pct).max(s.floor_mib))
        };
        let learned = learn(&acc.peaks);
        // An OOM kill counts whatever the sample count: the job is known to
        // need at least its class. And whichever rule made the profile, it
        // is never under the largest peak seen (see the module docs): with
        // too few samples for a percentile, a run that peaked above the
        // class still says what the job can use.
        let reserve = match (learned, acc.oom_kills > 0) {
            (None, false) => continue,
            (learned, _) => learned.unwrap_or(0).max(acc.oom_need).max(peak_max),
        };
        let reserve = reserve.min(cap);
        // Above its class size only on later readings or an OOM kill.
        let reserve = if acc.summed {
            acc.unsummed.sort_unstable();
            let later = learn(&acc.unsummed)
                .max(acc.unsummed.last().copied())
                .unwrap_or(0);
            reserve.min(later.max(acc.oom_need).max(classes.spec(key.class).mem_mib))
        } else {
            reserve
        };
        let class = key.class;
        jobs.insert(
            key.clone(),
            JobMemory {
                repo: key.repo,
                workflow_id: key.workflow_id,
                workflow: acc.workflow.map(|(_, name)| name),
                job_name: key.job_name,
                class,
                samples: u32::try_from(acc.peaks.len()).unwrap_or(u32::MAX),
                peak_pctl_mib: if acc.peaks.is_empty() {
                    0
                } else {
                    percentile(&acc.peaks, s.percentile)
                },
                peak_max_mib: peak_max,
                oom_kills: acc.oom_kills,
                reserve_mib: rounded(reserve),
                class_mem_mib: classes.spec(class).mem_mib,
            },
        );
    }
    JobMemoryProfiles {
        jobs,
        oom_names,
        oom_classes,
        class_mem: Class::ALL
            .into_iter()
            .map(|c| (c, classes.spec(c).mem_mib))
            .collect(),
        usage: usage.into_values().collect(),
    }
}

impl JobMemoryProfiles {
    /// What a lease running `job` reserves, MiB; `None` when nothing is
    /// known about the job (it keeps its class size). Never under the class
    /// size for a job an unattributed OOM kill holds back.
    pub fn reserve_for(&self, job: JobRef<'_>) -> Option<u64> {
        let learned = self.job(job).map(|j| j.reserve_mib);
        if !self.held(job) {
            return learned;
        }
        let class_mem = self.class_mem.get(&job.class).copied().unwrap_or(u64::MAX);
        Some(learned.unwrap_or(0).max(class_mem))
    }

    /// Whether an OOM kill with no workflow holds `job` at its class size
    /// or more; see [`JobMemoryProfiles`].
    pub fn held(&self, job: JobRef<'_>) -> bool {
        self.oom_classes.contains(&job.class)
            || self.oom_names.contains(&(
                job.repo.to_owned(),
                crate::telemetry::clean_name(job.job_name),
                job.class,
            ))
    }

    /// What is learned about `job`; nothing when its workflow is not known.
    pub fn job(&self, job: JobRef<'_>) -> Option<&JobMemory> {
        self.jobs.get(&job.key()?)
    }

    /// The classes an OOM kill with no job at all holds at class size.
    pub(crate) fn held_classes(&self) -> Vec<Class> {
        self.oom_classes.iter().copied().collect()
    }

    /// How many job names an OOM kill with no workflow holds at class size.
    pub(crate) fn held_names(&self) -> usize {
        self.oom_names.len()
    }

    pub fn len(&self) -> usize {
        self.jobs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// The learned jobs whose reservation differs most from their class
    /// size, largest difference first.
    fn shown(&self) -> Vec<JobMemory> {
        let mut jobs: Vec<JobMemory> = self.jobs.values().cloned().collect();
        jobs.sort_by(|a, b| {
            let gap = |j: &JobMemory| j.class_mem_mib.abs_diff(j.reserve_mib);
            gap(b).cmp(&gap(a)).then_with(|| {
                (&a.repo, a.workflow_id, &a.job_name, a.class).cmp(&(
                    &b.repo,
                    b.workflow_id,
                    &b.job_name,
                    b.class,
                ))
            })
        });
        jobs.truncate(JOBS_SHOWN);
        jobs
    }
}

/// What a runner minted now reserves, per class and scope: the most any
/// queued job it could take is known to need, where that is not the class
/// size. `queued` is each queued job and its scope.
///
/// A runner takes only jobs whose labels it carries: a deploy runner deploy
/// jobs, a main runner main jobs, and a pull-request runner pull-request jobs
/// and, on a shared drone, main jobs too (it carries the bare label). A key
/// with no such job queued (a warm runner) is absent: the class size. A
/// queued job nothing is known about counts at its class size.
///
/// The most can be more than the class size. On 2026-12-01 a job known to
/// peak at 22 GiB in a 20 GiB class was minted at the class size, and
/// between its mint and the pass that learned which job the runner took,
/// other work could be placed beside it. A runner that may be handed such a
/// job now holds its size from the start (on a drone, at most the drone's
/// whole budget), so every runner of that class and scope is minted that
/// large while the job waits: any of them may be the one that takes it.
pub fn mint_mem<'a>(
    profiles: &JobMemoryProfiles,
    classes: &Classes,
    queued: impl IntoIterator<Item = (Scope, JobRef<'a>)>,
) -> MintMem {
    // Per queued (class, scope): the most its jobs need. A job nothing is
    // known about needs its class size.
    let mut most: BTreeMap<(Class, Scope), u64> = BTreeMap::new();
    for (scope, job) in queued {
        let class_mem = classes.spec(job.class).mem_mib;
        let need = profiles.reserve_for(job).unwrap_or(class_mem);
        let entry = most.entry((job.class, scope)).or_insert(0);
        *entry = (*entry).max(need);
    }
    let mut mint = MintMem::new();
    for class in Class::ALL {
        let class_mem = classes.spec(class).mem_mib;
        for scope in Scope::ALL {
            let takes: &[Scope] = match scope {
                Scope::Deploy => &[Scope::Deploy],
                Scope::Main => &[Scope::Main],
                Scope::Pr => &[Scope::Pr, Scope::Main],
            };
            let need = takes.iter().filter_map(|s| most.get(&(class, *s))).max();
            if let Some(&mib) = need.filter(|&&mib| mib != class_mem) {
                mint.insert((class, scope), mib);
            }
        }
    }
    mint
}

/// What a lease reserves once GitHub reports `job` running on it: the job's learned reservation, or `None` for its class
/// size, which is also what a reservation equal to the class size reads as.
///
/// It is capped at the drone's whole budget (`budget_mib`) and at the
/// lease's memory limit (`limit_mib`): a job is OOM-killed above its limit,
/// so reserving more holds room it can never use. A drone without a
/// delegated cgroup enforces no limit, though, and the queen is not told
/// which drones those are. A job seen to peak above the limit ran where it
/// was not enforced, so the cap is never under the largest peak it was seen
/// to reach.
pub fn bound_reserve(
    profiles: &JobMemoryProfiles,
    class_mem_mib: u64,
    (limit_mib, budget_mib): (Option<u64>, Option<u64>),
    job: JobRef<'_>,
) -> Option<u64> {
    let reserve = profiles.reserve_for(job)?;
    let peak_max = profiles.job(job).map_or(0, |j| j.peak_max_mib);
    let cap = limit_mib.map_or(u64::MAX, |limit| limit.max(peak_max));
    let mib = reserve.min(cap).min(budget_mib.unwrap_or(u64::MAX)).max(1);
    (mib != class_mem_mib).then_some(mib)
}

/// What a lease reserves given what it would otherwise (`reserve`, `None`
/// for its class size) and the memory its job's labels declare (its runner's
/// until the job is known; `floor_mib`, `borg-mem-<N>g`): the larger of the two. A declared floor
/// is the job's own statement of what it needs, so a learned reservation
/// never takes the lease under it; `None` again means the class size.
pub fn floored_reserve(
    reserve: Option<u64>,
    class_mem_mib: u64,
    floor_mib: Option<u64>,
) -> Option<u64> {
    let Some(floor) = floor_mib else {
        return reserve;
    };
    let mib = reserve.unwrap_or(class_mem_mib).max(floor);
    (mib != class_mem_mib).then_some(mib)
}

/// How far under the largest job its runner could be handed a runner may be
/// sized, MiB: what a drone keeps back for its own system by default
/// ([`crate::allocator::HostCaps::reserve_mem_mib`]). GitHub chooses which
/// queued job a runner takes, so a runner sized for a small job can be handed
/// a large one; it then overshoots its reservation by at most this until the
/// queen resizes its lease, and that comes out of the room every drone holds
/// back rather than another lease's.
pub const MISPAIR_SLACK_MIB: u64 = 2048;

/// One queued job as [`mint_fits`] reads it.
#[derive(Clone, Copy)]
pub struct QueuedFit<'a> {
    pub scope: Scope,
    pub job: JobRef<'a>,
    pub age_secs: u64,
}

/// The queued jobs each `(class, scope)`'s grants are sized for, oldest
/// first, with the least a runner of it is minted at; see
/// [`crate::allocator::MintFit`]. `limit_mib` is a lease's memory limit for
/// its class, when limits are on.
///
/// A job's need is what [`mint_mem`] counts it at: its learned reservation,
/// else its class size. The floor is the most any job a runner of the key
/// could take (the scopes [`mint_mem`] reads) can use under its lease's
/// limit ([`bound_reserve`]), less [`MISPAIR_SLACK_MIB`]: a light runner
/// sized for a 1.4 GiB job beside a queued job known to need 3.6 GiB under a
/// 3 GiB limit overshoots by at most 1.6 GiB if handed it, while a heavy
/// runner sized for a 10 GiB job beside a 34 GiB publish is held near the
/// publish's size, as before.
pub fn mint_fits<'a>(
    profiles: &JobMemoryProfiles,
    classes: &Classes,
    limit_mib: impl Fn(Class) -> Option<u64>,
    queued: impl IntoIterator<Item = QueuedFit<'a>>,
) -> crate::allocator::MintFits {
    use crate::allocator::{FitStep, MintFit};
    let mut steps: BTreeMap<(Class, Scope), Vec<FitStep>> = BTreeMap::new();
    let mut worst: BTreeMap<(Class, Scope), u64> = BTreeMap::new();
    for q in queued {
        let class = q.job.class;
        let class_mem = classes.spec(class).mem_mib;
        let need = profiles.reserve_for(q.job).unwrap_or(class_mem);
        let usable = bound_reserve(profiles, class_mem, (limit_mib(class), None), q.job)
            .unwrap_or(class_mem);
        let w = worst.entry((class, q.scope)).or_insert(0);
        *w = (*w).max(usable);
        steps.entry((class, q.scope)).or_default().push(FitStep {
            family: crate::profile::family_of(q.job.job_name),
            need_mib: need,
            age_secs: q.age_secs,
        });
    }
    steps
        .into_iter()
        .map(|((class, scope), mut steps)| {
            // Oldest first; a stable sort keeps the queue's order on a tie.
            steps.sort_by_key(|s| std::cmp::Reverse(s.age_secs));
            let takes: &[Scope] = match scope {
                Scope::Deploy => &[Scope::Deploy],
                Scope::Main => &[Scope::Main],
                Scope::Pr => &[Scope::Pr, Scope::Main],
            };
            let most = takes
                .iter()
                .filter_map(|s| worst.get(&(class, *s)))
                .max()
                .copied()
                .unwrap_or(0);
            let fit = MintFit {
                floor_mib: most.saturating_sub(MISPAIR_SLACK_MIB),
                disk_mib: None,
                steps,
            };
            ((class, scope), fit)
        })
        .collect()
}

/// What the active leases of one class reserve now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ClassReserved {
    pub class: Class,
    pub leases: u32,
    /// Of `leases`, those whose job is known and has a learned reservation.
    pub learned_leases: u32,
    /// What their class sizes reserve, MiB.
    pub class_mib: u64,
    /// What learned reservations reserve for the same leases, MiB: in force
    /// when applied, what they would be in dry-run.
    pub learned_mib: u64,
}

/// What a runner minted now for `(class, scope)` reserves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MintSize {
    pub class: Class,
    pub scope: Scope,
    pub mem_mib: u64,
}

/// Learned reservations as `/status` and `/metrics` report them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct JobMemoryView {
    pub enabled: bool,
    pub dry_run: bool,
    /// Jobs with a learned reservation.
    pub jobs_learned: usize,
    /// What a runner minted at the last pass reserved, per class and scope,
    /// where under the class size (in dry-run: would have reserved).
    pub mint: Vec<MintSize>,
    /// The active leases at the last pass, by class.
    pub active: Vec<ClassReserved>,
    /// Reserved against used memory over the last day's finished leases.
    pub recent: Vec<ClassUsage>,
    /// Classes held at class size by an OOM kill whose job is not known.
    pub held_classes: Vec<Class>,
    /// Job names held at class size by an OOM kill whose workflow is not
    /// known (leases from before workflows were recorded).
    pub held_job_names: usize,
    /// The learned jobs furthest from their class size.
    pub jobs: Vec<JobMemory>,
}

impl JobMemoryView {
    /// The mint sizes as the allocator reads them.
    pub(crate) fn mint_mem(&self) -> MintMem {
        self.mint
            .iter()
            .map(|s| ((s.class, s.scope), s.mem_mib))
            .collect()
    }

    pub(crate) fn of(
        settings: &JobMemorySettings,
        profiles: &JobMemoryProfiles,
        mint: &MintMem,
        active: Vec<ClassReserved>,
    ) -> Self {
        Self {
            enabled: settings.enabled,
            dry_run: settings.dry_run,
            jobs_learned: profiles.len(),
            mint: mint
                .iter()
                .map(|(&(class, scope), &mem_mib)| MintSize {
                    class,
                    scope,
                    mem_mib,
                })
                .collect(),
            active,
            recent: profiles.usage.clone(),
            held_classes: profiles.held_classes(),
            held_job_names: profiles.held_names(),
            jobs: profiles.shown(),
        }
    }
}

/// The profiles as the queen caches them between refreshes: when they were
/// built, how many OOM kills with a known job they were built from, and the
/// profiles. A kill that gains its job later makes them stale.
pub(crate) type Cached = Option<(i64, u64, Arc<JobMemoryProfiles>)>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_declared_floor_wins_over_a_smaller_learned_reservation() {
        let heavy = 20 * 1024;
        let floor = Some(18 * 1024);
        // rust-visibility-scan (rust) learned 11456 MiB; its job declares 18 GiB.
        assert_eq!(floored_reserve(Some(11_456), heavy, floor), Some(18 * 1024));
        // Nothing learned: the class size already covers the floor.
        assert_eq!(floored_reserve(None, heavy, floor), None);
        // A learned reservation above the floor stands.
        assert_eq!(
            floored_reserve(Some(22 * 1024), heavy, floor),
            Some(22 * 1024)
        );
        // A floor above the class size raises a class-sized lease.
        assert_eq!(floored_reserve(None, 8 * 1024, floor), Some(18 * 1024));
        // No floor: unchanged.
        assert_eq!(floored_reserve(Some(11_456), heavy, None), Some(11_456));
        assert_eq!(floored_reserve(None, heavy, None), None);
    }

    const REPO: &str = "o/r";
    /// The id of the workflow these jobs belong to unless a test says otherwise.
    const WORKFLOW: u64 = 7;

    /// Job `name` of [`WORKFLOW`] in `class`.
    fn job(name: &str, class: Class) -> JobRef<'_> {
        JobRef {
            repo: REPO,
            workflow_id: Some(WORKFLOW),
            job_name: name,
            class,
        }
    }

    /// A run that held `peak`, with no cache in the reading.
    fn sample(job: &str, class: Class, peak: u64) -> JobSample {
        JobSample {
            repo: Some(REPO.into()),
            workflow_id: Some(WORKFLOW),
            workflow: Some("CI".into()),
            job_name: Some(job.into()),
            class,
            peak_rss_mib: Some(peak),
            peak_held_mib: Some(peak),
            oom_killed: false,
            reserve_mib: None,
            duration_secs: 100,
            finished_at: 1_000,
        }
    }

    /// A run whose drone reported only the peak that counts cache.
    fn cached_sample(job: &str, class: Class, peak: u64) -> JobSample {
        JobSample {
            peak_held_mib: None,
            ..sample(job, class, peak)
        }
    }

    fn oom(job: &str, class: Class, peak: u64) -> JobSample {
        JobSample {
            oom_killed: true,
            ..sample(job, class, peak)
        }
    }

    fn learn(samples: &[JobSample]) -> JobMemoryProfiles {
        build_job_memory(
            samples,
            &Classes::default(),
            &JobMemorySettings::default(),
            1_000,
        )
    }

    #[test]
    fn a_fresh_rss_only_run_still_sets_the_floor_during_a_mixed_rollout() {
        let name = "mixed-rollout";
        let class = Class::Heavy;
        let classes = Classes::default();
        let class_mem = classes.spec(class).mem_mib;
        let older = vec![
            JobSample {
                finished_at: 900,
                ..cached_sample(name, class, 50_000)
            };
            12
        ];
        let held = |finished_at| JobSample {
            finished_at,
            peak_held_mib: Some(6_144),
            ..sample(name, class, 38_000)
        };
        let fresh = cached_sample(name, class, 28_672);
        let reservation = |samples: &[JobSample]| learn(samples).reserve_for(job(name, class));

        // Keep the old heavy-class ceiling when there is no held observation.
        assert_eq!(reservation(&older), Some(rounded(class_mem)));
        for (count, expected) in [(1, 35_840), (5, 35_840), (40, 28_672)] {
            let mut mixed = older.clone();
            mixed.push(JobSample {
                finished_at: 980,
                ..fresh.clone()
            });
            mixed.extend((0..count).map(|_| held(980)));
            // Same-second and unordered completion evidence is not historical.
            assert_eq!(reservation(&mixed), Some(expected), "{count} held samples");
        }

        let mut mixed = older.clone();
        mixed.extend((0..40).map(|_| held(980)));
        mixed.push(JobSample {
            finished_at: 990,
            ..fresh
        });
        let profiles = learn(&mixed);
        assert_eq!(profiles.reserve_for(job(name, class)), Some(28_672));
        assert_eq!(
            mint_mem(&profiles, &classes, [(Scope::Main, job(name, class))])
                .get(&(class, Scope::Main)),
            Some(&28_672)
        );
        // A previous real over-limit peak must not be hidden by a nominal
        // cgroup cap; some drones do not enforce it.
        assert_eq!(
            bound_reserve(
                &profiles,
                class_mem,
                (Some(class_mem), None),
                job(name, class)
            ),
            Some(28_672)
        );

        let mut large_held = vec![held(980); 5];
        large_held[0].peak_held_mib = Some(36_864);
        large_held.push(JobSample {
            finished_at: 990,
            ..cached_sample(name, class, 1_024)
        });
        assert_eq!(reservation(&large_held), Some(46_080));

        // Keep #37053's different OOM treatment for RSS-only versus held
        // measurements even when the older reading is excluded from learning.
        let mut killed = older;
        killed.extend((0..5).map(|_| held(980)));
        killed.push(JobSample {
            finished_at: 910,
            oom_killed: true,
            ..cached_sample(name, class, 28_672)
        });
        assert_eq!(reservation(&killed), Some(28_672));
        killed.push(JobSample {
            oom_killed: true,
            ..held(990)
        });
        assert_eq!(reservation(&killed), Some(28_672));
        killed.push(JobSample {
            peak_held_mib: Some(15_000),
            oom_killed: true,
            ..held(990)
        });
        assert_eq!(reservation(&killed), Some(30_016));
    }

    #[test]
    fn page_cache_stops_teaching_a_job_once_its_runs_report_without_it() {
        let shard = "merge-gate-tests (rest-1-of-4)";
        let class = Class::Heavy;
        // Every run fills its limit with cache and holds a few GiB.
        let cached = |n: usize| {
            vec![
                JobSample {
                    finished_at: 900,
                    ..cached_sample(shard, class, 37_447)
                };
                n
            ]
        };
        let held = |n: usize, peak| {
            vec![
                JobSample {
                    peak_held_mib: Some(peak),
                    ..sample(shard, class, 37_447)
                };
                n
            ]
        };
        let reserve = |samples: &[JobSample]| learn(samples).reserve_for(job(shard, class));
        // Before any does, they cannot raise it above the heavy class.
        let class_mem = Classes::default().spec(class).mem_mib;
        assert_eq!(reserve(&cached(12)), Some(rounded(class_mem)));
        // A kill among them keeps the peak it was killed at, not twice that.
        let mut old_kill = cached(12);
        old_kill.push(JobSample {
            oom_killed: true,
            ..cached_sample(shard, class, 32_233)
        });
        assert_eq!(reserve(&old_kill), Some(rounded(32_233)));
        // One reading keeps the job at its class size, or at what it was
        // seen to hold where that is more.
        assert_eq!(
            reserve(&[cached(12), held(1, 6_000)].concat()),
            Some(rounded(class_mem))
        );
        let above = [cached(12), held(1, class_mem)].concat();
        assert_eq!(reserve(&above), Some(rounded(scaled(class_mem, 125))));
        // The fifth replaces the twelve inflated ones.
        assert_eq!(
            reserve(&[cached(12), held(5, 6_000)].concat()),
            Some(rounded(7_500))
        );
        // A job that really holds more than the heavy class still gets it.
        assert_eq!(
            reserve(&[cached(12), held(5, 26_400)].concat()),
            Some(rounded(33_000))
        );
        // One larger run still sets the floor.
        let mixed = [cached(12), held(40, 6_000), held(1, 14_000)].concat();
        assert_eq!(reserve(&mixed), Some(rounded(14_000)));
        // A kill keeps the class size, or twice what the run held.
        let mut killed = [cached(12), held(5, 6_000)].concat();
        killed.push(JobSample {
            oom_killed: true,
            ..held(1, 15_000).remove(0)
        });
        assert_eq!(reserve(&killed), Some(rounded(30_000)));
    }

    #[test]
    fn a_summed_rss_reading_raises_neither_named_job_above_its_class() {
        let lane = "full-rust-test-shard (workspace-rest)";
        let class = Class::Heavy;
        let class_mem = Classes::default().spec(class).mem_mib;
        let reading = |name: &str, peak, finished_at| JobSample {
            repo: Some("dx-corp/mono".into()),
            workflow_id: Some(357_447_168),
            finished_at,
            ..cached_sample(name, class, peak)
        };
        // A lease is old by when it started: this one ended after the change.
        let old = CGROUP_PEAKS_SINCE + 99;
        let later = CGROUP_PEAKS_SINCE + 100;
        let reserve = |name: &str, samples: &[JobSample]| {
            learn(samples).reserve_for(JobRef {
                repo: "dx-corp/mono",
                workflow_id: Some(357_447_168),
                job_name: name,
                class,
            })
        };
        let big = class_mem * 2;
        let history = |name: &str, finished_at| {
            let mut v = vec![reading(name, 8_000, old); 5];
            v.push(reading(name, big, finished_at));
            v
        };
        assert_eq!(reserve(lane, &history(lane, old)), Some(rounded(class_mem)));
        // The same reading from a later lease has cache in it too.
        assert_eq!(
            reserve(lane, &history(lane, later)),
            Some(rounded(class_mem))
        );
        // An OOM kill keeps the peak it was killed at.
        let mut killed = history(lane, old);
        killed.push(JobSample {
            oom_killed: true,
            ..reading(lane, class_mem + 1_000, old)
        });
        assert_eq!(reserve(lane, &killed), Some(rounded(class_mem + 1_000)));
        // No other heavy job is raised by such a reading either.
        let lane2 = "full-rust-test-shard (workspace-rest lane 2)";
        assert_eq!(
            reserve(lane2, &history(lane2, old)),
            Some(rounded(class_mem))
        );
        // Under the class size an old reading still counts.
        let small = vec![reading(lane, 8_000, old); 5];
        assert_eq!(reserve(lane, &small), Some(rounded(10_000)));
    }

    #[test]
    fn percentile_is_nearest_rank() {
        let v: Vec<u64> = (1..=100).collect();
        assert_eq!(percentile(&v, 95), 95);
        assert_eq!(percentile(&v, 100), 100);
        assert_eq!(percentile(&v, 50), 50);
        // Twenty samples: the 95th percentile is the 19th, not the maximum.
        let v: Vec<u64> = (1..=20).collect();
        assert_eq!(percentile(&v, 95), 19);
        // Few samples round up to the largest.
        assert_eq!(percentile(&[10, 20, 30, 40, 50], 95), 50);
        assert_eq!(percentile(&[7], 95), 7);
    }

    #[test]
    fn a_job_reserves_its_high_percentile_with_a_margin() {
        // Twenty runs near 1 GiB: p95 is the 19th.
        let samples: Vec<JobSample> = (0..20)
            .map(|i| sample("lint", Class::Medium, 1000 + i))
            .collect();
        let p = learn(&samples);
        // 1018 MiB * 1.25 = 1272.5, rounded up to 64 MiB.
        let lint = job("lint", Class::Medium);
        assert_eq!(p.reserve_for(lint), Some(1280));
        assert_eq!(p.reserve_for(job("other", Class::Medium)), None);
    }

    #[test]
    fn a_job_is_its_repo_workflow_name_and_class() {
        let samples: Vec<JobSample> = (0..10)
            .map(|_| sample("lint", Class::Medium, 1000))
            .collect();
        let p = learn(&samples);
        let lint = job("lint", Class::Medium);
        assert_eq!(p.reserve_for(lint), Some(1280));
        for other in [
            JobRef {
                repo: "o/other",
                ..lint
            },
            JobRef {
                workflow_id: Some(WORKFLOW + 1),
                ..lint
            },
            JobRef {
                class: Class::Heavy,
                ..lint
            },
            // A queued job whose workflow is not known.
            JobRef {
                workflow_id: None,
                ..lint
            },
        ] {
            assert_eq!(p.reserve_for(other), None, "{other:?}");
        }
    }

    #[test]
    fn a_lease_with_no_recorded_workflow_teaches_nothing() {
        // Leases from before workflows were recorded: any number of them
        // belong to no job that can be told apart.
        let legacy: Vec<JobSample> = (0..50)
            .map(|_| JobSample {
                workflow_id: None,
                ..sample("sweep", Class::Heavy, 700)
            })
            .collect();
        let p = learn(&legacy);
        assert!(p.is_empty());
        assert_eq!(p.reserve_for(job("sweep", Class::Heavy)), None);
        // They still count as leases that ran, for the usage report.
        assert_eq!(p.usage[0].leases, 50);
    }

    #[test]
    fn renaming_a_workflow_keeps_what_its_jobs_learned() {
        // The workflow's `name:` changed between runs; its id did not.
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("sweep", Class::Medium, 1000))
            .collect();
        samples.push(JobSample {
            workflow: Some("Rust visibility audit".into()),
            finished_at: 2_000,
            ..sample("sweep", Class::Medium, 1000)
        });
        let p = build_job_memory(
            &samples,
            &Classes::default(),
            &JobMemorySettings::default(),
            2_000,
        );
        let sweep = p.job(job("sweep", Class::Medium)).unwrap();
        assert_eq!((sweep.samples, sweep.reserve_mib), (11, 1280));
        // `/status` shows the name on the newest lease.
        assert_eq!(sweep.workflow.as_deref(), Some("Rust visibility audit"));
    }

    #[test]
    fn an_oom_kill_with_no_workflow_holds_every_job_of_its_name_at_class_size() {
        let classes = Classes::default();
        let medium = classes.medium.mem_mib;
        // `lint` of this workflow is learned small. A lease from before
        // workflows were recorded ran some `lint` and was OOM-killed.
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("lint", Class::Medium, 800))
            .collect();
        samples.extend((0..10).map(|_| sample("docs", Class::Medium, 800)));
        assert_eq!(
            learn(&samples).reserve_for(job("lint", Class::Medium)),
            Some(1024)
        );
        samples.push(JobSample {
            workflow_id: None,
            workflow: None,
            ..oom("lint", Class::Medium, 900)
        });
        let p = learn(&samples);
        // Which workflow's `lint` it was is not known: each holds its class.
        let lint = job("lint", Class::Medium);
        assert!(p.held(lint));
        assert_eq!(p.reserve_for(lint), Some(medium));
        let elsewhere = JobRef {
            workflow_id: Some(WORKFLOW + 1),
            ..lint
        };
        assert_eq!(p.reserve_for(elsewhere), Some(medium));
        assert_eq!(bound_reserve(&p, medium, (None, None), lint), None);
        // A runner that may take it is minted at the class size.
        let queued = [
            (Scope::Main, lint),
            (Scope::Main, job("docs", Class::Medium)),
        ];
        assert_eq!(mint_mem(&p, &classes, queued), MintMem::new());
        // Other names, and the same name in another class, are not held.
        assert_eq!(p.reserve_for(job("docs", Class::Medium)), Some(1024));
        assert!(!p.held(job("lint", Class::Light)));
        assert_eq!((p.held_names(), p.held_classes()), (1, vec![]));
    }

    #[test]
    fn an_oom_kill_with_no_job_at_all_holds_its_whole_class_at_class_size() {
        let classes = Classes::default();
        let medium = classes.medium.mem_mib;
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("lint", Class::Medium, 800))
            .collect();
        samples.extend((0..10).map(|_| sample("fmt", Class::Light, 100)));
        // A medium lease was killed before the queen ever saw its job.
        samples.push(JobSample {
            repo: None,
            workflow_id: None,
            workflow: None,
            job_name: None,
            ..oom("?", Class::Medium, 900)
        });
        let p = learn(&samples);
        assert_eq!(p.held_classes(), [Class::Medium]);
        // Its retry may be any medium job: none is sized under the class,
        // learned or not, until the kill is given to its job.
        assert_eq!(p.reserve_for(job("lint", Class::Medium)), Some(medium));
        assert_eq!(p.reserve_for(job("new", Class::Medium)), Some(medium));
        let queued = [(Scope::Main, job("lint", Class::Medium))];
        assert_eq!(mint_mem(&p, &classes, queued), MintMem::new());
        // A job learned above the class keeps what it learned.
        let mut big = samples.clone();
        big.extend((0..10).map(|_| sample("link", Class::Medium, 2 * medium)));
        let need = learn(&big).reserve_for(job("link", Class::Medium)).unwrap();
        assert!(need > 2 * medium, "{need}");
        // Other classes are untouched.
        assert_eq!(p.reserve_for(job("fmt", Class::Light)), Some(512));
    }

    #[test]
    fn a_profile_from_an_oom_kill_alone_is_not_under_a_larger_peak() {
        // Too few runs for a percentile. One finished at 26,000 MiB, above
        // the heavy class (24 GiB); another was OOM-killed at 9,000 MiB.
        let heavy = Classes::default().heavy.mem_mib;
        let samples = [
            sample("link", Class::Heavy, 26_000),
            oom("link", Class::Heavy, 9_000),
        ];
        let p = learn(&samples);
        let link = p.job(job("link", Class::Heavy)).unwrap();
        assert_eq!((link.samples, link.oom_kills), (2, 1));
        // The class size and twice the killed peak are both under what the
        // job was seen to use: 26,000 MiB, rounded up to 64 MiB.
        assert!(link.reserve_mib > heavy);
        assert_eq!(link.reserve_mib, 26_048);
    }

    /// 2026-12-01, build-heavy-1: two workflows each have a job named
    /// `sweep`. The light one peaks under 1 GiB; "Rust visibility sweep"
    /// peaks at 18 to 22 GiB. Learned as one job (269 samples, p95 746 MiB,
    /// max 22,166 MiB) it reserved 960 MiB, and the visibility sweep was
    /// packed beside an 18 GiB build on a 28 GiB host that then ran out.
    #[test]
    fn two_workflows_with_a_job_of_one_name_are_learned_apart() {
        let (light_sweep, visibility_sweep) = (41, 42);
        let in_workflow = |workflow: u64, peak: u64| JobSample {
            workflow_id: Some(workflow),
            ..sample("sweep", Class::Heavy, peak)
        };
        let mut samples: Vec<JobSample> = (0..256)
            .map(|i| in_workflow(light_sweep, 500 + i % 247))
            .collect();
        samples.extend(
            [18_701, 22_166, 19_400, 21_225, 20_100, 18_950, 21_800]
                .into_iter()
                .cycle()
                .take(13)
                .map(|peak| in_workflow(visibility_sweep, peak)),
        );
        let p = learn(&samples);
        let sweep = |workflow| JobRef {
            workflow_id: Some(workflow),
            ..job("sweep", Class::Heavy)
        };
        // The light sweep, which peaks at up to 746 MiB.
        assert_eq!(p.reserve_for(sweep(light_sweep)), Some(960));
        // The visibility sweep reserves over its largest peak, not 960 MiB.
        let big = p.reserve_for(sweep(visibility_sweep)).unwrap();
        assert!(big >= 22_166, "{big}");
        // Beside an 18 GiB build on the 28 GiB host it no longer fits.
        assert!(big + 17_927 > 28 * 1024);
    }

    /// The same mix under one key (a job that really does run in two sizes,
    /// or samples a key failed to tell apart): the reservation covers the
    /// largest peak seen, never the percentile of the small runs.
    #[test]
    fn a_job_that_runs_in_two_sizes_reserves_its_largest_peak() {
        let mut samples: Vec<JobSample> = (0..256)
            .map(|i| sample("sweep", Class::Heavy, 500 + i % 247))
            .collect();
        samples.extend(
            [18_701, 22_166]
                .into_iter()
                .cycle()
                .take(13)
                .map(|peak| sample("sweep", Class::Heavy, peak)),
        );
        let p = learn(&samples);
        let sweep = p.job(job("sweep", Class::Heavy)).unwrap();
        assert_eq!((sweep.samples, sweep.peak_pctl_mib), (269, 746));
        assert_eq!(sweep.peak_max_mib, 22_166);
        // 22,166 MiB rounded up to 64 MiB; the percentile alone gave 960.
        assert_eq!(sweep.reserve_mib, 22_208);
        // One large run among many small ones is enough.
        let mut one: Vec<JobSample> = (0..40).map(|_| sample("x", Class::Medium, 800)).collect();
        one.push(sample("x", Class::Medium, 6000));
        assert_eq!(learn(&one).reserve_for(job("x", Class::Medium)), Some(6016));
    }

    #[test]
    fn too_few_samples_learn_nothing() {
        let samples: Vec<JobSample> = (0..4).map(|_| sample("new", Class::Medium, 500)).collect();
        assert!(learn(&samples).is_empty());
        let mut five = samples.clone();
        five.push(sample("new", Class::Medium, 500));
        // 500 * 1.25 = 625, over the 512 MiB floor.
        assert_eq!(
            learn(&five).reserve_for(job("new", Class::Medium)),
            Some(640)
        );
    }

    #[test]
    fn a_small_job_reserves_the_floor() {
        let samples: Vec<JobSample> = (0..10).map(|_| sample("tiny", Class::Light, 40)).collect();
        assert_eq!(
            learn(&samples).reserve_for(job("tiny", Class::Light)),
            Some(512)
        );
    }

    #[test]
    fn a_job_that_outgrows_its_class_reserves_more_than_the_class() {
        let class = Classes::default().heavy.mem_mib;
        let samples: Vec<JobSample> = (0..10)
            .map(|_| sample("link", Class::Heavy, class + 1000))
            .collect();
        let got = learn(&samples)
            .reserve_for(job("link", Class::Heavy))
            .unwrap();
        assert!(got > class, "{got} must exceed the class size {class}");
    }

    #[test]
    fn an_oom_kill_reserves_at_least_the_class_and_twice_its_peak() {
        let classes = Classes::default();
        // Learned small, then OOM-killed once at a small peak: the class size.
        let mut samples: Vec<JobSample> =
            (0..10).map(|_| sample("job", Class::Medium, 800)).collect();
        assert_eq!(
            learn(&samples).reserve_for(job("job", Class::Medium)),
            Some(1024)
        );
        samples.push(oom("job", Class::Medium, 900));
        let p = learn(&samples);
        assert_eq!(
            p.reserve_for(job("job", Class::Medium)),
            Some(classes.medium.mem_mib)
        );
        // Killed at a peak over half the class: twice the peak.
        samples.push(oom("job", Class::Medium, classes.medium.mem_mib));
        assert_eq!(
            learn(&samples).reserve_for(job("job", Class::Medium)),
            Some(2 * classes.medium.mem_mib)
        );
        // One OOM kill is enough, whatever the sample count.
        let p = learn(&[oom("rare", Class::Heavy, 100)]);
        assert_eq!(
            p.reserve_for(job("rare", Class::Heavy)),
            Some(classes.heavy.mem_mib)
        );
    }

    #[test]
    fn a_bound_lease_reserves_its_job_up_to_the_cap() {
        let classes = Classes::default();
        let (medium, heavy) = (classes.medium.mem_mib, classes.heavy.mem_mib);
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("small", Class::Medium, 800))
            .collect();
        samples.extend((0..10).map(|_| sample("huge", Class::Heavy, 4 * heavy)));
        let p = learn(&samples);
        let limit = heavy * 3 / 2;
        let cap = (Some(limit), Some(8 * heavy));
        assert_eq!(
            bound_reserve(&p, medium, cap, job("small", Class::Medium)),
            Some(1024)
        );
        // A job nothing is known about, or one that needs exactly the class
        // size, holds the class size.
        assert_eq!(
            bound_reserve(&p, medium, cap, job("unknown", Class::Medium)),
            None
        );
        assert_eq!(
            bound_reserve(&p, 1024, cap, job("small", Class::Medium)),
            None
        );
        // Never more than its drone holds.
        let small_drone = (Some(limit), Some(heavy));
        assert_eq!(
            bound_reserve(&p, medium, small_drone, job("huge", Class::Heavy)),
            Some(heavy)
        );
    }

    #[test]
    fn the_memory_limit_caps_a_reservation_only_where_it_was_seen_to_hold() {
        let heavy = Classes::default().heavy.mem_mib;
        let limit = heavy * 3 / 2;
        // Peaks just under the limit: 1.25 times them is over it, and a job
        // cannot use more than its limit, so the limit is what it reserves.
        let near: Vec<JobSample> = (0..10)
            .map(|_| sample("near", Class::Heavy, limit - 100))
            .collect();
        let cap = (Some(limit), None);
        assert_eq!(
            bound_reserve(&learn(&near), heavy, cap, job("near", Class::Heavy)),
            Some(limit)
        );
        // A job seen at twice the limit ran on a drone that enforces none:
        // what it was seen to use is reserved, not the unenforced limit.
        let over: Vec<JobSample> = (0..10)
            .map(|_| sample("over", Class::Heavy, 2 * limit))
            .collect();
        assert_eq!(
            bound_reserve(&learn(&over), heavy, cap, job("over", Class::Heavy)),
            Some(2 * limit)
        );
        // With limits off nothing but the drone's budget caps it.
        let got = bound_reserve(
            &learn(&over),
            heavy,
            (None, None),
            job("over", Class::Heavy),
        )
        .unwrap();
        assert!(got > 2 * limit, "{got}");
    }

    /// 2026-12-04: a light job known to need 3.6 GiB queued among jobs
    /// that need about 1 GiB. Each queued job is a step, oldest first, and
    /// the floor keeps a runner sized for a small one within the slack of
    /// what the large one can use under its limit.
    #[test]
    fn each_queued_job_is_a_step_and_the_floor_follows_the_largest() {
        let classes = Classes::default();
        let light = classes.light.mem_mib;
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("receipt", Class::Light, 1000))
            .collect();
        samples.extend((0..10).map(|_| sample("ceilings", Class::Light, 2900)));
        let p = learn(&samples);
        let small = p.reserve_for(job("receipt", Class::Light)).unwrap();
        let big = p.reserve_for(job("ceilings", Class::Light)).unwrap();
        assert!(small < light && big > light, "{small} {big}");
        let queued = |scope, name, age_secs| QueuedFit {
            scope,
            job: job(name, Class::Light),
            age_secs,
        };
        let fits = |limit: Option<u64>| {
            mint_fits(
                &p,
                &classes,
                |_| limit,
                [
                    queued(Scope::Main, "receipt", 10),
                    queued(Scope::Main, "ceilings", 900),
                    queued(Scope::Pr, "receipt", 5),
                ],
            )
        };
        let all = fits(None);
        let main = &all[&(Class::Light, Scope::Main)];
        let steps: Vec<(&str, u64, u64)> = main
            .steps
            .iter()
            .map(|s| (s.family.as_str(), s.need_mib, s.age_secs))
            .collect();
        assert_eq!(steps, vec![("ceilings", big, 900), ("receipt", small, 10)]);
        assert_eq!(main.floor_mib, big - MISPAIR_SLACK_MIB);
        // A pull-request runner may be handed the main job too.
        let pr = &all[&(Class::Light, Scope::Pr)];
        assert_eq!(pr.floor_mib, main.floor_mib);
        assert_eq!(pr.steps.len(), 1);
        // Under a limit below its need, the large job can use only the
        // limit (it never peaked over it), and the floor follows.
        let limited = fits(Some(3000));
        assert_eq!(
            limited[&(Class::Light, Scope::Main)].floor_mib,
            3000 - MISPAIR_SLACK_MIB
        );
        // Nothing queued: no steps.
        assert!(mint_fits(&p, &classes, |_| None, []).is_empty());
    }

    #[test]
    fn a_runner_is_minted_at_the_most_a_queued_job_needs() {
        let classes = Classes::default();
        let mut samples: Vec<JobSample> =
            (0..10).map(|_| sample("a", Class::Medium, 800)).collect();
        samples.extend((0..10).map(|_| sample("b", Class::Medium, 2000)));
        samples.extend((0..10).map(|_| sample("c", Class::Light, 100)));
        let p = learn(&samples);
        let mint = |queued: &[(Class, Scope, &str)]| {
            mint_mem(
                &p,
                &classes,
                queued
                    .iter()
                    .map(|&(class, scope, name)| (scope, job(name, class))),
            )
        };
        let (main, pr) = (Scope::Main, Scope::Pr);
        // The largest of the queued main jobs of the class, each class alone.
        // A pull-request runner carries the main label too, so it is sized
        // for the same jobs.
        assert_eq!(
            mint(&[
                (Class::Medium, main, "a"),
                (Class::Medium, main, "b"),
                (Class::Light, main, "c")
            ]),
            MintMem::from([
                ((Class::Medium, main), 2560),
                ((Class::Medium, pr), 2560),
                ((Class::Light, main), 512),
                ((Class::Light, pr), 512),
            ])
        );
        // One unknown job among them: a new runner may take it, so the
        // class size.
        assert_eq!(
            mint(&[(Class::Medium, main, "a"), (Class::Medium, main, "new")]),
            MintMem::new()
        );
        // Nothing queued (a warm runner): the class size.
        assert_eq!(mint(&[]), MintMem::new());
    }

    /// A queued job known to need more than its class: a runner that may be
    /// handed it holds that from the start, not the class size until the
    /// queen learns which job it took.
    #[test]
    fn a_runner_that_may_take_a_job_over_its_class_is_minted_at_that_size() {
        let classes = Classes::default();
        let heavy = classes.heavy.mem_mib;
        let mut samples: Vec<JobSample> = (0..10)
            .map(|_| sample("small", Class::Heavy, 3000))
            .collect();
        samples.extend((0..10).map(|_| sample("sweep", Class::Heavy, heavy + 1686)));
        let p = learn(&samples);
        let big = p.reserve_for(job("sweep", Class::Heavy)).unwrap();
        assert!(big > heavy);
        let (main, pr, deploy) = (Scope::Main, Scope::Pr, Scope::Deploy);
        let queued = [
            (main, job("small", Class::Heavy)),
            (main, job("sweep", Class::Heavy)),
            (deploy, job("small", Class::Heavy)),
        ];
        // Main and pull-request runners may take the sweep; a deploy runner
        // cannot, and takes the small job's size.
        assert_eq!(
            mint_mem(&p, &classes, queued),
            MintMem::from([
                ((Class::Heavy, deploy), 3776),
                ((Class::Heavy, main), big),
                ((Class::Heavy, pr), big),
            ])
        );
        // Beside a job nothing is known about it is still the larger need.
        let queued = [
            (main, job("new", Class::Heavy)),
            (main, job("sweep", Class::Heavy)),
        ];
        assert_eq!(
            mint_mem(&p, &classes, queued).get(&(Class::Heavy, main)),
            Some(&big)
        );
    }

    #[test]
    fn a_runner_is_sized_only_by_the_jobs_its_labels_let_it_take() {
        let classes = Classes::default();
        let mut samples: Vec<JobSample> =
            (0..10).map(|_| sample("a", Class::Medium, 800)).collect();
        samples.extend((0..10).map(|_| sample("b", Class::Medium, 2000)));
        let p = learn(&samples);
        let (main, pr, deploy) = (Scope::Main, Scope::Pr, Scope::Deploy);
        let mint = |queued: &[(Scope, &str)]| {
            mint_mem(
                &p,
                &classes,
                queued
                    .iter()
                    .map(|&(scope, name)| (scope, job(name, Class::Medium))),
            )
        };
        // Only pull-request jobs are queued. A main runner (the warm floor)
        // cannot take them, so it is minted at the class size; so is a
        // deploy runner.
        assert_eq!(
            mint(&[(pr, "a")]),
            MintMem::from([((Class::Medium, pr), 1024)])
        );
        // A pull-request runner may take the larger main job as well.
        assert_eq!(
            mint(&[(pr, "a"), (main, "b")]),
            MintMem::from([((Class::Medium, main), 2560), ((Class::Medium, pr), 2560)])
        );
        // An unknown main job keeps both at the class size; an unknown
        // pull-request job only the pull-request runner.
        assert_eq!(mint(&[(pr, "a"), (main, "new")]), MintMem::new());
        assert_eq!(
            mint(&[(pr, "new"), (main, "a")]),
            MintMem::from([((Class::Medium, main), 1024)])
        );
        // Deploy runners take deploy jobs only.
        assert_eq!(
            mint(&[(deploy, "a"), (main, "b")]),
            MintMem::from([
                ((Class::Medium, deploy), 1024),
                ((Class::Medium, main), 2560),
                ((Class::Medium, pr), 2560),
            ])
        );
    }

    #[test]
    fn a_queued_job_that_was_oom_killed_mints_at_the_class_size() {
        let classes = Classes::default();
        let mut samples: Vec<JobSample> =
            (0..10).map(|_| sample("a", Class::Medium, 800)).collect();
        samples.extend((0..10).map(|_| sample("b", Class::Medium, 800)));
        let main = Scope::Main;
        let queued = [
            (main, job("a", Class::Medium)),
            (main, job("b", Class::Medium)),
        ];
        assert_eq!(
            mint_mem(&learn(&samples), &classes, queued).get(&(Class::Medium, main)),
            Some(&1024)
        );
        samples.push(oom("b", Class::Medium, 900));
        let p = learn(&samples);
        // The retry is queued: a runner minted for it holds the class size,
        // and so does the lease once it runs the job.
        assert_eq!(mint_mem(&p, &classes, queued), MintMem::new());
        let medium = classes.medium.mem_mib;
        let cap = (Some(medium * 2), None);
        assert_eq!(
            bound_reserve(&p, medium, cap, job("b", Class::Medium)),
            None
        );
        assert_eq!(p.job(job("b", Class::Medium)).unwrap().oom_kills, 1);
    }

    #[test]
    fn usage_compares_reserved_and_used_memory_time_over_the_last_day() {
        let classes = Classes::default();
        let now = 10 * USAGE_WINDOW_SECS;
        let recent = JobSample {
            reserve_mib: Some(1024),
            finished_at: now - 60,
            ..sample("a", Class::Medium, 800)
        };
        let unlearned = JobSample {
            oom_killed: true,
            finished_at: now - 120,
            ..sample("b", Class::Medium, 3000)
        };
        let old = JobSample {
            finished_at: now - USAGE_WINDOW_SECS - 1,
            ..sample("a", Class::Medium, 800)
        };
        let p = build_job_memory(
            &[recent, unlearned, old],
            &classes,
            &JobMemorySettings::default(),
            now,
        );
        let medium = classes.medium.mem_mib;
        assert_eq!(
            p.usage,
            vec![ClassUsage {
                class: Class::Medium,
                leases: 2,
                learned_leases: 1,
                oom_kills: 1,
                reserved_mib_secs: (1024 + medium) * 100,
                class_mib_secs: 2 * medium * 100,
                used_mib_secs: (800 + 3000) * 100,
            }]
        );
    }

    #[test]
    fn settings_are_validated() {
        let ok = JobMemorySettings::default();
        assert!(ok.validate().is_ok());
        assert!(ok.enabled && !ok.dry_run && ok.applies());
        for bad in [
            JobMemorySettings {
                min_samples: 0,
                ..ok.clone()
            },
            JobMemorySettings {
                percentile: 101,
                ..ok.clone()
            },
            JobMemorySettings {
                margin_pct: 99,
                ..ok.clone()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        let dry = JobMemorySettings {
            dry_run: true,
            ..ok
        };
        assert!(!dry.applies());
    }
}
