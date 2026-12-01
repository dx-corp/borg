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
//! is its repository and GitHub job name, the identity the queue poll gives a
//! queued job. Its reservation is a high percentile of its peak memory
//! (`percentile`, 95) times a margin (`margin_pct`, 125), at least
//! `floor_mib`, once it has `min_samples` finished leases in `window_days`.
//! A lease that was OOM-killed says the job needed more than it was seen to
//! use: the job then reserves at least its class size, and `oom_factor_pct`
//! of the killed lease's peak.
//!
//! GitHub, not the queen, chooses which queued job a new runner takes, so a
//! reservation is applied in two steps:
//!
//! 1. **At mint** a runner reserves the most any queued job it could take is
//!    known to need ([`mint_mem`]), and never more than the class size. A
//!    queued job nothing is known about keeps the whole class size, and so
//!    does a warm runner minted with nothing queued that it could take.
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
//! `enabled = false` restores class-sized reservations. `dry_run = true`
//! learns and reports ([`JobMemoryView`]) without changing a reservation.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::allocator::MintMem;
use crate::classes::{Class, Classes, Scope};

/// Reservations are rounded up to this, MiB, so a percentile that drifts by
/// a few MiB between refreshes does not rewrite every lease.
const ROUND_MIB: u64 = 64;
/// The trailing window of finished leases the usage report covers.
pub(crate) const USAGE_WINDOW_SECS: i64 = 86_400;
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

/// One finished lease whose job is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSample {
    pub repo: String,
    pub job_name: String,
    pub class: Class,
    /// The most memory the job held, MiB; `None` when not measured.
    pub peak_rss_mib: Option<u64>,
    pub oom_killed: bool,
    /// What the lease reserved when it ended, if not its class size.
    pub reserve_mib: Option<u64>,
    pub duration_secs: u64,
    pub finished_at: i64,
}

/// What one job is known to need.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobMemory {
    pub repo: String,
    pub job_name: String,
    /// The class of the job's newest lease.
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

/// Every job with a learned reservation, by repository and job name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobMemoryProfiles {
    jobs: BTreeMap<(String, String), JobMemory>,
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
fn percentile(sorted: &[u64], pct: u32) -> u64 {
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
        oom_kills: u32,
        /// The most an OOM-killed lease says the job needs.
        oom_need: u64,
        newest: (i64, Class),
    }
    let mut by: BTreeMap<(&str, &str), Acc> = BTreeMap::new();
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
                .saturating_add(sample.peak_rss_mib.unwrap_or(0).saturating_mul(secs));
        }
        let acc = by
            .entry((sample.repo.as_str(), sample.job_name.as_str()))
            .or_insert(Acc {
                peaks: Vec::new(),
                oom_kills: 0,
                oom_need: 0,
                newest: (sample.finished_at, sample.class),
            });
        if sample.finished_at > acc.newest.0 {
            acc.newest = (sample.finished_at, sample.class);
        }
        if let Some(peak) = sample.peak_rss_mib {
            acc.peaks.push(peak);
        }
        if sample.oom_killed {
            acc.oom_kills += 1;
            let need = scaled(sample.peak_rss_mib.unwrap_or(0), s.oom_factor_pct).max(class_mem);
            acc.oom_need = acc.oom_need.max(need);
        }
    }
    let min = usize::try_from(s.min_samples).unwrap_or(usize::MAX);
    let mut jobs = BTreeMap::new();
    for ((repo, job_name), mut acc) in by {
        acc.peaks.sort_unstable();
        let learned = (acc.peaks.len() >= min)
            .then(|| scaled(percentile(&acc.peaks, s.percentile), s.margin_pct).max(s.floor_mib));
        // An OOM kill counts whatever the sample count: the job is known to
        // need at least its class.
        let reserve = match (learned, acc.oom_kills > 0) {
            (None, false) => continue,
            (learned, _) => learned.unwrap_or(0).max(acc.oom_need),
        };
        let class = acc.newest.1;
        jobs.insert(
            (repo.to_owned(), job_name.to_owned()),
            JobMemory {
                repo: repo.to_owned(),
                job_name: job_name.to_owned(),
                class,
                samples: u32::try_from(acc.peaks.len()).unwrap_or(u32::MAX),
                peak_pctl_mib: if acc.peaks.is_empty() {
                    0
                } else {
                    percentile(&acc.peaks, s.percentile)
                },
                peak_max_mib: acc.peaks.last().copied().unwrap_or(0),
                oom_kills: acc.oom_kills,
                reserve_mib: rounded(reserve),
                class_mem_mib: classes.spec(class).mem_mib,
            },
        );
    }
    JobMemoryProfiles {
        jobs,
        usage: usage.into_values().collect(),
    }
}

impl JobMemoryProfiles {
    /// What a lease running `job_name` of `repo` reserves, MiB; `None` when
    /// nothing is known about the job (it keeps its class size).
    pub fn reserve_for(&self, repo: &str, job_name: &str) -> Option<u64> {
        self.job(repo, job_name).map(|j| j.reserve_mib)
    }

    /// What is known about `job_name` of `repo`.
    pub fn job(&self, repo: &str, job_name: &str) -> Option<&JobMemory> {
        // Stored names went through the telemetry cleaner; ask the same way.
        let name = crate::telemetry::clean_name(job_name);
        self.jobs.get(&(repo.to_owned(), name))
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
            gap(b)
                .cmp(&gap(a))
                .then_with(|| (&a.repo, &a.job_name).cmp(&(&b.repo, &b.job_name)))
        });
        jobs.truncate(JOBS_SHOWN);
        jobs
    }
}

/// What a runner minted now reserves, per class and scope: the most any
/// queued job it could take is known to need, where that is under the class
/// size. `queued` is each queued job's class, scope, repository and name.
///
/// A runner takes only jobs whose labels it carries: a deploy runner deploy
/// jobs, a main runner main jobs, and a pull-request runner pull-request jobs
/// and, on a shared drone, main jobs too (it carries the bare label). A key
/// with no such job queued (a warm runner), or with one nothing is known
/// about, is absent: the class size.
pub fn mint_mem<'a>(
    profiles: &JobMemoryProfiles,
    classes: &Classes,
    queued: impl IntoIterator<Item = (Class, Scope, &'a str, &'a str)>,
) -> MintMem {
    // Per queued (class, scope): the most its jobs need, or `None` once one
    // of them needs the whole class size.
    let mut most: BTreeMap<(Class, Scope), Option<u64>> = BTreeMap::new();
    for (class, scope, repo, job_name) in queued {
        let class_mem = classes.spec(class).mem_mib;
        let need = profiles
            .reserve_for(repo, job_name)
            .filter(|&mib| mib < class_mem);
        let entry = most.entry((class, scope)).or_insert(Some(0));
        *entry = match (*entry, need) {
            (Some(most), Some(need)) => Some(most.max(need)),
            _ => None,
        };
    }
    let mut mint = MintMem::new();
    for class in Class::ALL {
        for scope in Scope::ALL {
            let takes: &[Scope] = match scope {
                Scope::Deploy => &[Scope::Deploy],
                Scope::Main => &[Scope::Main],
                Scope::Pr => &[Scope::Pr, Scope::Main],
            };
            let mut queued = takes.iter().filter_map(|s| most.get(&(class, *s)));
            let Some(&first) = queued.next() else {
                continue;
            };
            let all = queued.fold(first, |a, &b| Some(a?.max(b?)));
            if let Some(mib) = all.filter(|&m| m > 0) {
                mint.insert((class, scope), mib);
            }
        }
    }
    mint
}

/// What a lease reserves once GitHub reports `job` (repository and name)
/// running on it: the job's learned reservation, or `None` for its class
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
    (repo, job_name): (&str, &str),
) -> Option<u64> {
    let job = profiles.job(repo, job_name)?;
    let cap = limit_mib.map_or(u64::MAX, |limit| limit.max(job.peak_max_mib));
    let mib = job
        .reserve_mib
        .min(cap)
        .min(budget_mib.unwrap_or(u64::MAX))
        .max(1);
    (mib != class_mem_mib).then_some(mib)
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

    const REPO: &str = "o/r";

    fn sample(job: &str, class: Class, peak: u64) -> JobSample {
        JobSample {
            repo: REPO.into(),
            job_name: job.into(),
            class,
            peak_rss_mib: Some(peak),
            oom_killed: false,
            reserve_mib: None,
            duration_secs: 100,
            finished_at: 1_000,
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
        // Nineteen runs near 1 GiB and one outlier: p95 is the 19th.
        let mut samples: Vec<JobSample> = (0..19)
            .map(|i| sample("lint", Class::Medium, 1000 + i))
            .collect();
        samples.push(sample("lint", Class::Medium, 9000));
        let p = learn(&samples);
        // 1018 MiB * 1.25 = 1272.5, rounded up to 64 MiB.
        assert_eq!(p.reserve_for(REPO, "lint"), Some(1280));
        assert_eq!(p.reserve_for(REPO, "other"), None);
        assert_eq!(p.reserve_for("o/other", "lint"), None);
    }

    #[test]
    fn too_few_samples_learn_nothing() {
        let samples: Vec<JobSample> = (0..4).map(|_| sample("new", Class::Medium, 500)).collect();
        assert!(learn(&samples).is_empty());
        let mut five = samples.clone();
        five.push(sample("new", Class::Medium, 500));
        // 500 * 1.25 = 625, over the 512 MiB floor.
        assert_eq!(learn(&five).reserve_for(REPO, "new"), Some(640));
    }

    #[test]
    fn a_small_job_reserves_the_floor() {
        let samples: Vec<JobSample> = (0..10).map(|_| sample("tiny", Class::Light, 40)).collect();
        assert_eq!(learn(&samples).reserve_for(REPO, "tiny"), Some(512));
    }

    #[test]
    fn a_job_that_outgrows_its_class_reserves_more_than_the_class() {
        let class = Classes::default().heavy.mem_mib;
        let samples: Vec<JobSample> = (0..10)
            .map(|_| sample("link", Class::Heavy, class + 1000))
            .collect();
        let got = learn(&samples).reserve_for(REPO, "link").unwrap();
        assert!(got > class, "{got} must exceed the class size {class}");
    }

    #[test]
    fn an_oom_kill_reserves_at_least_the_class_and_twice_its_peak() {
        let classes = Classes::default();
        // Learned small, then OOM-killed once at a small peak: the class size.
        let mut samples: Vec<JobSample> =
            (0..10).map(|_| sample("job", Class::Medium, 800)).collect();
        assert_eq!(learn(&samples).reserve_for(REPO, "job"), Some(1024));
        samples.push(oom("job", Class::Medium, 900));
        let p = learn(&samples);
        assert_eq!(p.reserve_for(REPO, "job"), Some(classes.medium.mem_mib));
        // Killed at a peak over half the class: twice the peak.
        samples.push(oom("job", Class::Medium, classes.medium.mem_mib));
        assert_eq!(
            learn(&samples).reserve_for(REPO, "job"),
            Some(2 * classes.medium.mem_mib)
        );
        // One OOM kill is enough, whatever the sample count.
        let p = learn(&[oom("rare", Class::Heavy, 100)]);
        assert_eq!(p.reserve_for(REPO, "rare"), Some(classes.heavy.mem_mib));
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
        assert_eq!(bound_reserve(&p, medium, cap, (REPO, "small")), Some(1024));
        // A job nothing is known about, or one that needs exactly the class
        // size, holds the class size.
        assert_eq!(bound_reserve(&p, medium, cap, (REPO, "unknown")), None);
        assert_eq!(bound_reserve(&p, 1024, cap, (REPO, "small")), None);
        // Never more than its drone holds.
        let small_drone = (Some(limit), Some(heavy));
        assert_eq!(
            bound_reserve(&p, medium, small_drone, (REPO, "huge")),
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
            bound_reserve(&learn(&near), heavy, cap, (REPO, "near")),
            Some(limit)
        );
        // A job seen at twice the limit ran on a drone that enforces none:
        // what it was seen to use is reserved, not the unenforced limit.
        let over: Vec<JobSample> = (0..10)
            .map(|_| sample("over", Class::Heavy, 2 * limit))
            .collect();
        assert_eq!(
            bound_reserve(&learn(&over), heavy, cap, (REPO, "over")),
            Some(2 * limit)
        );
        // With limits off nothing but the drone's budget caps it.
        let got = bound_reserve(&learn(&over), heavy, (None, None), (REPO, "over")).unwrap();
        assert!(got > 2 * limit, "{got}");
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
                    .map(|&(class, scope, job)| (class, scope, REPO, job)),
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
                    .map(|&(scope, job)| (Class::Medium, scope, REPO, job)),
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
            (Class::Medium, main, REPO, "a"),
            (Class::Medium, main, REPO, "b"),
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
        assert_eq!(bound_reserve(&p, medium, cap, (REPO, "b")), None);
        assert_eq!(p.jobs[&(REPO.to_owned(), "b".to_owned())].oom_kills, 1);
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
