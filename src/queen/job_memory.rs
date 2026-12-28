//! Learned per-job memory in the queen's pass: refresh the profiles, size
//! each lease by its job, and work out what a runner minted now reserves.
//! The rules are in [`crate::jobmem`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::{JobFitCursor, Queen, pinned};
use crate::allocator::{ClassIdle, DroneState, JobFitRequest, MintFits, MintMem, ScopeIdle};
use crate::classes::{Class, ClassSpec, Scope, disk_labels_mib, is_resource_label, mem_labels_mib};
use crate::github::{QueuedJob, WorkflowJob};
use crate::jobmem::{
    ClassReserved, JobMemoryProfiles, JobMemoryView, JobRef, QueuedFit, bound_reserve,
    build_job_memory, floored_reserve, mint_fits, mint_mem,
};
use crate::store::{LeaseRow, LeaseStatus};
use crate::telemetry::MAX_REPORT_ROWS;
use crate::units::{Unit, UnitState};

fn job_key(job: &QueuedJob) -> (&str, u64, u64) {
    (&job.repo, job.run_id, job.id)
}

fn fit_identity_is_valid(job: &QueuedJob, classes: &crate::classes::Classes) -> bool {
    !job.repo.is_empty()
        && job.repo.len() <= 256
        && job.run_id <= i64::MAX as u64
        && job.id <= i64::MAX as u64
        && job
            .labels
            .iter()
            .any(|label| classes.parse_label(label).is_some())
}

fn next_queued_job_after<'a>(
    queued: &'a [QueuedJob],
    classes: &crate::classes::Classes,
    cursor: Option<&JobFitCursor>,
) -> Option<&'a QueuedJob> {
    let mut next = None;
    for job in queued {
        if !fit_identity_is_valid(job, classes)
            || cursor.is_some_and(|cursor| job_key(job) <= cursor.key())
        {
            continue;
        }
        if next.is_none_or(|current| job_key(job) < job_key(current)) {
            next = Some(job);
        }
    }
    next
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct JobFitSampleCursor {
    /// The last selected job in the current sweep.
    pub(super) after: Option<JobFitCursor>,
    /// A snapshot bound, so later monotone arrivals cannot extend this sweep.
    pub(super) through: Option<JobFitCursor>,
}

fn job_fit_cursor(job: &QueuedJob) -> JobFitCursor {
    JobFitCursor {
        repo: job.repo.clone(),
        run_id: job.run_id,
        job_id: job.id,
    }
}

fn max_queued_job_fit_cursor(
    queued: &[QueuedJob],
    classes: &crate::classes::Classes,
) -> Option<JobFitCursor> {
    queued
        .iter()
        .filter(|job| fit_identity_is_valid(job, classes))
        .max_by_key(|job| job_key(job))
        .map(job_fit_cursor)
}

/// Select by stable identity within a bounded sweep. The high-water mark keeps
/// monotone arrivals from extending a sweep forever and starving older jobs.
pub(super) fn next_job_fit_cursor(
    queued: &[QueuedJob],
    classes: &crate::classes::Classes,
    cursor: &mut JobFitSampleCursor,
) -> Option<JobFitCursor> {
    if cursor.through.is_none() {
        cursor.through = max_queued_job_fit_cursor(queued, classes);
    }

    let in_sweep = |job: &QueuedJob, through: Option<&JobFitCursor>| {
        through.is_none_or(|through| job_key(job) <= through.key())
    };
    let next = next_queued_job_after(queued, classes, cursor.after.as_ref())
        .filter(|job| in_sweep(job, cursor.through.as_ref()));
    let next = next.or_else(|| {
        cursor.after = None;
        cursor.through = max_queued_job_fit_cursor(queued, classes);
        next_queued_job_after(queued, classes, None)
            .filter(|job| in_sweep(job, cursor.through.as_ref()))
    })?;

    let selected = job_fit_cursor(next);
    cursor.after = Some(selected.clone());
    Some(selected)
}

/// What the runners minted in one pass are sized by.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct MintSizes {
    /// What a runner minted now reserves, where not its class size.
    pub(super) mint: MintMem,
    /// The queued jobs each grant is sized for; see [`crate::allocator::MintFit`].
    pub(super) fit: MintFits,
}

/// What one pass learned about job memory.
///
/// GitHub hands a job only to a runner that carries every label it names,
/// and only a runner minted for a `borg-disk-<N>g` or `borg-mem-<N>g` job
/// carries one. So a plain runner is sized by the jobs without such a label;
/// labelled runners also cover plain jobs and jobs asking for a subset of
/// their resource labels.
/// Until 2026-12-21 both were sized by every job: two queued shards labelled
/// `borg-disk-72g`, known to need 61,952 MiB, had every plain heavy
/// pull-request runner sized at 60 GiB, which one shared drone could hold,
/// while 200 smaller heavy jobs queued.
#[derive(Debug, Default)]
pub(super) struct PassMemory {
    plain: MintSizes,
    /// Whether the sizes and the lease reservations are in force.
    applied: bool,
    pub(super) fit_request: Option<JobFitRequest>,
    pub(super) view: JobMemoryView,
}

fn queued_job_fit_request(
    queued: &[QueuedJob],
    classes: &crate::classes::Classes,
    profiles: Option<&JobMemoryProfiles>,
    apply_learned: bool,
    now: i64,
    cursor: Option<&JobFitCursor>,
) -> Option<JobFitRequest> {
    let job = queued
        .iter()
        .find(|job| cursor.is_some_and(|cursor| cursor.matches(job)))?;
    let (class, scope) = job
        .labels
        .iter()
        .find_map(|label| classes.parse_label(label))?;
    let base = *classes.spec(class);
    let job_ref = JobRef {
        repo: &job.repo,
        workflow_id: job.workflow_id,
        job_name: &job.name,
        class,
    };
    let learned = if apply_learned {
        profiles
            .and_then(|profiles| profiles.reserve_for(job_ref))
            .unwrap_or(base.mem_mib)
    } else {
        base.mem_mib
    };
    let label_floor = mem_labels_mib(&job.labels).unwrap_or(base.mem_mib);
    let age = now.saturating_sub(job.created_at.unix_timestamp());
    Some(JobFitRequest {
        repo: job.repo.clone(),
        run_id: job.run_id,
        job_id: job.id,
        class,
        scope,
        requested: ClassSpec {
            mem_mib: learned.max(base.mem_mib).max(label_floor),
            ..base
        },
        requested_disk_mib: disk_labels_mib(&job.labels),
        age_secs: u64::try_from(age).unwrap_or(0),
    })
}

impl PassMemory {
    /// The mint sizes this pass places by: empty unless applied.
    pub(super) fn applied_mint(&self) -> MintMem {
        if self.applied {
            self.plain.mint.clone()
        } else {
            MintMem::new()
        }
    }

    /// The queued jobs this pass sizes grants for: empty unless applied.
    pub(super) fn applied_fit(&self) -> MintFits {
        if self.applied {
            self.plain.fit.clone()
        } else {
            MintFits::new()
        }
    }
}

/// Idle slots as the burst rule weighs them against unmet work. Runners are
/// minted at their learned size, so `idle` counts room by it; a queued work
/// unit is placed at its class size and fits none of the room that only a
/// learned-size runner would. For a class with units queued the slots are
/// counted at the class size (`class_sized`), so the rule never deducts a
/// unit that has nowhere to run and delays the drone it needs.
pub(super) fn burst_idle(
    idle: &[ClassIdle],
    class_sized: impl FnOnce() -> Vec<ClassIdle>,
    queued_units: &[Unit],
) -> Vec<ClassIdle> {
    let waits = |class: Class| {
        queued_units
            .iter()
            .any(|u| u.class == class && u.state == UnitState::Queued && !u.awaiting_bundle)
    };
    if !Class::ALL.into_iter().any(waits) {
        return idle.to_vec();
    }
    let class_sized = class_sized();
    idle.iter()
        .map(|i| {
            class_sized
                .iter()
                .find(|c| c.class == i.class && waits(i.class))
                .map_or(*i, |c| ClassIdle {
                    class: i.class,
                    idle_slots: i.idle_slots.min(c.idle_slots),
                })
        })
        .collect()
}

/// Scope-specific idle room follows the same class-sizing rule as
/// [`burst_idle`], so unit capacity and runner capacity stay comparable.
pub(super) fn burst_scope_idle(
    idle: &[ScopeIdle],
    class_sized: impl FnOnce() -> Vec<ScopeIdle>,
    queued_units: &[Unit],
) -> Vec<ScopeIdle> {
    let waits = |class: Class| {
        queued_units
            .iter()
            .any(|u| u.class == class && u.state == UnitState::Queued && !u.awaiting_bundle)
    };
    if !Class::ALL.into_iter().any(waits) {
        return idle.to_vec();
    }
    let class_sized = class_sized();
    idle.iter()
        .map(|i| {
            class_sized
                .iter()
                .find(|c| c.class == i.class && c.scope == i.scope && waits(i.class))
                .map_or(*i, |c| ScopeIdle {
                    class: i.class,
                    scope: i.scope,
                    idle_slots: i.idle_slots.min(c.idle_slots),
                })
        })
        .collect()
}

/// Whether `job` ran on `lease`'s runner: both runner coordinates, as
/// telemetry collection matches them.
fn ran_on(job: &WorkflowJob, lease: &LeaseRow) -> bool {
    job.runner_id == Some(lease.runner_id)
        && job.runner_name.as_deref() == Some(lease.runner_name.as_str())
}

/// Runs are remembered this long after they were last listed active.
const RUN_MEMORY_SECS: i64 = 2 * 3600;
/// Most extra GitHub listings one pass spends on finding killed leases' jobs.
const RESOLVE_LOOKUPS: usize = 4;

/// One run as the queue poll has listed it.
#[derive(Debug, Clone, Copy)]
struct RunSeen {
    first_seen: i64,
    last_seen: i64,
    workflow_id: Option<u64>,
    /// The highest attempt its jobs were listed with.
    attempt: u64,
    /// Whether the newest poll listed it.
    listed: bool,
}

/// The runs the queue poll listed lately, by repository and run id: where an
/// OOM-killed lease's job is looked for once the poll no longer shows it.
#[derive(Debug, Default)]
pub(super) struct RunsSeen {
    runs: BTreeMap<(String, u64), RunSeen>,
    /// Lease, repository and run already looked up.
    checked: BTreeSet<(String, String, u64)>,
}

impl RunsSeen {
    fn note(&mut self, now: i64, observed: &[(&str, WorkflowJob)]) {
        for seen in self.runs.values_mut() {
            seen.listed = false;
        }
        for (repo, job) in observed {
            let seen = self
                .runs
                .entry(((*repo).to_owned(), job.run_id))
                .or_insert(RunSeen {
                    first_seen: now,
                    last_seen: now,
                    workflow_id: job.workflow_id,
                    attempt: 1,
                    listed: true,
                });
            seen.last_seen = now;
            seen.listed = true;
            seen.workflow_id = job.workflow_id.or(seen.workflow_id);
            seen.attempt = seen.attempt.max(job.run_attempt.unwrap_or(1));
        }
        self.runs
            .retain(|_, seen| now - seen.last_seen <= RUN_MEMORY_SECS);
        let runs = &self.runs;
        self.checked
            .retain(|(_, repo, run)| runs.contains_key(&(repo.clone(), *run)));
    }

    /// The runs worth one listing each to find the job of a lease that ran
    /// from `created` to `finished`, nearest first, not yet looked up for
    /// it. The poll's own listing already shows the latest attempt's jobs of
    /// every active run, so only two kinds can hide the job: a run that
    /// stopped being listed about when the lease ended (it ended with the
    /// job), and a run that was re-run (the attempt that ran the job is no
    /// longer the latest). `slack` is how far apart two polls can be.
    fn candidates(
        &self,
        lease: &str,
        (created, finished): (i64, i64),
        slack: i64,
    ) -> Vec<(String, u64, Option<u64>)> {
        let mut out: Vec<(i64, &(String, u64), Option<u64>)> = self
            .runs
            .iter()
            .filter(|(_, seen)| seen.first_seen <= finished + slack)
            .filter(|(_, seen)| {
                let ended_with_the_lease =
                    !seen.listed && (created - slack..=finished + slack).contains(&seen.last_seen);
                ended_with_the_lease || (seen.listed && seen.attempt > 1)
            })
            .filter(|((repo, run), _)| {
                !self
                    .checked
                    .contains(&(lease.to_owned(), repo.clone(), *run))
            })
            .map(|(key, seen)| ((seen.last_seen - finished).abs(), key, seen.workflow_id))
            .collect();
        out.sort();
        out.into_iter()
            .map(|(_, (repo, run), workflow)| (repo.clone(), *run, workflow))
            .collect()
    }
}

impl Queen {
    /// Record on each lease the job GitHub lists on its runner, with its
    /// workflow: the identity job memory learns by. Active leases are read
    /// from `active`; OOM-killed leases with no job yet are looked up too,
    /// since the drone's result names no job and telemetry is collected
    /// after placement, so a job that started and was killed between two
    /// passes would otherwise teach nothing before its retry is sized. Only
    /// this pass's listing is read here: no extra GitHub call. A killed
    /// lease whose job the listing no longer shows is found later, by
    /// [`Self::resolve_killed_jobs`]; until then its class is held at class
    /// size ([`JobMemoryProfiles`]).
    async fn record_jobs(
        &self,
        now: i64,
        since: i64,
        active: &[LeaseRow],
        observed: &[(&str, WorkflowJob)],
    ) {
        self.runs_seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .note(now, observed);
        let killed = match self.store.unidentified_oom_leases(since).await {
            Ok(killed) => killed,
            Err(e) => {
                tracing::warn!("reading OOM-killed leases without a job failed: {e}");
                Vec::new()
            }
        };
        for lease in active.iter().chain(killed.iter().map(|(lease, _)| lease)) {
            // Both runner coordinates, as telemetry collection matches them.
            let Some((repo, job)) = observed.iter().find(|(_, j)| ran_on(j, lease)) else {
                continue;
            };
            self.record_job(lease, repo, job).await;
        }
    }

    async fn record_job(&self, lease: &LeaseRow, repo: &str, job: &WorkflowJob) {
        let workflow = (job.workflow_id, job.workflow_name.as_deref());
        if let Err(e) = self
            .store
            .set_lease_job(&lease.id, repo, workflow, &job.name)
            .await
        {
            tracing::warn!("recording the job of lease {} failed: {e}", lease.id);
        }
    }

    /// Find the job of each OOM-killed lease the queue poll never showed on
    /// its runner. The poll lists active runs and their latest attempt, so a
    /// job that started, was killed and ended its run between two polls is
    /// never listed, and after a re-run the failed attempt is gone from the
    /// listing too. Until its job is known the kill holds its whole class at
    /// class size, which is safe and costly; this ends the hold. It lists
    /// every attempt's jobs of the few runs that can hide the job
    /// ([`RunsSeen::candidates`]), at most [`RESOLVE_LOOKUPS`] a pass, and
    /// runs after placement with the other optional GitHub reads.
    pub(super) async fn resolve_killed_jobs(&self, now: i64) {
        let settings = &self.cfg.job_memory;
        if !settings.enabled {
            return;
        }
        let since = now.saturating_sub(i64::from(settings.window_days) * 86_400);
        let Ok(killed) = self.store.unidentified_oom_leases(since).await else {
            return;
        };
        let slack = i64::try_from(self.cfg.poll_interval_secs)
            .unwrap_or(i64::MAX)
            .saturating_mul(2);
        let mut lookups = 0;
        for (lease, finished) in killed {
            let candidates = self
                .runs_seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .candidates(&lease.id, (lease.created_at, finished), slack);
            for (repo, run, workflow) in candidates {
                if lookups >= RESOLVE_LOOKUPS {
                    return;
                }
                lookups += 1;
                let listed = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    self.github.run_jobs_all(&repo, run, workflow),
                )
                .await;
                let jobs = match listed {
                    Ok(Ok(jobs)) => jobs,
                    // Unreadable now: left unchecked, so it is tried again.
                    Ok(Err(e)) => {
                        tracing::warn!(
                            "listing run {repo}#{run} for lease {} failed: {e}",
                            lease.id
                        );
                        continue;
                    }
                    Err(_) => continue,
                };
                self.runs_seen
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .checked
                    .insert((lease.id.clone(), repo.clone(), run));
                if let Some(job) = jobs.iter().find(|j| ran_on(j, &lease)) {
                    tracing::info!(
                        "OOM-killed lease {} ran {repo} job {:?} of run {run}",
                        lease.id,
                        job.name
                    );
                    self.record_job(&lease, &repo, job).await;
                    break;
                }
            }
        }
    }

    /// Learned per-job memory, recomputed from finished leases at most every
    /// `job_memory.refresh_secs`, and at once when the OOM kills teach
    /// something new: one is recorded, or gains its job. `None` when off.
    async fn job_memory(
        &self,
        now: i64,
        active: &[LeaseRow],
        observed: &[(&str, WorkflowJob)],
    ) -> Option<Arc<JobMemoryProfiles>> {
        let settings = &self.cfg.job_memory;
        if !settings.enabled {
            return None;
        }
        let since = now.saturating_sub(i64::from(settings.window_days) * 86_400);
        self.record_jobs(now, since, active, observed).await;
        let refresh = i64::try_from(settings.refresh_secs).unwrap_or(i64::MAX);
        let cached = self
            .job_memory_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        // An unreadable count keeps the cached profiles until they age out.
        let kills = match self.store.oom_evidence(since).await {
            Ok(kills) => kills,
            Err(e) => {
                tracing::warn!("counting OOM kills failed: {e}");
                cached.as_ref().map_or(0, |(_, kills, _)| *kills)
            }
        };
        if let Some((at, learned_kills, profiles)) = &cached
            && (0..refresh).contains(&(now - at))
            && *learned_kills == kills
        {
            return Some(Arc::clone(profiles));
        }
        match self.store.job_memory_samples(since, MAX_REPORT_ROWS).await {
            Ok(samples) => {
                let profiles =
                    Arc::new(build_job_memory(&samples, &self.cfg.classes, settings, now));
                *self
                    .job_memory_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((now, kills, Arc::clone(&profiles)));
                Some(profiles)
            }
            Err(e) => {
                tracing::warn!("job memory refresh failed: {e}");
                cached.map(|(_, _, p)| p)
            }
        }
    }

    /// Learn from the next pass on: a lease was OOM-killed, and the retry of
    /// its job must not be sized by what was learned before the kill.
    pub(crate) fn forget_job_memory(&self) {
        *self
            .job_memory_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    /// The memory limit a lease of `class` is granted, MiB, if limits are on.
    fn limit_mib(&self, class: Class) -> Option<u64> {
        let class_mem = self.cfg.classes.spec(class).mem_mib;
        self.cfg
            .lease_memory
            .as_ref()
            .map(|m| m.limit(class_mem).max_bytes >> 20)
    }

    /// Make `lease` reserve `wanted` (its class size for `None`), in the
    /// store and in the row, if it does not already.
    async fn reserve(&self, lease: &mut LeaseRow, wanted: Option<u64>, job: Option<JobRef<'_>>) {
        if wanted == lease.reserve_mib {
            return;
        }
        match self.store.set_lease_reserve(&lease.id, wanted).await {
            Ok(true) => {
                tracing::info!(
                    "lease {} ({} on {}) reserves {} MiB{}",
                    lease.id,
                    lease.class,
                    lease.drone,
                    wanted.unwrap_or(self.cfg.classes.spec(lease.class).mem_mib),
                    job.map_or(String::new(), |j| format!(
                        " for {} job {:?} of workflow {}",
                        j.repo,
                        j.job_name,
                        j.workflow_id.map_or("?".to_owned(), |id| id.to_string())
                    )),
                );
                lease.reserve_mib = wanted;
            }
            // The lease ended since it was read.
            Ok(false) => {}
            Err(e) => tracing::warn!("sizing lease {} failed: {e}", lease.id),
        }
    }

    /// Size every active lease by its job and say what a runner minted now
    /// reserves:
    ///
    /// - a lease whose job GitHub reports in progress on its runner reserves
    ///   what that job is known to need (its class size if nothing is known);
    /// - a pending lease with no job yet keeps what it was minted at, the
    ///   need of the queued job it was sized for, but never under the floor
    ///   of its class and scope ([`crate::allocator::MintFit::floor_mib`])
    ///   nor over what a runner of them minted now would cover; with no job
    ///   of its own key queued it reserves what such a runner would;
    /// - a standby, and a busy lease whose job is not in the listing, keep
    ///   what they hold.
    ///
    /// A `borg-mem-<N>g` label on the job, or on the runner until its job is
    /// known, is the least the lease reserves.
    ///
    /// Changes are written to the store and to `active`. In dry-run nothing
    /// is written and the view reports what would be reserved.
    pub(super) async fn size_leases(
        &self,
        now: i64,
        active: &mut Vec<LeaseRow>,
        observed: &[(&str, WorkflowJob)],
        (queued, fit_cursor): (&[QueuedJob], Option<&JobFitCursor>),
        drones: &[DroneState],
        groups: &mut BTreeMap<pinned::PinKey, pinned::PinnedGroup>,
    ) -> Result<PassMemory, crate::store::StoreError> {
        let settings = &self.cfg.job_memory;
        // Bind observed jobs against the original runners before dropping any
        // that finished during GitHub polling. Size the refreshed set only.
        let profiles = self.job_memory(now, active, observed).await;
        self.refresh_for_placement(active).await?;
        let Some(profiles) = profiles else {
            // Off: a lease sized while it was on goes back to its class, or
            // to the memory its labels declare when that is more.
            for lease in active.iter_mut() {
                let class_mem = self.cfg.classes.spec(lease.class).mem_mib;
                let held = floored_reserve(None, class_mem, mem_labels_mib(&lease.labels));
                self.reserve(lease, held, None).await;
            }
            return Ok(PassMemory {
                fit_request: queued_job_fit_request(
                    queued,
                    &self.cfg.classes,
                    None,
                    false,
                    now,
                    fit_cursor,
                ),
                ..PassMemory::default()
            });
        };
        let classes = &self.cfg.classes;
        let applied = settings.applies();
        let fit_request =
            queued_job_fit_request(queued, classes, Some(&profiles), applied, now, fit_cursor);
        let resources = |labels: &[String]| -> BTreeSet<String> {
            labels
                .iter()
                .filter(|l| is_resource_label(l))
                .map(|l| l.to_ascii_lowercase())
                .collect()
        };
        let queued: Vec<_> = queued
            .iter()
            .filter_map(|j| {
                let (class, scope) = j.labels.iter().find_map(|l| classes.parse_label(l))?;
                let job = JobRef {
                    repo: &j.repo,
                    workflow_id: j.workflow_id,
                    job_name: &j.name,
                    class,
                };
                let age = now.saturating_sub(j.created_at.unix_timestamp());
                let age_secs = u64::try_from(age).unwrap_or(0);
                let fit = QueuedFit {
                    scope,
                    job,
                    age_secs,
                };
                Some((resources(&j.labels), fit))
            })
            .collect();
        let sizes = |carried: &BTreeSet<String>| {
            let takes = || {
                queued
                    .iter()
                    .filter(|(required, _)| required.is_subset(carried))
                    .map(|&(_, q)| q)
            };
            MintSizes {
                mint: mint_mem(&profiles, classes, takes().map(|q| (q.scope, q.job))),
                fit: mint_fits(&profiles, classes, |class| self.limit_mib(class), takes()),
            }
        };
        let plain = sizes(&BTreeSet::new());
        // Compute both cover and fit once per distinct resource set, including
        // pending runners whose original group may have left the queue.
        let mut labelled = BTreeMap::new();
        if settings.applies() {
            // Class aliases also ride on grants. Conservatively include any
            // that double as resource labels before excluding queued jobs.
            let aliases: BTreeSet<_> = classes
                .aliases
                .keys()
                .filter(|l| is_resource_label(l))
                .map(|l| l.to_ascii_lowercase())
                .collect();
            pinned::size_labelled(groups, |mut carried| {
                carried.extend(aliases.iter().cloned());
                labelled.entry(carried).or_insert_with_key(sizes).clone()
            });
        }
        // Per runner, the job in progress on it: repository, workflow, name,
        // and the job's own labels when GitHub reports them.
        type OnRunner<'a> = (&'a str, Option<u64>, &'a str, Option<&'a [String]>);
        let running: HashMap<&str, OnRunner<'_>> = observed
            .iter()
            .filter(|(_, j)| j.status == "in_progress")
            .filter_map(|(repo, j)| {
                let job = (*repo, j.workflow_id, j.name.as_str(), j.labels.as_deref());
                Some((j.runner_name.as_deref()?, job))
            })
            .collect();
        let budgets: HashMap<&str, u64> =
            drones.iter().map(|d| (d.id.as_str(), d.mem_mib)).collect();
        let mut by_class: BTreeMap<Class, ClassReserved> = BTreeMap::new();
        for lease in active.iter_mut() {
            let class_mem = classes.spec(lease.class).mem_mib;
            // The lease's class is the job's: its runner carries that label.
            let on_runner = running.get(lease.runner_name.as_str());
            let job = on_runner.map(|&(repo, workflow_id, job_name, _)| JobRef {
                repo,
                workflow_id,
                job_name,
                class: lease.class,
            });
            let wanted = match (job, lease.state) {
                (Some(job), _) => bound_reserve(
                    &profiles,
                    class_mem,
                    (
                        self.limit_mib(lease.class),
                        budgets.get(lease.drone.as_str()).copied(),
                    ),
                    job,
                ),
                (None, LeaseStatus::Pending) => {
                    let key = (lease.class, lease.scope);
                    let carried = resources(&lease.labels);
                    let sizes = if carried.is_empty() {
                        &plain
                    } else {
                        labelled.entry(carried).or_insert_with_key(sizes)
                    };
                    let cover = sizes.mint.get(&key).copied();
                    let pr_only = lease.scope == Scope::Pr
                        && lease
                            .labels
                            .contains(&classes.job_label(lease.class, Scope::Pr))
                        && !lease
                            .labels
                            .iter()
                            .any(|l| matches!(classes.parse_label(l), Some((_, Scope::Main))));
                    match sizes.fit.get(&key) {
                        Some(f) => {
                            let held = lease.reserve_mib.unwrap_or(class_mem);
                            // Main arrivals cannot raise the floor beyond
                            // the largest job this pending runner can take.
                            let floor = if pr_only {
                                f.pr_only_floor()
                            } else {
                                f.floor_mib
                            };
                            let mib = held.max(floor).min(cover.unwrap_or(class_mem));
                            (mib != class_mem).then_some(mib)
                        }
                        // No PR queued: only a runner carrying a main label
                        // can take the main work included in the PR mint.
                        None if pr_only => None,
                        None => cover,
                    }
                }
                (None, _) => lease.reserve_mib,
            };
            // The memory a job's labels declare is the least its lease holds,
            // whatever was learned. GitHub hands a labelled runner to any job
            // whose labels it covers, so once the job is known its own labels
            // count, not the runner's. Until then, or when GitHub does not
            // report them, the runner's do. A busy lease whose job is not in
            // this listing keeps what it holds: it was minted over the floor,
            // or lowered when its job was seen.
            let minted_floor = mem_labels_mib(&lease.labels);
            let floor = match (on_runner, lease.state) {
                (Some((_, _, _, Some(labels))), _) => mem_labels_mib(labels),
                (Some(_), _) | (None, LeaseStatus::Pending) => minted_floor,
                (None, _) => None,
            };
            let wanted = floored_reserve(wanted, class_mem, floor);
            // Dry-run holds class sizes, like off, never under the memory the
            // runner was minted for.
            let held = if applied {
                wanted
            } else {
                floored_reserve(None, class_mem, minted_floor)
            };
            self.reserve(lease, held, job).await;
            let e = by_class.entry(lease.class).or_insert(ClassReserved {
                class: lease.class,
                leases: 0,
                learned_leases: 0,
                class_mib: 0,
                learned_mib: 0,
            });
            e.leases += 1;
            e.learned_leases += u32::from(job.is_some_and(|j| profiles.reserve_for(j).is_some()));
            e.class_mib = e.class_mib.saturating_add(class_mem);
            // Applied: what the lease holds. Dry-run: what it would.
            let reserved = if applied { lease.reserve_mib } else { wanted };
            e.learned_mib = e.learned_mib.saturating_add(reserved.unwrap_or(class_mem));
        }
        Ok(PassMemory {
            view: JobMemoryView::of(
                settings,
                &profiles,
                &plain.mint,
                by_class.into_values().collect(),
            ),
            plain,
            applied,
            fit_request,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued_job(id: u64, label: String) -> QueuedJob {
        QueuedJob {
            listed_at: None,
            id,
            repo: "example-org/app".to_owned(),
            run_id: 700,
            name: format!("job {id}"),
            workflow_id: Some(9),
            labels: vec![label],
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        }
    }

    #[test]
    fn queued_job_fit_request_rotates_one_job_per_pass() {
        let classes = crate::classes::Classes::default();
        let label = classes.job_label(Class::Heavy, crate::classes::Scope::Main);
        let queued = vec![queued_job(81, label.clone()), queued_job(82, label)];

        let mut cursor = JobFitSampleCursor::default();
        let first_cursor = next_job_fit_cursor(&queued, &classes, &mut cursor).unwrap();
        let first =
            queued_job_fit_request(&queued, &classes, None, false, 100, Some(&first_cursor))
                .unwrap();
        let second_cursor = next_job_fit_cursor(&queued, &classes, &mut cursor).unwrap();
        let second =
            queued_job_fit_request(&queued, &classes, None, false, 100, Some(&second_cursor))
                .unwrap();

        assert_eq!((first.job_id, second.job_id), (81, 82));
    }

    #[test]
    fn stable_fit_cursor_covers_persistent_jobs_during_new_run_churn() {
        let classes = crate::classes::Classes::default();
        let label = classes.job_label(Class::Heavy, crate::classes::Scope::Main);
        let persistent: Vec<_> = (1..=12).map(|id| queued_job(id, label.clone())).collect();
        let mut newer = queued_job(13, label);
        newer.run_id = 701;
        let persistent_ids: BTreeSet<_> = persistent.iter().map(|job| job.id).collect();

        let replay = |mut cursor: JobFitSampleCursor, phase: usize| {
            let mut sampled = Vec::with_capacity(54);
            for pass in 0..54 {
                let mut queue = persistent.clone();
                if ((pass + phase) / 6).is_multiple_of(2) {
                    queue.push(newer.clone());
                }
                let selected = next_job_fit_cursor(&queue, &classes, &mut cursor).unwrap();
                sampled.push(selected.job_id);
            }
            sampled
        };

        // Cursor 27 on a stable 12-job queue next selects job 4 (27 % 12).
        // Its stable-identity predecessor is job 3.
        let cursor_27 = JobFitSampleCursor {
            after: Some(JobFitCursor {
                repo: "example-org/app".into(),
                run_id: 700,
                job_id: 3,
            }),
            through: Some(JobFitCursor {
                repo: "example-org/app".into(),
                run_id: 700,
                job_id: 12,
            }),
        };
        let mut next_after_cursor_27 = cursor_27.clone();
        assert_eq!(
            next_job_fit_cursor(&persistent, &classes, &mut next_after_cursor_27)
                .unwrap()
                .job_id,
            4
        );
        let sampled = replay(cursor_27, 0);
        let sampled: BTreeSet<_> = sampled.into_iter().collect();
        assert!(persistent_ids.is_subset(&sampled));

        // Cover the 12 cursor positions across 13 churn phases (156 offsets).
        for offset in 0..156 {
            let cursor = JobFitSampleCursor {
                after: Some(JobFitCursor {
                    repo: "example-org/app".into(),
                    run_id: 700,
                    job_id: u64::try_from(offset % 12 + 1).unwrap(),
                }),
                through: Some(JobFitCursor {
                    repo: "example-org/app".into(),
                    run_id: 700,
                    job_id: 12,
                }),
            };
            let sampled = replay(cursor, offset / 12);
            let sampled: BTreeSet<_> = sampled.into_iter().collect();
            assert!(
                persistent_ids.is_subset(&sampled),
                "persistent jobs missed at offset {offset}: {:?}",
                persistent_ids.difference(&sampled).collect::<Vec<_>>(),
            );
        }
    }

    #[test]
    fn stable_fit_cursor_wraps_while_newer_monotone_jobs_arrive_every_pass() {
        let classes = crate::classes::Classes::default();
        let label = classes.job_label(Class::Heavy, crate::classes::Scope::Main);
        let persistent: Vec<_> = (1..=12).map(|id| queued_job(id, label.clone())).collect();
        let persistent_ids: BTreeSet<_> = persistent.iter().map(|job| job.id).collect();
        let mut queue = persistent;
        let mut cursor = JobFitSampleCursor::default();
        let mut sampled = BTreeSet::new();

        for pass in 0..54 {
            let mut newer = queued_job(13, label.clone());
            newer.run_id = 701 + u64::try_from(pass).unwrap();
            queue.push(newer);
            let selected = next_job_fit_cursor(&queue, &classes, &mut cursor).unwrap();
            if selected.run_id == 700 {
                sampled.insert(selected.job_id);
            }
        }

        assert!(
            persistent_ids.is_subset(&sampled),
            "persistent jobs missed under monotone arrivals: {:?}",
            persistent_ids.difference(&sampled).collect::<Vec<_>>(),
        );
    }
}
