//! The queen: one reconciliation pass ([`Queen::tick`]) turns the GitHub
//! queue plus drone heartbeats into minted leases.
//!
//! A tick:
//! 1. lists the organization's runners and reconciles every active lease with
//!    what GitHub reports (busy, gone, never came online);
//! 2. deletes stale `<prefix>-*` registrations that no lease owns;
//! 3. reads queued jobs and derives demand and queue ages per label;
//! 4. runs the pure allocator and mints a JIT runner for each grant.
//!
//! Any GitHub failure before minting aborts the tick without minting: acting
//! on a partial view of the queue would over- or under-grant.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use rand::RngCore;
use rand::rngs::OsRng;
use serde::Serialize;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::allocator::{
    ActiveLease, AdmissionState, AllocatorInput, ClassIdle, Demand, DroneAdmission, DroneState,
    LargerHold, LeaseState, PlacementDecision, PrTurn, QueueAge, Reservation, ServedAge, Unmet,
    WarmFloor, allocate_reserved, allocate_reserved_with_backlog, allocate_scope, free_room,
    free_slots, max_slots, uncovered_demand,
};
use crate::bid::{ClassPressure, ScoreWeights};
use crate::burst::BurstView;
use crate::classes::{Class, Scope};
use crate::config::{QueenConfig, StandbySettings};
use crate::envcontract::{
    CheckKind, CheckState, Mode, Need, blocked_classes, capability_states, fresh_disk_admissions,
    merge_blocked_classes,
};
use crate::explain::{MAX_HISTORY, PlacementKind, PlacementOutcome, PlacementRecord};
use crate::gce::GceClient;
use crate::github::{GithubClient, GithubError, QueuedJob, Runner, WorkflowJob};
use crate::health::{DroneHealth, DroneInfo, Outcome, OutcomeKind, evaluate};
use crate::hostlost::HostLostRerunner;
use crate::janitor::Janitor;
use crate::jobmem::JobMemoryView;
use crate::mirror_auth::MirrorAuth;
use crate::preempt::{PreemptInput, Running, select as select_victims};
use crate::probe::Capacity;
use crate::profile::{ClassProfile, QueuedFamilies, build_profiles, family_of};
use crate::requeue::Requeuer;
use crate::rollout::{
    Check as RolloutCheck, Observed as RolloutObserved, RolloutState, desired_for,
};
use crate::store::{DroneRow, LeaseRow, LeaseStatus, PreemptionRow, Store, StoreError};
use crate::telemetry::{Conclusion, FailureClass, MAX_REPORT_ROWS, TelemetryRow};
use crate::units::{Unit, UnitState};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct JobFitCursor {
    pub(super) repo: String,
    pub(super) run_id: u64,
    pub(super) job_id: u64,
}

impl JobFitCursor {
    fn key(&self) -> (&str, u64, u64) {
        (&self.repo, self.run_id, self.job_id)
    }

    fn matches(&self, job: &QueuedJob) -> bool {
        self.repo.as_str() == job.repo.as_str()
            && self.run_id == job.run_id
            && self.job_id == job.id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JobFitStart {
    cursor: JobFitCursor,
    started_at: i64,
}

fn next_started_job_after<'a>(
    observed: &[(&'a str, WorkflowJob)],
    cursor: Option<&JobFitCursor>,
) -> Option<((&'a str, u64, u64), i64)> {
    let mut next: Option<((&'a str, u64, u64), i64)> = None;
    for (repo, job) in observed {
        if repo.is_empty()
            || repo.len() > 256
            || job.run_id > i64::MAX as u64
            || job.id > i64::MAX as u64
        {
            continue;
        }
        let Some((_, started_at)) = job.queue_timestamps() else {
            continue;
        };
        let key = (*repo, job.run_id, job.id);
        if cursor.is_some_and(|cursor| key <= cursor.key()) {
            continue;
        }
        if next.is_none_or(|(best_key, _)| key < best_key) {
            next = Some((key, started_at));
        }
    }
    next
}

/// Select one direct GitHub start timestamp per fit-history write.
fn next_started_job_fit(
    observed: &[(&str, WorkflowJob)],
    cursor: Option<&JobFitCursor>,
) -> Option<JobFitStart> {
    let ((repo, run_id, job_id), started_at) = next_started_job_after(observed, cursor)
        .or_else(|| cursor.and_then(|_| next_started_job_after(observed, None)))?;
    Some(JobFitStart {
        cursor: JobFitCursor {
            repo: repo.to_owned(),
            run_id,
            job_id,
        },
        started_at,
    })
}

#[derive(Debug, thiserror::Error)]
pub enum QueenError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Github(#[from] GithubError),
}

/// What the last tick saw. Served by `/status` and `/metrics`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Snapshot {
    pub last_tick_at: Option<i64>,
    pub last_error: Option<String>,
    pub queue: Vec<QueueEntry>,
    pub reserved_for: Vec<Reservation>,
    pub unmet: Vec<Unmet>,
    /// The warm floors in force at the last pass.
    pub warm_floors: Vec<WarmFloor>,
    /// Demand pressure per class from the last pass.
    pub pressure: Vec<ClassPressure>,
    /// Per-drone host health from the last assessment.
    pub health: BTreeMap<String, DroneHealth>,
    /// Host failures look fleet-wide, so automatic quarantine is paused.
    pub health_systemic: bool,
    /// Slots each class could still be granted after the last pass's grants.
    pub idle: Vec<ClassIdle>,
    /// CPU-pressure admission per fresh drone from the last pass.
    pub admission: Vec<DroneAdmission>,
    /// Learned per-drone, per-class profiles (empty when off).
    pub profiles: Vec<ClassProfile>,
    /// Learned per-job memory reservations at the last pass.
    pub job_memory: JobMemoryView,
    /// The gated rollout after the last pass; `None` when not gated.
    pub rollout: Option<RolloutView>,
    /// Non-borg online runners by label, from the last pass.
    pub static_runners: BTreeMap<String, StaticRunners>,
    /// Non-borg runners GitHub reports offline, with how long this queen has
    /// seen them offline: a static runner that stopped heartbeating.
    pub(super) static_offline: Vec<OfflineRunner>,
    /// Standby leases the drones are told to start now (deploy demand is queued
    /// for them); read by the heartbeat.
    pub start_standby: BTreeSet<String>,
    /// `unmet` minus what idle non-borg runners with the label can take.
    pub unmet_placeable: Vec<Unmet>,
    /// Per class, slots the fresh accepting drones could hold if empty.
    schedulable_slots: BTreeMap<Class, u32>,
    /// Per class, since when main demand has been unmet with schedulable
    /// slots at or under `capacity_alarm.max_slots`.
    pub(crate) starved_since: BTreeMap<Class, i64>,
    /// Classes whose `capacity_starved` event is raised and not yet restored.
    pub(crate) starved: BTreeSet<Class>,
    /// Whether a deploy drone was live at the last pass, and the
    /// `deploy_uncovered` alarm.
    pub(crate) deploy_coverage: DeployCoverage,
    /// The burst rule after the last pass; `None` when burst is off.
    pub(super) burst: Option<BurstView>,
    /// Main and deploy jobs queued past their `capacity_alarm` wait bound.
    pub(crate) stuck_jobs: Vec<StuckJob>,
    /// Cost-aware placement: running totals of where grants went.
    pub(crate) placement: crate::placement::PlacementView,
}

/// What the fleet watch remembers between passes.
#[derive(Debug, Default)]
struct FleetWatch {
    /// First, owned results confirming cleanup since this tick began.
    cleaned: HashSet<String>,
    /// Fresh drones at the previous pass; `None` before the first.
    prev_fresh: Option<BTreeSet<String>>,
    starved_since: BTreeMap<Class, i64>,
    raised: BTreeSet<Class>,
    deploy: DeployCoverage,
    /// Jobs whose `job_stuck` event is raised, by job id.
    stuck: BTreeMap<u64, StuckJob>,
    /// Non-borg runner name to the pass time it was first seen offline.
    offline_since: BTreeMap<String, i64>,
    /// Main grants per class since that class last granted a pull request,
    /// capped at `pr_fairness.main_grants_between`.
    main_grants_since_pr: BTreeMap<Class, u32>,
    /// When borg last served each key: minted a runner for it or started a
    /// standby of it. Feeds [`crate::allocator::ServedAge`].
    last_served: BTreeMap<(Class, Scope), i64>,
}

/// Account this pass's grants in the order they were placed: a pull-request
/// grant resets its class, a main grant counts up to `between`. Deploy grants
/// are neither, so the count left is main's run since the class's last
/// pull-request grant.
fn advance_pr_turns(
    main_grants_since_pr: &mut BTreeMap<Class, u32>,
    grants: &[crate::allocator::Grant],
    between: u32,
) {
    for g in grants {
        let count = main_grants_since_pr.entry(g.class).or_default();
        match g.scope {
            Scope::Pr => *count = 0,
            Scope::Main => *count = count.saturating_add(1).min(between),
            Scope::Deploy => {}
        }
    }
}

/// Demand borg itself has to place: each unmet count less the idle non-borg
/// runners that carry the job's label (an estimate: GitHub picks the runner).
fn placeable_unmet(
    unmet: &[Unmet],
    statics: &BTreeMap<String, StaticRunners>,
    classes: &crate::classes::Classes,
) -> Vec<Unmet> {
    unmet
        .iter()
        .filter_map(|u| {
            let idle = statics
                .get(&classes.job_label(u.class, u.scope))
                .map_or(0, |s| s.idle);
            let count = u.count.saturating_sub(idle);
            (count > 0).then_some(Unmet { count, ..*u })
        })
        .collect()
}

/// Queued unit demand per `(class, scope)`. Units awaiting their bundle are
/// not placeable yet and do not count.
fn queued_unit_demand(queued: &[Unit]) -> Vec<Unmet> {
    let mut by: BTreeMap<(Class, Scope), u32> = BTreeMap::new();
    for u in queued
        .iter()
        .filter(|u| u.state == UnitState::Queued && !u.awaiting_bundle)
    {
        let n = by.entry((u.class, u.scope)).or_default();
        *n = n.saturating_add(1);
    }
    by.into_iter()
        .map(|((class, scope), count)| Unmet {
            class,
            scope,
            count,
        })
        .collect()
}

/// What `/status` shows of a gated rollout.
#[derive(Debug, Clone, Serialize)]
pub struct RolloutView {
    pub state: RolloutState,
    pub checks: Vec<RolloutCheck>,
    pub waiting: Option<String>,
    /// Jobs on drones told the target, since they got it.
    pub new_group: RolloutObserved,
    /// Jobs on the other drones in the same period.
    pub control_group: RolloutObserved,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueEntry {
    pub label: String,
    pub class: Class,
    pub scope: Scope,
    pub queued: u32,
    pub oldest_age_secs: u64,
    /// The most-queued job families under this label, largest first (at most
    /// [`QUEUE_FAMILIES_SHOWN`]); they steer placement.
    families: Vec<(String, u32)>,
}

/// Families listed per queue entry in `/status`.
const QUEUE_FAMILIES_SHOWN: usize = 10;

type UnitGroupKey<'a> = (&'a str, Option<&'a str>);

struct UnitPlacementPolicy<'a> {
    share: Option<u8>,
    reserved: &'a [Reservation],
    /// Runner demand on the same drones that smaller units make room for.
    larger: &'a [Demand],
}

pub struct Queen {
    pub(crate) cfg: QueenConfig,
    local_leader: Option<crate::local_lead::LocalLeader>,
    shared_leadership: Option<leadership::SharedLeadership>,
    build: Option<QueenBuild>,
    pub(crate) store: Store,
    github: GithubClient,
    snapshot: RwLock<Snapshot>,
    janitor: Option<Janitor>,
    requeuer: Option<Requeuer>,
    host_lost: Option<HostLostRerunner>,
    heads: Option<crate::heads::HeadWatcher>,
    mirror_auth: Option<MirrorAuth>,
    git_copy: Option<crate::git_copy::GitCopy>,
    profile_cache: std::sync::Mutex<Option<(i64, Vec<ClassProfile>)>>,
    /// Learned per-job memory, between refreshes; see [`crate::jobmem`].
    job_memory_cache: std::sync::Mutex<crate::jobmem::Cached>,
    runs_seen: std::sync::Mutex<job_memory::RunsSeen>,
    unit_joins: AtomicU64,
    unit_receipts: AtomicU64,
    units_superseded: AtomicU64,
    /// Stable, bounded cursor into queued jobs sampled by fit diagnostics.
    job_fit_cursor: std::sync::Mutex<job_memory::JobFitSampleCursor>,
    /// Transient round-robin cursor; authoritative work stays in the store.
    unit_cursor: std::sync::Mutex<BTreeMap<Scope, String>>,
    tick_lock: tokio::sync::Mutex<()>,
    /// The running tick's `now` and start instant (see `tick_clock`).
    tick_started: std::sync::Mutex<Option<(i64, std::time::Instant)>>,
    /// Since when clients could check in without a break.
    listening: std::sync::Mutex<Option<abandoned::Listening>>,
    /// Stable, bounded cursor for recording one observed job start per pass.
    job_fit_start_cursor: std::sync::Mutex<Option<JobFitCursor>>,
    watch: std::sync::Mutex<FleetWatch>,
    burst: std::sync::Mutex<BurstSim>,
    /// Creates and deletes burst VMs; present only when burst is live.
    gce: Option<GceClient>,
    /// SHA-256 of the control API bearer token; `None` disables the API.
    control_token_hash: Option<String>,
    /// Serializes control writes so each audits the value it replaced.
    control_lock: tokio::sync::Mutex<()>,
    /// Per drone, the CPU pressure samples (`observed_at`, `some avg10`
    /// permille) from recent heartbeats; admission reads their mean over
    /// `admission.facts_max_age_secs` using `standing_pressure`.
    cpu_pressure: std::sync::Mutex<BTreeMap<String, VecDeque<(i64, u16)>>>,
    /// Per drone, the admission state its last pass settled in; the next pass
    /// relaxes from it only past the hysteresis margin.
    admission_prev: std::sync::Mutex<BTreeMap<String, AdmissionState>>,
}

/// Reclaim audit entries are kept this long (90 days).
const RECLAIM_LOG_KEEP_SECS: i64 = 90 * 86_400;

/// How a finished job counts for host health. Skipped jobs say nothing.
fn outcome_of(row: &TelemetryRow) -> Option<Outcome> {
    let t = &row.telemetry;
    let kind = match (t.conclusion, t.failure_class) {
        (Conclusion::Skipped, _) => return None,
        (Conclusion::Success, _) => OutcomeKind::Ok,
        (_, FailureClass::Host) => OutcomeKind::HostFailure,
        _ => OutcomeKind::Other,
    };
    Some(Outcome {
        drone: row.drone.clone(),
        lease_id: row.lease_id.clone(),
        repo: t.repo.clone(),
        run_id: t.run_id,
        job_name: t.job_name.clone(),
        finished_at: row.finished_at,
        kind,
    })
}

/// A fresh work unit id.
pub fn new_unit_id() -> String {
    let mut b = [0u8; 8];
    OsRng.fill_bytes(&mut b);
    format!("u-{}", hex::encode(b))
}

/// `<os>-<arch>` as units name platforms (`linux-x86_64`, `macos-aarch64`).
pub fn platform_of(cap: &Capacity) -> String {
    let arch = match cap.arch.as_str() {
        "arm64" => "aarch64",
        "amd64" => "x86_64",
        other => other,
    };
    format!("{}-{arch}", cap.os)
}

fn new_lease_id() -> String {
    let mut b = [0u8; 6];
    OsRng.fill_bytes(&mut b);
    hex::encode(b)
}

/// Where a preemptible lease's job lives: repo, run id, job id.
type JobRef<'a> = (&'a str, u64, u64);

fn job_resource_requests(job: &WorkflowJob) -> crate::hostdiag::JobResourceRequests {
    let Some(labels) = job.labels.as_deref() else {
        return crate::hostdiag::JobResourceRequests::default();
    };
    crate::hostdiag::JobResourceRequests {
        disk_mib: crate::classes::disk_labels_mib(labels),
        memory_mib: crate::classes::mem_labels_mib(labels),
    }
}

#[cfg(test)]
mod job_resource_request_tests {
    use super::*;

    #[test]
    fn reads_disk_and_memory_requests_from_github_job_labels() {
        let job: WorkflowJob = serde_json::from_value(serde_json::json!({
            "id": 1,
            "status": "in_progress",
            "created_at": "2026-12-26T00:00:00Z",
            "labels": ["ci-heavy", "borg-disk-96g", "borg-mem-18g"]
        }))
        .unwrap();
        assert_eq!(
            job_resource_requests(&job),
            crate::hostdiag::JobResourceRequests {
                disk_mib: Some(96 * 1024),
                memory_mib: Some(18 * 1024),
            }
        );
    }
}

/// Split the active leases into those whose in-progress job is known (the
/// job's `runner_name` is the lease's runner) and everything else.
fn split_running<'a>(
    active: &[LeaseRow],
    unit_leases: &[ActiveLease],
    observed: &[(&'a str, WorkflowJob)],
    preempted: &HashSet<&str>,
) -> (Vec<Running>, Vec<ActiveLease>, HashMap<String, JobRef<'a>>) {
    let (mut running, mut others, mut jobs) = (Vec::new(), unit_leases.to_vec(), HashMap::new());
    for l in active {
        let found = observed.iter().find_map(|(repo, j)| {
            let started = OffsetDateTime::parse(j.started_at.as_deref()?, &Rfc3339).ok()?;
            (j.status == "in_progress" && j.runner_name.as_deref() == Some(&l.runner_name))
                .then_some((*repo, j.run_id, j.id, started.unix_timestamp()))
        });
        match found {
            Some((repo, run_id, job_id, started_at)) => {
                jobs.insert(l.id.clone(), (repo, run_id, job_id));
                running.push(Running {
                    lease_id: l.id.clone(),
                    drone: l.drone.clone(),
                    class: l.class,
                    scope: l.scope,
                    started_at,
                    preempted: preempted.contains(l.id.as_str()),
                    mem_mib: l.reserve_mib,
                    disk_mib: as_active(l).disk_mib,
                });
            }
            None => others.push(as_active(l)),
        }
    }
    (running, others, jobs)
}

/// What standby minting needs to know about the fleet.
struct StandbyView<'a> {
    active: &'a [LeaseRow],
    drones: &'a [DroneState],
    capacities: &'a HashMap<String, Capacity>,
    extra_labels: &'a HashMap<String, Vec<String>>,
    serves_deploy: &'a BTreeSet<String>,
}

fn age_secs(now: OffsetDateTime, then: OffsetDateTime) -> u64 {
    u64::try_from((now - then).whole_seconds()).unwrap_or(0)
}

impl Queen {
    pub fn new(cfg: QueenConfig, store: Store, github: GithubClient) -> Self {
        let heads = cfg.heads.clone().map(crate::heads::HeadWatcher::new);
        Self {
            heads,
            cfg,
            local_leader: None,
            shared_leadership: None,
            build: None,
            store,
            github,
            snapshot: RwLock::new(Snapshot::default()),
            janitor: None,
            requeuer: None,
            host_lost: None,
            mirror_auth: None,
            git_copy: None,
            profile_cache: std::sync::Mutex::new(None),
            job_memory_cache: std::sync::Mutex::new(None),
            runs_seen: std::sync::Mutex::default(),
            unit_joins: AtomicU64::new(0),
            unit_receipts: AtomicU64::new(0),
            units_superseded: AtomicU64::new(0),
            job_fit_cursor: std::sync::Mutex::new(job_memory::JobFitSampleCursor::default()),
            unit_cursor: std::sync::Mutex::new(BTreeMap::new()),
            tick_lock: tokio::sync::Mutex::new(()),
            tick_started: std::sync::Mutex::new(None),
            listening: std::sync::Mutex::new(None),
            job_fit_start_cursor: std::sync::Mutex::new(None),
            watch: std::sync::Mutex::new(FleetWatch::default()),
            cpu_pressure: std::sync::Mutex::new(BTreeMap::new()),
            admission_prev: std::sync::Mutex::new(BTreeMap::new()),
            burst: std::sync::Mutex::new(BurstSim::default()),
            gce: None,
            control_token_hash: None,
            control_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Enable the control API (`/v1/control/*`) with this bearer token.
    #[must_use]
    pub fn with_control_token(mut self, token: &str) -> Self {
        self.control_token_hash = Some(crate::enroll::hash_token(token));
        self
    }

    pub(crate) fn control_token_hash(&self) -> Option<&str> {
        self.control_token_hash.as_deref()
    }

    /// The overrides in force; ignored rows are logged.
    pub(crate) async fn control_overrides(&self) -> Result<crate::control::Overrides, StoreError> {
        let (ov, ignored) =
            crate::control::Overrides::from_rows(self.store.control_overrides().await?);
        for key in ignored {
            tracing::warn!("control: ignoring stored override {key}");
        }
        Ok(ov)
    }

    /// Validate and store a burst control write, auditing every change.
    /// Returns the changes, or the reason the write was refused.
    pub(crate) async fn write_burst_control(
        &self,
        w: &crate::control::BurstWrite,
        now: i64,
    ) -> Result<Result<Vec<crate::control::Change>, String>, StoreError> {
        let Some(base) = self.cfg.burst.as_ref() else {
            return Ok(Err("burst is not configured on this queen".to_owned()));
        };
        let _held = self.control_lock.lock().await;
        let current = self.control_overrides().await?;
        let changes = match crate::control::check_write(base, &current, w) {
            Ok(c) => c,
            Err(e) => return Ok(Err(e)),
        };
        self.store
            .apply_control(&changes, w.actor.trim(), w.reason.trim(), now)
            .await?;
        for c in &changes {
            tracing::info!(
                "control: {} {} -> {} by {} ({})",
                c.knob.key(),
                c.old,
                c.new,
                w.actor.trim(),
                w.reason.trim()
            );
        }
        Ok(Ok(changes))
    }

    /// Attach the Compute Engine client burst capacity creates VMs with.
    /// Required when `burst.dry_run` is false; a live config without it
    /// logs `burst_skipped` instead of acting.
    #[must_use]
    pub fn with_gce(mut self, gce: GceClient) -> Self {
        self.gce = Some(gce);
        self
    }

    /// Attach the preemption requeuer; `api::serve` runs it after each
    /// janitor pass.
    #[must_use]
    pub fn with_requeuer(mut self, requeuer: Requeuer) -> Self {
        self.requeuer = Some(requeuer);
        self
    }

    /// Attach the opt-in supersede janitor; `api::serve` runs it.
    #[must_use]
    pub fn with_janitor(mut self, janitor: Janitor) -> Self {
        self.janitor = Some(janitor);
        self
    }

    /// Hand drones short-lived read-only tokens for their git mirrors.
    #[must_use]
    pub fn with_mirror_auth(mut self, mirror_auth: MirrorAuth) -> Self {
        self.mirror_auth = Some(mirror_auth);
        self
    }

    pub fn mirror_auth(&self) -> Option<&MirrorAuth> {
        self.mirror_auth.as_ref()
    }

    pub fn heads(&self) -> Option<&crate::heads::HeadWatcher> {
        self.heads.as_ref()
    }

    /// One head-watcher pass, when the watcher is configured and this queen
    /// leads. A source that cannot be read is shown in `/status`, not
    /// returned.
    pub async fn heads_pass(&self, now: OffsetDateTime) -> Result<(), QueenError> {
        let Some(heads) = &self.heads else {
            return Ok(());
        };
        if !self.is_leader() {
            return Ok(());
        }
        let wants_github = heads
            .settings()
            .urls
            .iter()
            .any(|u| u.starts_with("https://github.com/"));
        let auth = match &self.mirror_auth {
            Some(mirror) if wants_github => match mirror.credential().await {
                Ok(c) => Some(crate::heads::github_auth_config(c.token.expose())),
                Err(e) => {
                    tracing::warn!("head watcher: no GitHub git credential: {e}");
                    None
                }
            },
            _ => None,
        };
        heads
            .pass(&self.store, auth.as_deref(), now.unix_timestamp())
            .await?;
        Ok(())
    }

    pub fn with_git_copy(mut self, git_copy: crate::git_copy::GitCopy) -> Self {
        self.git_copy = Some(git_copy);
        self
    }

    pub fn git_copy(&self) -> Option<&crate::git_copy::GitCopy> {
        self.git_copy.as_ref()
    }

    pub fn count_unit_join(&self) {
        self.unit_joins.fetch_add(1, Ordering::Relaxed);
    }

    pub fn count_unit_receipt(&self) {
        self.unit_receipts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn count_units_superseded(&self, n: usize) {
        self.units_superseded
            .fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Units cancelled by a newer submission with the same supersede key since
    /// start.
    pub fn units_superseded(&self) -> u64 {
        self.units_superseded.load(Ordering::Relaxed)
    }

    /// Submissions that joined a running unit / reused a receipt since start.
    pub fn unit_reuse_counts(&self) -> (u64, u64) {
        (
            self.unit_joins.load(Ordering::Relaxed),
            self.unit_receipts.load(Ordering::Relaxed),
        )
    }

    pub fn janitor(&self) -> Option<&Janitor> {
        self.janitor.as_ref()
    }

    pub fn requeuer(&self) -> Option<&Requeuer> {
        self.requeuer.as_ref()
    }

    pub fn config(&self) -> &QueenConfig {
        &self.cfg
    }

    /// How long ago borg last served each key; see [`ServedAge`]. A lease
    /// still pending or running counts as served at its creation, so the
    /// first pass after a restart already knows what the fleet runs.
    fn served(&self, now: i64, active: &[LeaseRow]) -> Vec<ServedAge> {
        let mut w = self.watch.lock().expect("fleet watch lock");
        served_ages(&mut w.last_served, now, active)
    }

    /// Remember that borg served `(class, scope)` at `now`.
    fn note_served(&self, class: Class, scope: Scope, now: i64) {
        let mut w = self.watch.lock().expect("fleet watch lock");
        w.last_served.insert((class, scope), now);
    }

    /// The pull-request turns this pass; see [`PrTurn`].
    fn pr_turn(&self) -> PrTurn {
        let Some(f) = &self.cfg.pr_fairness else {
            return PrTurn::default();
        };
        let w = self.watch.lock().expect("fleet watch lock");
        PrTurn {
            after_secs: Some(f.after_secs),
            between: f.main_grants_between,
            main_grants_since_pr: w.main_grants_since_pr.clone(),
        }
    }

    pub(crate) fn github_rate_limit(&self) -> crate::github::RateLimitView {
        self.github.rate_limit().view()
    }

    pub fn snapshot(&self) -> Snapshot {
        self.snapshot.read().map(|s| s.clone()).unwrap_or_default()
    }

    fn update_snapshot(&self, f: impl FnOnce(&mut Snapshot)) {
        if let Ok(mut s) = self.snapshot.write() {
            f(&mut s);
        }
    }

    pub fn record_tick_error(&self, now: OffsetDateTime, err: &QueenError) {
        self.update_snapshot(|s| {
            s.last_tick_at = Some(now.unix_timestamp());
            s.last_error = Some(err.to_string());
        });
    }

    fn runner_prefix(&self) -> String {
        format!("{}-", self.cfg.runner_prefix)
    }

    async fn expire_queued_units(&self, now: i64) -> Result<(), crate::store::StoreError> {
        if !self.cfg.units.enabled {
            return Ok(());
        }
        let expired_units = self
            .store
            .expire_queued_units(now, self.cfg.units.queue_timeout_secs)
            .await?;
        if expired_units > 0 {
            tracing::info!(
                expired_units,
                queue_timeout_secs = self.cfg.units.queue_timeout_secs,
                "expired queued work units"
            );
        }
        self.drop_abandoned_units(now).await
    }

    pub(crate) fn record_cleanup(&self, id: &str) {
        self.watch
            .lock()
            .expect("fleet watch lock")
            .cleaned
            .insert(id.to_owned());
    }

    async fn refresh_for_placement(&self, active: &mut Vec<LeaseRow>) -> Result<(), StoreError> {
        let cleaned = std::mem::take(&mut self.watch.lock().expect("fleet watch lock").cleaned);
        let mut current = self.store.active_leases().await?;
        // A queen-only end, missing row or old drone is not cleanup evidence.
        // Fresh rows win, including new leases and standby promotions.
        let live: HashSet<_> = current.iter().map(|l| l.id.as_str()).collect();
        active.retain(|l| !live.contains(l.id.as_str()) && !cleaned.contains(&l.id));
        if !active.is_empty() {
            current.append(active);
            current.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        }
        *active = current;
        Ok(())
    }

    /// One reconciliation pass.
    pub async fn tick(&self, now: OffsetDateTime) -> Result<(), QueenError> {
        let epoch = self.leadership_epoch();
        if !self.is_leader_epoch(epoch) {
            self.write_follower_health(now.unix_timestamp()).await;
            return Ok(());
        }
        if authority::record_unready_tick(self, now) {
            return Ok(());
        }
        let _serial = self.tick_lock.lock().await;
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }
        let now_ts = now.unix_timestamp();
        *self.tick_started.lock().expect("tick start lock") =
            Some((now_ts, std::time::Instant::now()));

        // Expire queued work before fallible GitHub polling; repeat after
        // advance_units to catch leases it requeues in this tick.
        self.expire_queued_units(now_ts).await?;
        let runners = self.github.list_runners().await?;
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }
        let prefix = self.runner_prefix();
        let ours: HashMap<&str, &Runner> = runners
            .iter()
            .filter(|r| r.name.starts_with(&prefix))
            .map(|r| (r.name.as_str(), r))
            .collect();

        let statics = static_runners(&runners, &prefix);
        let static_offline = {
            let mut w = self.watch.lock().expect("fleet watch lock");
            w.cleaned.clear();
            offline_static_runners(&runners, &prefix, now_ts, &mut w.offline_since)
        };
        let mut active = self.reconcile(&ours, now_ts, epoch).await?;
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }
        self.reap(&ours, &active, epoch).await;
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }

        let mut jobs = Vec::new();
        let mut observed = Vec::new();
        let repository_jobs = self.github.workflow_jobs_for_repos(&self.cfg.repos).await?;
        for (repo, repo_jobs) in self.cfg.repos.iter().zip(repository_jobs) {
            for job in repo_jobs {
                if let Some(queued) = job.queued(repo)? {
                    jobs.push(queued);
                }
                observed.push((repo.as_str(), job));
            }
        }
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }
        let (queue, demand, queue_ages, queued_families) = self.summarize(&jobs, now);
        self.release_idle_pending(&ours, &mut active, &demand, now, epoch)
            .await?;
        // The runners of pending leases GitHub reports online with no job:
        // the stuck pass tells GitHub not assigning a job from no runner.
        let idle_runners: Vec<stuck_jobs::IdleRunner> = active
            .iter()
            .filter(|l| l.state == LeaseStatus::Pending)
            .filter_map(|l| {
                let r = ours.get(l.runner_name.as_str())?;
                (r.status == "online" && !r.busy).then(|| stuck_jobs::IdleRunner {
                    name: r.name.clone(),
                    labels: r.labels.iter().map(|x| x.name.clone()).collect(),
                    class: l.class,
                    scope: l.scope,
                    minted_at: l.created_at,
                })
            })
            .collect();
        // Jobs a runner took: evidence that newer same-label work was picked up.
        let picked_jobs: Vec<stuck_jobs::PickedJob> = observed
            .iter()
            .filter(|(_, j)| j.runner_id.is_some() && j.status != "queued")
            .filter_map(|(_, j)| {
                Some(stuck_jobs::PickedJob {
                    name: j.name.clone(),
                    labels: j.labels.clone()?,
                    created_at: time::OffsetDateTime::parse(
                        &j.created_at,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .ok()?
                    .unix_timestamp(),
                })
            })
            .collect();
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }

        if let Err(e) = self.assess_health(now_ts).await {
            tracing::warn!("health assessment failed: {e}");
        }
        if let Err(e) = self
            .advance_rollout(now_ts, &active, &observed, &queue_ages)
            .await
        {
            tracing::warn!("rollout pass failed: {e}");
        }
        let profiles = self.profiles(now_ts).await;
        if let Err(e) = self.expire_drones(now_ts, epoch).await {
            tracing::warn!("drone expiry failed: {e}");
        }
        let drone_rows = self.store.drones().await?;
        let cordoned = self.rollout_cordoned();
        let mut fresh_names: BTreeSet<String> = BTreeSet::new();
        let mut capacities: HashMap<String, Capacity> = HashMap::new();
        let mut extra_labels: HashMap<String, Vec<String>> = HashMap::new();
        let mut serves_deploy: BTreeSet<String> = BTreeSet::new();
        let mut drones = Vec::new();
        // Per fresh drone, the classes whose undelivered leases its heartbeat
        // would withhold (every class while it is cordoned, suspect or not
        // accepting).
        let mut withheld: HashMap<String, Vec<Class>> = HashMap::new();
        for d in &drone_rows {
            let fresh = d
                .last_heartbeat
                .is_some_and(|t| now_ts - t <= self.cfg.drone_stale_secs);
            if fresh {
                fresh_names.insert(d.name.clone());
            }
            if let (true, Some(cap)) = (fresh, &d.capacity) {
                let mut state = d.allocator_state(cap, now_ts);
                let disk = fresh_disk_admissions(
                    &self.cfg.env_contract,
                    cap.free_disk_mib,
                    d.env_facts.as_ref(),
                    now_ts,
                );
                state.set_disk_rule(&self.cfg.env_contract);
                state.accepting &= !disk.global.blocked();
                state.accepting &= !cordoned.contains(&d.name);
                withheld.insert(
                    d.name.clone(),
                    if !d.accepting || d.suspect(now_ts) || cordoned.contains(&d.name) {
                        Class::ALL.to_vec()
                    } else {
                        disk.blocked_classes.clone()
                    },
                );
                let mut blocked = blocked_classes(
                    &self.cfg.env_contract,
                    d.env_facts.as_ref(),
                    &self.cfg.classes,
                    None,
                    now_ts,
                );
                merge_blocked_classes(&mut blocked, disk.blocked_classes);
                state.blocked_classes = blocked;
                self.load_live_admission(&mut state, d, cap, now_ts);
                state.profiles = placement_profiles(&profiles, &d.name, &queued_families);
                state.cost_permille = self.cfg.placement.cost_for(&self.cfg.drone_expiry, &d.name);
                drones.push(state);
                capacities.insert(d.name.clone(), cap.clone());
                if d.trust.serves_deploy() {
                    serves_deploy.insert(d.name.clone());
                }
                extra_labels.insert(
                    d.name.clone(),
                    self.cfg.classes.sanitize_extra_labels(&d.extra_labels),
                );
            }
        }
        // Labels burst drones enroll with pin their jobs even before such a
        // drone runs, so the jobs reach burst as pinned demand.
        let pool_labels = self
            .cfg
            .burst
            .as_ref()
            .map(crate::burst::BurstSettings::pool_labels)
            .unwrap_or_default();
        let (demand, queue_ages, mut pinned_groups) = pinned::split_demand(
            &jobs,
            &self.cfg.classes,
            &extra_labels,
            &pool_labels,
            (demand, queue_ages),
            now,
            |j| self.summarize(j, now),
        );
        let schedulable_slots = self.class_slots(&drones);
        // Size leases by their jobs before anything counts their room.
        let fit_cursor = {
            let mut cursor = self.job_fit_cursor.lock().expect("job fit cursor poisoned");
            job_memory::next_job_fit_cursor(&jobs, &self.cfg.classes, &mut cursor)
        };
        let job_memory = self
            .size_leases(
                now_ts,
                &mut active,
                &observed,
                (&jobs, fit_cursor.as_ref()),
                &drones,
                &mut pinned_groups,
            )
            .await?;
        if let Err(e) = self.advance_units(now_ts, &fresh_names).await {
            tracing::warn!("unit pass failed: {e}");
        }
        self.expire_queued_units(now_ts).await?;
        let unit_leases = self.unit_leases().await;
        let leases = placed(&self.cfg.classes, &active, &withheld, &drones, &unit_leases);
        let warm_floors = idle_pending::max_floors(&[&self.cfg.warm_floors]);
        let placement_drones = drones.clone();
        let mut placement_leases = leases.clone();
        let preempt_ages = queue_ages.clone();
        let mut runner_input = AllocatorInput {
            classes: self.cfg.classes.clone(),
            demand,
            drones,
            leases,
            warm_floors: warm_floors.clone(),
            queue_ages,
            served: self.served(now_ts, &active),
            starvation_after_secs: self.cfg.starvation_after_secs,
            weights: ScoreWeights::default(),
            admission: self.cfg.admission.as_ref().map(|a| a.thresholds()),
            pr_turn: self.pr_turn(),
            larger_hold: LargerHold::default(),
            mint_mem_mib: job_memory.applied_mint(),
            mint_fit: job_memory.applied_fit(),
        };
        // Pinned deploy jobs claim their few carriers before any other work,
        // deploy included; see [`pinned::split_scope`].
        let deploy_pool_labels = self
            .cfg
            .burst
            .as_ref()
            .map(|b| b.pool_labels_for(Scope::Deploy))
            .unwrap_or_default();
        let (deploy_pinned, pinned_groups) = pinned::split_scope(
            &pinned_groups,
            &self.cfg.classes,
            &deploy_pool_labels,
            Scope::Deploy,
        );
        let fit_job = job_memory.fit_request.as_ref();
        let (
            (
                mut deploy_grants,
                mut deploy_decisions,
                mut pinned_unmet,
                mut pinned_promote,
                deploy_credits,
            ),
            mut job_fit_seed,
        ) = pinned::place_with_fit_seed(&deploy_pinned, &mut runner_input, &[], fit_job, |j| {
            self.summarize(j, now)
        });
        // Held, as `pinned::place` holds them: room taken, never cover for
        // class demand.
        let pinned_deploy_held: Vec<ActiveLease> = deploy_grants
            .iter()
            .map(|g| ActiveLease::of_grant(g, LeaseState::Held))
            .collect();
        let mut pinned_holds = pinned::hold(
            &deploy_pinned,
            &mut runner_input,
            now,
            (Scope::Deploy, pinned::DEPLOY_HOLD_AFTER_SECS),
        );
        let mut unit_reserved = Vec::new();
        if self.cfg.units.enabled && self.cfg.units.capacity_share_percent > 0 {
            // Deploy CI retains first claim. Hold these grants while admitting
            // the unit share, then let the ordinary allocator fill the rest.
            // Pressure still comes from the full runner queue after the usual
            // pending/standby coverage, including shared PR runners for Main.
            pinned::hold_pending(&mut runner_input, &deploy_credits);
            let mut deploy = allocate_scope(&runner_input, Scope::Deploy);
            let mut held = placement_leases.clone();
            let deploy_leases: Vec<ActiveLease> = deploy
                .grants
                .iter()
                .map(|g| ActiveLease::of_grant(g, LeaseState::Pending))
                .collect();
            held.extend(pinned_deploy_held.iter().cloned());
            deploy.reserved_for.extend(pinned_holds.iter().cloned());
            deploy_grants.append(&mut deploy.grants);
            deploy_decisions.append(&mut deploy.decisions);
            held.extend(deploy_leases.iter().cloned());
            unit_reserved = self
                .place_units(
                    now_ts,
                    &placement_drones,
                    &capacities,
                    held,
                    UnitPlacementPolicy {
                        share: Some(self.cfg.units.capacity_share_percent),
                        reserved: &deploy.reserved_for,
                        larger: &uncovered_demand(&runner_input, &deploy_leases),
                    },
                )
                .await?;
            // Re-read persisted placements; units hold capacity without
            // offsetting runner demand.
            placement_leases = placed(
                &self.cfg.classes,
                &active,
                &withheld,
                &placement_drones,
                &self.unit_leases().await,
            );
            runner_input.leases = placement_leases.clone();
            runner_input.leases.extend(deploy_leases);
            runner_input
                .leases
                .extend(pinned_deploy_held.iter().cloned());
        }
        let (
            (mut pinned_grants, mut pinned_decisions, more_unmet, more_promote, credits),
            main_fit_seed,
        ) = pinned::place_with_fit_seed(
            &pinned_groups,
            &mut runner_input,
            &unit_reserved,
            fit_job,
            |j| self.summarize(j, now),
        );
        if job_fit_seed.is_none() {
            job_fit_seed = main_fit_seed;
        }
        pinned_unmet.extend(more_unmet);
        pinned_promote.extend(more_promote);
        pinned_holds.extend(pinned::hold(
            &pinned_groups,
            &mut runner_input,
            now,
            (Scope::Main, pinned::HOLD_AFTER_SECS),
        ));
        pinned::hold_pending(&mut runner_input, &deploy_credits);
        pinned::hold_pending(&mut runner_input, &credits);
        let job_fit_reservations = unit_reserved.clone();
        let mut allocation = allocate_reserved(&runner_input, &unit_reserved);
        let runner_grants = allocation.grants.clone();
        let runner_turn = fit_job
            .filter(|_| job_fit_seed.is_none())
            .map(|request| crate::allocator::JobFitTurn::before(&allocation, request))
            .unwrap_or_default();
        if let Some(f) = &self.cfg.pr_fairness {
            let mut w = self.watch.lock().expect("fleet watch lock");
            advance_pr_turns(
                &mut w.main_grants_since_pr,
                &allocation.grants,
                f.main_grants_between,
            );
        }
        deploy_grants.append(&mut pinned_grants);
        deploy_grants.append(&mut allocation.grants);
        allocation.grants = deploy_grants;
        deploy_decisions.append(&mut pinned_decisions);
        deploy_decisions.append(&mut allocation.decisions);
        allocation.decisions = deploy_decisions;
        allocation.reserved_for.extend(unit_reserved);
        allocation.reserved_for.extend(pinned_holds);
        // Runner demand this pass could not place, which units make room for.
        let runner_unmet: Vec<Demand> = allocation
            .unmet
            .iter()
            .map(|u| Demand {
                class: u.class,
                scope: u.scope,
                count: u.count,
            })
            .collect();
        let mut held = placement_leases.clone();
        held.extend(
            allocation
                .grants
                .iter()
                .map(|g| ActiveLease::of_grant(g, LeaseState::Pending)),
        );
        if let Err(e) = self
            .place_units(
                now_ts,
                &placement_drones,
                &capacities,
                held,
                UnitPlacementPolicy {
                    share: None,
                    reserved: &allocation.reserved_for,
                    larger: &runner_unmet,
                },
            )
            .await
        {
            tracing::warn!("unit placement failed: {e}");
        }
        // Runner jobs still waiting take back the room background units hold.
        let waiting = runner_unmet
            .iter()
            .fold(0u32, |n, d| n.saturating_add(d.count));
        if waiting > 0 {
            match self.store.yield_background_units(waiting).await {
                Ok(ids) if !ids.is_empty() => {
                    tracing::info!("background units yield to runner demand: {ids:?}");
                }
                Ok(_) => {}
                Err(e) => tracing::warn!("background unit yield failed: {e}"),
            }
        }
        let unit_leases = self.unit_leases().await;
        placement_leases = placed(
            &self.cfg.classes,
            &active,
            &withheld,
            &placement_drones,
            &unit_leases,
        );
        // Demand that idle non-borg runners will take is not borg's to add
        // capacity for.
        let unmet_placeable = placeable_unmet(&allocation.unmet, &statics, &self.cfg.classes);
        // Units still queued after both placement rounds are demand too. Burst
        // used to see runner jobs only, so a window approved for agent gates
        // drained its drone as `no_demand` while units waited.
        let queued_units = match self.store.units_in(&[UnitState::Queued]).await {
            Ok(mut units) => {
                units.retain(|u| !u.background && self.cfg.units.may_start_cloud(u.scope));
                units
            }
            Err(e) => {
                tracing::warn!("queued unit read for burst demand failed: {e}");
                Vec::new()
            }
        };
        let unit_unmet = queued_unit_demand(&queued_units);
        // `allocation.idle` is the room before this pass's grants. The jobs
        // still unmet compete only for what those grants left, so the capacity
        // alarm and burst judge room after placement; otherwise a pass that
        // fills the last free slots reads as idle capacity and no demand.
        let mut held_after = placement_leases;
        held_after.extend(
            allocation
                .grants
                .iter()
                .map(|g| ActiveLease::of_grant(g, LeaseState::Pending)),
        );
        let idle_after = crate::allocator::idle_after(
            &runner_input.drones,
            &held_after,
            (&runner_input.classes, &runner_input.mint_mem_mib),
            runner_input.admission,
        );
        let deploy_live = capacity_alarm::live_deploy_drones(
            &runner_input.drones,
            &allocation.admission,
            &runner_input.leases,
        );
        let (starved_since, starved, deploy_coverage, stuck_jobs) = self
            .watch_fleet(
                now_ts,
                &drone_rows,
                &fresh_names,
                (&idle_after, &preempt_ages, &unmet_placeable),
                deploy_live,
                (&jobs, &idle_runners, &picked_jobs, &runners),
            )
            .await;
        let mut mint_error = None;
        let mut lease_error = None;
        let mut persisted = BTreeSet::new();
        // Deploy decisions came from the preliminary pass; align their order
        // with the combined grants actually minted below.
        let mut assigned = BTreeSet::new();
        for decision in allocation
            .decisions
            .iter_mut()
            .filter(|d| d.winner.is_some())
        {
            if let Some((order, _)) = allocation.grants.iter().enumerate().find(|(i, g)| {
                !assigned.contains(i)
                    && Some(g.drone_id.as_str()) == decision.winner.as_deref()
                    && g.class == decision.class
                    && g.scope == decision.scope
            }) {
                decision.grant_order = order;
                assigned.insert(order);
            }
        }
        let rows_by_id = drone_rows.iter().map(|d| (d.name.as_str(), d)).collect();
        self.enrich_decisions(&mut allocation.decisions, &rows_by_id, None, now_ts);
        for (order, grant) in allocation.grants.iter().enumerate() {
            let Some(cap) = capacities.get(&grant.drone_id) else {
                continue;
            };
            let lease_id = new_lease_id();
            let runner_name = self.mint_runner_name(&prefix, &grant.drone_id, &lease_id);
            let extra = extra_labels
                .get(&grant.drone_id)
                .map_or(&[][..], Vec::as_slice);
            let labels = jit_labels(&cap.os, &cap.arch, extra, &grant.labels);
            self.check_mint_authority(epoch)?;
            let minted = match self
                .github
                .mint_jit_runner(
                    &runner_name,
                    self.cfg.github.runner_group_id,
                    &labels,
                    &self.cfg.work_folder,
                )
                .await
            {
                Ok(m) => m,
                Err(e) => {
                    // Likely rate limiting or permissions: stop minting this tick.
                    mint_error = Some(e);
                    break;
                }
            };
            if !self.is_leader_epoch(epoch) {
                lease_error = Some(crate::store::StoreError::AuthorityNotReady);
                break;
            }
            let row = LeaseRow {
                id: lease_id,
                drone: grant.drone_id.clone(),
                class: grant.class,
                scope: grant.scope,
                labels,
                runner_name,
                runner_id: minted.runner_id,
                jit_config: Some(minted.jit_config),
                state: LeaseStatus::Pending,
                created_at: now_ts,
                expires_at: now_ts + self.cfg.lease_ttl_secs,
                // A grant not sized at its class reserves that until its
                // job is known; see `size_leases`.
                reserve_mib: (grant.mem_mib != self.cfg.classes.spec(grant.class).mem_mib)
                    .then_some(grant.mem_mib),
                work_disk_mib: None,
                job_disk_mib: None,
            };
            let minted_at = OffsetDateTime::now_utc().unix_timestamp();
            if let Err(e) = self.store.insert_minted_lease(&row, Some(minted_at)).await {
                // Do not leave an unowned registration behind.
                if self.is_leader_epoch(epoch) {
                    let _ = self.github.delete_runner(minted.runner_id).await;
                }
                lease_error = Some(e);
                break;
            }
            persisted.insert(order);
            self.note_served(grant.class, grant.scope, now_ts);
        }
        for decision in &allocation.decisions {
            let key = self.cfg.classes.job_label(decision.class, decision.scope);
            let outcome = if decision.winner.is_none() {
                PlacementOutcome::Unplaced
            } else if persisted.contains(&decision.grant_order) {
                PlacementOutcome::Granted
            } else {
                PlacementOutcome::Failed
            };
            self.record_placement(PlacementRecord {
                at: now_ts,
                kind: PlacementKind::Runner,
                key: &key,
                client: None,
                outcome,
                decision,
            })
            .await;
        }
        let burst_idle = job_memory::burst_idle(
            &idle_after,
            || {
                crate::allocator::idle_after(
                    &runner_input.drones,
                    &held_after,
                    (&runner_input.classes, &Default::default()),
                    runner_input.admission,
                )
            },
            &queued_units,
        );
        let burst_scope_idle = job_memory::burst_scope_idle(
            &crate::allocator::idle_by_scope(
                &runner_input.drones,
                &held_after,
                (&runner_input.classes, &runner_input.mint_mem_mib),
                runner_input.admission,
            ),
            || {
                crate::allocator::idle_by_scope(
                    &runner_input.drones,
                    &held_after,
                    (&runner_input.classes, &Default::default()),
                    runner_input.admission,
                )
            },
            &queued_units,
        );
        let unit_settings = &self.cfg.units;
        let unit_class_allowed =
            |drone: &str, class: Class| unit_settings.allows_class(drone, class);
        let unit_burst_idle = job_memory::burst_idle(
            &crate::allocator::idle_after_with_filter(
                &runner_input.drones,
                &held_after,
                (&runner_input.classes, &runner_input.mint_mem_mib),
                runner_input.admission,
                unit_class_allowed,
            ),
            || {
                crate::allocator::idle_after_with_filter(
                    &runner_input.drones,
                    &held_after,
                    (&runner_input.classes, &Default::default()),
                    runner_input.admission,
                    unit_class_allowed,
                )
            },
            &queued_units,
        );
        let unit_burst_scope_idle = job_memory::burst_scope_idle(
            &crate::allocator::idle_by_scope_with_filter(
                &runner_input.drones,
                &held_after,
                (&runner_input.classes, &runner_input.mint_mem_mib),
                runner_input.admission,
                unit_class_allowed,
            ),
            || {
                crate::allocator::idle_by_scope_with_filter(
                    &runner_input.drones,
                    &held_after,
                    (&runner_input.classes, &Default::default()),
                    runner_input.admission,
                    unit_class_allowed,
                )
            },
            &queued_units,
        );
        let unit_demand = crate::burst::UnitBurstDemand {
            unmet: &unit_unmet,
            idle: &unit_burst_idle,
            scope_idle: &unit_burst_scope_idle,
        };
        // Burst runs after this tick's grants are written. Its creates wait on
        // Compute Engine operations one VM at a time (up to 150 s each), and a
        // lease expires `lease_ttl_secs` after `now_ts`: run first, a batch of
        // four creates could publish grants already past their startup window.
        let burst = self
            .burst_pass(
                BurstTick { epoch, now: now_ts },
                &drone_rows,
                &held_after,
                BurstPassInputs {
                    unmet: &unmet_placeable,
                    units: unit_demand,
                    pinned: &pinned_unmet,
                    idle: &burst_idle,
                    scope_idle: &burst_scope_idle,
                },
            )
            .await;
        if let Some(e) = lease_error {
            return Err(e.into());
        }
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }

        let (promote, held) = (&allocation.promote, &runner_input.leases);
        let start_standby = promotions(
            &pinned_promote,
            promote,
            &active,
            held,
            &capacities,
            &placement_drones,
        );
        for id in &start_standby {
            if let Some(l) = active.iter().find(|l| &l.id == id) {
                self.note_served(l.class, l.scope, now_ts);
            }
        }
        // Idle standbys give their room to unmet deploy work of another
        // class, and a drone that could run such work mints no new standby.
        let queued_deploy: BTreeSet<Class> = runner_input
            .demand
            .iter()
            .filter(|d| d.scope == Scope::Deploy && d.count > 0)
            .map(|d| d.class)
            .collect();
        let yielded = standbys_to_yield(
            &allocation.unmet,
            &queued_deploy,
            &active,
            &placement_drones,
            &mut held_after,
            (&self.cfg.classes, &runner_input.mint_mem_mib),
            |l| {
                ours.get(l.runner_name.as_str())
                    .is_none_or(|r| !r.busy && r.status != "online")
            },
        );
        let mut freed: Vec<Class> = Vec::new();
        for (id, for_class) in &yielded {
            if !self.is_leader_epoch(epoch) {
                return Ok(());
            }
            let Some(l) = active.iter().find(|l| &l.id == id) else {
                continue;
            };
            // A heartbeat may have started it since the runner list was read.
            if self.store.expire_standby(id, now_ts).await? {
                if !self.is_leader_epoch(epoch) {
                    return Ok(());
                }
                tracing::info!(
                    "ending {} standby {id} on {}: {for_class} deploy work needs its room",
                    l.class,
                    l.drone
                );
                if let Some(r) = ours.get(l.runner_name.as_str())
                    && self.is_leader_epoch(epoch)
                    && let Err(e) = self.github.delete_runner(r.id).await
                {
                    tracing::warn!("delete runner {} failed: {e}", r.name);
                }
                freed.push(*for_class);
            }
        }
        // Room a released standby opened is not preempted for as well.
        let preempt_unmet = less_freed(&unmet_placeable, &freed);
        let standby_active: Vec<LeaseRow> = active
            .iter()
            .filter(|l| !yielded.iter().any(|(id, _)| id == &l.id))
            .cloned()
            .collect();
        let standby_drones = standby_hosts(
            &serves_deploy,
            &placement_drones,
            &allocation.unmet,
            &self.cfg.classes,
        );
        if mint_error.is_none()
            && let Some(st) = &self.cfg.standby
        {
            let held = held_after;
            mint_error = self
                .top_up_standby(
                    epoch,
                    st,
                    &StandbyView {
                        active: &standby_active,
                        drones: &placement_drones,
                        capacities: &capacities,
                        extra_labels: &extra_labels,
                        serves_deploy: &standby_drones,
                    },
                    held,
                    &prefix,
                    now_ts,
                )
                .await?;
        }

        if let Some(p) = &self.cfg.preemption {
            let preempted = self.store.preempted_active().await?;
            let (running, others, jobs) = split_running(
                &active,
                &unit_leases,
                &observed,
                &preempted.iter().map(|(id, _)| id.as_str()).collect(),
            );
            let victims = select_victims(&PreemptInput {
                classes: &self.cfg.classes,
                settings: p,
                drones: &placement_drones,
                others: &others,
                running: &running,
                unmet: &preempt_unmet,
                mint: &runner_input.mint_mem_mib,
                queue_ages: &preempt_ages,
                now: now_ts,
            });
            for v in victims {
                let Some((repo, run_id, job_id)) = jobs.get(&v.lease_id) else {
                    continue;
                };
                let row = PreemptionRow {
                    lease_id: v.lease_id,
                    drone: v.drone,
                    class: v.class,
                    scope: v.scope,
                    for_scope: v.for_scope,
                    repo: (*repo).to_owned(),
                    run_id: *run_id,
                    job_id: *job_id,
                    at: now_ts,
                    requeued_at: None,
                };
                if self.store.record_preemption(&row, now_ts).await? {
                    tracing::warn!(
                        "preempting {} lease {} on {} (job {} of {}) for starving {} {} demand",
                        row.scope.as_str(),
                        row.lease_id,
                        row.drone,
                        row.job_id,
                        row.repo,
                        v.for_class,
                        row.for_scope.as_str(),
                    );
                }
            }
        }

        self.note_admission(&allocation.admission);
        self.update_snapshot(|s| {
            s.last_tick_at = Some(now_ts);
            s.last_error = mint_error.as_ref().map(|e| format!("mint failed: {e}"));
            s.queue = queue;
            s.reserved_for = allocation.reserved_for.clone();
            s.unmet = allocation.unmet.clone();
            s.warm_floors = warm_floors;
            s.pressure = allocation.pressure.clone();
            s.idle = idle_after;
            s.admission = allocation.admission.clone();
            s.profiles = profiles;
            s.job_memory = job_memory.view;
            s.static_runners = statics;
            s.static_offline = static_offline;
            s.start_standby = start_standby;
            s.unmet_placeable = unmet_placeable;
            s.schedulable_slots = schedulable_slots;
            s.starved_since = starved_since;
            s.starved = starved;
            s.deploy_coverage = deploy_coverage;
            s.stuck_jobs = stuck_jobs;
            s.burst = burst;
            s.placement.burst_cost_permille = self.cfg.placement.burst_cost_permille;
            s.placement.record(now_ts, &runner_grants, |d| {
                self.cfg.drone_expiry.is_burst(d)
            });
            s.placement.record_decisions(now_ts, &allocation.decisions);
        });
        if let Err(e) = self
            .store
            .prune_reclaim_log(now_ts - RECLAIM_LOG_KEEP_SECS)
            .await
        {
            tracing::warn!("prune reclaim log failed: {e}");
        }
        let keep = i64::from(self.cfg.telemetry_retention_days) * 86_400;
        if let Err(e) = self.store.prune_telemetry(now_ts - keep).await {
            tracing::warn!("prune telemetry failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_lease_hosts(
                now_ts - crate::hostdiag::KEEP_SECS,
                crate::hostdiag::MAX_ROWS,
            )
            .await
        {
            tracing::warn!("prune lease host diagnostics failed: {e}");
        }
        // Grants and the snapshot are published before optional feedback. Bound
        // this pass so unavailable job history cannot stall subsequent ticks.
        let fit_started_job = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.collect_job_telemetry(&observed, &jobs, now_ts),
        )
        .await
        {
            Ok(Ok(started)) => started,
            Ok(Err(e)) => {
                tracing::warn!("GitHub job telemetry collection failed: {e}");
                None
            }
            Err(_) => {
                tracing::warn!("GitHub job telemetry collection exceeded its deadline");
                None
            }
        };
        let fit_report = match job_fit_seed {
            Some(seed) => crate::allocator::diagnose_job_fits_at_turn(
                seed.input,
                &seed.reservations,
                job_memory.fit_request.as_ref(),
                now_ts,
                jobs.len(),
                Some(&seed.candidate_drone_ids),
                seed.turn,
            ),
            None => crate::allocator::diagnose_job_fits_at_turn(
                runner_input,
                &job_fit_reservations,
                job_memory.fit_request.as_ref(),
                now_ts,
                jobs.len(),
                None,
                runner_turn,
            ),
        };
        let fit_retention_secs =
            u64::from(self.cfg.telemetry_retention_days).saturating_mul(24 * 60 * 60);
        if let Err(e) = self
            .store
            .record_job_fit_history_with_start(
                &fit_report.observations,
                fit_started_job.as_ref().map(|started| {
                    (
                        started.cursor.repo.as_str(),
                        started.cursor.run_id,
                        started.cursor.job_id,
                        started.started_at,
                    )
                }),
                now_ts,
                fit_report.omitted_requests > 0,
                fit_retention_secs,
            )
            .await
        {
            tracing::warn!("job fit history write failed: {e}");
        }
        self.write_health(&drone_rows, now_ts).await;
        Ok(())
    }

    /// Mint standby deploy runners until every drone that serves deploy work
    /// holds `per_drone` of each configured class. Returns a mint error to
    /// surface in the snapshot; store failures abort the tick like grants do.
    async fn top_up_standby(
        &self,
        epoch: u64,
        st: &StandbySettings,
        view: &StandbyView<'_>,
        mut held: Vec<ActiveLease>,
        prefix: &str,
        now_ts: i64,
    ) -> Result<Option<GithubError>, QueenError> {
        for drone in view.drones {
            let (Some(cap), true) = (
                view.capacities.get(&drone.id),
                view.serves_deploy.contains(&drone.id),
            ) else {
                continue;
            };
            for &class in &st.classes {
                if drone.blocked_classes.contains(&class) {
                    continue;
                }
                let have = view
                    .active
                    .iter()
                    .filter(|l| {
                        l.state == LeaseStatus::Standby && l.drone == drone.id && l.class == class
                    })
                    .count();
                let spec = self.cfg.classes.spec(class);
                for _ in have..usize::try_from(st.per_drone).unwrap_or(usize::MAX) {
                    let room = free_room(drone, &held, &self.cfg.classes);
                    if free_slots(drone, &room, class, spec) == 0 {
                        break;
                    }
                    let lease_id = new_lease_id();
                    let runner_name = self.mint_runner_name(prefix, &drone.id, &lease_id);
                    let extra = view
                        .extra_labels
                        .get(&drone.id)
                        .map_or(&[][..], Vec::as_slice);
                    let labels = jit_labels(
                        &cap.os,
                        &cap.arch,
                        extra,
                        &self.cfg.classes.runner_labels(class, Scope::Deploy),
                    );
                    self.check_mint_authority(epoch)?;
                    let minted = match self
                        .github
                        .mint_jit_runner(
                            &runner_name,
                            self.cfg.github.runner_group_id,
                            &labels,
                            &self.cfg.work_folder,
                        )
                        .await
                    {
                        Ok(m) => m,
                        Err(e) => return Ok(Some(e)),
                    };
                    if !self.is_leader_epoch(epoch) {
                        return Err(crate::store::StoreError::AuthorityNotReady.into());
                    }
                    let row = LeaseRow {
                        id: lease_id,
                        drone: drone.id.clone(),
                        class,
                        scope: Scope::Deploy,
                        labels,
                        runner_name,
                        runner_id: minted.runner_id,
                        jit_config: Some(minted.jit_config),
                        state: LeaseStatus::Standby,
                        created_at: now_ts,
                        expires_at: i64::MAX,
                        reserve_mib: None,
                        work_disk_mib: None,
                        job_disk_mib: None,
                    };
                    let minted_at = OffsetDateTime::now_utc().unix_timestamp();
                    if let Err(e) = self.store.insert_minted_lease(&row, Some(minted_at)).await {
                        if self.is_leader_epoch(epoch) {
                            let _ = self.github.delete_runner(minted.runner_id).await;
                        }
                        return Err(e.into());
                    }
                    held.push(ActiveLease {
                        drone_id: drone.id.clone(),
                        class,
                        scope: Scope::Deploy,
                        state: LeaseState::Standby,
                        disk_mib: None,
                        mem_mib: None,
                        mem_floor_mib: None,
                        own_labels: Vec::new(),
                    });
                }
            }
        }
        Ok(None)
    }

    /// The version `drone` should run: from the gated rollout when it is on,
    /// otherwise the configured target (report-only mode), otherwise no
    /// instruction.
    pub fn desired_version(&self, drone: &str) -> Option<String> {
        if self.cfg.rollout_target_version.is_none() && self.cfg.rollout.follow_queen {
            // Only what the gate decided: no drone is told anything before
            // the first pass has a previous version to fall back to.
            return self
                .snapshot()
                .rollout
                .map(|r| desired_for(&r.state, drone).to_owned());
        }
        let target = self.cfg.rollout_target_version.as_ref()?;
        if self.cfg.rollout.previous_version.is_none() {
            return Some(target.clone());
        }
        self.snapshot()
            .rollout
            .map(|r| desired_for(&r.state, drone).to_owned())
    }

    /// Units already placed hold capacity like running leases.
    async fn unit_leases(&self) -> Vec<ActiveLease> {
        if !self.cfg.units.enabled {
            return Vec::new();
        }
        match self
            .store
            .units_in(&[UnitState::Leased, UnitState::Running])
            .await
        {
            Ok(units) => units
                .into_iter()
                .filter_map(|u| {
                    Some(ActiveLease {
                        drone_id: u.drone?,
                        class: u.class,
                        scope: u.scope,
                        // A unit placed and not yet acknowledged has not
                        // started writing: it holds its disk floor.
                        state: if u.state == UnitState::Running {
                            LeaseState::Running
                        } else {
                            LeaseState::Held
                        },
                        disk_mib: None,
                        mem_mib: None,
                        mem_floor_mib: None,
                        own_labels: Vec::new(),
                    })
                })
                .collect(),
            Err(e) => {
                tracing::warn!("reading units failed: {e}");
                Vec::new()
            }
        }
    }

    /// Time out, re-queue or fail units whose drone went quiet, and prune old
    /// finished ones.
    async fn advance_units(&self, now: i64, fresh: &BTreeSet<String>) -> Result<(), QueenError> {
        let cfg = &self.cfg.units;
        if !cfg.enabled {
            return Ok(());
        }
        for u in self
            .store
            .units_in(&[UnitState::Leased, UnitState::Running])
            .await?
        {
            let silent = u.drone.as_ref().is_none_or(|d| !fresh.contains(d));
            let unacked = u.state == UnitState::Leased
                && u.leased_at.is_some_and(|t| now - t > cfg.lease_ttl_secs);
            let overdue = u.state == UnitState::Running
                && u.started_at
                    .is_some_and(|t| now - t > i64::try_from(u.timeout_secs).unwrap_or(i64::MAX));
            if overdue {
                self.store
                    .fail_unit(&u.id, &format!("timed out after {}s", u.timeout_secs), now)
                    .await?;
            } else if silent || unacked {
                let why = if silent {
                    "drone went silent"
                } else {
                    "drone never started it"
                };
                self.store
                    .retry_or_fail(&u.id, u.attempt, cfg.max_attempts, why, now)
                    .await?;
            }
        }
        for u in self.store.units_in(&[UnitState::Queued]).await? {
            if u.awaiting_bundle && now - u.created_at > cfg.bundle_wait_secs {
                self.store
                    .fail_unit(&u.id, "the client's bundle never arrived", now)
                    .await?;
            }
        }
        self.store.prune_units(now - cfg.keep_secs).await?;
        Ok(())
    }

    /// Diagnostic writes never change admission or lease persistence.
    async fn record_placement(&self, record: PlacementRecord<'_>) {
        if let Err(e) = self.store.record_placement(record).await {
            tracing::warn!("placement history write failed: {e}");
        }
    }

    async fn record_unit_placements(
        &self,
        now: i64,
        history: &VecDeque<(String, String, PlacementOutcome, PlacementDecision)>,
    ) {
        let records: Vec<_> = history
            .iter()
            .map(|(key, client, outcome, decision)| PlacementRecord {
                at: now,
                kind: PlacementKind::Unit,
                key,
                client: Some(client),
                outcome: *outcome,
                decision,
            })
            .collect();
        if let Err(e) = self.store.record_placements(&records).await {
            tracing::warn!("placement history write failed: {e}");
        }
    }

    /// Copy only typed effective blockers, never raw environment values or
    /// free-form reasons, from the same snapshot used for admission.
    fn enrich_decisions(
        &self,
        decisions: &mut [PlacementDecision],
        rows: &HashMap<&str, &DroneRow>,
        toolchain: Option<&str>,
        now: i64,
    ) {
        for decision in decisions {
            let need = Need::for_class(
                &self.cfg.env_contract,
                decision.class,
                self.cfg.classes.spec(decision.class),
                toolchain,
            );
            for candidate in &mut decision.candidates {
                let facts = rows
                    .get(candidate.drone_id.as_str())
                    .and_then(|d| d.env_facts.as_ref());
                let verdict =
                    crate::envcontract::evaluate(&self.cfg.env_contract, facts, &need, now);
                if verdict.admit {
                    continue;
                }
                candidate.environment_checks = verdict
                    .checks
                    .iter()
                    .filter(|c| c.mode == Mode::Required && c.state != CheckState::Pass)
                    .map(|c| (c.kind, c.state))
                    .collect();
                if candidate
                    .environment_checks
                    .contains_key(&CheckKind::Capabilities)
                {
                    candidate.capability_checks =
                        capability_states(&self.cfg.env_contract, facts, decision.class, now);
                }
            }
        }
    }

    /// Place units fairly across clients, platforms and toolchains. A share
    /// pass precedes non-deploy CI; a borrowing pass consumes only leftover room.
    async fn place_units(
        &self,
        now: i64,
        drones: &[DroneState],
        capacities: &HashMap<String, Capacity>,
        mut base: Vec<ActiveLease>,
        policy: UnitPlacementPolicy<'_>,
    ) -> Result<Vec<Reservation>, QueenError> {
        if !self.cfg.units.enabled {
            return Ok(Vec::new());
        }
        // Background units take no reserved share and wait while any runner
        // demand is unmet.
        let hold_background = policy.share.is_some() || !policy.larger.is_empty();
        let queued: Vec<Unit> = self
            .store
            .units_in(&[UnitState::Queued])
            .await?
            .into_iter()
            .filter(|u| !(u.awaiting_bundle || u.background && hold_background))
            .collect();
        if queued.is_empty() {
            return Ok(Vec::new());
        }
        let inflight = self
            .store
            .units_in(&[UnitState::Leased, UnitState::Running])
            .await?;
        let rows = self.store.drones().await?;
        let rows_by_id: HashMap<&str, &DroneRow> =
            rows.iter().map(|d| (d.name.as_str(), d)).collect();
        let admission = self.cfg.admission.as_ref().map(|a| a.thresholds());
        // Platform and toolchain determine the contract snapshot, independently
        // of unit class/scope. Share it across queued units while keeping blocked
        // hosts visible to diagnostics and scope eligibility per request.
        let mut groups: BTreeMap<UnitGroupKey<'_>, Vec<DroneState>> = BTreeMap::new();
        let mut backlogs: BTreeMap<UnitGroupKey<'_>, BTreeMap<(Class, Scope), u32>> =
            BTreeMap::new();
        for u in &queued {
            let key = (u.platform.as_str(), u.rust_toolchain.as_deref());
            groups.entry(key).or_insert_with(|| {
                let group: Vec<DroneState> = drones
                    .iter()
                    .filter(|d| d.trust.runs_units())
                    .filter(|d| admission::unit_host(&d.id, capacities, &rows_by_id, &u.platform))
                    .map(|d| {
                        let mut d = d.clone();
                        let mut blocked = blocked_classes(
                            &self.cfg.env_contract,
                            rows_by_id
                                .get(d.id.as_str())
                                .and_then(|r| r.env_facts.as_ref()),
                            &self.cfg.classes,
                            u.rust_toolchain.as_deref(),
                            now,
                        );
                        if let Some(cap) = capacities.get(&d.id) {
                            let facts = rows_by_id
                                .get(d.id.as_str())
                                .and_then(|row| row.env_facts.as_ref());
                            blocked.extend(
                                fresh_disk_admissions(
                                    &self.cfg.env_contract,
                                    cap.free_disk_mib,
                                    facts,
                                    now,
                                )
                                .blocked_classes,
                            );
                        }
                        merge_blocked_classes(
                            &mut blocked,
                            self.cfg.units.disallowed_classes(&d.id),
                        );
                        // A deploy-only cloud machine takes no other scope.
                        if !self.cfg.units.cloud
                            && self.cfg.drone_expiry.is_burst(&d.id)
                            && d.trust != crate::classes::Trust::DeployOnly
                        {
                            merge_blocked_classes(&mut blocked, Class::ALL);
                        }
                        d.blocked_classes = blocked;
                        d
                    })
                    .collect();
                group
            });
            let count = backlogs
                .entry(key)
                .or_default()
                .entry((u.class, u.scope))
                .or_default();
            *count = count.saturating_add(1);
        }
        let eligible: BTreeSet<&str> = queued
            .iter()
            .flat_map(|u| {
                groups[&(u.platform.as_str(), u.rust_toolchain.as_deref())]
                    .iter()
                    .filter(|d| {
                        d.accepting
                            && d.trust.admits(u.scope)
                            && d.admission(admission).admits(u.class, u.scope)
                            && !d.blocked_classes.contains(&u.class)
                            && max_slots(d, u.class, self.cfg.classes.spec(u.class)) > 0
                    })
                    .map(|d| d.id.as_str())
            })
            .collect();
        let (vcpu, mem, slots) = drones
            .iter()
            .filter(|d| eligible.contains(d.id.as_str()))
            .fold((0u64, 0u64, 0u64), |(c, m, slots), d| {
                // The lease slots the drone offers to a mix of classes: class
                // caps bound single classes, not the mix, so they are left out.
                let uncapped = crate::allocator::DroneState {
                    class_caps: std::collections::BTreeMap::new(),
                    ..d.clone()
                };
                let capacity = Class::ALL
                    .into_iter()
                    .map(|class| max_slots(&uncapped, class, self.cfg.classes.spec(class)))
                    .max()
                    .unwrap_or(0);
                (
                    c.saturating_add(u64::from(d.vcpu)),
                    m.saturating_add(d.mem_mib),
                    slots.saturating_add(u64::from(capacity)),
                )
            });
        let (mut used_cpu, mut used_mem, mut used_slots) = inflight
            .iter()
            .filter(|u| u.drone.as_deref().is_some_and(|d| eligible.contains(d)))
            .fold((0u64, 0u64, 0u64), |(c, m, slots), u| {
                let spec = self.cfg.classes.spec(u.class);
                (
                    c.saturating_add(u64::from(spec.vcpu)),
                    m.saturating_add(spec.mem_mib),
                    slots.saturating_add(1),
                )
            });
        let budget = policy.share.map(|percent| {
            let portion = |n: u64| n.saturating_mul(u64::from(percent)).div_ceil(100);
            (portion(vcpu), portion(mem), portion(slots))
        });
        let mut loads: BTreeMap<&str, usize> = BTreeMap::new();
        for u in &inflight {
            *loads.entry(&u.client).or_default() += 1;
        }
        let mut cursors = self
            .unit_cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut turns = unit_turns::UnitTurns::new(
            now,
            self.cfg.starvation_after_secs,
            &queued,
            self.store.units_last_placed().await?,
        );
        let mut remaining: Vec<usize> = (0..queued.len()).collect();
        let mut reservations = policy.reserved.to_vec();
        let mut placed = Vec::new();
        let mut history = VecDeque::new();
        while !remaining.is_empty() {
            // The share is a soft boundary: allow one whole unit to cross it,
            // so even a one-slot fleet and heavy units can make progress.
            if budget
                .is_some_and(|(c, m, slots)| used_cpu >= c || used_mem >= m || used_slots >= slots)
            {
                break;
            }
            let next = remaining
                .iter()
                .enumerate()
                .min_by_key(|(_, i)| {
                    let u = &queued[**i];
                    let starving = turns.starving(u.created_at);
                    let after_cursor = cursors.get(&u.scope).is_none_or(|last| &u.client > last);
                    (
                        u.background,
                        u.scope,
                        std::cmp::Reverse(starving),
                        starving.then(|| {
                            // The class unserved longest, then the larger.
                            std::cmp::Reverse((turns.unserved_secs(u.class, u.scope), u.class))
                        }),
                        loads.get(u.client.as_str()).copied().unwrap_or(0),
                        std::cmp::Reverse(after_cursor),
                        &u.client,
                        u.created_at,
                        &u.id,
                    )
                })
                .map(|(i, _)| i)
                .expect("remaining is nonempty");
            let i = remaining.remove(next);
            let u = &queued[i];
            let key = (u.platform.as_str(), u.rust_toolchain.as_deref());
            let mut group = groups[&key].clone();
            if u.background {
                // Never a paid cloud machine, whatever `units.cloud` says.
                group.retain(|d| !self.cfg.drone_expiry.is_burst(&d.id));
            }
            let backlog: Vec<Demand> = backlogs[&key]
                .iter()
                .filter(|(_, count)| **count > 0)
                .map(|(&(class, scope), &count)| Demand {
                    class,
                    scope,
                    count,
                })
                .collect();
            let mut allocation = allocate_reserved_with_backlog(
                &AllocatorInput {
                    classes: self.cfg.classes.clone(),
                    demand: vec![Demand {
                        class: u.class,
                        scope: u.scope,
                        count: 1,
                    }],
                    drones: group,
                    // Pending runner leases must consume room without offsetting
                    // unit demand: they execute a different queue's work.
                    leases: base
                        .iter()
                        .cloned()
                        .map(|mut l| {
                            if l.state != LeaseState::Running {
                                l.state = LeaseState::Held;
                            }
                            l
                        })
                        .collect(),
                    warm_floors: Vec::new(),
                    queue_ages: vec![QueueAge {
                        class: u.class,
                        scope: u.scope,
                        oldest_age_secs: u64::try_from(now.saturating_sub(u.created_at))
                            .unwrap_or(0),
                    }],
                    served: Vec::new(),
                    starvation_after_secs: self.cfg.starvation_after_secs,
                    weights: ScoreWeights::default(),
                    admission,
                    pr_turn: PrTurn::default(),
                    larger_hold: LargerHold::with_elsewhere(policy.larger.to_vec()),
                    mint_mem_mib: Default::default(),
                    mint_fit: Default::default(),
                },
                &reservations,
                &backlog,
            );
            for r in allocation.reserved_for {
                // Background work holds no drone back for itself.
                if u.background {
                    continue;
                }
                if !reservations.iter().any(|old| old.drone_id == r.drone_id) {
                    reservations.push(r.clone());
                    placed.push(r);
                }
            }
            self.enrich_decisions(
                &mut allocation.decisions,
                &rows_by_id,
                u.rust_toolchain.as_deref(),
                now,
            );
            let leased = match allocation.grants.first() {
                Some(g) => self.store.lease_unit(&u.id, &g.drone_id, now).await,
                None => Ok(false),
            };
            let outcome = if allocation.grants.is_empty() {
                PlacementOutcome::Unplaced
            } else if matches!(leased, Ok(true)) {
                PlacementOutcome::Granted
            } else {
                PlacementOutcome::Failed
            };
            for decision in allocation.decisions {
                // Only the newest retained records can survive store pruning.
                if history.len() == MAX_HISTORY as usize {
                    history.pop_front();
                }
                let outcome = if decision.winner.is_none() {
                    PlacementOutcome::Unplaced
                } else {
                    outcome
                };
                history.push_back((u.id.clone(), u.client.clone(), outcome, decision));
            }
            let leased = match leased {
                Ok(leased) => leased,
                Err(e) => {
                    self.record_unit_placements(now, &history).await;
                    return Err(e.into());
                }
            };
            if leased && let Some(g) = allocation.grants.first() {
                // Only persisted leases cover backlog; failed and attempted
                // unplaced work continues to contribute to demand pressure.
                let count = backlogs
                    .get_mut(&key)
                    .and_then(|counts| counts.get_mut(&(u.class, u.scope)))
                    .expect("queued unit has a backlog count");
                *count = count.saturating_sub(1);
                if !u.background {
                    turns.placed(u.class, u.scope);
                }
                let lease = ActiveLease {
                    drone_id: g.drone_id.clone(),
                    class: g.class,
                    scope: g.scope,
                    state: LeaseState::Held,
                    disk_mib: None,
                    mem_mib: None,
                    mem_floor_mib: None,
                    own_labels: Vec::new(),
                };
                base.push(lease);
                let spec = self.cfg.classes.spec(u.class);
                used_cpu = used_cpu.saturating_add(u64::from(spec.vcpu));
                used_mem = used_mem.saturating_add(spec.mem_mib);
                used_slots = used_slots.saturating_add(1);
                *loads.entry(&u.client).or_default() += 1;
                cursors.insert(u.scope, u.client.clone());
                self.unit_cursor
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(u.scope, u.client.clone());
                tracing::info!("unit {} placed on {}", u.id, g.drone_id);
            }
        }
        self.record_unit_placements(now, &history).await;
        Ok(placed)
    }

    /// Keep what the job `lease`'s runner picked up asked for in free work
    /// disk, so the running lease holds that and not what its runner was
    /// minted with (`coverage::as_active`). An answer without labels says
    /// nothing, and leaves the runner's label standing.
    async fn note_job_disk(&self, lease: &LeaseRow, job: &WorkflowJob) -> Result<(), QueenError> {
        if let Some(labels) = job.labels.as_deref() {
            let asked = crate::classes::disk_labels_mib(labels).unwrap_or(0);
            self.store.set_lease_job_disk(&lease.id, asked).await?;
        }
        Ok(())
    }

    /// Fill the existing telemetry owner from GitHub's job records. The durable
    /// binding is needed because a workflow can finish between queue polls; a
    /// transient cache would lose that final outcome on a queen restart.
    async fn collect_job_telemetry(
        &self,
        observed: &[(&str, WorkflowJob)],
        queued: &[QueuedJob],
        now: i64,
    ) -> Result<Option<JobFitStart>, QueenError> {
        let prefix = self.runner_prefix();
        if let Err(e) = self
            .store
            .observe_job_queue(queued, &self.cfg.classes)
            .await
        {
            tracing::warn!("could not store queued job timestamps: {e}");
        }
        let by_job: HashMap<_, _> = observed
            .iter()
            .map(|(repo, job)| ((*repo, job.id), job))
            .collect();
        for (repo, job) in observed {
            if !job
                .runner_name
                .as_deref()
                .is_some_and(|name| name.starts_with(&prefix))
            {
                continue;
            }
            if let (Some(id), Some(name)) = (job.runner_id, job.runner_name.as_deref())
                && let Some(lease) = self.store.lease_for_runner(id, name).await?
            {
                if job.status != "completed" || job.telemetry(repo).is_some() {
                    self.note_job_queue(&lease, repo, job).await;
                    self.store.remember_job(&lease, repo, job.id, now).await?;
                }
                let requested = job_resource_requests(job);
                self.store
                    .bind_lease_host_job(&lease, repo, job.run_id, job.id, &job.name, requested)
                    .await?;
                self.note_job_disk(&lease, job).await?;
                let workflow = (job.workflow_id, job.workflow_name.as_deref());
                self.store
                    .set_lease_job(&lease.id, repo, workflow, &job.name)
                    .await?;
            }
        }
        let mut pending = self.store.pending_jobs().await?;
        if !pending.is_empty() {
            // Rotate the starting point so a slow old job cannot starve later ones.
            let tick =
                now.div_euclid(i64::try_from(self.cfg.poll_interval_secs).unwrap_or(i64::MAX));
            let offset = tick.rem_euclid(pending.len() as i64) as usize;
            pending.rotate_left(offset);
        }
        let mut lookups = 0;
        for (lease, repo, id) in pending {
            let job = if let Some(job) = by_job.get(&(repo.as_str(), id)) {
                Cow::Borrowed(*job)
            } else {
                if lookups >= 16 {
                    continue;
                }
                lookups += 1;
                match tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    self.github.job(&repo, id),
                )
                .await
                {
                    Ok(Ok(job)) => Cow::Owned(job),
                    Ok(Err(GithubError::Status { status: 404, .. })) => {
                        self.store.forget_job(&lease.id).await?;
                        continue;
                    }
                    Ok(Err(e)) => {
                        tracing::warn!("job {repo}/{id} telemetry unavailable: {e}");
                        continue;
                    }
                    Err(_) => {
                        tracing::warn!("job {repo}/{id} telemetry lookup timed out");
                        continue;
                    }
                }
            };
            if job.id != id
                || job.runner_id != Some(lease.runner_id)
                || job.runner_name.as_deref() != Some(lease.runner_name.as_str())
            {
                continue;
            }
            self.note_job_queue(&lease, &repo, &job).await;
            let requested = job_resource_requests(&job);
            self.store
                .bind_lease_host_job(&lease, &repo, job.run_id, job.id, &job.name, requested)
                .await?;
            self.note_job_disk(&lease, &job).await?;
            let workflow = (job.workflow_id, job.workflow_name.as_deref());
            self.store
                .set_lease_job(&lease.id, &repo, workflow, &job.name)
                .await?;
            if let Some((telemetry, duration, finished)) = job.telemetry(&repo) {
                self.store
                    .record_github_telemetry(&lease, &telemetry, duration, finished)
                    .await?;
            }
            if job.status == "completed" {
                // A terminal response with unusable timing cannot yield a sample.
                self.store.forget_job(&lease.id).await?;
            }
        }
        self.resolve_killed_jobs(now).await;
        let mut cursor = self
            .job_fit_start_cursor
            .lock()
            .expect("job fit start cursor poisoned");
        let started = next_started_job_fit(observed, cursor.as_ref());
        if let Some(started) = &started {
            *cursor = Some(started.cursor.clone());
        }
        Ok(started)
    }

    async fn note_job_queue(&self, lease: &LeaseRow, repo: &str, job: &WorkflowJob) {
        let Some((class, scope)) = job
            .labels
            .as_deref()
            .and_then(|labels| self.cfg.classes.labels_scope(labels))
        else {
            return;
        };
        if let Err(e) = self
            .store
            .bind_job_queue(lease, repo, job, (class, scope))
            .await
        {
            tracing::warn!("could not store queue timings for {repo}/{}: {e}", job.id);
        }
    }

    /// Learned drone profiles, recomputed from telemetry at most every
    /// `profiles.refresh_secs`. Empty when profiles are off.
    async fn profiles(&self, now: i64) -> Vec<ClassProfile> {
        let settings = &self.cfg.profiles;
        if !settings.enabled {
            return Vec::new();
        }
        let refresh = i64::try_from(settings.refresh_secs).unwrap_or(i64::MAX);
        let cached = self
            .profile_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some((at, profiles)) = &cached
            && (0..refresh).contains(&(now - at))
        {
            return profiles.clone();
        }
        let since = now.saturating_sub(i64::from(settings.window_days) * 86_400);
        match self.store.telemetry_since(since, MAX_REPORT_ROWS).await {
            Ok(rows) => {
                let profiles = build_profiles(&rows, settings);
                *self
                    .profile_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((now, profiles.clone()));
                profiles
            }
            Err(e) => {
                tracing::warn!("profile refresh failed: {e}");
                cached.map(|(_, p)| p).unwrap_or_default()
            }
        }
    }

    /// Evaluate host health from recent telemetry and apply the automatic
    /// quarantine, probation and release actions it decides.
    async fn assess_health(&self, now: i64) -> Result<(), QueenError> {
        let settings = &self.cfg.health;
        let rows = self.store.drones().await?;
        let window = i64::try_from(settings.window_secs).unwrap_or(i64::MAX);
        // Probation proof needs outcomes since the probation began, which can
        // predate the window if no work came.
        let since = rows
            .iter()
            .filter_map(|d| d.probation_since)
            .fold(now.saturating_sub(window), i64::min);
        let outcomes: Vec<Outcome> = self
            .store
            .telemetry_since(since, MAX_REPORT_ROWS)
            .await?
            .iter()
            .filter_map(outcome_of)
            .collect();
        let infos: Vec<DroneInfo> = rows
            .iter()
            .map(|d| DroneInfo {
                name: d.name.clone(),
                fresh: d
                    .last_heartbeat
                    .is_some_and(|t| now - t <= self.cfg.drone_stale_secs),
                hold: d.hold(),
                cleared_at: d.health_cleared_at,
            })
            .collect();
        let eval = evaluate(now, settings, &infos, &outcomes);
        for action in &eval.actions {
            self.store.apply_health_action(action, now).await?;
            tracing::warn!("health: {} {}", action.event(), action.drone());
        }
        self.update_snapshot(|s| {
            s.health = eval.drones;
            s.health_systemic = eval.systemic;
        });
        Ok(())
    }

    /// Bring lease state in line with GitHub; returns the leases still active.
    async fn reconcile(
        &self,
        ours: &HashMap<&str, &Runner>,
        now: i64,
        epoch: u64,
    ) -> Result<Vec<LeaseRow>, QueenError> {
        let mut still_active = Vec::new();
        let mut drones = None;
        for mut lease in self.store.active_leases().await? {
            if !self.is_leader_epoch(epoch) {
                return Ok(still_active);
            }
            let runner = ours.get(lease.runner_name.as_str());
            let overdue = now - lease.created_at > self.cfg.lease_max_secs;
            let standby = lease.state == LeaseStatus::Standby;
            // A standby waits for its drone indefinitely: only `lease_max_secs`
            // rotates it.
            let never_came_online =
                !standby && now > lease.expires_at && runner.is_none_or(|r| r.status != "online");
            match runner {
                _ if overdue => {
                    self.note_unreported_end(&lease, now, epoch, &mut drones)
                        .await;
                    self.end(&lease, runner.copied(), LeaseStatus::Expired, now, epoch)
                        .await?
                }
                Some(r) if r.busy => {
                    if matches!(lease.state, LeaseStatus::Pending | LeaseStatus::Standby) {
                        if !self.is_leader_epoch(epoch) {
                            return Ok(still_active);
                        }
                        self.store
                            .set_state(&lease.id, LeaseStatus::Running, now)
                            .await?;
                        lease.state = LeaseStatus::Running;
                    }
                    still_active.push(lease);
                }
                // Ephemeral runners deregister after their one job.
                // A standby whose registration is gone was started and has
                // finished (or GitHub dropped it): the next tick mints another.
                None if matches!(lease.state, LeaseStatus::Running | LeaseStatus::Standby) => {
                    self.note_unreported_end(&lease, now, epoch, &mut drones)
                        .await;
                    if !self.is_leader_epoch(epoch) {
                        return Ok(still_active);
                    }
                    self.store
                        .set_state(&lease.id, LeaseStatus::Done, now)
                        .await?;
                }
                // A running lease whose runner went offline (not busy, still
                // registered) is ended here too: classify it like the others.
                _ if never_came_online => {
                    self.note_unreported_end(&lease, now, epoch, &mut drones)
                        .await;
                    self.end(&lease, runner.copied(), LeaseStatus::Expired, now, epoch)
                        .await?
                }
                _ => still_active.push(lease),
            }
        }
        Ok(still_active)
    }

    async fn end(
        &self,
        lease: &LeaseRow,
        runner: Option<&Runner>,
        to: LeaseStatus,
        now: i64,
        epoch: u64,
    ) -> Result<(), QueenError> {
        if !self.is_leader_epoch(epoch) {
            return Ok(());
        }
        self.store.set_state(&lease.id, to, now).await?;
        if let Some(r) = runner
            && self.is_leader_epoch(epoch)
        {
            // Best effort: the reaper retries next tick.
            if let Err(e) = self.github.delete_runner(r.id).await {
                tracing::warn!("delete runner {} failed: {e}", r.name);
            }
        }
        Ok(())
    }

    /// Delete offline `<prefix>-*` registrations that no active lease owns.
    async fn reap(&self, ours: &HashMap<&str, &Runner>, active: &[LeaseRow], epoch: u64) {
        let owned: HashSet<&str> = active.iter().map(|l| l.runner_name.as_str()).collect();
        for (name, r) in ours {
            if !self.is_leader_epoch(epoch) {
                return;
            }
            if !owned.contains(name)
                && r.status == "offline"
                && !r.busy
                && let Err(e) = self.github.delete_runner(r.id).await
            {
                tracing::warn!("reap runner {name} failed: {e}");
            }
        }
    }

    fn summarize(
        &self,
        jobs: &[QueuedJob],
        now: OffsetDateTime,
    ) -> (
        Vec<QueueEntry>,
        Vec<Demand>,
        Vec<QueueAge>,
        BTreeMap<Class, QueuedFamilies>,
    ) {
        let mut by: BTreeMap<(Class, Scope), (u32, u64)> = BTreeMap::new();
        let mut families: BTreeMap<(Class, Scope), QueuedFamilies> = BTreeMap::new();
        for job in jobs {
            let Some((class, scope)) = job
                .labels
                .iter()
                .find_map(|l| self.cfg.classes.parse_label(l))
            else {
                continue;
            };
            let e = by.entry((class, scope)).or_default();
            e.0 += 1;
            e.1 = e.1.max(age_secs(now, job.created_at));
            *families
                .entry((class, scope))
                .or_default()
                .entry(family_of(&job.name))
                .or_default() += 1;
        }
        let queue = by
            .iter()
            .map(|(&(class, scope), &(queued, oldest_age_secs))| QueueEntry {
                label: self.cfg.classes.job_label(class, scope),
                class,
                scope,
                queued,
                oldest_age_secs,
                families: {
                    let mut top: Vec<(String, u32)> = families
                        .get(&(class, scope))
                        .map(|f| f.iter().map(|(k, v)| (k.clone(), *v)).collect())
                        .unwrap_or_default();
                    top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    top.truncate(QUEUE_FAMILIES_SHOWN);
                    top
                },
            })
            .collect();
        let demand = by
            .iter()
            .map(|(&(class, scope), &(count, _))| Demand {
                class,
                scope,
                count,
            })
            .collect();
        let ages = by
            .iter()
            .map(|(&(class, scope), &(_, oldest_age_secs))| QueueAge {
                class,
                scope,
                oldest_age_secs,
            })
            .collect();
        (queue, demand, ages, families_by_class(&families))
    }

    /// Log drones that went stale since the last pass, raise or clear the
    /// capacity alarm per class, and raise or clear `deploy_uncovered` from
    /// `deploy_live`, the fresh accepting drones that admit deploy jobs.
    /// Returns the alarm state for the snapshot.
    async fn watch_fleet(
        &self,
        now: i64,
        rows: &[DroneRow],
        fresh: &BTreeSet<String>,
        (idle, queue_ages, unmet): (&[ClassIdle], &[QueueAge], &[Unmet]),
        deploy_live: Vec<String>,
        (jobs, idle_runners, picked_jobs, runners): (
            &[QueuedJob],
            &[stuck_jobs::IdleRunner],
            &[stuck_jobs::PickedJob],
            &[Runner],
        ),
    ) -> (
        BTreeMap<Class, i64>,
        BTreeSet<Class>,
        DeployCoverage,
        Vec<StuckJob>,
    ) {
        let alarm = &self.cfg.capacity_alarm;
        let mut stale = capacity_alarm::stale_drones(rows, fresh, now);
        // A starved class whose burst relief is held by the enrollment
        // breaker says so, so the alarm names the lever.
        match crate::control::breaker_view(self).await {
            Ok(view) => {
                if let Some(line) = view.and_then(|b| b.tripped_line()) {
                    stale = format!("{stale}; {line}");
                }
            }
            Err(e) => tracing::warn!("capacity alarm: read burst breaker failed: {e}"),
        }
        let mut events: Vec<(String, &'static str, String)> = Vec::new();
        let state = {
            let mut w = self.watch.lock().expect("fleet watch lock");
            if let Some(prev) = &w.prev_fresh {
                for d in rows
                    .iter()
                    .filter(|d| prev.contains(&d.name) && !fresh.contains(&d.name))
                {
                    let age = d.last_heartbeat.map_or(-1, |t| now - t);
                    events.push((
                        d.name.clone(),
                        "drone_stale",
                        format!("no heartbeat for {age}s"),
                    ));
                }
            }
            w.prev_fresh = Some(fresh.clone());
            let w = &mut *w;
            capacity_alarm::starved_pass(
                (&mut w.starved_since, &mut w.raised),
                alarm,
                now,
                (idle, queue_ages, unmet),
                &stale,
                &mut events,
            );
            events.extend(capacity_alarm::deploy_pass(
                &mut w.deploy,
                alarm,
                now,
                (rows, fresh),
                deploy_live,
                unmet,
            ));
            let stuck = stuck_jobs::stuck_pass(
                &mut w.stuck,
                alarm,
                &self.cfg.classes,
                now,
                (jobs, idle_runners, picked_jobs, runners),
                &mut events,
            );
            (
                w.starved_since.clone(),
                w.raised.clone(),
                w.deploy.clone(),
                stuck,
            )
        };
        for (drone, event, reason) in events {
            tracing::warn!("{event} {drone}: {reason}");
            if let Err(e) = self
                .store
                .record_health_event(now, &drone, event, &reason)
                .await
            {
                tracing::warn!("record {event} failed: {e}");
            }
        }
        state
    }

    pub(crate) fn class_slots(&self, drones: &[DroneState]) -> BTreeMap<Class, u32> {
        Class::ALL
            .into_iter()
            .map(|c| {
                let spec = self.cfg.classes.spec(c);
                (
                    c,
                    drones
                        .iter()
                        .filter(|d| d.accepting && !d.blocked_classes.contains(&c))
                        .map(|d| max_slots(d, c, spec))
                        .sum(),
                )
            })
            .collect()
    }
}

mod abandoned;
mod admission;
mod authority;
mod build;
mod burst_discover;
mod burst_enrollment;
mod burst_tick;
mod capacity_alarm;
mod coverage;
mod families;
mod hostlost;
mod idle_pending;
mod job_memory;
mod leadership;
mod pinned;
mod rollout_pass;
mod static_runners;
mod stuck_jobs;
mod tick_clock;
mod unit_turns;
#[cfg(test)]
use admission::pressure_window_mean;
pub use build::QueenBuild;
use burst_tick::{BurstPassInputs, BurstSim, BurstTick};
pub use capacity_alarm::DeployCoverage;
pub(crate) use coverage::as_active;
use coverage::{less_freed, placed, promotions, served_ages, standby_hosts, standbys_to_yield};
use families::{families_by_class, placement_profiles};
pub use leadership::LeadershipStatus;
pub use pinned::jit_labels;
pub use static_runners::{OfflineRunner, StaticRunners};
use static_runners::{offline_static_runners, static_runners};
pub use stuck_jobs::{StuckJob, StuckReason};

#[cfg(test)]
mod tests;
