//! SQLite bookkeeping: enrolled drones and lease history.
//!
//! Back up enrollment hashes and pending job bindings. The queen re-derives
//! active capacity from GitHub and drone heartbeats, but losing a binding can
//! lose the completion sample once its workflow leaves the active queue.

#[path = "store/parked_runs.rs"]
mod parked_runs;
pub use parked_runs::ParkedRun;

use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqlitePoolOptions};
use sqlx::{ConnectOptions, Connection, QueryBuilder, Row, Sqlite, SqlitePool};

use crate::allocator::{DroneState, HostCaps};
use crate::api::{CacheStat, UpdateOutcome};
use crate::classes::{Class, Scope, Trust};
use crate::envcontract::EnvFacts;
use crate::health::{Action, Hold};
use crate::probe::Capacity;
use crate::reclaim::{DeletionRecord, ReclaimStats};
use crate::rollout::RolloutState;
use crate::secret::Secret;
use crate::telemetry::JobOutcome;

// 805 binds per query stay below SQLite's default 999-parameter limit.
const MAX_PLACEMENT_WINDOWS_PER_QUERY: usize = 400;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS queen_leader (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    holder TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    generation INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS drones (
    name           TEXT PRIMARY KEY,
    token_hash     TEXT NOT NULL UNIQUE,
    enrolled_at    INTEGER NOT NULL,
    last_heartbeat INTEGER,
    first_heartbeat INTEGER,
    capacity       TEXT,
    caps           TEXT,
    accepting      INTEGER NOT NULL DEFAULT 1,
    cache_stats    TEXT,
    quarantined    INTEGER NOT NULL DEFAULT 0,
    quarantine_reason TEXT,
    version        TEXT,
    last_update_outcome TEXT,
    last_update_received_at_ms INTEGER,
    extra_labels   TEXT,
    bids           TEXT, -- unused: drones no longer bid
    quarantine_source TEXT,
    quarantined_at INTEGER,
    probation_since INTEGER,
    quarantine_strikes INTEGER NOT NULL DEFAULT 0,
    health_cleared_at INTEGER,
    version_since INTEGER,
    reclaim TEXT,
    env_facts TEXT,
    trust TEXT NOT NULL DEFAULT 'shared'
);
CREATE TABLE IF NOT EXISTS drone_tokens (
    name       TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    enrolled_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS borg_migrations (
    version INTEGER PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS reclaim_log (
    drone      TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    at         INTEGER NOT NULL,
    path       TEXT NOT NULL,
    kind       TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    reason     TEXT NOT NULL,
    outcome    TEXT NOT NULL,
    error      TEXT,
    PRIMARY KEY (drone, seq)
);
CREATE INDEX IF NOT EXISTS reclaim_log_at ON reclaim_log(at);
-- Diagnostic metadata only, owned and pruned with the queen's existing store.
CREATE TABLE IF NOT EXISTS placement_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('runner', 'unit')),
    key TEXT NOT NULL,
    client TEXT,
    outcome TEXT NOT NULL,
    decision TEXT NOT NULL,
    CHECK ((kind = 'runner' AND client IS NULL) OR (kind = 'unit' AND client IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS placement_history_key ON placement_history(kind, key, id);
-- Latest direct allocator-input fit per queued GitHub job; never joined by time overlap.
CREATE TABLE IF NOT EXISTS job_fit_history (
    repo TEXT NOT NULL,
    run_id INTEGER NOT NULL,
    job_id INTEGER NOT NULL,
    at INTEGER NOT NULL,
    evidence TEXT NOT NULL,
    PRIMARY KEY (repo, run_id, job_id)
);
CREATE INDEX IF NOT EXISTS job_fit_history_run ON job_fit_history(run_id, repo, job_id);
CREATE TABLE IF NOT EXISTS job_fit_pass_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    at INTEGER NOT NULL,
    truncated INTEGER NOT NULL CHECK (truncated IN (0, 1))
);
-- Branch and pull-request heads as last read by the head watcher, and the
-- log of what changed between reads (see heads.rs).
CREATE TABLE IF NOT EXISTS watched_repos (
    repo      TEXT PRIMARY KEY,
    seeded_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS watched_heads (
    repo       TEXT NOT NULL,
    ref        TEXT NOT NULL,
    sha        TEXT NOT NULL,
    changed_at INTEGER NOT NULL,
    PRIMARY KEY (repo, ref)
);
CREATE TABLE IF NOT EXISTS head_changes (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,
    repo    TEXT NOT NULL,
    ref     TEXT NOT NULL,
    old_sha TEXT,
    new_sha TEXT,
    at      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS clients (
    name       TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS units (
    id               TEXT PRIMARY KEY,
    key              TEXT NOT NULL,
    repo             TEXT NOT NULL,
    tree_sha         TEXT NOT NULL,
    argv             TEXT NOT NULL,
    platform         TEXT NOT NULL,
    toolchain        TEXT NOT NULL,
    rust_toolchain   TEXT,
    class            TEXT NOT NULL,
    timeout_secs     INTEGER NOT NULL,
    client           TEXT NOT NULL,
    state            TEXT NOT NULL,
    drone            TEXT,
    attempt          INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    leased_at        INTEGER,
    started_at       INTEGER,
    finished_at      INTEGER,
    exit_code        INTEGER,
    duration_secs    INTEGER,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    failure          TEXT,
    log_bytes        INTEGER NOT NULL DEFAULT 0,
    awaiting_bundle  INTEGER NOT NULL DEFAULT 0,
    bundle_bytes     INTEGER NOT NULL DEFAULT 0,
    watched_at       INTEGER
);
CREATE TABLE IF NOT EXISTS unit_bundles (
    unit_id    TEXT PRIMARY KEY,
    data       BLOB NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS units_active_key ON units(key) WHERE state IN ('queued', 'leased', 'running');
CREATE INDEX IF NOT EXISTS units_state ON units(state, created_at);
-- Reuse the newest successful receipt without scanning every completed unit.
CREATE INDEX IF NOT EXISTS units_receipt ON units(key, finished_at DESC) WHERE state = 'done' AND exit_code = 0;
-- Each queen tick checks the same expiry range for bundles, logs and units.
CREATE INDEX IF NOT EXISTS units_expiry ON units(state, finished_at) WHERE state IN ('done', 'failed');
CREATE TABLE IF NOT EXISTS unit_logs (
    unit_id TEXT NOT NULL,
    offset  INTEGER NOT NULL,
    data    BLOB NOT NULL,
    PRIMARY KEY (unit_id, offset)
);
CREATE TABLE IF NOT EXISTS rollout_state (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    state      TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS rollout_log (
    id    INTEGER PRIMARY KEY AUTOINCREMENT,
    at    INTEGER NOT NULL,
    event TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS health_log (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    at       INTEGER NOT NULL,
    drone    TEXT NOT NULL,
    event    TEXT NOT NULL,
    reason   TEXT,
    evidence TEXT
);
CREATE TABLE IF NOT EXISTS leases (
    id           TEXT PRIMARY KEY,
    drone        TEXT NOT NULL REFERENCES drones(name),
    class        TEXT NOT NULL,
    scope        TEXT NOT NULL,
    labels       TEXT NOT NULL,
    runner_name  TEXT NOT NULL,
    runner_id    INTEGER NOT NULL,
    jit_config   TEXT,
    state        TEXT NOT NULL,
    created_at   INTEGER NOT NULL,
    minted_at    INTEGER,
    expires_at   INTEGER NOT NULL,
    finished_at  INTEGER,
    exit_code    INTEGER,
    duration_secs INTEGER,
    peak_rss_mib INTEGER,
    peak_work_disk_mib INTEGER,
    peak_cache_slot_disk_mib INTEGER,
    outcome TEXT NOT NULL DEFAULT 'unknown'
);
CREATE INDEX IF NOT EXISTS leases_state ON leases(state);
CREATE INDEX IF NOT EXISTS leases_runner ON leases(runner_id, runner_name);
-- Recover observed job identity after a queen restart, until GitHub reports completion.
CREATE TABLE IF NOT EXISTS lease_jobs (
    lease_id TEXT PRIMARY KEY REFERENCES leases(id) ON DELETE CASCADE,
    repo TEXT NOT NULL,
    job_id INTEGER NOT NULL,
    observed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS job_telemetry (
    lease_id        TEXT PRIMARY KEY,
    drone           TEXT NOT NULL,
    class           TEXT NOT NULL,
    scope           TEXT NOT NULL,
    repo            TEXT NOT NULL,
    run_id          INTEGER NOT NULL,
    job_name        TEXT NOT NULL,
    conclusion      TEXT NOT NULL,
    failure_class   TEXT NOT NULL,
    duration_secs   INTEGER NOT NULL,
    queue_wait_secs INTEGER,
    steps           TEXT NOT NULL,
    finished_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS job_telemetry_finished ON job_telemetry(finished_at);
CREATE TABLE IF NOT EXISTS github_job_queue (
    repo TEXT NOT NULL,
    job_id INTEGER NOT NULL,
    run_id INTEGER,
    created_at INTEGER NOT NULL,
    first_seen_at INTEGER,
    lease_id TEXT,
    placement_at INTEGER,
    started_at INTEGER,
    vm_boot_secs INTEGER,
    class TEXT,
    scope TEXT,
    PRIMARY KEY (repo, job_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS github_job_queue_lease ON github_job_queue(lease_id);
CREATE INDEX IF NOT EXISTS github_job_queue_created ON github_job_queue(created_at);
-- Host load at lease start and end, with the GitHub job the lease ran; see
-- hostdiag.rs. Pruned after seven days and to a row cap.
CREATE TABLE IF NOT EXISTS lease_hosts (
    lease_id      TEXT PRIMARY KEY,
    drone         TEXT NOT NULL,
    class         TEXT NOT NULL,
    scope         TEXT NOT NULL,
    leased_at     INTEGER NOT NULL,
    repo          TEXT,
    run_id        INTEGER,
    job_id        INTEGER,
    job_name      TEXT,
    requested_disk_mib INTEGER,
    requested_memory_mib INTEGER,
    peak_rss_mib INTEGER,
    peak_work_disk_mib INTEGER,
    peak_cache_slot_disk_mib INTEGER,
    outcome TEXT,
    finished_at   INTEGER,
    exit_code     INTEGER,
    duration_secs INTEGER,
    start_sample  TEXT,
    end_sample    TEXT
);
CREATE INDEX IF NOT EXISTS lease_hosts_job ON lease_hosts(job_id);
CREATE INDEX IF NOT EXISTS lease_hosts_run ON lease_hosts(run_id);
CREATE INDEX IF NOT EXISTS lease_hosts_leased ON lease_hosts(leased_at);
CREATE TABLE IF NOT EXISTS preemptions (
    lease_id     TEXT PRIMARY KEY,
    drone        TEXT NOT NULL,
    class        TEXT NOT NULL,
    scope        TEXT NOT NULL,
    for_scope    TEXT NOT NULL,
    repo         TEXT NOT NULL,
    run_id       INTEGER NOT NULL,
    job_id       INTEGER NOT NULL,
    at           INTEGER NOT NULL,
    requeued_at  INTEGER
);
-- Runs the janitor cancelled because their pull request conflicts with its
-- base, until they are re-run or no longer matter; see janitor_conflicts.rs.
CREATE TABLE IF NOT EXISTS parked_runs (
    repo         TEXT NOT NULL,
    run_id       INTEGER NOT NULL,
    pr           INTEGER NOT NULL,
    head_sha     TEXT NOT NULL,
    run_attempt  INTEGER NOT NULL,
    parked_at    INTEGER NOT NULL,
    PRIMARY KEY (repo, run_id)
);
-- Leases that ended because their drone was lost, and what the queen did
-- about the job each was running; see hostlost.rs. `outcome` is NULL until
-- the job is re-run or left alone.
CREATE TABLE IF NOT EXISTS host_lost (
    lease_id     TEXT PRIMARY KEY,
    drone        TEXT NOT NULL,
    class        TEXT NOT NULL,
    scope        TEXT NOT NULL,
    repo         TEXT,
    run_id       INTEGER,
    job_id       INTEGER,
    job_name     TEXT,
    at           INTEGER NOT NULL,
    silent_secs  INTEGER NOT NULL,
    outcome      TEXT,
    reason       TEXT,
    decided_at   INTEGER
);
CREATE INDEX IF NOT EXISTS host_lost_at ON host_lost(at);
CREATE INDEX IF NOT EXISTS host_lost_run ON host_lost(repo, run_id);
CREATE TABLE IF NOT EXISTS burst_vms (
    drone        TEXT PRIMARY KEY,
    vm           TEXT NOT NULL,
    zone         TEXT NOT NULL,
    created_at   INTEGER NOT NULL,
    draining_at  INTEGER,
    ended_at     INTEGER,
    scrubbed_at  INTEGER
);
CREATE TABLE IF NOT EXISTS control_overrides (
    key     TEXT PRIMARY KEY,
    value   TEXT NOT NULL,
    set_at  INTEGER NOT NULL,
    actor   TEXT NOT NULL,
    reason  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS burst_breaker (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    failures   INTEGER NOT NULL,
    tripped_at INTEGER,
    reason     TEXT,
    updated_at INTEGER NOT NULL,
    version    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS control_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    reason     TEXT NOT NULL,
    key        TEXT NOT NULL,
    old_value  TEXT NOT NULL,
    old_source TEXT NOT NULL,
    new_value  TEXT NOT NULL,
    new_source TEXT NOT NULL
);
";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Db(#[from] sqlx::Error),
    #[error("could not enable SQLite WAL mode; current mode is {0}")]
    JournalMode(String),
    #[error("stored value is corrupt: {0}")]
    Corrupt(String),
    #[error("drone {0} is already enrolled")]
    AlreadyEnrolled(String),
    #[error("shared authority store failed: {0}")]
    Authority(String),
    #[error("shared authority is not ready")]
    AuthorityNotReady,
}

const MAX_JOB_FIT_HISTORY_ROWS: i64 = 20_000;
const MAX_JOB_FIT_EVIDENCE_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct JobFitPassState {
    pub at: i64,
    pub truncated: bool,
}

const SQLITE_BUSY: i32 = 5;
const SQLITE_MIGRATION_BUSY_TIMEOUT: Duration = Duration::from_secs(30);
const SQLITE_WAL_RETRY_WINDOW: Duration = Duration::from_secs(10);
const SQLITE_WAL_RETRY_INTERVAL: Duration = Duration::from_millis(25);

fn is_sqlite_busy(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|db| db.code())
        .and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| code & 0xff == SQLITE_BUSY)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LeaseStatus {
    /// A deploy runner the drone holds unstarted: started when deploy demand
    /// is queued or the queen is unreachable. Never expires by lease TTL.
    Standby,
    /// Runner minted, no job yet.
    Pending,
    /// Runner is executing a job.
    Running,
    Done,
    Expired,
}

impl LeaseStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standby => "standby",
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Done => "done",
            Self::Expired => "expired",
        }
    }

    fn parse(s: &str) -> Result<Self, StoreError> {
        Ok(match s {
            "standby" => Self::Standby,
            "pending" => Self::Pending,
            "running" => Self::Running,
            "done" => Self::Done,
            "expired" => Self::Expired,
            other => return Err(StoreError::Corrupt(format!("lease state {other}"))),
        })
    }

    pub fn is_active(self) -> bool {
        matches!(self, Self::Standby | Self::Pending | Self::Running)
    }
}

#[derive(Debug, Clone)]
pub struct DroneRow {
    pub name: String,
    /// When the drone's token was issued.
    pub(crate) enrolled_at: i64,
    pub last_heartbeat: Option<i64>,
    pub(crate) first_heartbeat: Option<i64>,
    pub capacity: Option<Capacity>,
    pub caps: HostCaps,
    pub accepting: bool,
    pub cache_stats: Vec<CacheStat>,
    /// Set by an operator; a quarantined drone gets no new leases.
    pub quarantined: bool,
    pub quarantine_reason: Option<String>,
    /// The borg version the drone last reported, if it reports one.
    pub version: Option<String>,
    pub last_update_outcome: Option<UpdateOutcome>,
    pub extra_labels: Vec<String>,
    /// The trust the drone last reported.
    pub trust: Trust,
    /// `operator` or `auto` while quarantined.
    pub quarantine_source: Option<String>,
    pub quarantined_at: Option<i64>,
    /// Set while an auto-quarantined drone is on probation.
    pub probation_since: Option<i64>,
    pub quarantine_strikes: u32,
    /// Evidence at or before this time was cleared by a return to service.
    pub health_cleared_at: Option<i64>,
    /// When the queen first saw the drone report its current `version`.
    pub version_since: Option<i64>,
    /// The drone's last reported build-box reclaim stats (audit entries are
    /// in `reclaim_log`, not here).
    pub reclaim: Option<ReclaimStats>,
    /// The build environment the drone last reported.
    pub env_facts: Option<EnvFacts>,
    /// The drone's last heartbeat said it runs work units. Drones older than
    /// the drone half of units never say so and are never given one.
    pub runs_units: bool,
    /// The drone's newest silence the queen saw end: the last heartbeat
    /// before it and the heartbeat that ended it. See [`crate::hostlost`].
    pub silence: Option<(i64, i64)>,
    /// Set when a lease on this drone ended because the host was lost: no
    /// new leases until then.
    pub suspect_until: Option<i64>,
}

impl DroneRow {
    /// Quarantined and not on probation: no new leases at all.
    pub fn held(&self) -> bool {
        self.quarantined && self.probation_since.is_none()
    }

    /// On probation after an automatic quarantine: one lease at a time.
    pub fn on_probation(&self) -> bool {
        self.quarantined && self.probation_since.is_some()
    }

    /// Whether the allocator may hand this drone new leases.
    pub fn schedulable(&self) -> bool {
        self.accepting && !self.held()
    }

    /// Why the drone is held, for the health evaluation.
    pub fn hold(&self) -> Hold {
        if !self.quarantined {
            return Hold::None;
        }
        if self.quarantine_source.as_deref() != Some("auto") {
            return Hold::Operator;
        }
        let strikes = self.quarantine_strikes;
        match (self.probation_since, self.quarantined_at) {
            (Some(since), _) => Hold::Probation { since, strikes },
            (None, since) => Hold::Auto {
                since: since.unwrap_or(0),
                strikes,
            },
        }
    }

    /// Inside the cool-down after a host-lost lease.
    pub fn suspect(&self, now: i64) -> bool {
        self.suspect_until.is_some_and(|until| now < until)
    }

    /// The allocator's view of a fresh drone with a known capacity.
    pub fn allocator_state(&self, cap: &Capacity, now: i64) -> DroneState {
        let mut s = DroneState::from_capacity(self.name.clone(), cap, &self.caps);
        s.accepting = self.schedulable() && !self.suspect(now);
        s.trust = self.trust;
        if self.on_probation() {
            s.max_leases = Some(s.max_leases.map_or(1, |m| m.min(1)));
        }
        s
    }
}

/// One stored build-box reclaim audit entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReclaimLogRow {
    pub drone: String,
    #[serde(flatten)]
    pub record: DeletionRecord,
}

/// One entry of the quarantine and health audit trail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HealthLogRow {
    pub at: i64,
    pub drone: String,
    pub event: String,
    pub reason: Option<String>,
    /// The failures that justified an automatic action (JSON).
    pub evidence: Option<serde_json::Value>,
}

#[derive(Debug, Clone)]
pub struct LeaseRow {
    pub id: String,
    pub drone: String,
    pub class: Class,
    pub scope: Scope,
    pub labels: Vec<String>,
    pub runner_name: String,
    pub runner_id: u64,
    /// Present until the drone acknowledges the lease.
    pub jit_config: Option<Secret>,
    pub state: LeaseStatus,
    pub created_at: i64,
    pub expires_at: i64,
    /// Memory the lease reserves, MiB, when the queen sized it by its job
    /// ([`crate::jobmem`]); `None` reserves its class size.
    pub reserve_mib: Option<u64>,
    /// Work disk its job has written so far, MiB, as its drone last reported
    /// it; `None` from a drone that does not report it.
    pub work_disk_mib: Option<u64>,
    /// Free work disk the job its runner picked up asked for
    /// (`borg-disk-<N>g`), MiB; 0 when that job asked for none. `None` until
    /// the queen has seen the job. GitHub hands a runner any job whose labels
    /// it carries, so a runner minted for a disk-labelled job also takes the
    /// unlabelled jobs of its class: once it runs, the lease holds what its
    /// job asked for, not what it was minted with.
    pub job_disk_mib: Option<u64>,
}

impl LeaseRow {
    /// A pending lease of `class` and `scope` on `drone`, its runner named
    /// after it, with no secret, times or reservation: a base to build a
    /// row from with `..`, so a new field breaks no caller.
    pub fn new(id: &str, drone: &str, class: Class, scope: Scope) -> Self {
        Self {
            id: id.to_owned(),
            drone: drone.to_owned(),
            class,
            scope,
            labels: Vec::new(),
            runner_name: format!("runner-{id}"),
            runner_id: 0,
            jit_config: None,
            state: LeaseStatus::Pending,
            created_at: 0,
            expires_at: 0,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        }
    }
}

/// A lease cancelled for higher-priority demand, and the job it was running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PreemptionRow {
    pub lease_id: String,
    pub drone: String,
    pub class: Class,
    /// The cancelled lease's scope.
    pub scope: Scope,
    /// The starving demand's scope.
    pub for_scope: Scope,
    pub repo: String,
    pub run_id: u64,
    pub job_id: u64,
    pub at: i64,
    /// When the job was re-run; unset until then.
    pub requeued_at: Option<i64>,
}

/// What [`Store::finish_lease`] did with a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finish {
    /// No lease of this id belongs to the drone.
    NotOwned,
    /// This result ended the lease.
    Ended,
    /// The lease had already ended (a retried result): nothing changed.
    AlreadyEnded,
}

impl Finish {
    /// The drone owns the lease, whether or not this result ended it.
    pub fn owned(self) -> bool {
        self != Self::NotOwned
    }
}

#[derive(Debug, Clone)]
pub struct LeaseResult {
    pub exit_code: i32,
    pub duration_secs: u64,
    /// The runner's existing per-lease memory peak, MiB.
    pub peak_rss_mib: Option<u64>,
    /// The part of that peak the kernel could not simply drop, MiB.
    pub peak_held_mib: Option<u64>,
    /// Sampled allocation in the lease's work directories, MiB.
    pub peak_work_disk_mib: Option<u64>,
    /// Sampled allocation in the lease slot's retained caches, MiB.
    pub peak_cache_slot_disk_mib: Option<u64>,
    /// The outcome derived from the runner's exit code and preemption state.
    pub outcome: JobOutcome,
    /// The kernel OOM-killed a job process at the lease's memory limit.
    pub oom_killed: bool,
    /// Whether this result explicitly reported an OOM signal.
    pub oom_killed_reported: bool,
}

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    authority_writer: Arc<tokio::sync::RwLock<Option<Arc<dyn crate::authority::AuthorityWriter>>>>,
    authority_ready: Arc<AtomicBool>,
    authority_failure: Arc<tokio::sync::Notify>,
    authority_sync_lock: Arc<tokio::sync::Mutex<()>>,
}

pub(crate) struct AuthorityData {
    pub(crate) drone_tokens: Vec<crate::authority::DroneTokenRecord>,
    pub(crate) client_tokens: Vec<crate::authority::ClientTokenRecord>,
    pub(crate) control_overrides: Vec<crate::control::OverrideRow>,
    pub(crate) burst_breaker: Option<crate::authority::BurstBreakerRecord>,
}

pub(crate) struct AuthorityChange<'a> {
    store: &'a Store,
    _lock: tokio::sync::MutexGuard<'a, ()>,
    committed: bool,
}

impl AuthorityChange<'_> {
    pub(crate) fn mark_committed(&mut self) {
        self.committed = true;
    }

    pub(crate) async fn finish(mut self) -> Result<(), StoreError> {
        self.committed = true;
        let writer = self.store.authority_writer.read().await.clone();
        let Some(writer) = writer else {
            self.store.set_authority_ready(true);
            return Ok(());
        };
        let snapshot =
            crate::authority::AuthoritySnapshot::from(self.store.authority_data().await?);
        writer
            .write(&snapshot)
            .await
            .map_err(|error| StoreError::Authority(error.to_string()))?;
        self.store.set_authority_ready(true);
        Ok(())
    }
}

impl Drop for AuthorityChange<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.store.set_authority_ready(true);
        } else if !self.store.authority_ready() {
            // Committed locally but not published. Stop renewing rather than
            // serving stale authority or blocking a healthy replacement.
            self.store.authority_failure.notify_one();
        }
    }
}

fn breaker_row(
    row: Option<&sqlx::sqlite::SqliteRow>,
    pools: &[crate::burst::Pool],
) -> Result<(crate::burst::Breakers, i64), StoreError> {
    Ok(match row {
        Some(r) => {
            let version = r.try_get("version")?;
            let mut scoped: crate::burst::Breakers =
                if r.try_get::<Option<i64>, _>("pools_version")? == Some(version) {
                    from_text(&r.try_get::<String, _>("pools")?)?
                } else {
                    // Retain the legacy gate while any affected pool waits for a
                    // probe. A rollback writer owns the row if the versions differ.
                    let legacy = crate::burst::Breaker {
                        failures: u32::try_from(r.try_get::<i64, _>("failures")?)
                            .unwrap_or(u32::MAX),
                        tripped_at: r.try_get("tripped_at")?,
                        reason: r.try_get("reason")?,
                        ..crate::burst::Breaker::default()
                    };
                    pools
                        .iter()
                        .map(|p| (p.name.clone(), legacy.clone()))
                        .collect()
                };
            scoped.retain(|name, _| pools.iter().any(|pool| &pool.name == name));
            (scoped, version)
        }
        None => (crate::burst::Breakers::new(), 0),
    })
}

fn to_text<T: Serialize>(v: &T) -> Result<String, StoreError> {
    serde_json::to_string(v).map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn from_text<T: DeserializeOwned>(s: &str) -> Result<T, StoreError> {
    serde_json::from_str(s).map_err(|e| StoreError::Corrupt(e.to_string()))
}

pub(crate) fn enum_text<T: Serialize>(v: &T) -> Result<String, StoreError> {
    match serde_json::to_value(v) {
        Ok(serde_json::Value::String(s)) => Ok(s),
        _ => Err(StoreError::Corrupt("enum is not a string".to_owned())),
    }
}

pub(crate) fn enum_from<T: DeserializeOwned>(s: &str) -> Result<T, StoreError> {
    from_text(&format!("\"{s}\""))
}

impl Store {
    /// Keep the latest bounded, direct fit observation for each GitHub job.
    /// This table is diagnostic-only and never participates in allocation.
    pub async fn record_job_fit_history(
        &self,
        records: &[crate::allocator::JobFitObservation],
        at: i64,
        truncated: bool,
        retention_secs: u64,
    ) -> Result<(), StoreError> {
        self.record_job_fit_history_with_start(records, None, at, truncated, retention_secs)
            .await
    }

    /// Record one observed start alongside the bounded fit pass, when available.
    pub async fn record_job_fit_history_with_start(
        &self,
        records: &[crate::allocator::JobFitObservation],
        started_job: Option<(&str, u64, u64, i64)>,
        at: i64,
        truncated: bool,
        retention_secs: u64,
    ) -> Result<(), StoreError> {
        if records.len() > crate::allocator::MAX_JOB_FIT_PROBES_PER_PASS {
            return Err(StoreError::Corrupt(
                "job fit batch exceeds diagnostic bounds".into(),
            ));
        }

        let mut encoded = Vec::with_capacity(records.len());
        for record in records {
            if record.repo.is_empty() || record.repo.len() > 256 {
                return Err(StoreError::Corrupt(
                    "job fit repository exceeds diagnostic bounds".into(),
                ));
            }
            let evidence = to_text(record)?;
            if evidence.len() > MAX_JOB_FIT_EVIDENCE_BYTES {
                return Err(StoreError::Corrupt(
                    "job fit evidence exceeds diagnostic bounds".into(),
                ));
            }
            encoded.push(evidence);
        }

        let retention = i64::try_from(retention_secs).unwrap_or(i64::MAX);
        let cutoff = at.saturating_sub(retention);
        let mut tx = self.pool.begin().await?;
        for (record, evidence) in records.iter().zip(encoded) {
            let run_id = i64::try_from(record.run_id)
                .map_err(|_| StoreError::Corrupt("job fit run id exceeds SQLite bounds".into()))?;
            let job_id = i64::try_from(record.job_id)
                .map_err(|_| StoreError::Corrupt("job fit job id exceeds SQLite bounds".into()))?;
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO job_fit_history (repo, run_id, job_id, at, evidence) VALUES (?, ?, ?, ?, ?) \
                 ON CONFLICT(repo, run_id, job_id) DO UPDATE SET at = excluded.at, evidence = excluded.evidence \
                 WHERE excluded.at >= job_fit_history.at",
            )
            .bind(&record.repo)
            .bind(run_id)
            .bind(job_id)
            .bind(record.at)
            .bind(evidence)
            .execute(&mut *tx)
            .await?;
        }
        if let Some((repo, run_id, job_id, started_at)) = started_job {
            let run_id = i64::try_from(run_id).map_err(|_| {
                StoreError::Corrupt("job start run id exceeds SQLite bounds".into())
            })?;
            let job_id = i64::try_from(job_id)
                .map_err(|_| StoreError::Corrupt("job start id exceeds SQLite bounds".into()))?;
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "UPDATE github_job_queue SET run_id = COALESCE(run_id, ?), started_at = ? \
                 WHERE repo = ? AND job_id = ? AND started_at IS NULL \
                   AND (run_id = ? OR run_id IS NULL)",
            )
            .bind(run_id)
            .bind(started_at)
            .bind(repo)
            .bind(job_id)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;
        }
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "INSERT INTO job_fit_pass_state (id, at, truncated) VALUES (1, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET at = excluded.at, truncated = excluded.truncated \
             WHERE excluded.at >= job_fit_pass_state.at",
        )
        .bind(at)
        .bind(i64::from(truncated))
        .execute(&mut *tx)
        .await?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM job_fit_history WHERE at < ?")
            .bind(cutoff)
            .execute(&mut *tx)
            .await?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "DELETE FROM job_fit_history WHERE rowid NOT IN \
             (SELECT rowid FROM job_fit_history ORDER BY at DESC, repo, run_id, job_id LIMIT ?)",
        )
        .bind(MAX_JOB_FIT_HISTORY_ROWS)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Latest diagnostic pass, used to suppress stale waiting-job snapshots.
    pub(crate) async fn latest_job_fit_pass(&self) -> Result<Option<JobFitPassState>, StoreError> {
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        let row = sqlx::query("SELECT at, truncated FROM job_fit_pass_state WHERE id = 1")
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| {
            Ok(JobFitPassState {
                at: row.try_get("at")?,
                truncated: row.try_get::<i64, _>("truncated")? != 0,
            })
        })
        .transpose()
    }

    /// Exact job-identity lookup for `GET /runs/{run_id}`; no timestamp join.
    pub async fn job_fit_history_for_run(
        &self,
        run_id: u64,
        limit: i64,
    ) -> Result<(Vec<crate::allocator::JobFitObservation>, bool), StoreError> {
        let run_id = i64::try_from(run_id)
            .map_err(|_| StoreError::Corrupt("job fit run id exceeds SQLite bounds".into()))?;
        let limit = limit.clamp(1, MAX_JOB_FIT_HISTORY_ROWS);
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        let rows = sqlx::query(
            "SELECT evidence FROM job_fit_history WHERE run_id = ? ORDER BY repo, job_id LIMIT ?",
        )
        .bind(run_id)
        .bind(limit.saturating_add(1))
        .fetch_all(&self.pool)
        .await?;
        let truncated = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let observations = rows
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|row| from_text(&row.try_get::<String, _>("evidence")?))
            .collect::<Result<Vec<crate::allocator::JobFitObservation>, StoreError>>()?;
        Ok((observations, truncated))
    }

    /// Historical placement cannot be derived from current heartbeats. Keep it
    /// in this existing store, bounded by rows and serialized bytes, pruning in
    /// the same transaction as insertion. Unit ownership is checked against its
    /// authoritative row before persisting the diagnostic owner.
    pub async fn record_placement(
        &self,
        record: crate::explain::PlacementRecord<'_>,
    ) -> Result<(), StoreError> {
        self.record_placements(&[record]).await
    }

    /// Persist one bounded placement pass atomically, pruning once after its
    /// inserts. Invalid bounds or a mismatched unit owner reject the whole batch.
    pub async fn record_placements(
        &self,
        records: &[crate::explain::PlacementRecord<'_>],
    ) -> Result<(), StoreError> {
        use crate::explain::{MAX_DECISION_BYTES, MAX_HISTORY, PlacementKind};
        if records.len() > MAX_HISTORY as usize {
            return Err(StoreError::Corrupt(
                "placement batch exceeds diagnostic bounds".into(),
            ));
        }
        if records.is_empty() {
            return Ok(());
        }
        let mut encoded = Vec::with_capacity(records.len());
        for record in records {
            if record.key.is_empty() || record.key.len() > 256 {
                return Err(StoreError::Corrupt(
                    "placement key exceeds diagnostic bounds".into(),
                ));
            }
            let decision = to_text(record.decision)?;
            if decision.len() > MAX_DECISION_BYTES
                || record.decision.candidates.len() > crate::allocator::MAX_CANDIDATES
            {
                return Err(StoreError::Corrupt(
                    "placement exceeds diagnostic bounds".into(),
                ));
            }
            encoded.push(decision);
        }
        let mut tx = self.pool.begin().await?;
        for (record, decision) in records.iter().zip(encoded) {
            match record.kind {
                PlacementKind::Runner if record.client.is_some() => {
                    return Err(StoreError::Corrupt("runner placement has a client".into()));
                }
                PlacementKind::Unit => {
                    let owner: Option<String> =
                        // sqlx-runtime-query: standalone SQLite diagnostic owner check
                        sqlx::query_scalar("SELECT client FROM units WHERE id = ?")
                            .bind(record.key)
                            .fetch_optional(&mut *tx)
                            .await?;
                    if record.client.is_none() || owner.as_deref() != record.client {
                        return Err(StoreError::Corrupt("unit placement owner mismatch".into()));
                    }
                }
                PlacementKind::Runner => {}
            }
            // sqlx-runtime-query: standalone-buildable bounded SQLite diagnostics
            sqlx::query("INSERT INTO placement_history (at, kind, key, client, outcome, decision) VALUES (?, ?, ?, ?, ?, ?)")
                .bind(record.at).bind(record.kind.as_str()).bind(record.key).bind(record.client)
                .bind(enum_text(&record.outcome)?).bind(decision).execute(&mut *tx).await?;
        }
        // The first row past the cap is the newest one to delete. With no
        // excess rows the subquery returns NULL, so the delete matches nothing.
        // sqlx-runtime-query: all batch inserts and retention form one transaction
        sqlx::query("DELETE FROM placement_history WHERE id <= (SELECT id FROM placement_history ORDER BY id DESC LIMIT 1 OFFSET ?)")
            .bind(MAX_HISTORY).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// `client` restricts unit history to its persisted owner. `None` for a unit
    /// is deliberately queen-local administration; HTTP callers must supply
    /// their authenticated client. Runner reads always exclude unit records.
    pub async fn placement_history(
        &self,
        kind: crate::explain::PlacementKind,
        key: &str,
        client: Option<&str>,
    ) -> Result<Vec<crate::explain::HistoryEntry>, StoreError> {
        self.placement_history_rows(kind, key, client, crate::explain::MAX_QUERY_ROWS)
            .await
    }

    /// Status shows only the newest decision for each queued unit.
    pub(crate) async fn latest_unit_placement(
        &self,
        key: &str,
        client: &str,
    ) -> Result<Option<crate::explain::HistoryEntry>, StoreError> {
        Ok(self
            .placement_history_rows(crate::explain::PlacementKind::Unit, key, Some(client), 1)
            .await?
            .pop())
    }

    async fn placement_history_rows(
        &self,
        kind: crate::explain::PlacementKind,
        key: &str,
        client: Option<&str>,
        limit: i64,
    ) -> Result<Vec<crate::explain::HistoryEntry>, StoreError> {
        // sqlx-runtime-query: typed bounded query; no command payloads selected
        let rows = sqlx::query("SELECT id, at, kind, key, outcome, decision FROM placement_history WHERE kind = ? AND key = ? AND (? IS NULL OR client = ?) ORDER BY id DESC LIMIT ?")
            .bind(kind.as_str()).bind(key).bind(client).bind(client)
            .bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(crate::explain::HistoryEntry {
                    id: row.try_get("id")?,
                    at: row.try_get("at")?,
                    kind: enum_from(&row.try_get::<String, _>("kind")?)?,
                    key: row.try_get("key")?,
                    outcome: enum_from(&row.try_get::<String, _>("outcome")?)?,
                    decision: from_text(&row.try_get::<String, _>("decision")?)?,
                })
            })
            .collect()
    }

    /// A bounded slice of retained placement decisions in an observed time
    /// window. `truncated` means the returned rows are not the whole retained
    /// set for that window; an empty result never means no decision occurred.
    pub async fn placement_history_between(
        &self,
        kind: crate::explain::PlacementKind,
        key: &str,
        client: Option<&str>,
        start_at: i64,
        end_at: i64,
        limit: i64,
    ) -> Result<(Vec<crate::explain::HistoryEntry>, bool), StoreError> {
        if start_at > end_at {
            return Ok((Vec::new(), false));
        }
        self.placement_history_in_windows(kind, key, client, &[(start_at, end_at)], limit)
            .await
    }

    /// Reads a bounded set of retained decisions within supplied queue
    /// windows, excluding decisions only between separated windows. Results
    /// are capped across the windows; omitted rows or windows set `truncated`.
    pub async fn placement_history_in_windows(
        &self,
        kind: crate::explain::PlacementKind,
        key: &str,
        client: Option<&str>,
        windows: &[(i64, i64)],
        limit: i64,
    ) -> Result<(Vec<crate::explain::HistoryEntry>, bool), StoreError> {
        let limit = limit.clamp(1, crate::explain::MAX_QUERY_ROWS);
        let mut intervals: Vec<_> = windows
            .iter()
            .copied()
            .filter(|(start_at, end_at)| start_at <= end_at)
            .collect();
        if intervals.is_empty() {
            return Ok((Vec::new(), false));
        }
        intervals.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::with_capacity(intervals.len());
        for (start_at, end_at) in intervals {
            if let Some((_, previous_end)) = merged.last_mut()
                && start_at <= previous_end.saturating_add(1)
            {
                *previous_end = (*previous_end).max(end_at);
            } else {
                merged.push((start_at, end_at));
            }
        }

        let max_windows =
            usize::try_from(crate::telemetry::MAX_RUN_QUEUE_ROWS).unwrap_or(usize::MAX);
        let omitted_windows = merged.len().saturating_sub(max_windows);
        if omitted_windows > 0 {
            merged.drain(..omitted_windows);
        }

        let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
        let query_limit = limit.saturating_add(1);
        let mut truncated = omitted_windows > 0;
        let mut entries: Vec<crate::explain::HistoryEntry> = Vec::new();
        for chunk in merged.chunks(MAX_PLACEMENT_WINDOWS_PER_QUERY) {
            let mut query =
                QueryBuilder::<Sqlite>::new("WITH windows(start_at, end_at) AS (VALUES ");
            for (index, &(start_at, end_at)) in chunk.iter().enumerate() {
                if index > 0 {
                    query.push(", ");
                }
                query
                    .push("(")
                    .push_bind(start_at)
                    .push(", ")
                    .push_bind(end_at)
                    .push(")");
            }
            query
                .push(
                    ") SELECT id, at, kind, key, outcome, decision FROM placement_history \
                     WHERE kind = ",
                )
                .push_bind(kind.as_str())
                .push(" AND key = ")
                .push_bind(key)
                .push(" AND (")
                .push_bind(client)
                .push(" IS NULL OR client = ")
                .push_bind(client)
                .push(") AND EXISTS (SELECT 1 FROM windows WHERE placement_history.at >= windows.start_at AND placement_history.at <= windows.end_at)")
                .push(" ORDER BY placement_history.at DESC, placement_history.id DESC LIMIT ")
                .push_bind(query_limit);
            let query = query.build();
            // sqlx-runtime-query: the VALUES clause depends on runtime window count.
            let rows = query.fetch_all(&self.pool).await?;
            truncated |= i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
            let chunk_entries = rows
                .into_iter()
                .take(limit_usize)
                .map(|row| {
                    Ok(crate::explain::HistoryEntry {
                        id: row.try_get("id")?,
                        at: row.try_get("at")?,
                        kind: enum_from(&row.try_get::<String, _>("kind")?)?,
                        key: row.try_get("key")?,
                        outcome: enum_from(&row.try_get::<String, _>("outcome")?)?,
                        decision: from_text(&row.try_get::<String, _>("decision")?)?,
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            entries.extend(chunk_entries);
        }
        entries.sort_unstable_by(|left, right| {
            right.at.cmp(&left.at).then_with(|| right.id.cmp(&left.id))
        });
        if entries.len() > limit_usize {
            truncated = true;
            entries.truncate(limit_usize);
        }
        Ok((entries, truncated))
    }

    pub async fn open(path: &Path) -> Result<Self, StoreError> {
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        // Migrate on a dedicated connection first so every pooled connection
        // prepares its statements against the final schema. WAL mode is
        // persistent, so only the migration connection needs to enable it.
        let mut conn = opts
            .clone()
            .busy_timeout(SQLITE_MIGRATION_BUSY_TIMEOUT)
            .connect()
            .await?;
        Self::enable_wal_mode(&mut conn).await?;
        Self::migrate(&mut conn).await?;
        conn.close().await?;
        Self::connect(opts, 4).await
    }

    /// Bootstrap exports the existing authority. Never create or migrate a
    /// database just because an operator supplied the wrong path.
    pub async fn open_bootstrap_source(path: &Path) -> Result<Self, StoreError> {
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(false)
            .read_only(true);
        Self::connect(opts, 1).await
    }

    pub async fn open_in_memory() -> Result<Self, StoreError> {
        // One connection: every pooled in-memory connection is its own database.
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")?;
        let store = Self::connect(opts, 1).await?;
        // The pool has one connection, so migrating through it is safe.
        Self::migrate(&mut *store.pool.acquire().await?).await?;
        Ok(store)
    }

    async fn connect(opts: SqliteConnectOptions, max: u32) -> Result<Self, StoreError> {
        let pool = SqlitePoolOptions::new()
            .max_connections(max)
            .connect_with(opts)
            .await?;
        Ok(Self {
            pool,
            authority_writer: Arc::new(tokio::sync::RwLock::new(None)),
            authority_ready: Arc::new(AtomicBool::new(true)),
            authority_failure: Arc::new(tokio::sync::Notify::new()),
            authority_sync_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    async fn enable_wal_mode(conn: &mut SqliteConnection) -> Result<(), StoreError> {
        let deadline = Instant::now() + SQLITE_WAL_RETRY_WINDOW;
        loop {
            // sqlx-runtime-query: this standalone crate has no offline .sqlx metadata or build-time database for the connection-mode PRAGMA.
            match sqlx::query_scalar::<_, String>("PRAGMA journal_mode = WAL")
                .fetch_one(&mut *conn)
                .await
            {
                Ok(mode) if mode.eq_ignore_ascii_case("wal") => return Ok(()),
                Ok(mode) if Instant::now() >= deadline => {
                    return Err(StoreError::JournalMode(mode));
                }
                Ok(_) => {}
                Err(error) if is_sqlite_busy(&error) && Instant::now() < deadline => {}
                Err(error) => return Err(error.into()),
            }
            tokio::time::sleep(SQLITE_WAL_RETRY_INTERVAL).await;
        }
    }

    async fn migrate(conn: &mut SqliteConnection) -> Result<(), StoreError> {
        // Take SQLite's cross-process writer lock before any schema changes.
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
        sqlx::raw_sql(crate::board::store::SCHEMA)
            .execute(&mut *tx)
            .await?;
        let token_migration_applied: i64 =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM borg_migrations WHERE version = 1)")
                .fetch_one(&mut *tx)
                .await?;
        if token_migration_applied == 0 {
            // Existing databases stored enrollment hashes in the drone-status
            // table. Copy them once into the minimal authority table. Record
            // the migration in the same transaction so a restart cannot leave
            // the table created but the authority hashes uncopied.
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO drone_tokens (name, token_hash, enrolled_at) \
                 SELECT name, token_hash, enrolled_at FROM drones",
            )
            .execute(&mut *tx)
            .await?;
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query("INSERT INTO borg_migrations (version) VALUES (1)")
                .execute(&mut *tx)
                .await?;
        }
        // Databases created before these columns existed lack them.
        for ddl in [
            "ALTER TABLE drones ADD COLUMN cache_stats TEXT",
            "ALTER TABLE drones ADD COLUMN quarantined INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE drones ADD COLUMN quarantine_reason TEXT",
            "ALTER TABLE drones ADD COLUMN version TEXT",
            "ALTER TABLE drones ADD COLUMN last_update_outcome TEXT",
            "ALTER TABLE drones ADD COLUMN last_update_received_at_ms INTEGER",
            "ALTER TABLE drones ADD COLUMN extra_labels TEXT",
            "ALTER TABLE drones ADD COLUMN bids TEXT",
            "ALTER TABLE drones ADD COLUMN quarantine_source TEXT",
            "ALTER TABLE drones ADD COLUMN quarantined_at INTEGER",
            "ALTER TABLE drones ADD COLUMN probation_since INTEGER",
            "ALTER TABLE drones ADD COLUMN quarantine_strikes INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE drones ADD COLUMN health_cleared_at INTEGER",
            "ALTER TABLE drones ADD COLUMN version_since INTEGER",
            "ALTER TABLE drones ADD COLUMN first_heartbeat INTEGER",
            "ALTER TABLE drones ADD COLUMN reclaim TEXT",
            "ALTER TABLE drones ADD COLUMN env_facts TEXT",
            "ALTER TABLE leases ADD COLUMN preempted_at INTEGER",
            "ALTER TABLE drones ADD COLUMN trust TEXT NOT NULL DEFAULT 'shared'",
            "ALTER TABLE units ADD COLUMN scope TEXT NOT NULL DEFAULT 'pr'",
            "ALTER TABLE units ADD COLUMN supersede_key TEXT",
            "ALTER TABLE leases ADD COLUMN oom_killed INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE leases ADD COLUMN oom_killed_reported INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE leases ADD COLUMN peak_work_disk_mib INTEGER",
            "ALTER TABLE leases ADD COLUMN peak_cache_slot_disk_mib INTEGER",
            "ALTER TABLE leases ADD COLUMN outcome TEXT NOT NULL DEFAULT 'unknown'",
            "ALTER TABLE lease_hosts ADD COLUMN requested_disk_mib INTEGER",
            "ALTER TABLE lease_hosts ADD COLUMN requested_memory_mib INTEGER",
            "ALTER TABLE lease_hosts ADD COLUMN peak_rss_mib INTEGER",
            "ALTER TABLE lease_hosts ADD COLUMN peak_work_disk_mib INTEGER",
            "ALTER TABLE lease_hosts ADD COLUMN peak_cache_slot_disk_mib INTEGER",
            "ALTER TABLE lease_hosts ADD COLUMN outcome TEXT",
            "ALTER TABLE units ADD COLUMN record INTEGER NOT NULL DEFAULT 0",
            // When an attached client last checked in; NULL for a unit that
            // somebody wants whether or not they are waiting for it.
            "ALTER TABLE units ADD COLUMN watched_at INTEGER",
            "ALTER TABLE clients ADD COLUMN max_scope TEXT NOT NULL DEFAULT 'pr'",
            "ALTER TABLE clients ADD COLUMN expires_at INTEGER",
            "ALTER TABLE drones ADD COLUMN runs_units INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE drones ADD COLUMN silent_from INTEGER",
            "ALTER TABLE burst_breaker ADD COLUMN pools TEXT",
            "ALTER TABLE burst_breaker ADD COLUMN pools_version INTEGER",
            "ALTER TABLE burst_vms ADD COLUMN enrolled_at INTEGER",
            "ALTER TABLE burst_vms ADD COLUMN bootstrap_stage TEXT",
            "ALTER TABLE drones ADD COLUMN silent_until INTEGER",
            "ALTER TABLE drones ADD COLUMN suspect_until INTEGER",
            // 1 while a host-lost rerun claim waits for GitHub's answer.
            "ALTER TABLE host_lost ADD COLUMN claimed INTEGER NOT NULL DEFAULT 0",
            // 1 once the lease's drone reported its result, whatever was decided.
            "ALTER TABLE host_lost ADD COLUMN reported INTEGER NOT NULL DEFAULT 0",
            // What the lease reserves when the queen sized it by its job; NULL
            // is its class size.
            "ALTER TABLE leases ADD COLUMN reserve_mib INTEGER",
            "ALTER TABLE leases ADD COLUMN minted_at INTEGER",
            // Work disk the running job has written so far, as its drone last
            // reported it; NULL from a drone that does not report it.
            "ALTER TABLE leases ADD COLUMN work_disk_mib INTEGER",
            // Free work disk the job the runner picked up asked for; 0 when
            // it asked for none, NULL until the queen has seen the job.
            "ALTER TABLE leases ADD COLUMN job_disk_mib INTEGER",
            // The GitHub job the lease's runner took, as job memory names a
            // job: repository, workflow id and job name, with the workflow's
            // display name. NULL until the queen has seen the job with its
            // workflow.
            "ALTER TABLE leases ADD COLUMN job_repo TEXT",
            "ALTER TABLE leases ADD COLUMN job_workflow_id INTEGER",
            "ALTER TABLE leases ADD COLUMN job_workflow TEXT",
            "ALTER TABLE leases ADD COLUMN job_name TEXT",
            "ALTER TABLE github_job_queue ADD COLUMN run_id INTEGER",
            // The job's peak outside the droppable page cache; NULL from a
            // drone that does not report it.
            "ALTER TABLE leases ADD COLUMN peak_held_mib INTEGER",
            "ALTER TABLE units ADD COLUMN background INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE units ADD COLUMN peak_rss_mib INTEGER",
            "ALTER TABLE units ADD COLUMN peak_held_mib INTEGER",
        ] {
            // sqlx-runtime-query: DDL is selected from a runtime migration list, not a query macro literal
            if let Err(e) = sqlx::query(ddl).execute(&mut *tx).await
                && !e.to_string().contains("duplicate column")
            {
                return Err(e.into());
            }
        }
        // Create after migrations so databases from older versions already
        // have the identity columns.
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS github_job_queue_run ON github_job_queue(run_id, repo, job_id)",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn authority_failed(&self) {
        self.authority_failure.notified().await;
    }

    pub fn authority_ready(&self) -> bool {
        self.authority_ready.load(Ordering::Acquire)
    }

    pub fn set_authority_ready(&self, ready: bool) {
        self.authority_ready.store(ready, Ordering::Release);
    }

    pub(crate) fn require_authority_ready(&self) -> Result<(), StoreError> {
        if self.authority_ready() {
            Ok(())
        } else {
            Err(StoreError::AuthorityNotReady)
        }
    }

    pub(crate) async fn attach_authority_writer(
        &self,
        writer: Arc<dyn crate::authority::AuthorityWriter>,
    ) {
        *self.authority_writer.write().await = Some(writer);
    }

    pub(crate) async fn begin_authority_change(&self) -> Result<AuthorityChange<'_>, StoreError> {
        let lock = self.authority_sync_lock.lock().await;
        self.require_authority_ready()?;
        self.set_authority_ready(false);
        Ok(AuthorityChange {
            store: self,
            _lock: lock,
            committed: false,
        })
    }

    pub(crate) async fn authority_data(&self) -> Result<AuthorityData, StoreError> {
        let mut tx = self.pool.begin().await?;
        let drone_rows =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query("SELECT name, token_hash, enrolled_at FROM drone_tokens ORDER BY name")
                .fetch_all(&mut *tx)
                .await?;
        let client_rows =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
            "SELECT name, token_hash, created_at, max_scope, expires_at FROM clients ORDER BY name",
            )
            .fetch_all(&mut *tx)
            .await?;
        let override_db_rows =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
            "SELECT key, value, set_at, actor, reason FROM control_overrides ORDER BY key",
            )
            .fetch_all(&mut *tx)
            .await?;
        let breaker_row =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
            "SELECT failures, tripped_at, reason, updated_at, version, pools, pools_version \
             FROM burst_breaker WHERE id = 1",
            )
            .fetch_optional(&mut *tx)
            .await?;
        let override_rows = override_db_rows
            .iter()
            .map(|row| {
                Ok(crate::control::OverrideRow {
                    key: row.try_get("key")?,
                    value: from_text(&row.try_get::<String, _>("value")?)?,
                    set_at: row.try_get("set_at")?,
                    actor: row.try_get("actor")?,
                    reason: row.try_get("reason")?,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        let authority = AuthorityData {
            drone_tokens: drone_rows
                .iter()
                .map(|row| {
                    Ok(crate::authority::DroneTokenRecord {
                        name: row.try_get("name")?,
                        token_hash: row.try_get("token_hash")?,
                        enrolled_at: row.try_get("enrolled_at")?,
                    })
                })
                .collect::<Result<_, sqlx::Error>>()?,
            client_tokens: client_rows
                .iter()
                .map(|row| {
                    Ok(crate::authority::ClientTokenRecord {
                        name: row.try_get("name")?,
                        token_hash: row.try_get("token_hash")?,
                        created_at: row.try_get("created_at")?,
                        max_scope: row.try_get("max_scope")?,
                        expires_at: row.try_get("expires_at")?,
                    })
                })
                .collect::<Result<_, sqlx::Error>>()?,
            control_overrides: override_rows,
            burst_breaker: breaker_row
                .as_ref()
                .map(
                    |row| -> Result<crate::authority::BurstBreakerRecord, sqlx::Error> {
                        Ok(crate::authority::BurstBreakerRecord {
                            failures: row.try_get("failures")?,
                            tripped_at: row.try_get("tripped_at")?,
                            reason: row.try_get("reason")?,
                            updated_at: row.try_get("updated_at")?,
                            version: row.try_get("version")?,
                            pools: row.try_get("pools")?,
                            pools_version: row.try_get("pools_version")?,
                        })
                    },
                )
                .transpose()?,
        };
        tx.commit().await?;
        Ok(authority)
    }

    pub(crate) async fn replace_authority_data(
        &self,
        authority: &AuthorityData,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM drone_tokens")
            .execute(&mut *tx)
            .await?;
        for token in &authority.drone_tokens {
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO drone_tokens (name, token_hash, enrolled_at) VALUES (?, ?, ?)",
            )
            .bind(&token.name)
            .bind(&token.token_hash)
            .bind(token.enrolled_at)
            .execute(&mut *tx)
            .await?;
        }
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM clients").execute(&mut *tx).await?;
        for token in &authority.client_tokens {
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO clients (name, token_hash, created_at, max_scope, expires_at) \
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(&token.name)
            .bind(&token.token_hash)
            .bind(token.created_at)
            .bind(&token.max_scope)
            .bind(token.expires_at)
            .execute(&mut *tx)
            .await?;
        }
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM control_overrides")
            .execute(&mut *tx)
            .await?;
        for row in &authority.control_overrides {
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO control_overrides (key, value, set_at, actor, reason) \
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(&row.key)
            .bind(to_text(&row.value)?)
            .bind(row.set_at)
            .bind(&row.actor)
            .bind(&row.reason)
            .execute(&mut *tx)
            .await?;
        }
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM burst_breaker WHERE id = 1")
            .execute(&mut *tx)
            .await?;
        if let Some(row) = &authority.burst_breaker {
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query(
                "INSERT INTO burst_breaker \
                 (id, failures, tripped_at, reason, updated_at, version, pools, pools_version) \
                 VALUES (1, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(row.failures)
            .bind(row.tripped_at)
            .bind(&row.reason)
            .bind(row.updated_at)
            .bind(row.version)
            .bind(&row.pools)
            .bind(row.pools_version)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn enroll(&self, name: &str, token_hash: &str, now: i64) -> Result<(), StoreError> {
        let mut authority_change = self.begin_authority_change().await?;
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        let r = sqlx::query("INSERT INTO drones (name, token_hash, enrolled_at) VALUES (?, ?, ?)")
            .bind(name)
            .bind(token_hash)
            .bind(now)
            .execute(&mut *tx)
            .await;
        match r {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                Err(StoreError::AlreadyEnrolled(name.to_owned()))
            }
            Err(e) => Err(e.into()),
        }?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("INSERT INTO drone_tokens (name, token_hash, enrolled_at) VALUES (?, ?, ?)")
            .bind(name)
            .bind(token_hash)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|error| match error {
                sqlx::Error::Database(e) if e.is_unique_violation() => {
                    StoreError::AlreadyEnrolled(name.to_owned())
                }
                other => other.into(),
            })?;
        authority_change.mark_committed();
        tx.commit().await?;
        authority_change.finish().await
    }

    pub async fn drone_for_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<String>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT name FROM drone_tokens WHERE token_hash = ?")
            .bind(token_hash)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get::<String, _>("name")))
    }

    pub async fn record_heartbeat(
        &self,
        name: &str,
        capacity: &Capacity,
        caps: &HostCaps,
        accepting: bool,
        cache_stats: &[CacheStat],
        now: i64,
    ) -> Result<(), StoreError> {
        self.record_heartbeat_with_update(name, capacity, caps, accepting, cache_stats, (now, None))
            .await
    }

    /// Store the validated update outcome atomically with the heartbeat. A
    /// slower older request cannot overwrite a newer received observation.
    pub(crate) async fn record_heartbeat_with_update(
        &self,
        name: &str,
        capacity: &Capacity,
        caps: &HostCaps,
        accepting: bool,
        cache_stats: &[CacheStat],
        (now, update): (i64, Option<&UpdateOutcome>),
    ) -> Result<(), StoreError> {
        // A fresh Queen rebuilds operational drone rows from authenticated
        // heartbeats; the token mapping itself was already loaded from GCS.
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "INSERT OR IGNORE INTO drones (name, token_hash, enrolled_at) \
             SELECT name, token_hash, enrolled_at FROM drone_tokens WHERE name = ?",
        )
        .bind(name)
        .execute(&self.pool)
        .await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let written = sqlx::query(
            "UPDATE drones SET last_heartbeat = ?1,
            first_heartbeat = CASE WHEN last_heartbeat IS NULL THEN ?1 ELSE first_heartbeat END,
            capacity = ?2, caps = ?3, accepting = ?4, cache_stats = ?5,
            last_update_outcome = CASE WHEN ?8 IS NOT NULL AND
                (last_update_received_at_ms IS NULL OR ?8 > last_update_received_at_ms)
                THEN ?7 ELSE last_update_outcome END,
            last_update_received_at_ms = CASE WHEN ?8 IS NOT NULL AND
                (last_update_received_at_ms IS NULL OR ?8 > last_update_received_at_ms)
                THEN ?8 ELSE last_update_received_at_ms END
            WHERE name = ?6",
        )
        .bind(now)
        .bind(to_text(capacity)?)
        .bind(to_text(caps)?)
        .bind(i64::from(accepting))
        .bind(to_text(&cache_stats)?)
        .bind(name)
        .bind(update.map(to_text).transpose()?)
        .bind(update.map(|r| r.received_at_unix_ms))
        .execute(&self.pool)
        .await?;
        if update.is_some() && written.rows_affected() != 1 {
            return Err(sqlx::Error::RowNotFound.into());
        }
        Ok(())
    }

    /// Labels the drone asks to have added to its runners.
    pub async fn set_extra_labels(&self, name: &str, labels: &[String]) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET extra_labels = ? WHERE name = ?")
            .bind(to_text(&labels)?)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Whether the drone reports that it runs work units.
    pub async fn set_runs_units(&self, name: &str, runs: bool) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET runs_units = ? WHERE name = ?")
            .bind(i64::from(runs))
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The trust the drone reports for itself.
    pub async fn set_trust(&self, name: &str, trust: Trust) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET trust = ? WHERE name = ?")
            .bind(trust.as_str())
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Delete a drone (its token hash with it) and its lease records. Returns
    /// the number of unfinished leases dropped, or `None` if there is no such
    /// drone. With the lease rows gone the queen no longer treats those
    /// runners as owned, so it deregisters any that are still offline.
    pub async fn remove_drone(&self, name: &str) -> Result<Option<u32>, StoreError> {
        let mut authority_change = self.begin_authority_change().await?;
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let exists = sqlx::query("SELECT 1 FROM drone_tokens WHERE name = ?")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?
            .is_some();
        if !exists {
            return Ok(None);
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let unfinished: i64 = sqlx::query(
            "SELECT COUNT(*) AS n FROM leases WHERE drone = ? AND state IN ('pending', 'running')",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await?
        .get("n");
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM leases WHERE drone = ?")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("DELETE FROM drone_tokens WHERE name = ?")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM drones WHERE name = ?")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        authority_change.mark_committed();
        tx.commit().await?;
        authority_change.finish().await?;
        Ok(Some(u32::try_from(unfinished).unwrap_or(u32::MAX)))
    }

    pub async fn drones(&self) -> Result<Vec<DroneRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT name, enrolled_at, last_heartbeat, first_heartbeat, capacity, caps, accepting, cache_stats, quarantined, quarantine_reason, version, last_update_outcome, extra_labels, quarantine_source, quarantined_at, probation_since, quarantine_strikes, health_cleared_at, version_since, reclaim, env_facts, trust, runs_units, silent_from, silent_until, suspect_until FROM drones ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let capacity: Option<String> = r.get("capacity");
                let caps: Option<String> = r.get("caps");
                let stats: Option<String> = r.get("cache_stats");
                let labels: Option<String> = r.get("extra_labels");
                Ok(DroneRow {
                    name: r.get("name"),
                    enrolled_at: r.get("enrolled_at"),
                    last_heartbeat: r.get("last_heartbeat"),
                    first_heartbeat: r.get("first_heartbeat"),
                    capacity: capacity.as_deref().map(from_text).transpose()?,
                    caps: caps
                        .as_deref()
                        .map(from_text)
                        .transpose()?
                        .unwrap_or_default(),
                    accepting: r.get::<i64, _>("accepting") != 0,
                    cache_stats: stats
                        .as_deref()
                        .map(from_text)
                        .transpose()?
                        .unwrap_or_default(),
                    quarantined: r.get::<i64, _>("quarantined") != 0,
                    quarantine_reason: r.get("quarantine_reason"),
                    version: r.get("version"),
                    last_update_outcome: r
                        .get::<Option<String>, _>("last_update_outcome")
                        .as_deref()
                        .map(from_text)
                        .transpose()?,
                    extra_labels: labels
                        .as_deref()
                        .map(from_text)
                        .transpose()?
                        .unwrap_or_default(),
                    trust: enum_from(&r.get::<String, _>("trust"))?,
                    runs_units: r.get::<i64, _>("runs_units") != 0,
                    silence: r
                        .get::<Option<i64>, _>("silent_from")
                        .zip(r.get::<Option<i64>, _>("silent_until")),
                    suspect_until: r.get("suspect_until"),
                    quarantine_source: r.get("quarantine_source"),
                    quarantined_at: r.get("quarantined_at"),
                    probation_since: r.get("probation_since"),
                    quarantine_strikes: u32::try_from(r.get::<i64, _>("quarantine_strikes"))
                        .unwrap_or(0),
                    health_cleared_at: r.get("health_cleared_at"),
                    version_since: r.get("version_since"),
                    env_facts: r
                        .get::<Option<String>, _>("env_facts")
                        .as_deref()
                        .map(from_text)
                        .transpose()?,
                    reclaim: r
                        .get::<Option<String>, _>("reclaim")
                        .as_deref()
                        .map(from_text)
                        .transpose()?,
                })
            })
            .collect()
    }

    /// The burst VMs the queen created and still accounts for (live mode).
    pub(crate) async fn burst_vms(&self) -> Result<Vec<crate::burst::BurstVm>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT drone, vm, zone, created_at, draining_at, ended_at, scrubbed_at, \
             COALESCE(enrolled_at, scrubbed_at) AS enrolled_at, bootstrap_stage FROM burst_vms ORDER BY created_at, drone",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| crate::burst::BurstVm {
                drone: r.get("drone"),
                vm: r.get("vm"),
                zone: r.get("zone"),
                created_at: r.get("created_at"),
                draining_at: r.get("draining_at"),
                ended_at: r.get("ended_at"),
                scrubbed_at: r.get("scrubbed_at"),
                enrolled_at: r.get("enrolled_at"),
                bootstrap_stage: r.get("bootstrap_stage"),
            })
            .collect())
    }

    pub(super) async fn burst_heartbeat(
        &self,
        drone: &str,
    ) -> Result<Option<(i64, i64)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query_as! macros need a build-time database
        Ok(sqlx::query_as(
            "SELECT COALESCE(first_heartbeat, last_heartbeat), last_heartbeat FROM drones WHERE name = ? AND last_heartbeat IS NOT NULL",
        )
        .bind(drone)
        .fetch_optional(&self.pool)
        .await?)
    }

    pub(super) async fn save_bootstrap_stage(
        &self,
        vm: &crate::burst::BurstVm,
    ) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "UPDATE burst_vms SET bootstrap_stage = ? WHERE drone = ? AND ended_at IS NULL",
        )
        .bind(&vm.bootstrap_stage)
        .bind(&vm.drone)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Checkpoint an accepted create before waiting for GCE. Other VM
    /// transitions must commit with their breaker effects at the end of the pass.
    pub(super) async fn record_burst_launch(
        &self,
        vm: &crate::burst::BurstVm,
    ) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("INSERT INTO burst_vms (drone, vm, zone, created_at) VALUES (?, ?, ?, ?)")
            .bind(&vm.drone)
            .bind(&vm.vm)
            .bind(&vm.zone)
            .bind(vm.created_at)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Commit VM transitions and their breaker effects together. An operator
    /// reset that wins the version check still allows the VM records to commit.
    pub(super) async fn save_burst_pass(
        &self,
        vms: &[crate::burst::BurstVm],
        breaker: Option<(&crate::burst::Breakers, i64, i64)>,
    ) -> Result<bool, StoreError> {
        let mut authority_change = if breaker.is_some() {
            Some(self.begin_authority_change().await?)
        } else {
            None
        };
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM burst_vms")
            .execute(&mut *tx)
            .await?;
        for v in vms {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query(
                "INSERT INTO burst_vms (drone, vm, zone, created_at, draining_at, ended_at, scrubbed_at, enrolled_at, bootstrap_stage) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&v.drone)
            .bind(&v.vm)
            .bind(&v.zone)
            .bind(v.created_at)
            .bind(v.draining_at)
            .bind(v.ended_at)
            .bind(v.scrubbed_at)
            .bind(v.enrolled_at)
            .bind(&v.bootstrap_stage)
            .execute(&mut *tx)
            .await?;
        }
        let saved = match breaker {
            Some((breakers, version, now)) => {
                Self::save_burst_breaker(&mut tx, breakers, version, now).await?
            }
            None => true,
        };
        if saved && let Some(change) = authority_change.as_mut() {
            change.mark_committed();
        }
        tx.commit().await?;
        if saved && let Some(change) = authority_change {
            change.finish().await?;
        }
        Ok(saved)
    }

    /// The control overrides in force (see [`crate::control`]).
    pub(super) async fn control_overrides(
        &self,
    ) -> Result<Vec<crate::control::OverrideRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT key, value, set_at, actor, reason FROM control_overrides ORDER BY key",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(crate::control::OverrideRow {
                    key: r.try_get("key")?,
                    value: from_text(&r.try_get::<String, _>("value")?)?,
                    set_at: r.try_get("set_at")?,
                    actor: r.try_get("actor")?,
                    reason: r.try_get("reason")?,
                })
            })
            .collect()
    }

    /// Store `changes` (set or drop each override) and append one audit row
    /// per change, in one transaction.
    pub(super) async fn apply_control(
        &self,
        changes: &[crate::control::Change],
        actor: &str,
        reason: &str,
        now: i64,
    ) -> Result<(), StoreError> {
        let mut authority_change = self.begin_authority_change().await?;
        let source = |s: crate::control::Source| match s {
            crate::control::Source::Config => "config",
            crate::control::Source::Override => "override",
        };
        let mut tx = self.pool.begin().await?;
        for c in changes {
            let key = c.knob.key();
            match &c.set {
                Some(v) => {
                    // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                    sqlx::query(
                        "INSERT OR REPLACE INTO control_overrides (key, value, set_at, actor, reason) VALUES (?, ?, ?, ?, ?)",
                    )
                    .bind(key)
                    .bind(to_text(v)?)
                    .bind(now)
                    .bind(actor)
                    .bind(reason)
                    .execute(&mut *tx)
                    .await?;
                }
                None => {
                    // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                    sqlx::query("DELETE FROM control_overrides WHERE key = ?")
                        .bind(key)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query(
                "INSERT INTO control_audit (at, actor, reason, key, old_value, old_source, new_value, new_source) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(now)
            .bind(actor)
            .bind(reason)
            .bind(key)
            .bind(to_text(&c.old)?)
            .bind(source(c.old_source))
            .bind(to_text(&c.new)?)
            .bind(source(c.new_source))
            .execute(&mut *tx)
            .await?;
        }
        authority_change.mark_committed();
        tx.commit().await?;
        authority_change.finish().await
    }

    /// The burst enrollment circuit breaker (see [`crate::burst::Breaker`])
    /// and its row version (0 when never written: closed, no failures).
    pub(super) async fn burst_breaker(
        &self,
        pools: &[crate::burst::Pool],
    ) -> Result<(crate::burst::Breakers, i64), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query(
            "SELECT failures, tripped_at, reason, version, pools, pools_version FROM burst_breaker WHERE id = 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        breaker_row(row.as_ref(), pools)
    }

    /// Write the breaker if its row is still at `version` (what the caller
    /// read). False when another writer (an operator reset) got there first;
    /// the caller's update is then dropped and the next pass starts over.
    async fn save_burst_breaker(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        breakers: &crate::burst::Breakers,
        version: i64,
        now: i64,
    ) -> Result<bool, StoreError> {
        let b = crate::burst::breaker_summary(breakers);
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let done = sqlx::query(
            "INSERT INTO burst_breaker (id, failures, tripped_at, reason, updated_at, version, pools, pools_version) VALUES (1, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET failures = excluded.failures, tripped_at = excluded.tripped_at, \
             reason = excluded.reason, updated_at = excluded.updated_at, version = excluded.version, \
             pools = excluded.pools, pools_version = excluded.pools_version \
             WHERE burst_breaker.version = ?",
        )
        .bind(i64::from(b.failures))
        .bind(b.tripped_at)
        .bind(&b.reason)
        .bind(now)
        .bind(version + 1)
        .bind(to_text(breakers)?)
        .bind(version + 1)
        .bind(version)
        .execute(&mut **tx)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    /// Close the circuit breaker and zero its count, auditing the change as
    /// key `burst.breaker` in `control_audit`, in one transaction. Returns
    /// the state it replaced.
    pub(super) async fn reset_burst_breaker(
        &self,
        pools: &[crate::burst::Pool],
        actor: &str,
        reason: &str,
        now: i64,
    ) -> Result<crate::burst::Breaker, StoreError> {
        let mut authority_change = self.begin_authority_change().await?;
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query(
            "SELECT failures, tripped_at, reason, version, pools, pools_version FROM burst_breaker WHERE id = 1",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let (old, version) = breaker_row(row.as_ref(), pools)?;
        let cleared = crate::burst::Breakers::new();
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR REPLACE INTO burst_breaker (id, failures, tripped_at, reason, updated_at, version, pools, pools_version) VALUES (1, 0, NULL, NULL, ?, ?, ?, ?)",
        )
        .bind(now)
        .bind(version + 1)
        .bind(to_text(&cleared)?)
        .bind(version + 1)
        .execute(&mut *tx)
        .await?;
        let state = |pools: &crate::burst::Breakers| {
            let b = crate::burst::breaker_summary(pools);
            serde_json::json!({"tripped": b.tripped(), "failures": b.failures, "reason": b.reason, "pools": pools})
        };
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT INTO control_audit (at, actor, reason, key, old_value, old_source, new_value, new_source) VALUES (?, ?, ?, 'burst.breaker', ?, 'breaker', ?, 'operator_reset')",
        )
        .bind(now)
        .bind(actor)
        .bind(reason)
        .bind(to_text(&state(&old))?)
        .bind(to_text(&state(&cleared))?)
        .execute(&mut *tx)
        .await?;
        authority_change.mark_committed();
        tx.commit().await?;
        authority_change.finish().await?;
        Ok(crate::burst::breaker_summary(&old))
    }

    /// The newest control audit entries, newest first.
    pub(super) async fn control_audit(
        &self,
        limit: i64,
    ) -> Result<Vec<crate::control::AuditRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT id, at, actor, reason, key, old_value, old_source, new_value, new_source FROM control_audit ORDER BY id DESC LIMIT ?",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(crate::control::AuditRow {
                    id: r.try_get("id")?,
                    at: r.try_get("at")?,
                    actor: r.try_get("actor")?,
                    reason: r.try_get("reason")?,
                    key: r.try_get("key")?,
                    old_value: from_text(&r.try_get::<String, _>("old_value")?)?,
                    old_source: r.try_get("old_source")?,
                    new_value: from_text(&r.try_get::<String, _>("new_value")?)?,
                    new_source: r.try_get("new_source")?,
                })
            })
            .collect()
    }

    /// Quarantine (`Some(reason)`) or release (`None`) a drone on an
    /// operator's say-so. A release forgets earlier health evidence. False if
    /// no such drone is enrolled.
    pub async fn set_quarantine(
        &self,
        name: &str,
        reason: Option<&str>,
    ) -> Result<bool, StoreError> {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        const HOLD: &str = "UPDATE drones SET quarantined = 1, quarantine_reason = ?, quarantine_source = 'operator', quarantined_at = ?, probation_since = NULL, quarantine_strikes = 0 WHERE name = ?";
        const FREE: &str = "UPDATE drones SET quarantined = 0, quarantine_reason = NULL, quarantine_source = NULL, quarantined_at = NULL, probation_since = NULL, quarantine_strikes = 0, health_cleared_at = ? WHERE name = ?";
        let r = match reason {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            Some(why) => sqlx::query(HOLD).bind(why).bind(now).bind(name),
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            None => sqlx::query(FREE).bind(now).bind(name),
        }
        .execute(&self.pool)
        .await?;
        if r.rows_affected() == 0 {
            return Ok(false);
        }
        let event = if reason.is_some() {
            "manual_quarantine"
        } else {
            "manual_release"
        };
        self.log_health(now, name, event, reason, None).await?;
        Ok(true)
    }

    /// Append a fleet or drone event (stale, expired, capacity) to the
    /// health audit trail that `/status` shows as `health_events`.
    pub(crate) async fn record_health_event(
        &self,
        at: i64,
        drone: &str,
        event: &str,
        reason: &str,
    ) -> Result<(), StoreError> {
        self.log_health(at, drone, event, Some(reason), None).await
    }

    async fn log_health(
        &self,
        at: i64,
        drone: &str,
        event: &str,
        reason: Option<&str>,
        evidence: Option<&str>,
    ) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT INTO health_log (at, drone, event, reason, evidence) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(at)
        .bind(drone)
        .bind(event)
        .bind(reason)
        .bind(evidence)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Apply one automatic health action and record it in the audit trail
    /// (which is never pruned).
    pub async fn apply_health_action(&self, action: &Action, now: i64) -> Result<(), StoreError> {
        const HOLD: &str = "UPDATE drones SET quarantined = 1, quarantine_reason = ?, quarantine_source = 'auto', quarantined_at = ?, probation_since = NULL, quarantine_strikes = ? WHERE name = ?";
        const PROBATION: &str =
            "UPDATE drones SET probation_since = ? WHERE name = ? AND quarantine_source = 'auto'";
        const FREE: &str = "UPDATE drones SET quarantined = 0, quarantine_reason = NULL, quarantine_source = NULL, quarantined_at = NULL, probation_since = NULL, quarantine_strikes = 0, health_cleared_at = ? WHERE name = ? AND quarantine_source = 'auto'";
        let (reason, evidence) = match action {
            Action::Quarantine {
                drone,
                reason,
                evidence,
                strikes,
            }
            | Action::Requarantine {
                drone,
                reason,
                evidence,
                strikes,
            } => {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query(HOLD)
                    .bind(reason)
                    .bind(now)
                    .bind(i64::from(*strikes))
                    .bind(drone)
                    .execute(&self.pool)
                    .await?;
                (Some(reason.as_str()), Some(to_text(evidence)?))
            }
            Action::BeginProbation { drone } => {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query(PROBATION)
                    .bind(now)
                    .bind(drone)
                    .execute(&self.pool)
                    .await?;
                (None, None)
            }
            Action::Release { drone } => {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query(FREE)
                    .bind(now)
                    .bind(drone)
                    .execute(&self.pool)
                    .await?;
                (None, None)
            }
        };
        self.log_health(
            now,
            action.drone(),
            action.event(),
            reason,
            evidence.as_deref(),
        )
        .await
    }

    /// The newest `limit` health audit entries, newest first.
    pub async fn health_log(&self, limit: i64) -> Result<Vec<HealthLogRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT at, drone, event, reason, evidence FROM health_log ORDER BY id DESC LIMIT ?",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let evidence: Option<String> = r.get("evidence");
                Ok(HealthLogRow {
                    at: r.get("at"),
                    drone: r.get("drone"),
                    event: r.get("event"),
                    reason: r.get("reason"),
                    evidence: evidence.as_deref().map(from_text).transpose()?,
                })
            })
            .collect()
    }

    /// Store a drone's reclaim stats and append its new audit entries. Entries
    /// already stored (same drone and `seq`) are ignored, so a repeated
    /// heartbeat cannot duplicate them. Text is bounded.
    pub async fn record_reclaim(&self, name: &str, stats: &ReclaimStats) -> Result<(), StoreError> {
        const MAX_TEXT: usize = 500;
        const MAX_ENTRIES: usize = 500;
        let clip = |s: &str| {
            s.chars()
                .filter(|c| !c.is_control())
                .take(MAX_TEXT)
                .collect::<String>()
        };
        // Docker and cache-dir records arrive in `recent_ext` (older queens
        // ignore that field); both lists land in the same log.
        for r in stats
            .recent
            .iter()
            .chain(stats.recent_ext.iter())
            .take(MAX_ENTRIES)
        {
            let size = i64::try_from(r.size_bytes).unwrap_or(i64::MAX);
            let seq = i64::try_from(r.seq).unwrap_or(i64::MAX);
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("INSERT OR IGNORE INTO reclaim_log (drone, seq, at, path, kind, size_bytes, reason, outcome, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
                .bind(name)
                .bind(seq)
                .bind(r.at)
                .bind(clip(&r.path))
                .bind(to_text(&r.kind)?.trim_matches('"').to_owned())
                .bind(size)
                .bind(clip(&r.reason))
                .bind(to_text(&r.outcome)?.trim_matches('"').to_owned())
                .bind(r.error.as_deref().map(clip))
                .execute(&self.pool)
                .await?;
        }
        let mut kept = stats.clone();
        kept.recent.clear();
        kept.recent_ext.clear();
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET reclaim = ? WHERE name = ?")
            .bind(to_text(&kept)?)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The newest reclaim audit entries across drones, newest first.
    pub async fn reclaim_log(&self, limit: i64) -> Result<Vec<ReclaimLogRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT drone, seq, at, path, kind, size_bytes, reason, outcome, error FROM reclaim_log ORDER BY at DESC, seq DESC LIMIT ?")
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|r| {
                Ok(ReclaimLogRow {
                    drone: r.get("drone"),
                    record: DeletionRecord {
                        seq: u64::try_from(r.get::<i64, _>("seq")).unwrap_or(0),
                        at: r.get("at"),
                        path: r.get("path"),
                        kind: enum_from(&r.get::<String, _>("kind"))?,
                        size_bytes: u64::try_from(r.get::<i64, _>("size_bytes")).unwrap_or(0),
                        reason: r.get("reason"),
                        outcome: enum_from(&r.get::<String, _>("outcome"))?,
                        error: r.get("error"),
                    },
                })
            })
            .collect()
    }

    /// Total bytes recorded as really deleted, across all drones and time.
    pub async fn reclaim_bytes_logged(&self) -> Result<u64, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query(
            "SELECT COALESCE(SUM(size_bytes), 0) AS n FROM reclaim_log WHERE outcome = 'deleted'",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(u64::try_from(row.get::<i64, _>("n")).unwrap_or(0))
    }

    pub async fn prune_reclaim_log(&self, before: i64) -> Result<u64, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let r = sqlx::query("DELETE FROM reclaim_log WHERE at < ?")
            .bind(before)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected())
    }

    /// Store the build environment a drone last reported.
    pub async fn set_env_facts(&self, name: &str, facts: &EnvFacts) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET env_facts = ? WHERE name = ?")
            .bind(to_text(facts)?)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn env_facts(&self, name: &str) -> Result<Option<EnvFacts>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT env_facts FROM drones WHERE name = ?")
            .bind(name)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let facts: Option<String> = row.get("env_facts");
        facts.as_deref().map(from_text).transpose()
    }

    /// Record the borg version a drone reported in its heartbeat.
    pub async fn set_version(
        &self,
        name: &str,
        version: Option<&str>,
        now: i64,
    ) -> Result<(), StoreError> {
        // `version_since` moves only when the reported version changes.
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE drones SET version_since = CASE WHEN version IS ? THEN version_since ELSE ? END, version = ? WHERE name = ?")
            .bind(version)
            .bind(now)
            .bind(version)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The persisted state of the current rollout, if any.
    pub async fn rollout_state(&self) -> Result<Option<RolloutState>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT state FROM rollout_state WHERE id = 1")
            .fetch_optional(&self.pool)
            .await?;
        row.map(|r| from_text(&r.get::<String, _>("state")))
            .transpose()
    }

    pub async fn save_rollout_state(&self, st: &RolloutState, now: i64) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR REPLACE INTO rollout_state (id, state, updated_at) VALUES (1, ?, ?)",
        )
        .bind(to_text(st)?)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Do not overwrite an operator's reset or halt during a rollout pass.
    pub(crate) async fn save_rollout_state_if_current(
        &self,
        expected: Option<&RolloutState>,
        next: &RolloutState,
        now: i64,
    ) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query_scalar::<_, String>("SELECT state FROM rollout_state WHERE id = 1")
            .fetch_optional(&mut *tx)
            .await?;
        let stored: Option<RolloutState> = row.as_deref().map(from_text).transpose()?;
        if stored.as_ref() != expected {
            tx.rollback().await?;
            return Ok(false);
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR REPLACE INTO rollout_state (id, state, updated_at) VALUES (1, ?, ?)",
        )
        .bind(to_text(next)?)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Forget the current rollout; the next pass starts it over.
    pub async fn clear_rollout_state(&self) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM rollout_state WHERE id = 1")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn log_rollout(&self, at: i64, event: &str) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("INSERT INTO rollout_log (at, event) VALUES (?, ?)")
            .bind(at)
            .bind(event)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The newest rollout audit lines, newest first.
    pub async fn rollout_log(&self, limit: i64) -> Result<Vec<(i64, String)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT at, event FROM rollout_log ORDER BY id DESC LIMIT ?")
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.iter().map(|r| (r.get("at"), r.get("event"))).collect())
    }

    pub async fn insert_lease(&self, l: &LeaseRow) -> Result<(), StoreError> {
        self.insert_minted_lease(l, None).await
    }

    pub(crate) async fn insert_minted_lease(
        &self,
        l: &LeaseRow,
        minted_at: Option<i64>,
    ) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT INTO leases (id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at, reserve_mib, minted_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&l.id)
        .bind(&l.drone)
        .bind(enum_text(&l.class)?)
        .bind(enum_text(&l.scope)?)
        .bind(to_text(&l.labels)?)
        .bind(&l.runner_name)
        .bind(i64::try_from(l.runner_id).map_err(|e| StoreError::Corrupt(e.to_string()))?)
        .bind(l.jit_config.as_ref().map(Secret::expose))
        .bind(l.state.as_str())
        .bind(l.created_at)
        .bind(l.expires_at)
        .bind(l.reserve_mib.map(|v| i64::try_from(v).unwrap_or(i64::MAX)))
        .bind(minted_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Set what an active lease reserves: `Some` MiB for its job's learned
    /// reservation, `None` for its class size. Returns whether it changed a
    /// lease (false once the lease has ended).
    pub async fn set_lease_reserve(
        &self,
        id: &str,
        reserve_mib: Option<u64>,
    ) -> Result<bool, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let done = sqlx::query(
            "UPDATE leases SET reserve_mib = ?
             WHERE id = ? AND state IN ('standby', 'pending', 'running')",
        )
        .bind(reserve_mib.map(|v| i64::try_from(v).unwrap_or(i64::MAX)))
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    pub(crate) fn lease_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<LeaseRow, StoreError> {
        let jit: Option<String> = r.get("jit_config");
        Ok(LeaseRow {
            id: r.get("id"),
            drone: r.get("drone"),
            class: enum_from(&r.get::<String, _>("class"))?,
            scope: enum_from(&r.get::<String, _>("scope"))?,
            labels: from_text(&r.get::<String, _>("labels"))?,
            runner_name: r.get("runner_name"),
            runner_id: u64::try_from(r.get::<i64, _>("runner_id"))
                .map_err(|e| StoreError::Corrupt(e.to_string()))?,
            jit_config: jit.map(Secret::new),
            state: LeaseStatus::parse(&r.get::<String, _>("state"))?,
            created_at: r.get("created_at"),
            expires_at: r.get("expires_at"),
            reserve_mib: r
                .get::<Option<i64>, _>("reserve_mib")
                .and_then(|v| u64::try_from(v).ok()),
            work_disk_mib: r
                .get::<Option<i64>, _>("work_disk_mib")
                .and_then(|v| u64::try_from(v).ok()),
            // Only the reads of one lease or the active ones select it; any
            // other row leaves the job unknown.
            job_disk_mib: r
                .try_get::<Option<i64>, _>("job_disk_mib")
                .ok()
                .flatten()
                .and_then(|v| u64::try_from(v).ok()),
        })
    }

    /// Leases that are pending or running.
    pub async fn active_leases(&self) -> Result<Vec<LeaseRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at, reserve_mib, work_disk_mib, job_disk_mib FROM leases WHERE state IN ('standby', 'pending', 'running') ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(Self::lease_from_row).collect()
    }

    pub async fn lease(&self, id: &str) -> Result<Option<LeaseRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at, reserve_mib, work_disk_mib, job_disk_mib FROM leases WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(Self::lease_from_row).transpose()
    }

    /// Expire a lease only while it is still an unstarted standby; false when
    /// a heartbeat has started it (or it ended) since the caller read it.
    pub async fn expire_standby(&self, id: &str, now: i64) -> Result<bool, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let done = sqlx::query(
            "UPDATE leases SET state = 'expired', finished_at = ?, jit_config = NULL
             WHERE id = ? AND state = 'standby'",
        )
        .bind(now)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    /// Move an active lease to `to`. Finished leases never change again.
    pub async fn set_state(&self, id: &str, to: LeaseStatus, now: i64) -> Result<(), StoreError> {
        let finished = (!to.is_active()).then_some(now);
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "UPDATE leases SET state = ?, finished_at = COALESCE(?, finished_at), jit_config = CASE WHEN ? THEN NULL ELSE jit_config END
             WHERE id = ? AND state IN ('standby', 'pending', 'running')",
        )
        .bind(to.as_str())
        .bind(finished)
        .bind(!to.is_active())
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record a drone's result for its own lease. Returns false if `drone`
    /// does not own `id`. Re-reporting a finished lease is accepted.
    ///
    /// The first result of a lease the queen already ended without one
    /// still counts: an ephemeral runner deregisters when its job ends, so
    /// a pass can mark the lease done while its drone is still cleaning up,
    /// and the result that follows carries the only record of the job's
    /// peak resources, outcome, and an OOM kill. Its end time stays the queen's.
    pub async fn finish_lease(
        &self,
        id: &str,
        drone: &str,
        result: &LeaseResult,
        now: i64,
    ) -> Result<Finish, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let owned = sqlx::query("SELECT 1 FROM leases WHERE id = ? AND drone = ?")
            .bind(id)
            .bind(drone)
            .fetch_optional(&self.pool)
            .await?
            .is_some();
        if !owned {
            return Ok(Finish::NotOwned);
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let ended = sqlx::query(
            "UPDATE leases SET state = 'done',
               finished_at = CASE WHEN state = 'done' THEN COALESCE(finished_at, ?1) ELSE ?1 END,
               jit_config = NULL, exit_code = ?2, duration_secs = ?3, peak_rss_mib = ?4,
               peak_work_disk_mib = ?5, peak_cache_slot_disk_mib = ?6, outcome = ?7,
               oom_killed = ?8, oom_killed_reported = ?9, peak_held_mib = ?10
             WHERE id = ?11 AND (state IN ('standby', 'pending', 'running', 'expired')
               OR (state = 'done' AND exit_code IS NULL))",
        )
        .bind(now)
        .bind(i64::from(result.exit_code))
        .bind(i64::try_from(result.duration_secs).unwrap_or(i64::MAX))
        .bind(
            result
                .peak_rss_mib
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        )
        .bind(
            result
                .peak_work_disk_mib
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        )
        .bind(
            result
                .peak_cache_slot_disk_mib
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        )
        .bind(result.outcome.as_str())
        .bind(result.oom_killed)
        .bind(result.oom_killed_reported)
        .bind(
            result
                .peak_held_mib
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        )
        .bind(id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(if ended == 0 {
            Finish::AlreadyEnded
        } else {
            Finish::Ended
        })
    }

    /// Mark an active lease preempted and record the job it was running, once.
    /// Returns false if it was already marked or is no longer active.
    pub async fn record_preemption(&self, p: &PreemptionRow, now: i64) -> Result<bool, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let marked = sqlx::query(
            "UPDATE leases SET preempted_at = ? WHERE id = ? AND preempted_at IS NULL AND state IN ('pending', 'running')",
        )
        .bind(now)
        .bind(&p.lease_id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if marked == 0 {
            return Ok(false);
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR IGNORE INTO preemptions (lease_id, drone, class, scope, for_scope, repo, run_id, job_id, at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&p.lease_id)
        .bind(&p.drone)
        .bind(enum_text(&p.class)?)
        .bind(enum_text(&p.scope)?)
        .bind(enum_text(&p.for_scope)?)
        .bind(&p.repo)
        .bind(i64::try_from(p.run_id).unwrap_or(i64::MAX))
        .bind(i64::try_from(p.job_id).unwrap_or(i64::MAX))
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    /// `(lease id, drone)` of preempted leases that have not ended: the drone
    /// is told to cancel each on every heartbeat until the lease finishes.
    pub async fn preempted_active(&self) -> Result<Vec<(String, String)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT id, drone FROM leases WHERE preempted_at IS NOT NULL AND state IN ('pending', 'running') ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(|r| (r.get("id"), r.get("drone"))).collect())
    }

    /// The newest `limit` preemptions, newest first.
    pub async fn preemptions(&self, limit: i64) -> Result<Vec<PreemptionRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT lease_id, drone, class, scope, for_scope, repo, run_id, job_id, at, requeued_at FROM preemptions ORDER BY at DESC, lease_id LIMIT ?")
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(Self::preemption_from_row).collect()
    }

    /// Up to `limit` preemptions whose job has not been re-run, oldest first.
    pub async fn unrequeued_preemptions(
        &self,
        limit: i64,
    ) -> Result<Vec<PreemptionRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT lease_id, drone, class, scope, for_scope, repo, run_id, job_id, at, requeued_at FROM preemptions WHERE requeued_at IS NULL ORDER BY at, lease_id LIMIT ?")
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(Self::preemption_from_row).collect()
    }

    /// Record that a preempted job needs no further requeue attempts.
    pub async fn mark_requeued(&self, lease_id: &str, now: i64) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "UPDATE preemptions SET requeued_at = ? WHERE lease_id = ? AND requeued_at IS NULL",
        )
        .bind(now)
        .bind(lease_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    fn preemption_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<PreemptionRow, StoreError> {
        Ok(PreemptionRow {
            lease_id: r.get("lease_id"),
            drone: r.get("drone"),
            class: enum_from(&r.get::<String, _>("class"))?,
            scope: enum_from(&r.get::<String, _>("scope"))?,
            for_scope: enum_from(&r.get::<String, _>("for_scope"))?,
            repo: r.get("repo"),
            run_id: u64::try_from(r.get::<i64, _>("run_id")).unwrap_or(0),
            job_id: u64::try_from(r.get::<i64, _>("job_id")).unwrap_or(0),
            at: r.get("at"),
            requeued_at: r.get("requeued_at"),
        })
    }

    /// Preemption counts by `(victim scope, starving scope)`, for metrics.
    pub async fn preemption_counts(&self) -> Result<Vec<(Scope, Scope, u64)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT scope, for_scope, COUNT(*) AS n FROM preemptions GROUP BY scope, for_scope ORDER BY scope, for_scope",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok((
                    enum_from(&r.get::<String, _>("scope"))?,
                    enum_from(&r.get::<String, _>("for_scope"))?,
                    u64::try_from(r.get::<i64, _>("n")).unwrap_or(0),
                ))
            })
            .collect()
    }

    /// Drop the JIT config of leases `drone` says it holds.
    pub async fn acknowledge(&self, drone: &str, lease_ids: &[String]) -> Result<(), StoreError> {
        for id in lease_ids {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("UPDATE leases SET jit_config = NULL WHERE id = ? AND drone = ?")
                .bind(id)
                .bind(drone)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// Record the free work disk the job a lease's runner picked up asked for
    /// (`asked_mib`; 0 when it asked for none). A runner takes one job, so
    /// this is written once and then left alone.
    pub async fn set_lease_job_disk(&self, id: &str, asked_mib: u64) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("UPDATE leases SET job_disk_mib = ?1 WHERE id = ?2 AND job_disk_mib IS NOT ?1")
            .bind(i64::try_from(asked_mib).unwrap_or(i64::MAX))
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Record what each of `drone`'s started leases has `written` to its work
    /// disk; one its drone has not sampled yet has written nothing.
    pub async fn record_work_disk(
        &self,
        drone: &str,
        lease_ids: &[String],
        written: &BTreeMap<String, u64>,
    ) -> Result<(), StoreError> {
        for id in lease_ids {
            let mib = written.get(id).copied().unwrap_or(0);
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("UPDATE leases SET work_disk_mib = ? WHERE id = ? AND drone = ?")
                .bind(i64::try_from(mib).unwrap_or(i64::MAX))
                .bind(id)
                .bind(drone)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// Active leases of `drone` whose JIT config has not been acknowledged.
    pub async fn undelivered(&self, drone: &str) -> Result<Vec<LeaseRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at, reserve_mib, work_disk_mib FROM leases WHERE drone = ? AND state = 'pending' AND jit_config IS NOT NULL ORDER BY created_at, id",
        )
        .bind(drone)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(Self::lease_from_row).collect()
    }

    /// Unstarted standby leases of `drone`, oldest first.
    pub async fn standby_leases(&self, drone: &str) -> Result<Vec<LeaseRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at, reserve_mib, work_disk_mib FROM leases WHERE drone = ? AND state = 'standby' ORDER BY created_at, id",
        )
        .bind(drone)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(Self::lease_from_row).collect()
    }

    /// Turn the standby leases `ids` of `drone` into pending ones: the drone
    /// started them. The usual TTL applies from `now`, and the JIT config is
    /// dropped. Returns how many changed.
    pub async fn promote_standby(
        &self,
        drone: &str,
        ids: &[String],
        now: i64,
        ttl_secs: i64,
    ) -> Result<u64, StoreError> {
        let mut changed = 0;
        for id in ids {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            changed += sqlx::query(
                "UPDATE leases SET state = 'pending', expires_at = ?, jit_config = NULL
                 WHERE id = ? AND drone = ? AND state = 'standby'",
            )
            .bind(now.saturating_add(ttl_secs))
            .bind(id)
            .bind(drone)
            .execute(&self.pool)
            .await?
            .rows_affected();
        }
        Ok(changed)
    }
}

#[cfg(test)]
#[path = "store/tests.rs"]
mod tests;
