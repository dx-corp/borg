//! Local admission: memory reservations and job shares for builds on one host.
//!
//! The queen admits work units by class against the drone's caps, but a host
//! where people and agents also build by hand has work the queen never sees.
//! On the build Mac (16 cores, 128 GiB), 10 to 20 agents each ran `cargo`
//! with nothing between them: load 50 to 500, an out-of-memory kill, and
//! 40 to 60 minute waits (2026-11-30). A `platform_api`-sized build peaks near
//! 14 GiB per `rustc` and runs several at once, so the count of builds says
//! little; their summed memory decides whether the host survives.
//!
//! With `local_admission.enabled`, the drone keeps one ledger for everything
//! it lets run:
//!
//! * **Work units and leases** the queen placed reserve their class's memory
//!   for as long as they run, in the same step that checks the budget. One
//!   that no longer fits (a local token took the room since the last
//!   heartbeat, or the queen's class is smaller than this host's
//!   reservation) is left unstarted and tried again on each heartbeat. To
//!   keep that rare, the drone advertises a memory cap lowered by what local
//!   tokens hold and a per-class count of what the budget fits.
//! * **Local tokens** are for commands that must run in the caller's own
//!   checkout (`borg cargo` for `build`, `run` and `test`, or any gated
//!   subcommand when the queen cannot be reached). A client connects to
//!   `local_admission.socket`, asks for a class and waits. A token is granted
//!   in order (`deploy`, `main`, `pr`; oldest first within a scope) once its
//!   reservation fits the budget and the host has the memory. The token is the
//!   open connection: it is released when the client closes it or dies, so a
//!   killed build never leaks capacity.
//!
//! Each holder is also told how many compiler jobs to run
//! (`CARGO_BUILD_JOBS`): what is left of `jobs_budget`, within the class's
//! range. The first heavy build gets its class maximum, later ones the
//! remainder and never less than the class minimum, so the sum stays near
//! the budget instead of each build starting one `rustc` per core.
//!
//! Admission reserves; it does not enforce. macOS has no cgroups, so a build
//! that uses more than its class reserved is not stopped (see
//! [`crate::drone::memlimit`], Linux only).

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use crate::classes::{Class, Scope};
use crate::drone::hostview::{HostReading, HostView};
use crate::probe::{Host, HostKind};

/// Longest request line a client may send.
const MAX_REQUEST_BYTES: u64 = 4096;
/// How often a waiting request is looked at again.
const RETRY_EVERY: Duration = Duration::from_secs(1);
/// A waiting client hears from the drone at least this often.
const KEEPALIVE_EVERY: Duration = Duration::from_secs(10);
/// How long one reading of the host's memory and load is reused.
const LIVE_TTL: Duration = Duration::from_secs(2);
/// A holder this young has not reached its peak memory yet, so its whole
/// reservation is still kept out of the host's available memory.
const RAMP_SECS: i64 = 120;
/// Longest socket path accepted: macOS allows 103 bytes (`SUN_LEN`), Linux 107.
const MAX_SOCKET_PATH: usize = 103;
/// Longest label kept for a holder or a waiter.
const MAX_LABEL: usize = 160;
/// A request blocked only because its reservation is too large may be passed
/// by smaller ones behind it for this long; after that nothing passes it, so
/// the next memory that frees up is its.
const BACKFILL_WINDOW_SECS: i64 = 600;
/// Time constant of the container's own load average, like the kernel's
/// 1-minute figure.
const OWN_LOAD_WINDOW_SECS: f64 = 60.0;
/// Default for `local_admission.idle_reap_secs`.
const DEFAULT_IDLE_REAP_SECS: u64 = 1800;
/// Most often a holder's CPU time is read for the idle check.
const IDLE_CHECK_MAX_EVERY: Duration = Duration::from_secs(60);
/// Tokens taken back that `borg status --units` still lists.
const RELEASED_KEPT: usize = 10;

/// What one class reserves while it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassReservation {
    /// Memory held out of the budget, MiB: the build's expected peak.
    pub mem_mib: u64,
    /// Fewest compiler jobs a holder is told to run.
    pub min_jobs: u32,
    /// Most compiler jobs a holder is told to run.
    pub max_jobs: u32,
}

impl ClassReservation {
    /// A `platform_api`-sized build is heavy: two 14 GiB `rustc` at once
    /// (the library and its test harness under `--all-targets`).
    pub fn default_for(class: Class) -> Self {
        match class {
            Class::Light => Self {
                mem_mib: 4096,
                min_jobs: 2,
                max_jobs: 4,
            },
            Class::Medium => Self {
                mem_mib: 12288,
                min_jobs: 2,
                max_jobs: 6,
            },
            Class::Heavy => Self {
                mem_mib: 28672,
                min_jobs: 4,
                max_jobs: 8,
            },
        }
    }
}

/// The `local_admission` block of the drone config; off by default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalAdmissionSettings {
    #[serde(default)]
    pub enabled: bool,
    /// Unix socket local clients ask for tokens on. Unset: units are still
    /// accounted, but no local token is served.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket: Option<PathBuf>,
    /// Memory all holders together may reserve, MiB. Default: 80% of the
    /// host's memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_budget_mib: Option<u64>,
    /// Compiler jobs shared by all holders. Default: the host's CPUs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs_budget: Option<u32>,
    /// Memory that must stay available beyond a new holder's reservation,
    /// MiB. Default 8192.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_free_mem_mib: Option<u64>,
    /// While something is already admitted, a new local token waits when the
    /// 1-minute load per CPU is above this (permille; 2000 is two runnable
    /// tasks per CPU). Default 2000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_load_per_cpu_pm: Option<u32>,
    /// A token whose client process and its descendants used no CPU time for
    /// this long is taken back (Linux only; 0: never). Default 1800.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_reap_secs: Option<u64>,
    /// Per-class reservations; an omitted class keeps its default.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub classes: BTreeMap<Class, ClassReservation>,
}

impl LocalAdmissionSettings {
    pub fn is_off(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(path) = &self.socket {
            if !path.is_absolute() {
                return Err("local_admission.socket must be an absolute path".to_owned());
            }
            if path.as_os_str().len() > MAX_SOCKET_PATH {
                return Err(format!(
                    "local_admission.socket is longer than {MAX_SOCKET_PATH} bytes, the most a Unix socket path can be on every supported host"
                ));
            }
        }
        if self.mem_budget_mib == Some(0) || self.jobs_budget == Some(0) {
            return Err(
                "local_admission.mem_budget_mib and jobs_budget must be at least 1".to_owned(),
            );
        }
        for (class, r) in &self.classes {
            if r.mem_mib == 0 || r.min_jobs == 0 || r.min_jobs > r.max_jobs {
                return Err(format!(
                    "local_admission.classes.{class} needs mem_mib >= 1 and 1 <= min_jobs <= max_jobs"
                ));
            }
        }
        Ok(())
    }

    /// The settings with every default filled in for a host of `mem_mib`
    /// (0: not measured) and `cpus`.
    ///
    /// Defaults are sized to the host, so a small one is not handed
    /// reservations it can never satisfy: a class the config does not name
    /// reserves at most the whole budget (heavy), half of it (medium) or a
    /// quarter (light), and the memory kept free is at most an eighth of the
    /// host. On a 16 GiB Mac a medium build then needs about 8.4 GiB
    /// available, not the 20 GiB the 128 GiB defaults would ask for. A class
    /// or floor the config does name is used as written; see
    /// [`Budget::unsatisfiable`].
    pub fn resolve(&self, mem_mib: u64, cpus: u32) -> Budget {
        let host = (mem_mib > 0).then_some(mem_mib);
        // Without a measured host or a configured budget there is nothing to
        // budget against; available memory still gates every token.
        let mem_budget_mib = self
            .mem_budget_mib
            .or(host.map(|m| m / 5 * 4))
            .unwrap_or(u64::MAX)
            .max(1);
        let jobs_budget = self.jobs_budget.unwrap_or(cpus).max(1);
        let sized = |class: Class| {
            let default = ClassReservation::default_for(class);
            let share = match class {
                Class::Heavy => mem_budget_mib,
                Class::Medium => mem_budget_mib / 2,
                Class::Light => mem_budget_mib / 4,
            };
            let max_jobs = default.max_jobs.min(jobs_budget).max(1);
            ClassReservation {
                mem_mib: default.mem_mib.min(share).max(1),
                min_jobs: default.min_jobs.min(max_jobs),
                max_jobs,
            }
        };
        Budget {
            mem_budget_mib,
            jobs_budget,
            min_free_mem_mib: self
                .min_free_mem_mib
                .unwrap_or_else(|| host.map_or(8192, |m| (m / 8).min(8192))),
            max_load_per_cpu_pm: self.max_load_per_cpu_pm.unwrap_or(2000),
            idle_reap_secs: self.idle_reap_secs.unwrap_or(DEFAULT_IDLE_REAP_SECS),
            classes: Class::ALL
                .iter()
                .map(|&class| {
                    (
                        class,
                        self.classes
                            .get(&class)
                            .copied()
                            .unwrap_or_else(|| sized(class)),
                    )
                })
                .collect(),
        }
    }
}

/// Resolved budgets; see [`LocalAdmissionSettings`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    pub mem_budget_mib: u64,
    pub jobs_budget: u32,
    pub min_free_mem_mib: u64,
    pub max_load_per_cpu_pm: u32,
    /// See [`LocalAdmissionSettings::idle_reap_secs`]; 0 (also what a drone
    /// that predates it reports) is off.
    #[serde(default)]
    pub idle_reap_secs: u64,
    pub classes: BTreeMap<Class, ClassReservation>,
}

impl Budget {
    /// Classes whose reservation plus the free-memory floor is more than a
    /// host of `mem_mib` has: a token of such a class would wait forever.
    /// Only configured values can do this; the defaults are sized to the
    /// host. The drone names them at startup.
    pub fn unsatisfiable(&self, mem_mib: u64) -> Vec<Class> {
        if mem_mib == 0 {
            return Vec::new();
        }
        Class::ALL
            .into_iter()
            .filter(|&class| {
                self.class(class)
                    .mem_mib
                    .saturating_add(self.min_free_mem_mib)
                    > mem_mib
            })
            .collect()
    }

    /// The most placed jobs of each class the budget holds at once, at least
    /// one. Sent to the queen as per-class lease caps: the queen sizes
    /// classes by its own table, which need not match this host's
    /// reservations, and a count needs no shared unit.
    pub fn class_caps(&self) -> BTreeMap<Class, u32> {
        Class::ALL
            .into_iter()
            .map(|class| {
                let fit = self.mem_budget_mib / self.class(class).mem_mib.max(1);
                (class, u32::try_from(fit).unwrap_or(u32::MAX).max(1))
            })
            .collect()
    }

    fn class(&self, class: Class) -> ClassReservation {
        self.classes
            .get(&class)
            .copied()
            .unwrap_or_else(|| ClassReservation::default_for(class))
    }
}

/// What the host measured just now. `None` is "not measured", never "fine":
/// an unmeasured fact blocks nothing, and the budget alone decides.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Live {
    pub mem_available_mib: Option<u64>,
    pub load_per_cpu_pm: Option<u32>,
    /// Memory pressure on the PSI scale (permille); see
    /// [`crate::probe::env_facts`].
    pub mem_pressure_pm: Option<u16>,
}

impl Live {
    /// Read the host. Runs probe commands: call it off the async runtime.
    pub fn read(host: &dyn Host) -> Self {
        let facts = crate::probe::env_facts(host, 0);
        Self {
            mem_available_mib: facts.mem_available_mib,
            load_per_cpu_pm: facts.load_per_cpu_pm,
            mem_pressure_pm: facts.mem_psi_some_avg10_pm,
        }
    }

    /// The tighter of this reading and the node's, for a drone in a
    /// container (see [`crate::drone::hostview`]): lxcfs shows the container
    /// its own cap as total, so it can look roomy while the node it shares
    /// with other guests runs out. Available memory is the lower of the two,
    /// pressure the higher; a figure only one side measured is used as is.
    pub(crate) fn with_node(self, node: Option<&HostReading>) -> Self {
        let Some(node) = node else { return self };
        Self {
            mem_available_mib: Some(
                self.mem_available_mib
                    .map_or(node.available_mib, |own| own.min(node.available_mib)),
            ),
            mem_pressure_pm: self.mem_pressure_pm.max(node.mem_psi_pm),
            ..self
        }
    }
}

/// Memory pressure from which no new token is granted (the queen's default
/// `mem_psi_hard_pm`).
const PRESSURE_HARD_PM: u16 = 250;
/// Memory pressure from which only light tokens are granted (the queen's
/// default `mem_psi_light_only_pm`).
const PRESSURE_LIGHT_ONLY_PM: u16 = 100;

/// Why a local token is not granted yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "blocked", rename_all = "snake_case")]
pub enum Blocked {
    /// Requests ahead of this one are still waiting.
    Behind { ahead: usize },
    /// Work the queen placed here is waiting for memory; it goes first.
    PlacedAhead { waiting: usize },
    /// The reservation does not fit what is left of the memory budget.
    MemoryBudget {
        reserved_mib: u64,
        need_mib: u64,
        budget_mib: u64,
    },
    /// The host does not have the memory available right now.
    MemoryAvailable { available_mib: u64, need_mib: u64 },
    /// The operating system reports memory pressure.
    MemoryPressure { pressure_pm: u16 },
    /// The load average is above the limit while other work is admitted.
    Load { load_per_cpu_pm: u32, max_pm: u32 },
}

impl fmt::Display for Blocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Behind { ahead } => write!(f, "{ahead} request(s) ahead in the queue"),
            Self::PlacedAhead { waiting } => write!(
                f,
                "{waiting} fleet job(s) placed on this host are waiting for memory"
            ),
            Self::MemoryBudget {
                reserved_mib,
                need_mib,
                budget_mib,
            } => write!(
                f,
                "memory budget: {reserved_mib} of {budget_mib} MiB reserved, this needs {need_mib} MiB"
            ),
            Self::MemoryAvailable {
                available_mib,
                need_mib,
            } => write!(
                f,
                "host memory: {available_mib} MiB available, this needs {need_mib} MiB free"
            ),
            Self::MemoryPressure { pressure_pm } => {
                write!(f, "host memory pressure is {pressure_pm} permille")
            }
            Self::Load {
                load_per_cpu_pm,
                max_pm,
            } => write!(
                f,
                "load per CPU is {load_per_cpu_pm} permille (limit {max_pm}) while other builds run"
            ),
        }
    }
}

/// Who holds a reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HolderKind {
    /// A work unit or runner lease the queen placed here.
    Placed,
    /// A local token.
    Token,
}

/// One reservation in the ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Holding {
    pub id: String,
    pub kind: HolderKind,
    pub class: Class,
    pub mem_mib: u64,
    pub jobs: u32,
    pub label: String,
    /// Unix time the reservation was made.
    pub since: i64,
}

/// One request waiting for a token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Waiting {
    pub id: String,
    pub class: Class,
    pub scope: Scope,
    pub label: String,
    /// Unix time the request arrived.
    pub since: i64,
    /// Why it was not granted when last looked at.
    pub reason: Option<Blocked>,
}

/// A token the drone took back from a holder that did not close it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Released {
    pub id: String,
    pub label: String,
    /// Why it was taken back.
    pub reason: String,
    /// Unix time it was taken back.
    pub at: i64,
}

/// The ledger as `borg status --units` shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerStatus {
    pub budget: Budget,
    pub reserved_mem_mib: u64,
    pub jobs_in_use: u32,
    pub running: Vec<Holding>,
    pub waiting: Vec<Waiting>,
    #[serde(default)]
    pub live: Live,
    /// Work the queen placed here that is acknowledged and waiting for
    /// memory before it starts.
    #[serde(default)]
    pub placed_waiting: Vec<String>,
    /// Seconds since the queen last answered this drone while it was taking
    /// work; `None` if it has not since the drone started. A client reads it
    /// to tell whether a unit submitted now could be placed here.
    #[serde(default)]
    pub fleet_ready_age_secs: Option<u64>,
    /// This host's name as the drone reports it to the queen, so a client
    /// can find the drone in the queen's status.
    #[serde(default)]
    pub hostname: Option<String>,
    /// The last tokens taken back (idle holder, hold limit), newest last.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub released: Vec<Released>,
}

/// A drone heard from the queen within this long can be given a unit.
pub const FLEET_READY_MAX_AGE_SECS: u64 = 90;

impl LedgerStatus {
    /// Whether the queen could place a unit on this drone now.
    pub fn fleet_ready(&self) -> bool {
        self.fleet_ready_age_secs
            .is_some_and(|age| age <= FLEET_READY_MAX_AGE_SECS)
    }
}

#[derive(Debug)]
struct Waiter {
    seq: u64,
    class: Class,
    scope: Scope,
    label: String,
    since: i64,
    reason: Option<Blocked>,
}

#[derive(Debug, Default)]
struct State {
    holdings: BTreeMap<String, Holding>,
    waiting: Vec<Waiter>,
    /// Ids of placed work waiting for memory; see [`PlacedWaiter`].
    placed_waiting: std::collections::BTreeSet<String>,
    next_seq: u64,
    /// See [`LedgerStatus::released`].
    released: std::collections::VecDeque<Released>,
}

impl State {
    fn reserved_mib(&self) -> u64 {
        self.holdings
            .values()
            .fold(0u64, |sum, h| sum.saturating_add(h.mem_mib))
    }

    fn jobs_in_use(&self) -> u32 {
        self.holdings
            .values()
            .fold(0u32, |sum, h| sum.saturating_add(h.jobs))
    }
}

/// The compiler jobs a new holder of `class` runs: what is left of the jobs
/// budget, never under the class minimum or over its maximum.
fn job_share(budget: &Budget, class: Class, jobs_in_use: u32) -> u32 {
    let r = budget.class(class);
    budget
        .jobs_budget
        .saturating_sub(jobs_in_use)
        .clamp(r.min_jobs, r.max_jobs)
}

/// The decision for a new local token of `class`, given what is already
/// reserved and what the host measured. Pure: the tests drive it directly.
///
/// An empty ledger never blocks on the budget or on load: a class larger
/// than the budget must still be able to run alone, and load that none of
/// our holders made (builds outside the gate) must not hold every build
/// back. Memory that is not available blocks even then, because admitting
/// into it is what ends in an out-of-memory kill.
fn decide(
    budget: &Budget,
    holdings: &BTreeMap<String, Holding>,
    class: Class,
    live: &Live,
    now: i64,
) -> Result<(), Blocked> {
    let need = budget.class(class).mem_mib;
    let reserved = holdings
        .values()
        .fold(0u64, |sum, h| sum.saturating_add(h.mem_mib));
    if !holdings.is_empty() && reserved.saturating_add(need) > budget.mem_budget_mib {
        return Err(Blocked::MemoryBudget {
            reserved_mib: reserved,
            need_mib: need,
            budget_mib: budget.mem_budget_mib,
        });
    }
    if let Some(blocked) = pressure_block(class, live) {
        return Err(blocked);
    }
    if let Some(available_mib) = live.mem_available_mib {
        // Holders still ramping up have not taken their memory yet.
        let ramping = holdings
            .values()
            .filter(|h| now.saturating_sub(h.since) < RAMP_SECS)
            .fold(0u64, |sum, h| sum.saturating_add(h.mem_mib));
        let need_mib = need
            .saturating_add(budget.min_free_mem_mib)
            .saturating_add(ramping);
        if available_mib < need_mib {
            return Err(Blocked::MemoryAvailable {
                available_mib,
                need_mib,
            });
        }
    }
    match load_block(budget, holdings, live) {
        Some(blocked) => Err(blocked),
        None => Ok(()),
    }
}

/// Memory pressure: from [`PRESSURE_LIGHT_ONLY_PM`] only light work, from
/// [`PRESSURE_HARD_PM`] nothing.
fn pressure_block(class: Class, live: &Live) -> Option<Blocked> {
    let pressure_pm = live.mem_pressure_pm?;
    (pressure_pm >= PRESSURE_HARD_PM
        || (pressure_pm >= PRESSURE_LIGHT_ONLY_PM && class != Class::Light))
        .then_some(Blocked::MemoryPressure { pressure_pm })
}

/// Load above the limit while something is admitted.
fn load_block(
    budget: &Budget,
    holdings: &BTreeMap<String, Holding>,
    live: &Live,
) -> Option<Blocked> {
    let load_per_cpu_pm = live.load_per_cpu_pm?;
    (!holdings.is_empty() && load_per_cpu_pm > budget.max_load_per_cpu_pm).then_some(
        Blocked::Load {
            load_per_cpu_pm,
            max_pm: budget.max_load_per_cpu_pm,
        },
    )
}

/// Whether a request of `class` may be granted before `ahead`, which is
/// ahead of it in the queue (backfill). Only when `ahead` is in the same
/// scope, has waited less than [`BACKFILL_WINDOW_SECS`], reserves more
/// memory than `class`, and is held back by nothing but the size of that
/// reservation (the budget or the host's available memory). Pressure and
/// load hold every request alike, so a request they hold is never passed;
/// one that fits now is about to be granted and is not passed either.
fn may_pass(
    budget: &Budget,
    holdings: &BTreeMap<String, Holding>,
    live: &Live,
    now: i64,
    ahead: &Waiter,
    scope: Scope,
    class: Class,
) -> bool {
    ahead.scope == scope
        && now.saturating_sub(ahead.since) < BACKFILL_WINDOW_SECS
        && budget.class(ahead.class).mem_mib > budget.class(class).mem_mib
        && pressure_block(ahead.class, live).is_none()
        && load_block(budget, holdings, live).is_none()
        && matches!(
            decide(budget, holdings, ahead.class, live, now),
            Err(Blocked::MemoryBudget { .. } | Blocked::MemoryAvailable { .. })
        )
}

fn clip(label: &str) -> String {
    label.chars().take(MAX_LABEL).collect()
}

/// The drone's reservations. Every method takes the one lock briefly and
/// never across an await.
#[derive(Debug)]
pub struct Ledger {
    budget: Budget,
    state: Mutex<State>,
    /// Unix time of the last heartbeat the queen answered while this drone
    /// was taking work; 0 before the first.
    fleet_ready_at: std::sync::atomic::AtomicI64,
    /// The hostname of the drone's last capacity report.
    hostname: Mutex<Option<String>>,
}

/// A reservation; dropping it returns the memory and the jobs.
#[derive(Debug)]
pub struct Reservation {
    ledger: Arc<Ledger>,
    id: String,
    jobs: u32,
}

impl Reservation {
    /// Compiler jobs this holder runs (`CARGO_BUILD_JOBS`).
    pub fn jobs(&self) -> u32 {
        self.jobs
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut state) = self.ledger.state.lock() {
            state.holdings.remove(&self.id);
        }
    }
}

/// Work the queen placed here that does not fit yet. While one exists no
/// local token is granted, so memory that frees up goes to it first: the
/// queen ordered it, its client is waiting on it, and a stream of local
/// builds must not starve it. Dropping it (the work got its reservation, or
/// was cancelled) lets tokens through again.
#[derive(Debug)]
pub struct PlacedWaiter {
    ledger: Arc<Ledger>,
    id: String,
}

impl Drop for PlacedWaiter {
    fn drop(&mut self) {
        self.ledger.lock().placed_waiting.remove(&self.id);
    }
}

/// A place in the queue; dropping it gives the place up.
#[derive(Debug)]
pub struct Ticket {
    ledger: Arc<Ledger>,
    seq: u64,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if let Ok(mut state) = self.ledger.state.lock() {
            state.waiting.retain(|w| w.seq != self.seq);
        }
    }
}

impl Ledger {
    pub fn new(budget: Budget) -> Arc<Self> {
        Arc::new(Self {
            budget,
            state: Mutex::default(),
            fleet_ready_at: std::sync::atomic::AtomicI64::new(0),
            hostname: Mutex::new(None),
        })
    }

    /// The name this host reported to the queen in its last heartbeat.
    pub fn note_hostname(&self, hostname: &str) {
        if let Ok(mut known) = self.hostname.lock()
            && known.as_deref() != Some(hostname)
        {
            *known = Some(hostname.to_owned());
        }
    }

    /// The queen answered a heartbeat at `now` in which this drone was (or
    /// was not) taking work.
    pub fn note_heartbeat(&self, accepting: bool, now: i64) {
        self.fleet_ready_at.store(
            if accepting { now } else { 0 },
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    /// The state. A panic while the lock was held cannot leave the maps
    /// half-updated (every critical section is a few infallible map
    /// operations), so a poisoned lock is still a sound ledger.
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Mark placed work `id` as waiting for memory; see [`PlacedWaiter`].
    pub fn placed_waiter(self: &Arc<Self>, id: &str) -> PlacedWaiter {
        self.lock().placed_waiting.insert(id.to_owned());
        PlacedWaiter {
            ledger: Arc::clone(self),
            id: id.to_owned(),
        }
    }

    /// Reserve for a work unit or lease the queen placed, or say why it must
    /// wait. The queen placed it against the caps of an earlier heartbeat
    /// and by its own class sizes; a local token granted since, or a queen
    /// class smaller than this host's reservation, can have used the room.
    /// The check and the reservation are one step under the ledger's lock,
    /// so a token and a grant never both take the same memory. The drone
    /// acknowledges the work and holds it, with a [`PlacedWaiter`], until
    /// this succeeds: leaving it unacknowledged would have the queen count
    /// a failed attempt every `lease_ttl_secs` and fail work that a healthy
    /// drone was only making wait.
    ///
    /// Only the budget is checked, not the host's live memory: the queen
    /// already weighed that. An empty ledger always admits.
    pub fn reserve_placed(
        self: &Arc<Self>,
        id: &str,
        class: Class,
        label: &str,
        now: i64,
    ) -> Result<Reservation, Blocked> {
        self.reserve_placed_sized(id, class, None, label, now)
    }

    /// [`Self::reserve_placed`] for a lease the queen sized by its job:
    /// `queen_mib` is what the queen holds for it (the grant's
    /// `reserve_mem_mib`), and the ledger reserves the same number instead of
    /// this host's own for the class. `None` reserves the class's.
    pub fn reserve_placed_sized(
        self: &Arc<Self>,
        id: &str,
        class: Class,
        queen_mib: Option<u64>,
        label: &str,
        now: i64,
    ) -> Result<Reservation, Blocked> {
        let mut state = self.lock();
        let mem_mib = queen_mib.map_or(self.budget.class(class).mem_mib, |mib| mib.max(1));
        let reserved = state.reserved_mib();
        if !state.holdings.is_empty()
            && reserved.saturating_add(mem_mib) > self.budget.mem_budget_mib
        {
            return Err(Blocked::MemoryBudget {
                reserved_mib: reserved,
                need_mib: mem_mib,
                budget_mib: self.budget.mem_budget_mib,
            });
        }
        let jobs = job_share(&self.budget, class, state.jobs_in_use());
        state.holdings.insert(
            id.to_owned(),
            Holding {
                id: id.to_owned(),
                kind: HolderKind::Placed,
                class,
                mem_mib,
                jobs,
                label: clip(label),
                since: now,
            },
        );
        Ok(Reservation {
            ledger: Arc::clone(self),
            id: id.to_owned(),
            jobs,
        })
    }

    /// Follow the queen's sizing of a lease this ledger already holds: once
    /// the queen knows the job the lease's runner took, it holds `queen_mib`
    /// for it (`None`: the class's memory, by this host's table). The lease
    /// is running, so a larger reservation is taken even past the budget;
    /// it then keeps later work waiting, which is its purpose. Returns
    /// whether a reservation changed.
    pub fn resize_placed(&self, id: &str, queen_mib: Option<u64>) -> bool {
        let mut state = self.lock();
        let Some(holding) = state
            .holdings
            .get_mut(id)
            .filter(|h| h.kind == HolderKind::Placed)
        else {
            return false;
        };
        let mem_mib = queen_mib.map_or(self.budget.class(holding.class).mem_mib, |mib| mib.max(1));
        let changed = holding.mem_mib != mem_mib;
        holding.mem_mib = mem_mib;
        changed
    }

    /// Join the queue for a local token.
    pub fn enqueue(
        self: &Arc<Self>,
        class: Class,
        scope: Scope,
        label: &str,
        now: i64,
    ) -> Option<Ticket> {
        let mut state = self.state.lock().ok()?;
        let seq = state.next_seq;
        state.next_seq = state.next_seq.saturating_add(1);
        state.waiting.push(Waiter {
            seq,
            class,
            scope,
            label: clip(label),
            since: now,
            reason: None,
        });
        Some(Ticket {
            ledger: Arc::clone(self),
            seq,
        })
    }

    /// Grant `ticket` its token if it is first in line and fits. The order is
    /// `deploy`, `main`, `pr`, then arrival. A smaller request may pass one
    /// of its own scope that only its larger reservation holds back, for
    /// [`BACKFILL_WINDOW_SECS`] of that request's wait (see [`may_pass`]):
    /// a 16-core host is not left running one build because the head of the
    /// queue waits for room only a heavy build needs, and the head is not
    /// starved by the smaller ones behind it.
    pub fn try_grant(
        self: &Arc<Self>,
        ticket: &Ticket,
        live: &Live,
        now: i64,
    ) -> Result<Reservation, Blocked> {
        let Ok(mut state) = self.state.lock() else {
            return Err(Blocked::Behind { ahead: 0 });
        };
        let Some(me) = state.waiting.iter().position(|w| w.seq == ticket.seq) else {
            return Err(Blocked::Behind { ahead: 0 });
        };
        let (scope, class) = (state.waiting[me].scope, state.waiting[me].class);
        let mine = (scope, state.waiting[me].seq);
        let ahead: Vec<&Waiter> = state
            .waiting
            .iter()
            .filter(|w| (w.scope, w.seq) < mine)
            .collect();
        let held_behind = ahead
            .iter()
            .any(|w| !may_pass(&self.budget, &state.holdings, live, now, w, scope, class));
        let ahead = ahead.len();
        let verdict = if !state.placed_waiting.is_empty() {
            Err(Blocked::PlacedAhead {
                waiting: state.placed_waiting.len(),
            })
        } else if held_behind {
            Err(Blocked::Behind { ahead })
        } else {
            decide(&self.budget, &state.holdings, class, live, now)
        };
        if let Err(blocked) = verdict {
            state.waiting[me].reason = Some(blocked.clone());
            return Err(blocked);
        }
        let waiter = state.waiting.remove(me);
        let jobs = job_share(&self.budget, class, state.jobs_in_use());
        let id = format!("t-{}", waiter.seq);
        state.holdings.insert(
            id.clone(),
            Holding {
                id: id.clone(),
                kind: HolderKind::Token,
                class,
                mem_mib: self.budget.class(class).mem_mib,
                jobs,
                label: waiter.label,
                since: now,
            },
        );
        Ok(Reservation {
            ledger: Arc::clone(self),
            id,
            jobs,
        })
    }

    /// Take a token back from a holder that did not close it, and keep the
    /// reason for `borg status --units`.
    pub fn take_back(&self, reservation: Reservation, reason: &str, now: i64) {
        let mut state = self.lock();
        let label = state
            .holdings
            .remove(&reservation.id)
            .map(|h| h.label)
            .unwrap_or_default();
        state.released.push_back(Released {
            id: reservation.id.clone(),
            label,
            reason: clip(reason),
            at: now,
        });
        while state.released.len() > RELEASED_KEPT {
            state.released.pop_front();
        }
        drop(state);
        // The holding is already gone; dropping finds nothing to remove.
        drop(reservation);
    }

    /// Memory local tokens hold, MiB: taken off the cap the drone advertises
    /// to the queen, which cannot see them.
    pub fn token_reserved_mib(&self) -> u64 {
        self.state.lock().map_or(0, |state| {
            state
                .holdings
                .values()
                .filter(|h| h.kind == HolderKind::Token)
                .fold(0u64, |sum, h| sum.saturating_add(h.mem_mib))
        })
    }

    pub fn status(&self, live: Live, now: i64) -> LedgerStatus {
        let (running, waiting, reserved_mem_mib, jobs_in_use, placed_waiting, released) = {
            let state = self.lock();
            {
                let mut running: Vec<Holding> = state.holdings.values().cloned().collect();
                running.sort_by(|a, b| (a.since, &a.id).cmp(&(b.since, &b.id)));
                let mut order: Vec<&Waiter> = state.waiting.iter().collect();
                order.sort_by_key(|w| (w.scope, w.seq));
                let waiting = order
                    .into_iter()
                    .map(|w| Waiting {
                        id: format!("t-{}", w.seq),
                        class: w.class,
                        scope: w.scope,
                        label: w.label.clone(),
                        since: w.since,
                        reason: w.reason.clone(),
                    })
                    .collect();
                (
                    running,
                    waiting,
                    state.reserved_mib(),
                    state.jobs_in_use(),
                    state.placed_waiting.iter().cloned().collect(),
                    state.released.iter().cloned().collect(),
                )
            }
        };
        LedgerStatus {
            budget: self.budget.clone(),
            reserved_mem_mib,
            jobs_in_use,
            running,
            waiting,
            live,
            placed_waiting,
            fleet_ready_age_secs: match self
                .fleet_ready_at
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                0 => None,
                at => Some(u64::try_from(now.saturating_sub(at)).unwrap_or(0)),
            },
            hostname: self.hostname.lock().ok().and_then(|h| h.clone()),
            released,
        }
    }
}

/// What a client asks on the socket: one JSON line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// Wait for a token, then hold it until the connection closes.
    Acquire {
        class: Class,
        #[serde(default = "default_scope")]
        scope: Scope,
        #[serde(default)]
        label: String,
    },
    /// One [`LedgerStatus`] line.
    Status,
}

fn default_scope() -> Scope {
    Scope::Pr
}

/// What the drone answers to `acquire`: `waiting` lines, then one `granted`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Reply {
    Waiting { reason: String },
    Granted { id: String, jobs: u32 },
    Refused { reason: String },
}

/// The host's memory and load, read at most once per [`LIVE_TTL`] however
/// many requests wait. With a host view, the node's figures tighten it
/// ([`Live::with_node`]).
///
/// In an LXC on Linux the load is the container's own: its runnable threads
/// ([`crate::probe::runnable_threads`]) averaged over about a minute, per
/// usable CPU. `/proc/loadavg` there can be the node's, raised by every
/// other guest, and would hold this host's builds back for load they did
/// not make. Elsewhere the load average is the host's own and is used as is.
struct Sampler {
    host: Arc<dyn Host + Send + Sync>,
    host_view: Option<Arc<HostView>>,
    /// Read the container's own load instead of the load average.
    own_load: bool,
    last: Mutex<Sampled>,
}

#[derive(Default)]
struct Sampled {
    live: Option<(Instant, Live)>,
    /// The container's smoothed runnable threads and when they were read.
    own_load: Option<(Instant, f64)>,
}

/// One more reading of runnable threads, `sample`, folded into a load
/// average the way the kernel folds its own: `prev` is the average so far
/// and the seconds since it was taken. The first reading is the average.
fn smooth_load(prev: Option<(f64, f64)>, sample: f64) -> f64 {
    match prev {
        None => sample,
        Some((load, elapsed_secs)) => {
            let keep = (-elapsed_secs.max(0.0) / OWN_LOAD_WINDOW_SECS).exp();
            load * keep + sample * (1.0 - keep)
        }
    }
}

/// A load of `load` runnable threads per usable CPU, in permille.
fn per_cpu_pm(load: f64, cpus: u32) -> u32 {
    (load / f64::from(cpus.max(1)) * 1000.0)
        .round()
        .clamp(0.0, f64::from(u32::MAX)) as u32
}

impl Sampler {
    async fn read(self: &Arc<Self>) -> Live {
        if let Ok(last) = self.last.lock()
            && let Some((at, live)) = last.live
            && at.elapsed() < LIVE_TTL
        {
            return live;
        }
        let host = Arc::clone(&self.host);
        let own_load = self.own_load;
        let (mut live, own) = tokio::task::spawn_blocking(move || {
            let live = Live::read(host.as_ref());
            let own = own_load.then(|| {
                crate::probe::runnable_threads(Path::new("/proc")).zip(host.available_parallelism())
            });
            (live, own)
        })
        .await
        .unwrap_or_default();
        let read_at = Instant::now();
        if let Some(own) = own {
            // Unreadable is unmeasured: the node's load average is no
            // stand-in for the container's.
            live.load_per_cpu_pm = None;
            if let Some((runnable, cpus)) = own
                && let Ok(mut last) = self.last.lock()
            {
                let prev = last
                    .own_load
                    .map(|(at, load)| (load, read_at.duration_since(at).as_secs_f64()));
                let load = smooth_load(prev, f64::from(runnable));
                last.own_load = Some((read_at, load));
                live.load_per_cpu_pm = Some(per_cpu_pm(load, cpus));
            }
        }
        if let Some(view) = &self.host_view {
            let now_ms =
                i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
                    .unwrap_or(i64::MAX);
            live = live.with_node(view.read(now_ms).await.as_ref());
        }
        if let Ok(mut last) = self.last.lock() {
            last.live = Some((Instant::now(), live));
        }
        live
    }
}

fn unix_now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// Listen on `path` and serve tokens from `ledger` until aborted. A token is
/// taken back after `max_hold` even if its client never closes. `host_view`,
/// when the drone has one, adds the node's memory to what tokens wait for.
///
/// A socket file left by a drone that is gone is replaced; one a live drone
/// still answers on is an error, so two drones never serve one host's budget.
/// Anything else at `path` is left alone and reported.
pub(crate) async fn serve(
    ledger: Arc<Ledger>,
    path: &Path,
    host: Arc<dyn Host + Send + Sync>,
    host_view: Option<Arc<HostView>>,
    max_hold: Duration,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(meta) => {
            use std::os::unix::fs::FileTypeExt;
            // Only a stale socket is ours to replace: a misconfigured path
            // (a file, a directory, a symlink) must never cost the host what
            // it names.
            if !meta.file_type().is_socket() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("{} exists and is not a socket", path.display()),
                ));
            }
            match UnixStream::connect(path).await {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        format!("{} is served by another process", path.display()),
                    ));
                }
                // Nobody listens: the socket of a drone that is gone.
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    tokio::fs::remove_file(path).await?;
                }
                // Anything else (no permission, a backlog that is full) does
                // not prove the socket is dead, so it stays.
                Err(e) => return Err(e),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let listener = UnixListener::bind(path)?;
    {
        use std::os::unix::fs::PermissionsExt;
        // The owner and its group: a token carries no authority beyond the
        // go-ahead, but only local builders need one.
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660)).await?;
    }
    let own_load = {
        let host = Arc::clone(&host);
        tokio::task::spawn_blocking(move || {
            host.os() == "linux" && crate::probe::host_kind(host.as_ref()) == HostKind::Lxc
        })
        .await
        .unwrap_or(false)
    };
    let sampler = Arc::new(Sampler {
        host,
        host_view,
        own_load,
        last: Mutex::new(Sampled::default()),
    });
    Ok(tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let (ledger, sampler) = (Arc::clone(&ledger), Arc::clone(&sampler));
                    tokio::spawn(async move {
                        if let Err(e) = connection(stream, ledger, sampler, max_hold).await {
                            tracing::debug!("local admission connection: {e}");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!("local admission accept failed: {e}");
                    tokio::time::sleep(RETRY_EVERY).await;
                }
            }
        }
    }))
}

async fn send<T: Serialize>(
    write: &mut tokio::net::unix::OwnedWriteHalf,
    value: &T,
) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    line.push(b'\n');
    write.write_all(&line).await
}

async fn connection(
    stream: UnixStream,
    ledger: Arc<Ledger>,
    sampler: Arc<Sampler>,
    max_hold: Duration,
) -> std::io::Result<()> {
    // The client process, for the idle check: `SO_PEERCRED` on Linux.
    let peer_pid = stream
        .peer_cred()
        .ok()
        .and_then(|cred| cred.pid())
        .and_then(|pid| u32::try_from(pid).ok())
        .filter(|&pid| pid > 0);
    let (read, mut write) = stream.into_split();
    // The client sends one bounded line; afterwards the read half only tells
    // us when the client is gone.
    let mut read = BufReader::new(read.take(MAX_REQUEST_BYTES));
    let mut line = String::new();
    read.read_line(&mut line).await?;
    let request: Request = match serde_json::from_str(line.trim()) {
        Ok(request) => request,
        Err(e) => {
            return send(
                &mut write,
                &Reply::Refused {
                    reason: format!("unreadable request: {e}"),
                },
            )
            .await;
        }
    };
    let (class, scope, label) = match request {
        Request::Status => {
            let live = sampler.read().await;
            return send(&mut write, &ledger.status(live, unix_now())).await;
        }
        Request::Acquire {
            class,
            scope,
            label,
        } => (class, scope, label),
    };
    let Some(ticket) = ledger.enqueue(class, scope, &label, unix_now()) else {
        return send(
            &mut write,
            &Reply::Refused {
                reason: "the admission ledger is unavailable".to_owned(),
            },
        )
        .await;
    };
    let mut gone = String::new();
    let mut told: Option<(String, Instant)> = None;
    let reservation = loop {
        let live = sampler.read().await;
        match ledger.try_grant(&ticket, &live, unix_now()) {
            Ok(reservation) => break reservation,
            Err(blocked) => {
                let reason = blocked.to_string();
                let stale = told
                    .as_ref()
                    .is_none_or(|(last, at)| *last != reason || at.elapsed() >= KEEPALIVE_EVERY);
                if stale {
                    send(
                        &mut write,
                        &Reply::Waiting {
                            reason: reason.clone(),
                        },
                    )
                    .await?;
                    told = Some((reason, Instant::now()));
                }
            }
        }
        // Both arms are cancel-safe: the sleep holds nothing, and a
        // `read_line` dropped mid-line only loses bytes the protocol never
        // reads (anything after the request is ignored; only end-of-file
        // matters, and it is seen again on the next pass).
        tokio::select! {
            () = tokio::time::sleep(RETRY_EVERY) => {}
            n = read.read_line(&mut gone) => {
                if n.unwrap_or(0) == 0 {
                    // The client gave up; dropping the ticket leaves the queue.
                    return Ok(());
                }
                gone.clear();
            }
        }
    };
    drop(ticket);
    send(
        &mut write,
        &Reply::Granted {
            id: reservation.id().to_owned(),
            jobs: reservation.jobs(),
        },
    )
    .await?;
    let held = async {
        loop {
            gone.clear();
            if read.read_line(&mut gone).await.unwrap_or(0) == 0 {
                return;
            }
        }
    };
    let idle_reap_secs = if sampler.host.os() == "linux" {
        ledger.budget().idle_reap_secs
    } else {
        0
    };
    let taken_back = tokio::select! {
        () = held => None,
        () = tokio::time::sleep(max_hold) => Some(format!(
            "held longer than {}s",
            max_hold.as_secs()
        )),
        (pid, idle_secs) = idle_holder(peer_pid, idle_reap_secs) => Some(format!(
            "its client (pid {pid}) and the processes it started used no CPU for {idle_secs}s"
        )),
    };
    match taken_back {
        None => drop(reservation),
        Some(reason) => {
            tracing::warn!("local token {} taken back: {reason}", reservation.id());
            ledger.take_back(reservation, &reason, unix_now());
        }
    }
    // Returning closes the connection, so the client sees the token is gone.
    Ok(())
}

/// Resolves, with the client's pid and how long it was idle, once the
/// client process `pid` and its descendants have used no CPU time for
/// `idle_reap_secs`; never when either is unknown or 0. A liveness check,
/// not a time limit: any CPU time used starts the count again.
async fn idle_holder(pid: Option<u32>, idle_reap_secs: u64) -> (u32, u64) {
    let Some(pid) = pid.filter(|_| idle_reap_secs > 0) else {
        return std::future::pending().await;
    };
    let every = Duration::from_secs((idle_reap_secs / 4).max(1)).min(IDLE_CHECK_MAX_EVERY);
    let mut watch = IdleWatch::new(unix_now());
    loop {
        tokio::time::sleep(every).await;
        let ticks = tokio::task::spawn_blocking(move || tree_cpu_ticks(Path::new("/proc"), pid))
            .await
            .ok()
            .flatten();
        if let Some(idle_secs) = watch.observe(ticks, unix_now(), idle_reap_secs) {
            return (pid, idle_secs);
        }
    }
}

/// Whether a holder has made progress: the CPU time its process tree has
/// used, and when that last changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IdleWatch {
    cpu_ticks: Option<u64>,
    progress_at: i64,
}

impl IdleWatch {
    fn new(now: i64) -> Self {
        Self {
            cpu_ticks: None,
            progress_at: now,
        }
    }

    /// Fold in a reading of the tree's CPU time taken at `now`; returns the
    /// seconds without progress once they reach `reap_after_secs` (0: never).
    /// A reading that changed is progress. One that could not be taken
    /// (`None`) is not evidence of idling and also starts the count again.
    fn observe(&mut self, cpu_ticks: Option<u64>, now: i64, reap_after_secs: u64) -> Option<u64> {
        if cpu_ticks.is_none() || cpu_ticks != self.cpu_ticks {
            self.cpu_ticks = cpu_ticks;
            self.progress_at = now;
            return None;
        }
        let idle = u64::try_from(now.saturating_sub(self.progress_at)).unwrap_or(0);
        (reap_after_secs > 0 && idle >= reap_after_secs).then_some(idle)
    }
}

/// CPU time (clock ticks: `utime + stime + cutime + cstime`) used by `root`
/// and every process descended from it, from `<proc_root>/<pid>/stat`;
/// `None` when `root` is not there. A child that exited and was reaped
/// still counts, in its parent's `cutime` and `cstime`.
fn tree_cpu_ticks(proc_root: &Path, root: u32) -> Option<u64> {
    let mut procs: Vec<(u32, u32, u64)> = Vec::new();
    for entry in std::fs::read_dir(proc_root).ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        // After the parenthesised command: state ppid ... with utime,
        // stime, cutime and cstime the 12th to 15th fields.
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let Some(ppid) = fields.get(1).and_then(|f| f.parse::<u32>().ok()) else {
            continue;
        };
        let ticks = fields
            .get(11..15)
            .into_iter()
            .flatten()
            .filter_map(|f| f.parse::<u64>().ok())
            .fold(0u64, u64::saturating_add);
        procs.push((pid, ppid, ticks));
    }
    let mut tree = vec![root];
    let mut total = procs.iter().find(|p| p.0 == root)?.2;
    let mut i = 0;
    while let Some(&parent) = tree.get(i) {
        for &(pid, ppid, ticks) in &procs {
            if ppid == parent && pid != root {
                tree.push(pid);
                total = total.saturating_add(ticks);
            }
        }
        i += 1;
    }
    Some(total)
}

/// Why a client did not get a token.
#[derive(Debug, thiserror::Error)]
pub enum AcquireError {
    /// No drone answers on the socket.
    #[error("no drone answers on {path}: {source}")]
    Unavailable {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("the drone refused the request: {0}")]
    Refused(String),
    #[error("no token within {waited_secs}s; last reason: {reason}")]
    TimedOut { waited_secs: u64, reason: String },
    #[error("the drone closed the connection while the request waited")]
    Closed,
    #[error("unreadable answer from the drone: {0}")]
    Protocol(String),
}

/// A granted local token. The reservation lasts as long as this value: drop
/// it (or exit) to release.
#[derive(Debug)]
pub struct Token {
    pub id: String,
    pub jobs: u32,
    /// How long the request waited.
    pub waited: Duration,
    _stream: UnixStream,
}

/// The socket a client uses: `BORG_ADMISSION_SOCKET`, else the path a
/// default `borg drone install` serves on this platform.
pub fn default_socket() -> PathBuf {
    if let Some(path) = std::env::var_os("BORG_ADMISSION_SOCKET").filter(|p| !p.is_empty()) {
        return PathBuf::from(path);
    }
    PathBuf::from(if cfg!(target_os = "macos") {
        "/usr/local/var/borg/admission.sock"
    } else {
        "/var/lib/borg/admission.sock"
    })
}

async fn request(path: &Path, request: &Request) -> Result<BufReader<UnixStream>, AcquireError> {
    let unavailable = |source| AcquireError::Unavailable {
        path: path.to_path_buf(),
        source,
    };
    let mut stream = UnixStream::connect(path).await.map_err(unavailable)?;
    let mut line =
        serde_json::to_vec(request).map_err(|e| AcquireError::Protocol(e.to_string()))?;
    line.push(b'\n');
    stream.write_all(&line).await.map_err(unavailable)?;
    Ok(BufReader::new(stream))
}

/// Wait up to `wait` for a token from the drone on `path`. `on_wait` hears
/// each new reason the request is held.
pub async fn acquire(
    path: &Path,
    class: Class,
    scope: Scope,
    label: &str,
    wait: Duration,
    mut on_wait: impl FnMut(&str),
) -> Result<Token, AcquireError> {
    let started = Instant::now();
    let mut stream = request(
        path,
        &Request::Acquire {
            class,
            scope,
            label: clip(label),
        },
    )
    .await?;
    let mut last_reason = "not answered yet".to_owned();
    loop {
        let mut line = String::new();
        let left = wait.saturating_sub(started.elapsed());
        let read = tokio::time::timeout(left, stream.read_line(&mut line)).await;
        let n = match read {
            Err(_) => {
                return Err(AcquireError::TimedOut {
                    waited_secs: started.elapsed().as_secs(),
                    reason: last_reason,
                });
            }
            Ok(Err(_)) | Ok(Ok(0)) => return Err(AcquireError::Closed),
            Ok(Ok(n)) => n,
        };
        debug_assert!(n > 0);
        match serde_json::from_str::<Reply>(line.trim()) {
            Ok(Reply::Waiting { reason }) => {
                if reason != last_reason {
                    on_wait(&reason);
                }
                last_reason = reason;
            }
            Ok(Reply::Granted { id, jobs }) => {
                return Ok(Token {
                    id,
                    jobs,
                    waited: started.elapsed(),
                    _stream: stream.into_inner(),
                });
            }
            Ok(Reply::Refused { reason }) => return Err(AcquireError::Refused(reason)),
            Err(e) => return Err(AcquireError::Protocol(e.to_string())),
        }
    }
}

/// The drone's ledger, for `borg status --units`.
pub async fn status(path: &Path) -> Result<LedgerStatus, AcquireError> {
    let mut stream = request(path, &Request::Status).await?;
    let mut line = String::new();
    let read = tokio::time::timeout(Duration::from_secs(10), stream.read_line(&mut line)).await;
    match read {
        Ok(Ok(n)) if n > 0 => {
            serde_json::from_str(line.trim()).map_err(|e| AcquireError::Protocol(e.to_string()))
        }
        _ => Err(AcquireError::Closed),
    }
}

#[cfg(test)]
mod tests;
