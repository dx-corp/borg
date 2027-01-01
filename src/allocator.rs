//! The lease allocator: a pure function from fleet state to lease grants.
//!
//! Inputs are queued demand per (class, scope), the drones' usable capacity,
//! leases already in flight, warm floors and per-host caps. The output says
//! which drone should run which runner, with the exact label set to mint it
//! with. Nothing here does I/O, reads a clock or draws a random number, so the
//! same input always yields the same grants.
//!
//! Rules, in priority order:
//!
//! 1. Deploy demand is satisfied before main demand (bare label), and main
//!    before pull-request demand. Within a scope larger classes are placed
//!    first so they are not starved of contiguous room by small ones.
//! 2. A main grant carries only the bare label; a pull-request grant carries
//!    both labels; a deploy grant carries only the `-deploy` label (see
//!    [`Classes::runner_labels`]). Deploy demand is placed only on
//!    [`Trust::Deploy`] drones and pull-request demand never is. A
//!    [`Trust::PrOnly`] drone takes only pull-request demand, and its runners
//!    carry only the `-pr` label ([`Classes::runner_labels_for`]).
//! 3. Queued demand is first offset by leases that were granted but have not
//!    yet taken a job ([`LeaseState::Pending`]); only the shortfall is minted.
//! 4. A warm floor keeps that many pending leases of a (class, scope) alive
//!    even with nothing queued, so the first job never waits on a cold mint.
//! 5. A grant is only made if the drone still has the memory, vCPU and lease
//!    slots for it after every in-flight lease and earlier grant. Hosts are
//!    carved dynamically: the same drone can end up as one heavy, two medium
//!    or several light slots depending on what is queued.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use serde::{Deserialize, Serialize};

use crate::bid::{ClassPressure, ProfileScore, ScoreWeights, demand_pressure, profile_term};
use crate::classes::{Class, ClassSpec, Classes, Scope, Trust};
use crate::probe::Capacity;

/// Owner-set limits for one host ("this PC gives at most 8 cores / 24 GiB").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HostCaps {
    pub max_vcpu: Option<u32>,
    pub max_mem_mib: Option<u64>,
    /// Maximum concurrent leases on the host, whatever their size.
    pub max_leases: Option<u32>,
    /// Memory kept back for the operating system and the drone itself.
    pub reserve_mem_mib: u64,
    /// Most concurrent leases of a class ("at most 3 heavy"), so a host can
    /// lend a large memory budget to light and medium work without taking
    /// more heavy jobs than it can hold at their peaks. Omitted when empty,
    /// so a queen that predates it still reads the caps.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub max_class_leases: BTreeMap<Class, u32>,
}

impl Default for HostCaps {
    fn default() -> Self {
        Self {
            max_vcpu: None,
            max_mem_mib: None,
            max_leases: None,
            reserve_mem_mib: 2048,
            max_class_leases: BTreeMap::new(),
        }
    }
}

/// One drone as the allocator sees it: budgets already net of caps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DroneState {
    pub id: String,
    pub vcpu: u32,
    pub mem_mib: u64,
    pub docker: bool,
    /// False while the drone drains (SIGTERM) or yields to its owner.
    pub accepting: bool,
    pub max_leases: Option<u32>,
    /// Most concurrent leases per class; see [`HostCaps::max_class_leases`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub class_caps: BTreeMap<Class, u32>,
    /// Learned per-class profiles; add to the score, see [`crate::profile`].
    #[serde(default)]
    pub profiles: Vec<ProfileScore>,
    /// Classes the build environment contract does not admit on this drone
    /// right now; see [`crate::envcontract`]. The allocator never places them.
    #[serde(default)]
    pub blocked_classes: Vec<Class>,
    /// Which scopes the host may run; see [`Trust::admits`].
    #[serde(default)]
    pub trust: Trust,
    /// Recent CPU pressure (the mean of `some avg10` readings over the
    /// admission window, or over its last minute when lower, permille);
    /// `None` is not measured or stale. Only read when
    /// [`AllocatorInput::admission`] is set.
    #[serde(default)]
    pub cpu_psi_pm: Option<u16>,
    /// CPU pressure estimated from the load average, for a drone without PSI
    /// (see [`load_pressure_pm`]). Admission uses it only when `cpu_psi_pm`
    /// is `None`.
    #[serde(default)]
    pub(crate) cpu_load_pm: Option<u16>,
    /// What a slot-hour on this host costs the fleet (permille; 1000 = owned
    /// hardware, whose marginal cost is nothing). The queen sets it, not the
    /// drone: paid cloud drones get `placement.burst_cost_permille`, so work
    /// goes to idle owned hosts first. See [`cost_term`].
    #[serde(default = "owned_cost")]
    pub(crate) cost_permille: u32,
    /// What the drone measured about memory right now, set by the queen from
    /// fresh facts. Empty: the drone is sized by its budget alone.
    #[serde(default)]
    pub(crate) live: LiveFacts,
    /// Free space on the work filesystem leases build in, MiB, as the drone
    /// last measured it; `None` when not measured.
    #[serde(default)]
    pub(crate) work_free_mib: Option<u64>,
    /// Free work-filesystem space each class needs to start, MiB (the disk
    /// admission floors). A lease granted but not yet running is charged its
    /// floor, so one free reading is never promised to several leases.
    #[serde(default)]
    pub(crate) disk_floor_mib: BTreeMap<Class, u64>,
    /// Work-filesystem space a running lease of each class may still write,
    /// MiB (`env_contract.running_reserve_bytes`). Free space is shared by
    /// every job on the drone, so a lease that started keeps this much of the
    /// reading: new work is admitted only above what the jobs already running
    /// may still need.
    #[serde(default)]
    pub(crate) disk_reserve_mib: BTreeMap<Class, u64>,
}

/// A drone's measured memory facts, which size it beyond its budget:
///
/// - Memory is charged at the larger of what its leases committed (their
///   class sizes) and what is in use now, so a job that outgrows its class,
///   or anything else running in the container, shrinks the room.
/// - Drones that share one kernel (several containers on one Proxmox node)
///   also draw on one pool: the node's available memory, less a reserve, less
///   the growth their leases may still make (committed minus in use). Two
///   drones cannot each admit a heavy job into the same free memory.
/// - Memory pressure feeds admission next to CPU pressure, and the state a
///   drone settled in last pass gives admission its hysteresis.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveFacts {
    /// Memory in use on the drone as it sees it (`MemTotal - MemAvailable`),
    /// MiB; `None` when not measured or stale.
    #[serde(default)]
    pub(crate) mem_used_mib: Option<u64>,
    /// The node memory this drone shares; `None` without a host view.
    #[serde(default)]
    pub(crate) host: Option<HostMemory>,
    /// `memory some avg10`, permille: the highest of what the drone sees and
    /// its host view.
    #[serde(default)]
    pub(crate) mem_psi_pm: Option<u16>,
    /// The admission state this drone settled in on the previous pass.
    #[serde(default)]
    pub(crate) admission_prev: Option<AdmissionState>,
    /// The least memory (MiB) a limited cgroup above the drone leaves
    /// ([`crate::envcontract::EnvFacts::mem_headroom_mib`]); `None` when no
    /// ancestor sets a limit or it was not measured. A `borg-mem-<N>g` job
    /// is placed only where this is at least N.
    #[serde(default)]
    pub(crate) mem_headroom_mib: Option<u64>,
}

/// One node's memory as a drone on it reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostMemory {
    /// Drones reporting the same key share the pool (the node's boot id).
    pub(crate) key: String,
    /// The node's `MemAvailable`, MiB.
    pub(crate) available_mib: u64,
    /// Kept free on the node for its other guests, MiB.
    pub(crate) reserve_mib: u64,
}

/// The cost of an owned host, permille.
pub(crate) const OWNED_COST_PERMILLE: u32 = 1000;

fn owned_cost() -> u32 {
    OWNED_COST_PERMILLE
}

/// The placement term for what the host costs: `-cost * (cost_permille -
/// 1000)`, so an owned host adds nothing and a paid one subtracts in
/// proportion to its price.
fn cost_term(drone: &DroneState, w: &ScoreWeights) -> i64 {
    let excess = i64::from(drone.cost_permille.min(100_000)) - i64::from(OWNED_COST_PERMILLE);
    -w.cost.saturating_mul(excess)
}

/// CPU pressure (permille) estimated from the 1-minute load average per CPU
/// (`load_per_cpu_pm`, 1000 = one runnable task per CPU) for hosts without
/// PSI. With `L` runnable tasks on `N` CPUs, `(L - N) / L` of them wait, which
/// approximates PSI `cpu some`. When the root cgroup shows the CPUs under 90%
/// busy (`cpu_busy_pm`), the run queue is not CPU contention (I/O wait, or an
/// lxcfs load average) and the estimate is 0.
pub(crate) fn load_pressure_pm(
    load_per_cpu_pm: Option<u32>,
    cpu_busy_pm: Option<u16>,
) -> Option<u16> {
    let load = u64::from(load_per_cpu_pm?);
    if load <= 1000 || cpu_busy_pm.is_some_and(|b| b < 900) {
        return Some(0);
    }
    u16::try_from((load - 1000) * 1000 / load).ok()
}

/// CPU-pressure thresholds (permille) for admission; see [`AdmissionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionThresholds {
    pub psi_soft_pm: u16,
    /// From this pressure only light main and deploy grants; at or above
    /// `psi_hard_pm` it has no effect.
    pub(crate) psi_light_only_pm: u16,
    pub psi_hard_pm: u16,
    /// From this `memory some avg10` only light main and deploy grants.
    pub(crate) mem_psi_light_only_pm: u16,
    /// From this memory pressure no new grant.
    pub(crate) mem_psi_hard_pm: u16,
    /// A drone leaves a restrictive state only once its pressure is this far
    /// (permille of each threshold) below the threshold that put it there.
    pub(crate) hysteresis_pm: u16,
}

impl AdmissionThresholds {
    /// The same thresholds lowered by the hysteresis margin, never to 0.
    fn lowered(self) -> Self {
        let keep = 1000 - u32::from(self.hysteresis_pm.min(999));
        let low = |t: u16| {
            u16::try_from(u32::from(t) * keep / 1000)
                .unwrap_or(t)
                .max(1)
        };
        Self {
            psi_soft_pm: low(self.psi_soft_pm),
            psi_light_only_pm: low(self.psi_light_only_pm),
            psi_hard_pm: low(self.psi_hard_pm),
            mem_psi_light_only_pm: low(self.mem_psi_light_only_pm),
            mem_psi_hard_pm: low(self.mem_psi_hard_pm),
            hysteresis_pm: self.hysteresis_pm,
        }
    }
}

/// What a drone may be granted given its CPU pressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionState {
    /// Below the soft threshold, unmeasured, or admission is off.
    Open,
    /// At or above soft: pull-request grants are shed, everything else placed.
    PrBlocked,
    /// At or above `psi_light_only_pm`: pull-request grants are shed, and main
    /// work only of the light class; deploy work is still placed.
    LightOnly,
    /// At or above hard: no new grant of any scope.
    Closed,
}

impl AdmissionState {
    pub const ALL: [AdmissionState; 4] =
        [Self::Open, Self::PrBlocked, Self::LightOnly, Self::Closed];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::PrBlocked => "pr_blocked",
            Self::LightOnly => "light_only",
            Self::Closed => "closed",
        }
    }

    /// The state for a drone's pressure: its PSI reading, or the load
    /// estimate when it has no PSI.
    pub fn of(pressure: Option<u16>, t: Option<AdmissionThresholds>) -> Self {
        match (pressure, t) {
            (Some(p), Some(t)) if p >= t.psi_hard_pm => Self::Closed,
            (Some(p), Some(t)) if p >= t.psi_light_only_pm => Self::LightOnly,
            (Some(p), Some(t)) if p >= t.psi_soft_pm => Self::PrBlocked,
            _ => Self::Open,
        }
    }

    /// Order by how much is shed: open < pr_blocked < light_only < closed.
    fn rank(self) -> u8 {
        match self {
            Self::Open => 0,
            Self::PrBlocked => 1,
            Self::LightOnly => 2,
            Self::Closed => 3,
        }
    }

    fn stricter(self, other: Self) -> Self {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }

    fn looser(self, other: Self) -> Self {
        if other.rank() < self.rank() {
            other
        } else {
            self
        }
    }

    /// The state for CPU pressure `cpu` and memory pressure `mem` alone.
    fn raw(cpu: Option<u16>, mem: Option<u16>, t: AdmissionThresholds) -> Self {
        let by_mem = match mem {
            Some(p) if p >= t.mem_psi_hard_pm => Self::Closed,
            Some(p) if p >= t.mem_psi_light_only_pm => Self::LightOnly,
            _ => Self::Open,
        };
        Self::of(cpu, Some(t)).stricter(by_mem)
    }

    /// The state a drone settles in this pass. Rising pressure takes effect
    /// at once; a drone relaxes from `prev` only as far as thresholds lowered
    /// by the hysteresis margin allow, so pressure hovering at a threshold
    /// does not flip it every pass.
    fn settle(
        cpu: Option<u16>,
        mem: Option<u16>,
        prev: Option<Self>,
        t: Option<AdmissionThresholds>,
    ) -> Self {
        let Some(t) = t else {
            return Self::Open;
        };
        let raw = Self::raw(cpu, mem, t);
        match prev {
            Some(prev) if prev.rank() > raw.rank() => {
                raw.stricter(prev.looser(Self::raw(cpu, mem, t.lowered())))
            }
            _ => raw,
        }
    }

    pub(crate) fn admits(self, class: Class, scope: Scope) -> bool {
        match self {
            Self::Open => true,
            Self::PrBlocked => scope != Scope::Pr,
            Self::LightOnly => {
                scope == Scope::Deploy || (scope == Scope::Main && class == Class::Light)
            }
            Self::Closed => false,
        }
    }
}

impl DroneState {
    /// The pressure admission uses: PSI when measured, else the load estimate.
    fn admission_pressure_pm(&self) -> Option<u16> {
        self.cpu_psi_pm.or(self.cpu_load_pm)
    }

    /// The memory pressure admission uses: the reported PSI, unless at least
    /// a quarter of the drone's memory (and of its node's, with a host view)
    /// is measured free. `memory some` counts every task the kernel stalls,
    /// including a job throttled at its own lease's `memory.high`, so one job
    /// at its limit read as pressure on the whole host. On 2026-11-27 four of
    /// six burst drones (104 GiB each) were closed at 542 to 827 permille with
    /// 12 to 59 GiB free, while 627 light jobs queued.
    fn admission_mem_psi_pm(&self) -> Option<u16> {
        let quarter = self.mem_mib / 4;
        let roomy = self
            .live
            .mem_used_mib
            .is_some_and(|used| self.mem_mib.saturating_sub(used) >= quarter)
            && self
                .live
                .host
                .as_ref()
                .is_none_or(|h| h.available_mib.saturating_sub(h.reserve_mib) >= quarter);
        if roomy { None } else { self.live.mem_psi_pm }
    }

    /// This pass's admission state, including the pressure hysteresis.
    pub(crate) fn admission(&self, t: Option<AdmissionThresholds>) -> AdmissionState {
        AdmissionState::settle(
            self.admission_pressure_pm(),
            self.admission_mem_psi_pm(),
            self.live.admission_prev,
            t,
        )
    }
}

/// One drone's admission state this pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DroneAdmission {
    pub drone_id: String,
    pub state: AdmissionState,
    pub cpu_psi_pm: Option<u16>,
    /// The load-average estimate; drives `state` only when `cpu_psi_pm` is
    /// `None`.
    #[serde(default)]
    pub(crate) cpu_load_pm: Option<u16>,
    /// Memory pressure, permille; see [`LiveFacts::mem_psi_pm`].
    #[serde(default)]
    mem_psi_pm: Option<u16>,
}

impl DroneState {
    /// Budget a probed host: apply the OS reserve and the owner's caps.
    pub fn from_capacity(id: impl Into<String>, capacity: &Capacity, caps: &HostCaps) -> Self {
        let mem = capacity.mem_mib.saturating_sub(caps.reserve_mem_mib);
        Self {
            id: id.into(),
            vcpu: caps
                .max_vcpu
                .map_or(capacity.vcpu, |m| m.min(capacity.vcpu)),
            mem_mib: caps.max_mem_mib.map_or(mem, |m| m.min(mem)),
            docker: capacity.docker_usable,
            accepting: true,
            max_leases: caps.max_leases,
            class_caps: caps.max_class_leases.clone(),
            profiles: Vec::new(),
            blocked_classes: Vec::new(),
            cpu_psi_pm: None,
            cpu_load_pm: None,
            trust: Trust::Shared,
            cost_permille: OWNED_COST_PERMILLE,
            live: LiveFacts::default(),
            work_free_mib: capacity.free_disk_mib,
            disk_floor_mib: BTreeMap::new(),
            disk_reserve_mib: BTreeMap::new(),
        }
    }
}

/// Whether a lease's runner has picked up a job yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LeaseState {
    /// A deploy runner held unstarted by its drone. It holds capacity like a
    /// pending deploy lease and absorbs deploy demand by promotion: the drone
    /// is told to start it instead of the queen minting another runner.
    Standby,
    /// Granted or minted, runner idle: can still absorb queued demand.
    Pending,
    /// Runner is executing a job: consumes capacity and keeps its class's
    /// running disk reserve (`DroneState::disk_reserve_mib`) for what the
    /// job may still write.
    Running,
    /// Granted or placed and not started, but covering no queued demand (a
    /// lease its drone withholds, or work of another queue seen by a
    /// separate placement). Consumes capacity and, unlike `Running`, still
    /// holds its class's whole disk floor: none of its writes are in the
    /// free reading.
    Held,
}

/// A lease already granted and not yet finished.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveLease {
    pub drone_id: String,
    pub class: Class,
    pub scope: Scope,
    pub state: LeaseState,
    /// Free work disk this lease needs to start, MiB, when its job asked for
    /// more than its class needs (`borg-disk-<N>g`). Until it runs it holds
    /// the larger of the two; see `ActiveLease::disk_need_on`. For a running
    /// lease, the part of it the job has not written yet, when known.
    #[serde(default)]
    pub disk_mib: Option<u64>,
    /// Memory this lease reserves, MiB, when the queen sized it by its job
    /// ([`crate::jobmem`]): what its runner was minted at, then what the job
    /// it picked up is known to need. `None` holds its class's memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_mib: Option<u64>,
    /// The memory its runner's labels declare (`borg-mem-<N>g`), MiB: only a
    /// runner minted with that label is handed a job that asks for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_floor_mib: Option<u64>,
    /// The class labels of a pending runner minted for pinned deploy jobs
    /// alone, which ordinary work of its class cannot take. Such a lease is
    /// `Held`, so it covers no class demand; `pinned::place` counts it for
    /// the jobs that ask for one of these labels. Empty for any other lease.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub own_labels: Vec<String>,
}

impl ActiveLease {
    /// A lease already running a job: it holds its class's running reserve.
    pub fn running(drone_id: String, class: Class, scope: Scope) -> Self {
        Self {
            drone_id,
            class,
            scope,
            state: LeaseState::Running,
            disk_mib: None,
            mem_mib: None,
            mem_floor_mib: None,
            own_labels: Vec::new(),
        }
    }

    /// A grant of this pass as a held lease in `state`: the memory it was
    /// sized at and the disk its labels ask for.
    pub(crate) fn of_grant(g: &Grant, state: LeaseState) -> Self {
        Self {
            drone_id: g.drone_id.clone(),
            class: g.class,
            scope: g.scope,
            state,
            disk_mib: crate::classes::disk_labels_mib(&g.labels),
            mem_mib: Some(g.mem_mib),
            mem_floor_mib: crate::classes::mem_labels_mib(&g.labels),
            own_labels: Vec::new(),
        }
    }

    /// The memory this lease holds: its own reservation, else its class's.
    pub(crate) fn mem_on(&self, classes: &Classes) -> u64 {
        self.mem_mib
            .unwrap_or_else(|| classes.spec(self.class).mem_mib)
    }
}

/// Memory a runner minted now for a class and scope reserves, MiB, when that
/// is not the class size: the most any queued job such a runner could take is
/// known to need ([`crate::jobmem`]), which is less than the class for most
/// jobs and more for the few that outgrow it. A key missing here is minted at
/// its class size.
pub type MintMem = BTreeMap<(Class, Scope), u64>;

/// The spec a lease of `(class, scope)` granted now is sized by: its class's,
/// with the memory in `mint` when it names one. Which queued job a new runner
/// takes is GitHub's choice, so this is the most any of them needs: it can
/// exceed the class size, and on a drone it is never more than the drone's
/// whole budget ([`DroneState::sized`]). A drone must still fit the whole
/// class to host it at all.
pub(crate) fn mint_spec(
    classes: &Classes,
    mint: &MintMem,
    class: Class,
    scope: Scope,
) -> ClassSpec {
    let mut spec = *classes.spec(class);
    if let Some(&mem) = mint.get(&(class, scope)) {
        spec.mem_mib = mem.max(1);
    }
    spec
}

/// The spec that counts a class's free slots when no one scope is asked
/// about: the largest mint size among the scopes that have one (the scopes
/// with queued work a new runner would be sized for), else the class size.
pub(crate) fn class_mint_spec(classes: &Classes, mint: &MintMem, class: Class) -> ClassSpec {
    let mut spec = *classes.spec(class);
    let largest = Scope::ALL
        .into_iter()
        .filter_map(|scope| mint.get(&(class, scope)))
        .max();
    if let Some(&mem) = largest {
        spec.mem_mib = mem.max(1);
    }
    spec
}

/// Queued jobs waiting for a runner of `(class, scope)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Demand {
    pub class: Class,
    pub scope: Scope,
    pub count: u32,
}

/// Keep at least `count` pending leases of `(class, scope)` alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarmFloor {
    pub class: Class,
    pub scope: Scope,
    pub count: u32,
}

/// Default floor: one idle main-only medium runner.
pub fn default_warm_floors() -> Vec<WarmFloor> {
    vec![WarmFloor {
        class: Class::Medium,
        scope: Scope::Main,
        count: 1,
    }]
}

/// Age of the oldest queued job for `(class, scope)`, from the queen's view of
/// the jobs' `created_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueAge {
    pub class: Class,
    pub scope: Scope,
    pub oldest_age_secs: u64,
}

/// How long ago borg last served `(class, scope)`: minted a runner for it or
/// started a standby of it, from the queen's memory of its own grants.
///
/// A queued job's age is a poor turn signal for a class whose queue never
/// empties. GitHub hands a new runner to any queued job its labels match, not
/// the oldest, so the old job can stay queued while younger ones of its class
/// run, and its age keeps that class first at every pass (2026-11-22: two
/// heavy-deploy builds queued since 21:45 kept the light-deploy IaC apply and
/// the hourly drift check waiting from 22:37 while platform-api publishes took
/// each heavy runner). The time since borg last granted the class measures
/// what borg controls; see `deploy_rank`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServedAge {
    pub class: Class,
    pub scope: Scope,
    pub since_granted_secs: u64,
}

/// Everything the allocator needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocatorInput {
    pub classes: Classes,
    pub demand: Vec<Demand>,
    pub drones: Vec<DroneState>,
    pub leases: Vec<ActiveLease>,
    pub warm_floors: Vec<WarmFloor>,
    pub queue_ages: Vec<QueueAge>,
    /// When borg last served each key; a key missing here (none since the
    /// queen started) falls back to its oldest job's age. See [`ServedAge`].
    pub served: Vec<ServedAge>,
    /// Demand that has waited at least this long is starving; `None` turns
    /// the guard off.
    pub starvation_after_secs: Option<u64>,
    pub weights: ScoreWeights,
    /// CPU-pressure admission; `None` turns it off.
    pub admission: Option<AdmissionThresholds>,
    /// Pull-request turns; the default keeps strict main-before-PR order.
    pub pr_turn: PrTurn,
    /// Room kept for larger waiting work; see [`LargerHold`].
    pub larger_hold: LargerHold,
    /// What a runner granted this pass reserves when that is not its class
    /// size; see [`MintMem`]. Empty sizes every grant by its class.
    pub mint_mem_mib: MintMem,
    /// The queued jobs each grant is sized for, where learned; see
    /// [`MintFit`]. A key missing here is sized by `mint_mem_mib`.
    pub mint_fit: MintFits,
}

impl AllocatorInput {
    /// The spec a lease of `(class, scope)` granted this pass is sized by.
    pub(crate) fn mint_spec(&self, class: Class, scope: Scope) -> ClassSpec {
        mint_spec(&self.classes, &self.mint_mem_mib, class, scope)
    }

    /// The spec a class's slots are counted by; see [`class_mint_spec`].
    pub(crate) fn class_mint_spec(&self, class: Class) -> ClassSpec {
        class_mint_spec(&self.classes, &self.mint_mem_mib, class)
    }
}

/// How long smaller work stays off room that larger waiting work needs.
pub const LARGER_HOLD_SECS: u64 = 600;

/// Larger classes are placed first, but a drone that has no room for them
/// this pass is refilled with smaller work as soon as anything ends, so it
/// never drains to a larger slot. On 2026-11-20 borg-main-1 (32 vCPU, the only
/// large shared drone) came back empty and took 17 mostly light and medium
/// leases while 29 heavy main jobs queued; the small drones that could have
/// run them stayed idle. While larger work of a scope waits:
///
/// - Smaller work of that scope or a later one goes to a drone that cannot
///   host the larger work (too small, the wrong trust, the class blocked)
///   before one that can, whatever their scores. It spills onto a drone that
///   can only when no other drone has room.
/// - Enough of the drones that can host it to cover what waits are held: as
///   their smaller leases end the room is kept until it makes a larger slot,
///   and a smaller lease is granted there only into room that never could
///   (what is left beside the larger leases it runs; `Free::spares`).
///
/// Smaller work whose oldest job has waited `after_secs` is no longer held
/// off (the preference stays), so a small queue waits at most that long
/// behind larger work, except on a drone whose whole budget holds a single
/// larger lease: that drone frees its slot only by emptying, so it stays
/// held and the aged small work goes to every other drone. Only the drones
/// that cover the waiting count are held.
///
/// Aged light work may still use a held or reserved shared drone while a
/// medium or heavy lease runs there (`Free::light_fits_the_drain`), and aged
/// light deploy work a reserved deploy drone while the job it is reserved for
/// could not start anyway (`Free::light_deploy_fits_the_drain`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LargerHold {
    /// Smaller work that has waited this long may use held room; `None` turns
    /// the preference and the hold off.
    pub(crate) after_secs: Option<u64>,
    /// Larger demand queued in another queue that draws on the same drones:
    /// the runner queue, when the queen places work units.
    pub(crate) elsewhere: Vec<Demand>,
}

impl Default for LargerHold {
    fn default() -> Self {
        Self {
            after_secs: Some(LARGER_HOLD_SECS),
            elsewhere: Vec::new(),
        }
    }
}

impl LargerHold {
    /// The default hold, protecting `elsewhere` as well.
    pub(crate) fn with_elsewhere(elsewhere: Vec<Demand>) -> Self {
        Self {
            elsewhere,
            ..Self::default()
        }
    }
}

/// Main demand is served before pull-request demand, so a main queue that
/// never empties starves pull requests forever. Once pull-request demand of a
/// class has waited `after_secs`, it takes one grant of that class after every
/// `between` main grants, counted grant by grant across passes and inside
/// one: a pass that frees several slots splits them the same way as passes
/// that free one each. See `pr_fairness` in the queen config.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PrTurn {
    /// Pull-request demand that has waited at least this long may take a
    /// turn; `None` turns turns off.
    pub(crate) after_secs: Option<u64>,
    /// Main grants of a class owed between two pull-request turns.
    pub(crate) between: u32,
    /// Main grants per class since that class last granted a pull request.
    pub(crate) main_grants_since_pr: BTreeMap<Class, u32>,
}

/// An instruction to mint one runner and hand it to one drone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub drone_id: String,
    pub class: Class,
    pub scope: Scope,
    /// Exact label set to mint the runner with.
    pub labels: Vec<String>,
    pub mem_mib: u64,
    pub vcpu: u32,
}

/// Demand that could not be placed this round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unmet {
    pub class: Class,
    pub scope: Scope,
    pub count: u32,
}

/// A drone held back for starving demand: it takes no new lease except one of
/// this `(class, scope)` until that lease fits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub drone_id: String,
    pub class: Class,
    pub scope: Scope,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Allocation {
    pub grants: Vec<Grant>,
    pub unmet: Vec<Unmet>,
    pub(crate) reserved_for: Vec<Reservation>,
    /// Demand pressure per class this pass, to publish to drones.
    pub pressure: Vec<ClassPressure>,
    /// Slots each class could still be granted before this pass's grants.
    pub idle: Vec<ClassIdle>,
    /// Every drone's admission state this pass, by id.
    pub admission: Vec<DroneAdmission>,
    /// Standby deploy runners to start now, per class: queued deploy demand
    /// that pending runners do not cover, up to the standbys that exist.
    pub promote: Vec<Promotion>,
    /// Decisions captured by the same evaluation that selected each grant.
    #[serde(default)]
    pub decisions: Vec<PlacementDecision>,
    /// Extra decisions omitted to bound diagnostic memory; placement continues.
    #[serde(default)]
    pub omitted_decisions: u32,
}

/// Diagnostic bounds do not limit fleet size or the number of grants.
pub const MAX_DECISIONS: usize = 128;
pub const MAX_CANDIDATES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    NotAccepting,
    AdmissionClosed,
    PrPressure,
    /// CPU pressure at or above `psi_light_only_pm`: no main medium or heavy.
    LightOnlyPressure,
    Trust,
    Environment,
    Docker,
    Memory,
    /// The work filesystem's free space, less the floors of leases granted
    /// and not yet running, is below this class's disk floor.
    Disk,
    /// The drone has room but its node's shared free memory does not.
    HostMemory,
    Vcpu,
    LeaseCap,
    /// The drone already runs (or was just granted) as many leases of this
    /// class as its `max_class_leases` allows.
    ClassCap,
    Reserved,
    /// Held for larger waiting work: this lease would take room that becomes
    /// a larger slot once the drone's smaller leases end. See [`LargerHold`].
    HeldForLarger,
}

/// Facts at one placement attempt, before its winner consumes capacity. The
/// budget is already net of the owner's caps and OS reserve; room additionally
/// subtracts active leases and earlier grants. No command or credentials enter
/// this diagnostic type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Candidate {
    pub drone_id: String,
    pub budget: Room,
    pub room: Room,
    pub accepting: bool,
    pub trust: Trust,
    pub admission: AdmissionState,
    pub reserved_for: Option<(Class, Scope)>,
    pub rejection_reasons: Vec<Rejection>,
    /// The queen may attach required failing checks from the same environment
    /// evaluation that blocked this class. Raw observed values are excluded.
    #[serde(default)]
    pub environment_checks: BTreeMap<crate::envcontract::CheckKind, crate::envcontract::CheckState>,
    #[serde(default)]
    pub capability_checks: BTreeMap<crate::envcontract::Capability, crate::envcontract::CheckState>,
    /// Always 0: a `borg explain` from before bids were removed needs it.
    #[serde(default)]
    bid_score: i64,
    pub profile_score: i64,
    /// Current load: minus the drone's CPU pressure, plus its idle share for
    /// medium and heavy work; on a paid drone, its busy share instead. See
    /// [`host_term`].
    #[serde(default)]
    pub(crate) host_score: i64,
    /// What the host costs: 0 for owned hardware, negative for a paid cloud
    /// drone. See [`cost_term`].
    #[serde(default)]
    pub(crate) cost_score: i64,
    /// The drone could host larger work that is waiting, so smaller work goes
    /// elsewhere first. See [`LargerHold`].
    #[serde(default)]
    pub(crate) larger_capable: bool,
    pub score: Option<i64>,
}

/// The placement term for how loaded a drone is right now: `-host_pressure *
/// pressure` (PSI, or the load estimate without PSI; unknown counts as 0) and,
/// for medium and heavy work, `+idle_share * free vCPU share`. Light work packs
/// as before. Together with the learned speed in the profile term, main heavy
/// and medium work goes to fast, idle drones first and to slow or loaded ones
/// only when nothing better has room.
///
/// A paid cloud drone scores the other way, by the share of its vCPUs in use:
/// it bills by the hour whatever it runs, so work fills one before it opens
/// the next, and the empty one can drain. Spread instead, the shared pool ran
/// four to six 48-vCPU machines with one to three heavy jobs each, of about
/// nine that fit, in many hours of 2026-12-18 to 12-21. CPU pressure still
/// stops grants on a machine that is really saturated ([`AdmissionState`]).
fn host_term(drone: &DroneState, free_vcpu: u32, class: Class, w: &ScoreWeights) -> i64 {
    let free = if drone.vcpu == 0 {
        0
    } else {
        i64::from(free_vcpu.min(drone.vcpu)) * 1000 / i64::from(drone.vcpu)
    };
    if drone.cost_permille > OWNED_COST_PERMILLE {
        return w.paid_fill * (1000 - free) / 1000;
    }
    let pressure = i64::from(drone.admission_pressure_pm().unwrap_or(0).min(1000));
    let idle = if class == Class::Light { 0 } else { free };
    -w.host_pressure * pressure + w.idle_share * idle / 1000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementDecision {
    pub class: Class,
    pub scope: Scope,
    /// Index in this allocation's grant order. Failed attempts do not advance it.
    pub grant_order: usize,
    pub requested: ClassSpec,
    pub pressure: u16,
    pub candidates: Vec<Candidate>,
    pub total_candidates: usize,
    /// A host held for this demand after an unsuccessful starving attempt.
    pub reservation: Option<String>,
    /// Retained even when the winning host is beyond the candidate limit.
    pub winner: Option<String>,
    /// Why the winner beat the best other eligible drone; `None` when
    /// nothing was eligible. See [`PlacementReason`].
    #[serde(default)]
    pub(crate) reason: Option<PlacementReason>,
    /// The queued job's family this grant was sized for; see [`MintFit`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sized_for: Option<String>,
    /// Larger queued jobs passed over because no drone had room for them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<FitSkip>,
}

/// The score term that separated the winner from the runner-up, the best
/// other eligible drone. Each is the largest of the winner's leads in the
/// cost, profile and host terms; equal scores fall to the tie-breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PlacementReason {
    /// No other drone was eligible.
    OnlyEligible,
    /// Cheaper: an owned host over a paid burst drone.
    Cost,
    /// Faster or more reliable for this class (or the queued families).
    Profile,
    /// Less loaded or more idle right now.
    Host,
    /// Kept off a drone that larger waiting work can use; see [`LargerHold`].
    SparesLarger,
    /// Equal score; less memory left over.
    TightestFit,
    /// Equal score and fit; the lower drone name.
    Name,
}

impl PlacementReason {
    fn of(winner: &Candidate, runner_up: Option<&Candidate>) -> Self {
        let Some(other) = runner_up else {
            return Self::OnlyEligible;
        };
        if winner.score == other.score {
            return if winner.room.mem_mib == other.room.mem_mib {
                Self::Name
            } else {
                Self::TightestFit
            };
        }
        // Ties between terms go to the first listed.
        [
            (winner.cost_score - other.cost_score, Self::Cost),
            (winner.profile_score - other.profile_score, Self::Profile),
            (winner.host_score - other.host_score, Self::Host),
        ]
        .into_iter()
        .rev()
        .max_by_key(|(lead, _)| *lead)
        .map_or(Self::Profile, |(_, reason)| reason)
    }
}

/// Start `count` standby deploy runners of `class`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Promotion {
    pub class: Class,
    pub count: u32,
}

/// Idle room for one class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassIdle {
    pub class: Class,
    pub idle_slots: u32,
}

/// Idle room for one class that work of one scope could take: slots on
/// drones whose trust and admission accept that scope. [`ClassIdle`] counts a
/// deploy-only drone's room as idle for the class, so pull-request work could
/// look covered by slots it can never use (`idle_by_scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeIdle {
    pub class: Class,
    pub scope: Scope,
    pub idle_slots: u32,
}

/// How many leases of `class` (sized `spec`) this drone could hold if it
/// were empty.
pub fn max_slots(drone: &DroneState, class: Class, spec: &ClassSpec) -> u32 {
    if spec.docker && !drone.docker {
        return 0;
    }
    let by_mem = drone.mem_mib / spec.mem_mib.max(1);
    let by_cpu = u64::from(drone.vcpu / spec.vcpu.max(1));
    let by_cap = drone.max_leases.map_or(u64::MAX, u64::from);
    let by_class = drone.class_cap(class).map_or(u64::MAX, u64::from);
    u32::try_from(by_mem.min(by_cpu).min(by_cap).min(by_class)).unwrap_or(u32::MAX)
}

/// What is left of a drone's budget after the leases it holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Room {
    pub mem_mib: u64,
    pub vcpu: u32,
    pub leases_left: Option<u32>,
    /// Leases left per capped class; see [`HostCaps::max_class_leases`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub class_left: BTreeMap<Class, u32>,
}

impl DroneState {
    /// `spec` as a lease on this drone holds it: never more memory than the
    /// drone's whole budget. A job known to need more than that takes the
    /// drone alone, which is the most the drone can give it.
    pub(crate) fn sized(&self, spec: &ClassSpec) -> ClassSpec {
        ClassSpec {
            mem_mib: spec.mem_mib.min(self.mem_mib).max(1),
            ..*spec
        }
    }

    /// The most leases of `class` this drone runs at once, if capped.
    pub(crate) fn class_cap(&self, class: Class) -> Option<u32> {
        self.class_caps.get(&class).copied()
    }
}

/// The room left on `drone` after `held` (leases on other drones are ignored).
pub fn free_room(drone: &DroneState, held: &[ActiveLease], classes: &Classes) -> Room {
    let mut room = Room {
        mem_mib: drone.mem_mib,
        vcpu: drone.vcpu,
        leases_left: drone.max_leases,
        class_left: drone.class_caps.clone(),
    };
    for l in held.iter().filter(|l| l.drone_id == drone.id) {
        let spec = classes.spec(l.class);
        room.mem_mib = room.mem_mib.saturating_sub(l.mem_on(classes));
        room.vcpu = room.vcpu.saturating_sub(spec.vcpu);
        room.leases_left = room.leases_left.map(|n| n.saturating_sub(1));
        if let Some(n) = room.class_left.get_mut(&l.class) {
            *n = n.saturating_sub(1);
        }
    }
    room
}

/// The standbys each drone may still start under its class caps, counted
/// down as they are taken. A standby is a lease, so a cap stops new ones from
/// being minted; a cap lowered afterwards (or leases of the class started
/// since) can leave more standbys than the cap has room for. Those are not
/// started and cover no demand: the cap is the operator's limit on how many
/// leases of the class the host runs at once.
pub struct StandbyStarts<'a> {
    held: &'a [ActiveLease],
    left: BTreeMap<(&'a str, Class), Option<u32>>,
    /// Per drone, the disk left for starts; see [`DiskLedger::for_starts`].
    disk: BTreeMap<&'a str, DiskLedger>,
}

impl<'a> StandbyStarts<'a> {
    /// `held` is every lease, standbys included.
    pub fn new(held: &'a [ActiveLease]) -> Self {
        Self {
            held,
            left: BTreeMap::new(),
            disk: BTreeMap::new(),
        }
    }

    /// The disk `drone` has left for work it holds and has not started,
    /// after the starts taken here. Every such start (a standby, a lease or
    /// unit a heartbeat hands over) is charged to this one ledger.
    pub(crate) fn disk(&mut self, drone: &'a DroneState) -> &mut DiskLedger {
        let held = self.held;
        self.disk
            .entry(drone.id.as_str())
            .or_insert_with(|| DiskLedger::for_starts(drone, held))
    }

    /// Judge `drone`'s starts against `started` alone: a heartbeat hands over
    /// work the drone holds but has not been given yet, which must not be
    /// charged before it is taken.
    pub(crate) fn disk_after(&mut self, drone: &'a DroneState, started: &[ActiveLease]) {
        self.disk
            .insert(drone.id.as_str(), DiskLedger::for_starts(drone, started));
    }

    /// Whether `drone` may start one more standby of `class`: while its disk
    /// still holds what the class needs to start beside the work already
    /// started there, and, with a class cap, while the cap exceeds the
    /// drone's leases of the class that are not standbys plus the standbys
    /// already taken here.
    pub fn take(&mut self, drone: &'a DroneState, class: Class) -> bool {
        let held = self.held;
        if !self.disk(drone).admits(drone.disk_need(class)) {
            return false;
        }
        let left = self
            .left
            .entry((drone.id.as_str(), class))
            .or_insert_with(|| {
                let cap = drone.class_cap(class)?;
                let started = held
                    .iter()
                    .filter(|l| {
                        l.drone_id == drone.id && l.class == class && l.state != LeaseState::Standby
                    })
                    .count();
                Some(cap.saturating_sub(u32::try_from(started).unwrap_or(u32::MAX)))
            });
        match left {
            None => {}
            Some(0) => return false,
            Some(n) => *n -= 1,
        }
        self.disk(drone).hold(drone.disk_need(class));
        true
    }
}

/// Whole leases of `class` (sized `spec`) that fit in `room` right now; 0 if
/// the drone takes no new leases or lacks Docker for the class.
pub fn free_slots(drone: &DroneState, room: &Room, class: Class, spec: &ClassSpec) -> u32 {
    if !drone.accepting || (spec.docker && !drone.docker) {
        return 0;
    }
    let spec = &drone.sized(spec);
    let by_mem = room.mem_mib / spec.mem_mib.max(1);
    let by_cpu = u64::from(room.vcpu / spec.vcpu.max(1));
    let by_cap = room.leases_left.map_or(u64::MAX, u64::from);
    let by_class = room
        .class_left
        .get(&class)
        .map_or(u64::MAX, |&n| u64::from(n));
    u32::try_from(by_mem.min(by_cpu).min(by_cap).min(by_class)).unwrap_or(u32::MAX)
}

/// Whole leases of `spec` in `mem` MiB, `cpu` vCPU and `leases` lease slots.
fn slots_in(mem: u128, cpu: u128, leases: Option<u128>, spec: &ClassSpec) -> u64 {
    let slots = (mem / u128::from(spec.mem_mib.max(1)))
        .min(cpu / u128::from(spec.vcpu.max(1)))
        .min(leases.unwrap_or(u128::MAX));
    u64::try_from(slots).unwrap_or(u64::MAX)
}

/// Free memory one node's drones share this pass; see [`LiveFacts`].
type Pool = Rc<Cell<u64>>;

/// Remaining room on a drone while allocating.
/// Existing leases a reserved host checks every completion order of before
/// it admits backfill: 4096 subsets at most.
const BACKFILL_SUBSET_LEASES: usize = 12;

/// Memory, vCPU, leases and per-class leases a set of leases holds on one
/// drone, for [`Free::preserves_reservation`].
#[derive(Clone, Default)]
struct Load {
    mem_mib: u128,
    vcpu: u128,
    leases: u128,
    by_class: BTreeMap<Class, u128>,
}

impl Load {
    fn add(&mut self, class: Class, spec: &ClassSpec, count: u32) {
        let n = u128::from(count);
        self.mem_mib += n * u128::from(spec.mem_mib);
        self.vcpu += n * u128::from(spec.vcpu);
        self.leases += n;
        *self.by_class.entry(class).or_default() += n;
    }

    fn join(&mut self, other: &Load) {
        self.mem_mib += other.mem_mib;
        self.vcpu += other.vcpu;
        self.leases += other.leases;
        for (&c, &n) in &other.by_class {
            *self.by_class.entry(c).or_default() += n;
        }
    }

    fn fits(&self, drone: &DroneState) -> bool {
        self.mem_mib <= u128::from(drone.mem_mib)
            && self.vcpu <= u128::from(drone.vcpu)
            && drone
                .max_leases
                .is_none_or(|cap| self.leases <= u128::from(cap))
            && drone
                .class_caps
                .iter()
                .all(|(c, &cap)| self.by_class.get(c).copied().unwrap_or(0) <= u128::from(cap))
    }
}

struct Free<'a> {
    drone: &'a DroneState,
    mem_mib: u64,
    /// The node pool this drone draws on too, if it shares one.
    pool: Option<Pool>,
    vcpu: u32,
    leases_left: Option<u32>,
    in_flight: u32,
    /// Of `in_flight`, the leases per class.
    in_flight_by: BTreeMap<Class, u32>,
    /// The memory those leases hold per class, MiB: what ends with them.
    in_flight_mem: BTreeMap<Class, u64>,
    /// Each lease in flight: its class, memory held (MiB) and vCPU.
    in_flight_leases: Vec<(Class, u64, u32)>,
    /// Work-filesystem space left for new leases.
    disk: DiskLedger,
    admission: AdmissionState,
    /// Grants made to this drone this pass, per key.
    granted: BTreeMap<(Class, Scope), u32>,
}

/// What a drone's score is made of.
struct Terms {
    profile_score: i64,
    host_score: i64,
    cost_score: i64,
}

impl Terms {
    fn total(&self) -> i64 {
        self.profile_score
            .saturating_add(self.host_score)
            .saturating_add(self.cost_score)
    }
}

impl Free<'_> {
    fn terms(&self, class: Class, weights: &ScoreWeights) -> Terms {
        Terms {
            profile_score: self
                .drone
                .profiles
                .iter()
                .find(|p| p.class == class)
                .map_or(0, |p| profile_term(p, weights)),
            host_score: host_term(self.drone, self.vcpu, class, weights),
            cost_score: cost_term(self.drone, weights),
        }
    }

    /// Charge the full mint unless only a main job explains its excess.
    /// Use the original PR queue, not the steps left after pairing: GitHub
    /// can still hand this runner any of those jobs.
    fn backfill_spec(
        &self,
        input: &AllocatorInput,
        class: Class,
        scope: Scope,
        requested: Option<&ClassSpec>,
    ) -> ClassSpec {
        let mut cover = input.mint_spec(class, scope);
        if scope != Scope::Pr || self.drone.trust.pr_runner_carries_main_label() {
            return self.drone.sized(&cover);
        }
        if let Some(requested) = requested
            && requested.mem_mib < cover.mem_mib
            && let Some(main) = input.mint_fit.get(&(class, Scope::Main))
            && main.steps.iter().any(|s| s.need_mib == cover.mem_mib)
            && let Some(pr) = input.mint_fit.get(&(class, scope))
            && let Some(largest) = pr.steps.iter().map(|s| s.need_mib).max()
        {
            let queued = input
                .demand
                .iter()
                .filter(|d| d.class == class && d.scope == scope)
                .fold(0usize, |n, d| n.saturating_add(d.count as usize));
            if pr.steps.len() == queued {
                cover.mem_mib = largest.max(pr.floor_mib).max(requested.mem_mib);
            }
        }
        // Even a below-class mint returns to class size if the PR queue empties.
        cover.mem_mib = cover.mem_mib.max(input.classes.spec(class).mem_mib);
        self.drone.sized(&cover)
    }

    /// Backfill may share a reserved host only when it can never delay the
    /// reserved job. The reservation holds the reserved job's own memory,
    /// vCPU, lease and class slot, nothing more: whichever existing leases
    /// are still running when the reserved job could start, the backfill and
    /// this pass's grants must fit beside it and them. The existing leases
    /// may end in any order, so every subset is checked; past
    /// [`BACKFILL_SUBSET_LEASES`] leases, or on an empty host (held for room
    /// outside borg's leases), the full drain is preserved instead.
    fn preserves_reservation(
        &self,
        input: &AllocatorInput,
        (reserved, reserved_scope): (Class, Scope),
        (class, scope, requested): (Class, Scope, &ClassSpec),
    ) -> bool {
        let running = &self.in_flight_leases;
        if running.is_empty() || running.len() > BACKFILL_SUBSET_LEASES {
            return false;
        }
        let mut at_start = Load::default();
        at_start.add(
            reserved,
            &self.drone.sized(&input.mint_spec(reserved, reserved_scope)),
            1,
        );
        let mut backfill = Load::default();
        backfill.add(
            class,
            &self.backfill_spec(input, class, scope, Some(requested)),
            1,
        );
        for (&(granted_class, granted_scope), &count) in &self.granted {
            let spec = self.backfill_spec(input, granted_class, granted_scope, None);
            backfill.add(granted_class, &spec, count);
        }
        (0..1_u32 << running.len()).all(|still_running| {
            let mut load = at_start.clone();
            for (i, &(c, mem_mib, vcpu)) in running.iter().enumerate() {
                if still_running & (1 << i) != 0 {
                    load.add(
                        c,
                        &ClassSpec {
                            mem_mib,
                            vcpu,
                            docker: false,
                        },
                        1,
                    );
                }
            }
            if !load.fits(self.drone) {
                return true;
            }
            load.join(&backfill);
            load.fits(self.drone)
        })
    }

    /// Leases of `class` this drone may still take under its class cap:
    /// the cap less those running and those granted this pass.
    fn class_left(&self, class: Class) -> Option<u32> {
        let cap = self.drone.class_cap(class)?;
        let held = self.in_flight_by.get(&class).copied().unwrap_or(0);
        let granted: u32 = self
            .granted
            .iter()
            .filter(|&(&(c, _), _)| c == class)
            .map(|(_, &n)| n)
            .sum();
        Some(cap.saturating_sub(held.saturating_add(granted)))
    }

    /// Eligibility and scores are evaluated once, for both selection and its
    /// explanation. Keeping this next to `offer` prevents a second scheduler.
    fn candidate(
        &self,
        input: &AllocatorInput,
        class: Class,
        scope: Scope,
        reserved_for: Option<(Class, Scope)>,
    ) -> Candidate {
        let spec = input.mint_spec(class, scope);
        self.candidate_sized(input, (class, scope, &spec), reserved_for)
    }

    /// [`Free::candidate`] for a lease sized `spec`.
    fn candidate_sized(
        &self,
        input: &AllocatorInput,
        (class, scope, spec): (Class, Scope, &ClassSpec),
        reserved_for: Option<(Class, Scope)>,
    ) -> Candidate {
        // A lease granted now is sized by what the queued jobs of its class
        // need, but a drone hosts a class only if it fits the class size.
        let spec = self.drone.sized(spec);
        let class_mem_mib = input.classes.spec(class).mem_mib;
        let mut reasons = Vec::new();
        if !self.drone.accepting {
            reasons.push(Rejection::NotAccepting);
        }
        match self.admission {
            AdmissionState::Closed => reasons.push(Rejection::AdmissionClosed),
            AdmissionState::PrBlocked | AdmissionState::LightOnly if scope == Scope::Pr => {
                reasons.push(Rejection::PrPressure);
            }
            AdmissionState::LightOnly if !self.admission.admits(class, scope) => {
                reasons.push(Rejection::LightOnlyPressure);
            }
            _ => {}
        }
        if !self.drone.trust.admits(scope) {
            reasons.push(Rejection::Trust);
        }
        if self.drone.blocked_classes.contains(&class) {
            reasons.push(Rejection::Environment);
        }
        if spec.docker && !self.drone.docker {
            reasons.push(Rejection::Docker);
        }
        // A lease sized at the drone's whole budget takes the drone alone. The
        // memory the drone's own system uses is charged to its room
        // ([`charge_live_memory`]), so even an idle drone never shows its whole
        // budget free: such a lease fits whenever the drone is idle and its
        // room holds the class (platform-api's publish, known to need 34 GiB,
        // queued for a day on the 30 GiB deploy drone with 28 GiB idle room).
        let whole_idle_drone = spec.mem_mib >= self.drone.mem_mib
            && self.in_flight == 0
            && self.granted.is_empty()
            && self.mem_room() >= class_mem_mib;
        if self.drone.mem_mib < class_mem_mib || (self.mem_mib < spec.mem_mib && !whole_idle_drone)
        {
            reasons.push(Rejection::Memory);
        } else if self.mem_room() < spec.mem_mib && !whole_idle_drone {
            reasons.push(Rejection::HostMemory);
        }
        let disk_need = self.drone.disk_need(class).max(
            input
                .mint_fit
                .get(&(class, scope))
                .and_then(|fit| fit.disk_mib)
                .unwrap_or(0),
        );
        if !self.disk.admits(disk_need) {
            reasons.push(Rejection::Disk);
        }
        if self.vcpu < spec.vcpu {
            reasons.push(Rejection::Vcpu);
        }
        if self.leases_left == Some(0) {
            reasons.push(Rejection::LeaseCap);
        }
        if self.class_left(class) == Some(0) {
            reasons.push(Rejection::ClassCap);
        }
        if reserved_for.is_some_and(|key| {
            key != (class, scope) && !self.preserves_reservation(input, key, (class, scope, &spec))
        }) {
            reasons.push(Rejection::Reserved);
        }
        let terms = self.terms(class, &input.weights);
        Candidate {
            drone_id: self.drone.id.clone(),
            budget: Room {
                mem_mib: self.drone.mem_mib,
                vcpu: self.drone.vcpu,
                leases_left: self.drone.max_leases,
                class_left: self.drone.class_caps.clone(),
            },
            room: Room {
                mem_mib: self.mem_room(),
                vcpu: self.vcpu,
                leases_left: self.leases_left,
                class_left: self
                    .drone
                    .class_caps
                    .keys()
                    .filter_map(|&c| self.class_left(c).map(|n| (c, n)))
                    .collect(),
            },
            accepting: self.drone.accepting,
            trust: self.drone.trust,
            admission: self.admission,
            reserved_for,
            score: reasons.is_empty().then(|| terms.total()),
            rejection_reasons: reasons,
            environment_checks: BTreeMap::new(),
            capability_checks: BTreeMap::new(),
            bid_score: 0,
            profile_score: terms.profile_score,
            host_score: terms.host_score,
            cost_score: terms.cost_score,
            larger_capable: false,
        }
    }

    /// Memory a new lease may take: the drone's room, and its node's pool.
    fn mem_room(&self) -> u64 {
        self.pool
            .as_ref()
            .map_or(self.mem_mib, |p| p.get().min(self.mem_mib))
    }

    fn fits(&self, class: Class, spec: &ClassSpec) -> bool {
        let spec = &self.drone.sized(spec);
        self.drone.accepting
            && self.admission != AdmissionState::Closed
            && (!spec.docker || self.drone.docker)
            && self.mem_room() >= spec.mem_mib
            && self.vcpu >= spec.vcpu
            && self.leases_left != Some(0)
            && self.class_left(class) != Some(0)
    }

    /// Whole leases of `class` (sized `spec`) the remaining room holds.
    fn slots(&self, class: Class, spec: &ClassSpec) -> u32 {
        let spec = &self.drone.sized(spec);
        let by_mem = self.mem_room() / spec.mem_mib.max(1);
        let by_cpu = u64::from(self.vcpu / spec.vcpu.max(1));
        let by_cap = self.leases_left.map_or(u64::MAX, u64::from);
        let by_class = self.class_left(class).map_or(u64::MAX, u64::from);
        u32::try_from(by_mem.min(by_cpu).min(by_cap).min(by_class)).unwrap_or(u32::MAX)
    }

    /// Could this drone ever hold `class` (sized `spec`) if it were empty?
    fn could_ever_fit(&self, class: Class, spec: &ClassSpec) -> bool {
        self.drone.accepting
            && self.admission != AdmissionState::Closed
            && (!spec.docker || self.drone.docker)
            && self.drone.mem_mib >= spec.mem_mib
            && self.drone.vcpu >= spec.vcpu
            && self.drone.max_leases != Some(0)
            && self.drone.class_cap(class) != Some(0)
    }

    /// Whether `(class, scope)` work may ever run here: trust, size,
    /// admission and the environment all allow it.
    fn could_host(&self, class: Class, scope: Scope, input: &AllocatorInput) -> bool {
        self.drone.trust.admits(scope)
            && self.could_ever_fit(class, input.classes.spec(class))
            && self.admission.admits(class, scope)
            && !self.drone.blocked_classes.contains(&class)
    }

    /// Whether light work that waited past the hold may run here although the
    /// drone is held or reserved for larger work: a medium or heavy lease is
    /// still running, so the drone cannot empty yet. Once the last of those
    /// ends no more light work starts, so the larger job waits at most for
    /// the light leases already running (218 s at the 90th percentile, against
    /// 974 s for medium).
    ///
    /// Every aged class and scope reserves a drone of its own, so with heavy,
    /// medium and light work of both scopes aged, no shared drone was left for
    /// light pull-request jobs: from 19:00Z on 2026-12-21 they got 8 to 12
    /// runners an hour, against 66 the hour before, while 187 queued and
    /// build-heavy-1 kept 10.7 GiB and 6 vCPU empty beside one medium lease.
    fn light_fits_the_drain(&self) -> bool {
        self.drone.trust == Trust::Shared && self.runs_larger_than_light()
    }

    /// Whether light deploy work that waited past the hold may run on this
    /// deploy drone although it is reserved for the larger deploy job `big`: a
    /// medium or heavy lease must end before `big` can start, because `big`
    /// would not fit even once every light lease here ends. As soon as it
    /// would, no more light work starts, so `big` waits at most for the light
    /// leases already running.
    ///
    /// Deploy drones were left out of [`Free::light_fits_the_drain`], and with
    /// two of them each reserved for one larger image build, 55 light deploy
    /// jobs got no runner beside 7 idle vCPU while release steps among them
    /// waited 100 minutes (2027-01-01).
    fn light_deploy_fits_the_drain(&self, input: &AllocatorInput, big: (Class, Scope)) -> bool {
        matches!(self.drone.trust, Trust::Deploy | Trust::DeployOnly)
            && big.0 > Class::Light
            && big.1 == Scope::Deploy
            && self.runs_larger_than_light()
            && self.slots_once_light_ends(input, big) == 0
    }

    fn runs_larger_than_light(&self) -> bool {
        self.in_flight_by
            .iter()
            .any(|(&class, &n)| class > Class::Light && n > 0)
    }

    /// Leases of `big` that fit here once every light lease ends: those in
    /// flight and those granted this pass.
    fn slots_once_light_ends(&self, input: &AllocatorInput, big: (Class, Scope)) -> u64 {
        let light = Class::Light;
        let running = self.in_flight_by.get(&light).copied().unwrap_or(0);
        let mut lights = running;
        let mut mem = u128::from(self.mem_room())
            + u128::from(self.in_flight_mem.get(&light).copied().unwrap_or(0));
        let mut disk = self.disk;
        disk.release(u64::from(running) * self.drone.disk_reserve(light));
        for (&(_, scope), &n) in self.granted.iter().filter(|&(&(c, _), _)| c == light) {
            let spec = self.drone.sized(&input.mint_spec(light, scope));
            mem += u128::from(n) * u128::from(spec.mem_mib);
            disk.release(u64::from(n) * self.drone.disk_need(light));
            lights += n;
        }
        let slots = slots_in(
            mem,
            u128::from(self.vcpu) + u128::from(lights) * u128::from(input.classes.light.vcpu),
            self.leases_left.map(|l| u128::from(l) + u128::from(lights)),
            &self.drone.sized(&input.mint_spec(big.0, big.1)),
        );
        slots
            .min(self.class_left(big.0).map_or(u64::MAX, u64::from))
            .min(u64::from(disk.slots(self.drone.disk_need(big.0))))
    }

    /// Leases of `larger` the drone would hold once every lease of a smaller
    /// class on it ends: those in flight and those granted this pass. Memory
    /// is what a new lease may take now ([`Free::mem_room`], so the node pool
    /// too) plus what those leases free; memory used outside borg never
    /// becomes a slot, so an idle host short of it is not held.
    fn drained_slots(&self, input: &AllocatorInput, larger: Class) -> u64 {
        let (mut mem, mut cpu, mut leases) = (
            u128::from(self.mem_room()),
            u128::from(self.vcpu),
            self.leases_left.map(u128::from),
        );
        // Leases in flight hand back what they hold, which may be their
        // job's reservation instead of their class's.
        for (&class, &n) in self.in_flight_by.range(..larger) {
            mem += u128::from(self.in_flight_mem.get(&class).copied().unwrap_or(0));
            cpu += u128::from(n) * u128::from(input.classes.spec(class).vcpu);
            leases = leases.map(|l| l + u128::from(n));
        }
        for (&(class, scope), &n) in self.granted.iter().filter(|&(&(c, _), _)| c < larger) {
            let spec = self.drone.sized(&input.mint_spec(class, scope));
            mem += u128::from(n) * u128::from(spec.mem_mib);
            cpu += u128::from(n) * u128::from(spec.vcpu);
            leases = leases.map(|l| l + u128::from(n));
        }
        // Smaller leases ending never lift the larger class's own cap.
        let capped = self.class_left(larger).map_or(u64::MAX, u64::from);
        let larger_spec = self.drone.sized(&input.class_mint_spec(larger));
        slots_in(mem, cpu, leases, &larger_spec).min(capped)
    }

    /// Whether a lease of `small` here leaves the drone's room holding every
    /// `larger` slot it would hold once its smaller leases end: true only for
    /// room that could never become a larger slot (what is left beside the
    /// larger leases it runs). Anything else would refill room the drone is
    /// draining toward a larger slot, which is what starved heavy work.
    fn spares(&self, input: &AllocatorInput, larger: Class, small: &ClassSpec) -> bool {
        let small = &self.drone.sized(small);
        let after = slots_in(
            u128::from(self.mem_room()).saturating_sub(u128::from(small.mem_mib)),
            u128::from(self.vcpu).saturating_sub(u128::from(small.vcpu)),
            self.leases_left.map(|l| u128::from(l).saturating_sub(1)),
            &self.drone.sized(&input.class_mint_spec(larger)),
        )
        .min(self.class_left(larger).map_or(u64::MAX, u64::from));
        after >= self.drained_slots(input, larger)
    }

    /// Whether the drone's whole budget, empty, holds at most one lease of
    /// `larger`: such a drone only frees that slot by emptying.
    fn single_slot(&self, input: &AllocatorInput, larger: Class) -> bool {
        max_slots(
            self.drone,
            larger,
            &self.drone.sized(&input.class_mint_spec(larger)),
        ) <= 1
    }

    /// Whole leases of `class` the work filesystem's unpromised space holds.
    fn disk_slots(&self, class: Class) -> u32 {
        self.disk.slots(self.drone.disk_need(class))
    }

    /// Promise a new lease of `class` the disk it needs to start.
    fn charge_disk(&mut self, class: Class) {
        self.disk.hold(self.drone.disk_need(class));
    }

    /// Charge one lease holding `mem_mib` and `vcpu`.
    fn take(&mut self, mem_mib: u64, vcpu: u32) {
        self.mem_mib = self.mem_mib.saturating_sub(mem_mib);
        if let Some(p) = &self.pool {
            p.set(p.get().saturating_sub(mem_mib));
        }
        self.vcpu = self.vcpu.saturating_sub(vcpu);
        self.leases_left = self.leases_left.map(|n| n.saturating_sub(1));
    }
}

/// Remaining room per drone after `leases`. Duplicate drone ids collapse to
/// the first entry; leases on unknown drones are ignored.
fn free_by_drone<'a>(
    drones: &'a [DroneState],
    leases: &[ActiveLease],
    classes: &Classes,
    admission: Option<AdmissionThresholds>,
) -> BTreeMap<&'a str, Free<'a>> {
    let mut free: BTreeMap<&str, Free<'_>> = BTreeMap::new();
    for drone in drones {
        free.entry(drone.id.as_str()).or_insert(Free {
            drone,
            mem_mib: drone.mem_mib,
            pool: None,
            vcpu: drone.vcpu,
            leases_left: drone.max_leases,
            in_flight: 0,
            in_flight_by: BTreeMap::new(),
            in_flight_mem: BTreeMap::new(),
            in_flight_leases: Vec::new(),
            disk: DiskLedger::new(drone, []),
            admission: drone.admission(admission),
            granted: BTreeMap::new(),
        });
    }
    let mut committed: BTreeMap<&str, u64> = BTreeMap::new();
    for lease in leases {
        if let Some(f) = free.get_mut(lease.drone_id.as_str()) {
            let mem = lease.mem_on(classes);
            f.take(mem, classes.spec(lease.class).vcpu);
            f.in_flight += 1;
            *f.in_flight_by.entry(lease.class).or_default() += 1;
            *f.in_flight_mem.entry(lease.class).or_default() += mem;
            f.in_flight_leases
                .push((lease.class, mem, classes.spec(lease.class).vcpu));
            f.disk.hold(lease.disk_hold_on(f.drone));
            *committed.entry(f.drone.id.as_str()).or_default() += mem;
        }
    }
    charge_live_memory(&mut free, &committed);
    free
}

/// Apply [`LiveFacts`] to rooms already net of their leases' class sizes:
/// charge each drone the larger of committed and used memory, and join drones
/// on one node to a pool of its free memory less its reserve and the growth
/// their leases may still make.
fn charge_live_memory(free: &mut BTreeMap<&str, Free<'_>>, committed: &BTreeMap<&str, u64>) {
    let mut pools: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for f in free.values_mut() {
        let held = committed.get(f.drone.id.as_str()).copied().unwrap_or(0);
        let used = f.drone.live.mem_used_mib;
        if let Some(used) = used {
            f.mem_mib = f
                .mem_mib
                .min(f.drone.mem_mib.saturating_sub(used.max(held)));
        }
        if let Some(h) = &f.drone.live.host {
            // A drone without a reading owes its whole commitment.
            let growth = held.saturating_sub(used.unwrap_or(0));
            let free_now = h.available_mib.saturating_sub(h.reserve_mib);
            let entry = pools.entry(h.key.clone()).or_insert((free_now, 0));
            // Readings arrive at different times; the lowest is the safe one.
            entry.0 = entry.0.min(free_now);
            entry.1 = entry.1.saturating_add(growth);
        }
    }
    let shared: BTreeMap<String, Pool> = pools
        .into_iter()
        .map(|(key, (free_now, growth))| (key, Rc::new(Cell::new(free_now.saturating_sub(growth)))))
        .collect();
    for f in free.values_mut() {
        f.pool = f
            .drone
            .live
            .host
            .as_ref()
            .and_then(|h| shared.get(&h.key))
            .cloned();
    }
}

/// Idle slots of `class` across `free`. Spare room counts only where any
/// queued job of the class could be placed: a drone shedding a scope under
/// CPU pressure, or blocking the class by its environment, has no idle slot
/// for this purpose.
fn class_idle(
    free: &BTreeMap<&str, Free<'_>>,
    class: Class,
    spec: &ClassSpec,
    class_mem_mib: u64,
) -> u32 {
    class_idle_by_drone(free, class, spec, class_mem_mib, true)
        .into_iter()
        .fold(0u32, |sum, (_, n)| sum.saturating_add(n))
}

/// [`class_idle`] per drone, in drone order. With `every_scope`, a drone
/// that sheds any scope of the class counts zero; without it, only a drone
/// whose admission is closed does, and the caller applies scope admission.
/// `spec` sizes a lease granted now ([`mint_spec`]); a drone whose whole
/// budget is under `class_mem_mib`, the class size, hosts none.
fn class_idle_by_drone<'a>(
    free: &BTreeMap<&'a str, Free<'_>>,
    class: Class,
    spec: &ClassSpec,
    class_mem_mib: u64,
    every_scope: bool,
) -> Vec<(&'a str, u32)> {
    class_idle_by_drone_with_filter(free, class, spec, class_mem_mib, every_scope, |_| true)
}

/// [`class_idle_by_drone`] while letting the caller keep ineligible drones
/// from consuming shared node-pool capacity before their slots are discarded.
fn class_idle_by_drone_with_filter<'a>(
    free: &BTreeMap<&'a str, Free<'_>>,
    class: Class,
    spec: &ClassSpec,
    class_mem_mib: u64,
    every_scope: bool,
    drone_allowed: impl Fn(&str) -> bool,
) -> Vec<(&'a str, u32)> {
    // A node pool is drawn down as its drones are counted, so its memory is
    // not offered once per drone. Filter before drawing it down: excluded
    // drones still contribute their held leases in `free_by_drone`, but may
    // not claim idle room for the caller's class.
    let mut pools: BTreeMap<*const Cell<u64>, u64> = BTreeMap::new();
    free.iter()
        .filter(|(id, _)| drone_allowed(id))
        .map(|(id, f)| {
            let admits = f.fits(class, spec)
                && f.drone.mem_mib >= class_mem_mib
                && !f.drone.blocked_classes.contains(&class)
                && (!every_scope || Scope::ALL.iter().all(|s| f.admission.admits(class, *s)));
            if !admits {
                return (*id, 0);
            }
            // Room the disk floors have already promised away is not idle.
            let mut slots = f.slots(class, spec).min(f.disk_slots(class));
            if let Some(p) = &f.pool {
                let left = pools.entry(Rc::as_ptr(p)).or_insert_with(|| p.get());
                let need = f.drone.sized(spec).mem_mib;
                slots = slots.min(u32::try_from(*left / need).unwrap_or(u32::MAX));
                *left = left.saturating_sub(u64::from(slots) * need);
            }
            (*id, slots)
        })
        .collect()
}

/// Slots per drone and class that a job could be placed in once `leases`
/// hold their room: live memory, the node memory pool, closed CPU-pressure
/// admission, the disk floors and blocked classes, by the rule [`idle_after`]
/// sums (which also drops a drone shedding any one scope). `/status` reports
/// these as each drone's free slots.
pub(crate) fn admitting_by_drone(
    drones: &[DroneState],
    leases: &[ActiveLease],
    (classes, mint): (&Classes, &MintMem),
    admission: Option<AdmissionThresholds>,
) -> BTreeMap<String, BTreeMap<Class, u32>> {
    let free = free_by_drone(drones, leases, classes, admission);
    let mut out: BTreeMap<String, BTreeMap<Class, u32>> = BTreeMap::new();
    for class in Class::ALL {
        let spec = class_mint_spec(classes, mint, class);
        let class_mem_mib = classes.spec(class).mem_mib;
        for (id, n) in class_idle_by_drone(&free, class, &spec, class_mem_mib, false) {
            out.entry(id.to_owned()).or_default().insert(class, n);
        }
    }
    out
}

/// Idle slots per class once `leases` hold their room, by the same rule the
/// allocator uses for [`Allocation::idle`]. Pass the leases held after a
/// pass's grants to learn what that pass left free.
pub(crate) fn idle_after(
    drones: &[DroneState],
    leases: &[ActiveLease],
    (classes, mint): (&Classes, &MintMem),
    admission: Option<AdmissionThresholds>,
) -> Vec<ClassIdle> {
    idle_after_with_filter(drones, leases, (classes, mint), admission, |_, _| true)
}

/// Idle room per class, counting only drones the caller says can serve it.
pub(crate) fn idle_after_with_filter(
    drones: &[DroneState],
    leases: &[ActiveLease],
    (classes, mint): (&Classes, &MintMem),
    admission: Option<AdmissionThresholds>,
    class_allowed: impl Fn(&str, Class) -> bool,
) -> Vec<ClassIdle> {
    let free = free_by_drone(drones, leases, classes, admission);
    Class::ALL
        .into_iter()
        .map(|class| ClassIdle {
            class,
            idle_slots: class_idle_by_drone_with_filter(
                &free,
                class,
                &class_mint_spec(classes, mint, class),
                classes.spec(class).mem_mib,
                true,
                |id| class_allowed(id, class),
            )
            .into_iter()
            .fold(0u32, |sum, (_, n)| sum.saturating_add(n)),
        })
        .collect()
}

/// Idle slots per class and scope once `leases` hold their room: the slots
/// [`idle_after`] counts, on only the drones whose trust admits the scope and
/// whose CPU-pressure admission still takes it. On 2026-12-05 the three
/// deploy-only GCP drones held 19 of 34 idle light slots, and the burst rule
/// let them absorb 17 to 36 unmet light pull-request jobs, so the light pool
/// never grew while those jobs queued.
pub(crate) fn idle_by_scope(
    drones: &[DroneState],
    leases: &[ActiveLease],
    (classes, mint): (&Classes, &MintMem),
    admission: Option<AdmissionThresholds>,
) -> Vec<ScopeIdle> {
    idle_by_scope_with_filter(drones, leases, (classes, mint), admission, |_, _| true)
}

/// Idle room per class and scope, counting only drones the caller says can
/// serve that class.
pub(crate) fn idle_by_scope_with_filter(
    drones: &[DroneState],
    leases: &[ActiveLease],
    (classes, mint): (&Classes, &MintMem),
    admission: Option<AdmissionThresholds>,
    class_allowed: impl Fn(&str, Class) -> bool,
) -> Vec<ScopeIdle> {
    let free = free_by_drone(drones, leases, classes, admission);
    let mut out = Vec::new();
    for class in Class::ALL {
        let per_drone = class_idle_by_drone_with_filter(
            &free,
            class,
            &class_mint_spec(classes, mint, class),
            classes.spec(class).mem_mib,
            false,
            |id| class_allowed(id, class),
        );
        for scope in Scope::ALL {
            let idle_slots = per_drone
                .iter()
                .filter(|(id, _)| {
                    free.get(id).is_some_and(|f| {
                        f.drone.trust.admits(scope) && f.admission.admits(class, scope)
                    })
                })
                .fold(0u32, |sum, (_, n)| sum.saturating_add(*n));
            out.push(ScopeIdle {
                class,
                scope,
                idle_slots,
            });
        }
    }
    out
}

type Counts = BTreeMap<(Class, Scope), u32>;
type ScopeClassCounts = BTreeMap<(Scope, Class), u32>;

fn sum_counts<I: IntoIterator<Item = (Class, Scope, u32)>>(items: I) -> Counts {
    let mut map = BTreeMap::new();
    for (class, scope, count) in items {
        let slot: &mut u32 = map.entry((class, scope)).or_default();
        *slot = slot.saturating_add(count);
    }
    map
}

/// Larger work still waiting that smaller `(class, scope)` work must make
/// room for: larger classes of `scope` or an earlier one, less what this pass
/// has granted, largest class and earliest scope first. Deploy keys keep their
/// oldest-first order: smaller deploy work is not held for larger deploy work
/// that [`deploy_rank`] places after it. Empty when the hold is off.
fn larger_waiting(
    input: &AllocatorInput,
    waiting: &Counts,
    out: &Allocation,
    (scope, class): (Scope, Class),
) -> Vec<(Class, Scope, u32)> {
    if input.larger_hold.after_secs.is_none() {
        return Vec::new();
    }
    let mut keys: Vec<(Class, Scope, u32)> = waiting
        .iter()
        .filter(|&(&(c, s), _)| c > class && s <= scope)
        .filter(|&(&(c, s), _)| {
            !(s == Scope::Deploy && scope == Scope::Deploy)
                || deploy_rank(input, c) >= deploy_rank(input, class)
        })
        .map(|(&(c, s), &n)| {
            let granted = out
                .grants
                .iter()
                .filter(|g| g.class == c && g.scope == s)
                .count();
            (
                c,
                s,
                n.saturating_sub(u32::try_from(granted).unwrap_or(u32::MAX)),
            )
        })
        .filter(|&(_, _, n)| n > 0)
        .collect();
    keys.sort_by_key(|&(c, s, _)| (std::cmp::Reverse(c), s));
    keys
}

/// Where a deploy class goes in a pass, higher first: how long it has gone
/// unserved once its oldest queued job has waited `starvation_after_secs`,
/// else 0. Unserved is the oldest job's age, capped by the time since borg
/// last granted the class ([`ServedAge`]): a class granted a runner a minute
/// ago goes behind one that has had nothing for an hour, whichever queued job
/// GitHub gave that runner to. Classes with waiting work so take turns, and
/// none waits behind another class's queue that never empties. Equal ranks go
/// larger class first.
fn deploy_rank(input: &AllocatorInput, class: Class) -> u64 {
    let oldest = input
        .queue_ages
        .iter()
        .filter(|a| a.class == class && a.scope == Scope::Deploy)
        .map(|a| a.oldest_age_secs)
        .max()
        .filter(|&age| {
            input
                .starvation_after_secs
                .is_some_and(|after| age >= after)
        })
        .unwrap_or(0);
    input
        .served
        .iter()
        .filter(|s| s.class == class && s.scope == Scope::Deploy)
        .map(|s| s.since_granted_secs)
        .min()
        .map_or(oldest, |since| oldest.min(since))
}

/// The drones held for larger waiting work, each with the class it is held
/// for. Per waiting key, the unused slots of drones already held for the same
/// class count first (a drone's slots are counted once, across scopes), then
/// drones that could host it are taken fewest in-flight leases first until the
/// slots they hold once their smaller leases end cover what waits, so the hold
/// never takes more room than the queue needs. A drone reserved for smaller
/// starving work keeps that reservation instead.
fn larger_holds<'a>(
    input: &AllocatorInput,
    free: &BTreeMap<&'a str, Free<'_>>,
    reserved: &BTreeMap<String, (Class, Scope)>,
    larger: &[(Class, Scope, u32)],
    single_slot_only: bool,
) -> BTreeMap<&'a str, Class> {
    let mut held: BTreeMap<&str, Class> = BTreeMap::new();
    // Slots of each held drone not yet counted for a waiting key.
    let mut unused: BTreeMap<&str, u64> = BTreeMap::new();
    for &(class, scope, count) in larger {
        let mut left = u64::from(count);
        for (id, slots) in &mut unused {
            if left == 0 {
                break;
            }
            if held.get(id) == Some(&class)
                && free
                    .get(id)
                    .is_some_and(|f| f.could_host(class, scope, input))
            {
                let take = (*slots).min(left);
                *slots -= take;
                left -= take;
            }
        }
        let mut hosts: Vec<(&str, u32, u64)> = free
            .iter()
            .filter(|(id, f)| {
                !held.contains_key(**id)
                    && reserved.get(**id).is_none_or(|r| r.0 >= class)
                    && f.could_host(class, scope, input)
                    && (!single_slot_only || f.single_slot(input, class))
            })
            .map(|(id, f)| (*id, f.in_flight, f.drained_slots(input, class)))
            .filter(|&(_, _, slots)| slots > 0)
            .collect();
        hosts.sort_by_key(|&(id, in_flight, _)| (in_flight, id));
        for (id, _, slots) in hosts {
            if left == 0 {
                break;
            }
            let take = slots.min(left);
            held.insert(id, class);
            unused.insert(id, slots - take);
            left -= take;
        }
    }
    held
}

/// A placement candidate's rank, best first: a drone larger waiting work
/// cannot use, the highest score, the tightest fit, then the id.
type Rank<'a> = (bool, std::cmp::Reverse<i64>, u64, &'a str);

/// Larger waiting work and the drones held for it ([`larger_holds`]).
type HeldForLarger<'a, 'b> = (&'a [(Class, Scope, u32)], &'a BTreeMap<&'b str, Class>);

/// One evaluation of every drone for a lease of `(class, scope)` sized
/// `spec`: the candidates, the winner and why it won.
struct Attempt {
    candidates: Vec<Candidate>,
    winner: Option<String>,
    reason: Option<PlacementReason>,
}

impl Attempt {
    /// The most room a drone turned down for memory alone had, and which:
    /// a smaller lease may fit there. `None` when no drone was short only of
    /// memory, so a smaller size cannot help.
    fn short_of_memory(&self) -> Option<(u64, &str)> {
        self.candidates
            .iter()
            .filter(|c| {
                !c.rejection_reasons.is_empty()
                    && c.rejection_reasons
                        .iter()
                        .all(|r| matches!(r, Rejection::Memory | Rejection::HostMemory))
            })
            .map(|c| (c.room.mem_mib, c.drone_id.as_str()))
            .max_by_key(|&(room, id)| (room, std::cmp::Reverse(id)))
    }
}

/// Evaluate every drone for one lease of `(class, scope)` sized `spec`,
/// keeping off `kept_off` (a drone held for a larger job of the same key)
/// and room `held` for `larger` waiting work. `outwaited`: the key's oldest
/// job has waited past the hold.
fn attempt(
    input: &AllocatorInput,
    free: &BTreeMap<&str, Free<'_>>,
    reserved: &BTreeMap<String, (Class, Scope)>,
    (larger, held): HeldForLarger<'_, '_>,
    (scope, class): (Scope, Class),
    (spec, kept_off, outwaited): (&ClassSpec, Option<&str>, bool),
) -> Attempt {
    let mut candidates = Vec::new();
    let mut winning_candidate = None;
    let mut runner_up: Option<Candidate> = None;
    let mut best: Option<Rank<'_>> = None;
    let mut second: Option<Rank<'_>> = None;
    // The best score on a drone larger work can use, which the winner may
    // have been preferred over.
    let mut best_capable: Option<i64> = None;
    for (id, f) in free {
        let reserved_for = reserved.get(*id).copied();
        let beside_drain = outwaited
            && class == Class::Light
            && (f.light_fits_the_drain()
                || (scope == Scope::Deploy
                    && reserved_for.is_some_and(|big| f.light_deploy_fits_the_drain(input, big))));
        let mut candidate = f.candidate_sized(
            input,
            (class, scope, spec),
            reserved_for.filter(|&(big, _)| !(beside_drain && big > class)),
        );
        candidate.reserved_for = reserved_for;
        candidate.larger_capable = larger.iter().any(|&(c, s, _)| f.could_host(c, s, input));
        // A drone already reserved for larger work keeps the reservation's
        // own rule, which admits only a backfill it can prove safe.
        if let Some(&big) = held.get(*id)
            && !beside_drain
            && reserved.get(*id).is_none_or(|r| r.0 < big)
            && !f.spares(input, big, spec)
        {
            candidate.rejection_reasons.push(Rejection::HeldForLarger);
            candidate.score = None;
        }
        if kept_off == Some(*id) {
            candidate.rejection_reasons.push(Rejection::Reserved);
            candidate.score = None;
        }
        if let Some(score) = candidate.score {
            if candidate.larger_capable {
                best_capable = best_capable.max(Some(score));
            }
            let rank: Rank<'_> = (
                candidate.larger_capable,
                std::cmp::Reverse(score),
                f.mem_room().saturating_sub(f.drone.sized(spec).mem_mib),
                *id,
            );
            if best.is_none_or(|b| rank < b) {
                second = best;
                runner_up = winning_candidate.take();
                best = Some(rank);
                winning_candidate = Some(candidate.clone());
            } else if second.is_none_or(|b| rank < b) {
                second = Some(rank);
                runner_up = Some(candidate.clone());
            }
        }
        if candidates.len() < MAX_CANDIDATES {
            candidates.push(candidate);
        }
    }
    let reason = winning_candidate.as_ref().map(|w| {
        if !w.larger_capable && best_capable > w.score {
            PlacementReason::SparesLarger
        } else {
            PlacementReason::of(w, runner_up.as_ref())
        }
    });
    if let Some(candidate) = winning_candidate
        && !candidates.iter().any(|c| c.drone_id == candidate.drone_id)
    {
        candidates.pop();
        candidates.push(candidate);
    }
    Attempt {
        candidates,
        winner: best.map(|(_, _, _, id)| id.to_owned()),
        reason,
    }
}

/// The drone to hold for a passed-over job of `(class, scope)`: of those not
/// already reserved that could host it and have leases to drain, the one
/// with the most room, so the closest to fitting it.
fn fit_hold_target(
    input: &AllocatorInput,
    free: &BTreeMap<&str, Free<'_>>,
    reserved: &BTreeMap<String, (Class, Scope)>,
    (scope, class): (Scope, Class),
) -> Option<String> {
    free.iter()
        .filter(|(id, f)| {
            !reserved.contains_key(**id)
                && f.in_flight > 0
                && f.could_host(class, scope, input)
                && f.class_left(class) != Some(0)
        })
        .max_by_key(|(id, f)| (f.mem_room(), std::cmp::Reverse(**id)))
        .map(|(id, _)| (*id).to_owned())
}

/// Place up to `wanted` runners of `(class, scope)` on the tightest-fitting
/// drones, skipping drones reserved for something else and keeping off room
/// held for larger waiting work (`waiting`, see [`LargerHold`]). Each grant
/// is sized for the oldest queued job of the key some drone has room for
/// ([`MintFit`]); a job passed over long enough holds a drone. Returns how
/// many fit.
#[allow(clippy::too_many_arguments)]
fn place(
    input: &AllocatorInput,
    free: &mut BTreeMap<&str, Free<'_>>,
    pressure: &BTreeMap<Class, u16>,
    reserved: &mut BTreeMap<String, (Class, Scope)>,
    waiting: &Counts,
    fit: &mut FitLadders,
    (scope, class): (Scope, Class),
    wanted: u32,
    out: &mut Allocation,
) -> u32 {
    let level = pressure.get(&class).copied().unwrap_or(0);
    let cover = input.mint_spec(class, scope);
    let larger = larger_waiting(input, waiting, out, (scope, class));
    // Work that has waited past the hold may use held room; it still prefers
    // drones the larger work cannot use.
    let outwaited = input.larger_hold.after_secs.is_some_and(|after| {
        input
            .queue_ages
            .iter()
            .any(|a| a.class == class && a.scope == scope && a.oldest_age_secs >= after)
    });
    let mut placed = 0;
    for _ in 0..wanted {
        // Work past the hold is still kept off a drone whose whole budget
        // holds one larger lease: it frees that slot only when it empties,
        // and a stream of small leases never lets it (2026-12-02:
        // build-heavy-1, 20975 MiB, ran 44 light and medium leases and no
        // heavy one in two hours while heavy work queued).
        let held = if larger.is_empty() {
            BTreeMap::new()
        } else {
            larger_holds(input, free, reserved, &larger, outwaited)
        };
        let mut skipped: Vec<FitSkip> = Vec::new();
        let mut chosen = None;
        let mut reservation = None;
        let tries = fit.tries((class, scope), cover.mem_mib);
        let last = tries.len().saturating_sub(1);
        for (i, t) in tries.into_iter().enumerate() {
            let spec = ClassSpec {
                mem_mib: t.mem_mib,
                ..cover
            };
            let kept_off = fit.kept_off((class, scope), t.mem_mib).map(str::to_owned);
            let a = attempt(
                input,
                free,
                reserved,
                (&larger, &held),
                (scope, class),
                (&spec, kept_off.as_deref(), outwaited),
            );
            let short = a.short_of_memory().map(|(room, id)| (room, id.to_owned()));
            let placed_here = a.winner.is_some();
            let step = t.step.clone();
            chosen = Some((t, spec, a));
            if placed_here {
                break;
            }
            // Passed over only when some drone is short of memory alone and
            // a smaller job is left to try: otherwise no smaller lease fits
            // either, and an aged key is held as before.
            let (Some((_, step)), Some(short)) = (step, short) else {
                break;
            };
            if i == last {
                break;
            }
            // No drone has room for it. Once it has waited long enough, hold
            // the drone closest to fitting it.
            let mut held_for = fit.held((class, scope)).map(|(id, _)| id.to_owned());
            if held_for.is_none()
                && step.age_secs >= SKIP_BOUND_SECS
                && let Some(id) = fit_hold_target(input, free, reserved, (scope, class))
            {
                reserved.insert(id.clone(), (class, scope));
                out.reserved_for.push(Reservation {
                    drone_id: id.clone(),
                    class,
                    scope,
                });
                fit.hold((class, scope), id.clone(), step.need_mib);
                reservation = Some(id.clone());
                held_for = Some(id);
            }
            skipped.push(FitSkip {
                family: step.family,
                need_mib: step.need_mib,
                most_room_mib: short.0,
                drone_id: Some(short.1),
                waited_secs: step.age_secs,
                reserved: held_for,
            });
        }
        let Some((t, spec, a)) = chosen else { break };
        let sized_for = a
            .winner
            .as_ref()
            .and_then(|_| t.step.as_ref().map(|(_, s)| s.family.clone()));
        if out.decisions.len() < MAX_DECISIONS {
            out.decisions.push(PlacementDecision {
                class,
                scope,
                grant_order: out.grants.len(),
                requested: spec,
                pressure: level,
                candidates: a.candidates,
                total_candidates: free.len(),
                reservation,
                winner: a.winner.clone(),
                reason: a.reason,
                sized_for,
                skipped,
            });
        } else {
            out.omitted_decisions = out.omitted_decisions.saturating_add(1);
        }
        let Some(f) = a.winner.as_deref().and_then(|id| free.get_mut(id)) else {
            break;
        };
        // What the lease holds on this drone: see [`DroneState::sized`].
        let spec = f.drone.sized(&spec);
        f.take(spec.mem_mib, spec.vcpu);
        f.charge_disk(class);
        *f.granted.entry((class, scope)).or_default() += 1;
        placed += 1;
        if let Some((index, _)) = t.step {
            fit.take((class, scope), index);
        }
        out.grants.push(Grant {
            drone_id: f.drone.id.clone(),
            class,
            scope,
            labels: input.classes.runner_labels_for(class, scope, f.drone.trust),
            mem_mib: spec.mem_mib,
            vcpu: spec.vcpu,
        });
    }
    placed
}

/// Decide which runners to mint and where. Pure and deterministic.
pub fn allocate(input: &AllocatorInput) -> Allocation {
    allocate_reserved(input, &[])
}

/// Allocate only one scope while reporting the full queue's demand pressure.
/// Coverage by pending/shared runners and standby deploy runners is calculated
/// before restricting placement, just as in a complete allocation pass.
pub fn allocate_scope(input: &AllocatorInput, scope: Scope) -> Allocation {
    allocate_inner(input, &[], None, Some(scope), None, None).0
}

/// Apply reservations inherited from an earlier allocation pass. These are
/// enforced at the same eligibility boundary as new starvation reservations,
/// so their diagnostic reason is preserved instead of masquerading as drain.
pub fn allocate_reserved(input: &AllocatorInput, inherited: &[Reservation]) -> Allocation {
    allocate_inner(input, inherited, None, None, None, None).0
}

/// Also return the input lease indices covering this group's jobs.
pub(crate) fn allocate_pinned(
    input: &AllocatorInput,
    inherited: &[Reservation],
) -> (Allocation, Vec<usize>) {
    debug_assert!(input.warm_floors.is_empty());
    allocate_inner(input, inherited, None, None, None, None)
}

/// Select only `input.demand`, but judge pressure and the larger hold by the
/// actual uncovered queue. Per-client fairness selects one unit at a time; that must
/// not make a saturated queue look like one isolated request. Callers pass only
/// demand not already covered by a pending runner or leased work unit.
pub fn allocate_reserved_with_backlog(
    input: &AllocatorInput,
    inherited: &[Reservation],
    uncovered_backlog: &[Demand],
) -> Allocation {
    allocate_inner(input, inherited, Some(uncovered_backlog), None, None, None).0
}

/// Allocate a fit probe using eligible runners and original queue demand for
/// holds; pending coverage is recomputed within this allocator pass.
pub(crate) fn allocate_job_fit_probe(
    input: &AllocatorInput,
    inherited: &[Reservation],
    queue_demand: &[Demand],
    candidate_drone_ids: Option<&BTreeSet<String>>,
    prior: &[Grant],
) -> Allocation {
    allocate_inner(
        input,
        inherited,
        None,
        None,
        candidate_drone_ids,
        Some((queue_demand, prior)),
    )
    .0
}

/// Place up to `main_wanted` main runners one at a time through `place_one`,
/// giving pull-request demand (`pr_left` runners; 0 when it may not take a
/// turn) one grant whenever main has taken `between` in a row. `since` is
/// main's run, carried across calls. Stops at the first main grant that does
/// not fit; a PR grant that does not fit ends the turns. Returns the main and
/// pull-request runners placed.
fn share_with_pr(
    main_wanted: u32,
    mut pr_left: u32,
    between: u32,
    since: &mut u32,
    mut place_one: impl FnMut(Scope) -> bool,
) -> (u32, u32) {
    let (mut main, mut pr) = (0, 0);
    loop {
        if pr_left > 0 && *since >= between {
            if place_one(Scope::Pr) {
                pr += 1;
                pr_left -= 1;
                *since = 0;
            } else {
                pr_left = 0;
            }
        }
        if main == main_wanted || !place_one(Scope::Main) {
            return (main, pr);
        }
        main += 1;
        *since = since.saturating_add(1);
    }
}

/// Runners each `(scope, class)` still has to mint once pending runners,
/// spare pull-request runners and standby deploy runners cover what they can,
/// with the standby deploy runners to start. Also returns the queued counts.
fn runner_need(
    input: &AllocatorInput,
    free: &BTreeMap<&str, Free<'_>>,
) -> (ScopeClassCounts, Vec<Promotion>, Counts, PendingCoverage) {
    runner_need_with_demand(input, &input.demand, &input.warm_floors, free)
}

fn runner_need_with_demand(
    input: &AllocatorInput,
    demand: &[Demand],
    warm_floors: &[WarmFloor],
    free: &BTreeMap<&str, Free<'_>>,
) -> (ScopeClassCounts, Vec<Promotion>, Counts, PendingCoverage) {
    let queued = sum_counts(demand.iter().map(|d| (d.class, d.scope, d.count)));
    let floors = sum_counts(warm_floors.iter().map(|w| (w.class, w.scope, w.count)));
    let pending = sum_counts(
        input
            .leases
            .iter()
            .filter(|l| l.state == LeaseState::Pending && free.contains_key(l.drone_id.as_str()))
            .map(|l| (l.class, l.scope, 1)),
    );
    let mut standby_starts = StandbyStarts::new(&input.leases);
    let mut startable_standbys = Vec::new();
    for lease in input
        .leases
        .iter()
        .filter(|l| l.state == LeaseState::Standby && l.scope == Scope::Deploy)
    {
        if free.get(lease.drone_id.as_str()).is_some_and(|f| {
            f.drone.accepting
                && !f.drone.blocked_classes.contains(&lease.class)
                && standby_starts.take(f.drone, lease.class)
        }) {
            startable_standbys.push(lease);
        }
    }
    let standby = sum_counts(startable_standbys.iter().map(|l| (l.class, l.scope, 1)));
    let mut coverage = PendingCoverage::new(input, demand, free, &startable_standbys);
    let get = |m: &Counts, c, s| m.get(&(c, s)).copied().unwrap_or(0);
    let mut promote: Vec<Promotion> = Vec::new();

    // How many runners each (scope, class) still has to mint.
    let mut need: ScopeClassCounts = BTreeMap::new();
    for class in Class::ALL {
        let deploy_queue = get(&queued, class, Scope::Deploy);
        let deploy_floor = get(&floors, class, Scope::Deploy);
        let pending_deploy = get(&pending, class, Scope::Deploy);
        let standby_deploy = get(&standby, class, Scope::Deploy);
        let (promoted, deploy_need) = if coverage.fit_aware(class) {
            let pending_jobs = coverage.covered(class, Scope::Deploy);
            let standby_jobs = coverage.standby_covered(class);
            let promoted = deploy_queue.saturating_sub(pending_jobs).min(standby_jobs);
            let need = deploy_queue
                .saturating_sub(pending_jobs.saturating_add(standby_jobs))
                .max(deploy_floor.saturating_sub(pending_deploy + standby_deploy));
            (promoted, need)
        } else {
            let total = deploy_queue.max(deploy_floor);
            coverage.credit_count(class, Scope::Deploy, deploy_queue);
            let promoted = deploy_queue
                .saturating_sub(pending_deploy)
                .min(standby_deploy);
            (
                promoted,
                total.saturating_sub(pending_deploy + standby_deploy),
            )
        };
        if promoted > 0 {
            promote.push(Promotion {
                class,
                count: promoted,
            });
        }

        let pending_main = get(&pending, class, Scope::Main);
        let pending_pr = get(&pending, class, Scope::Pr);
        let shared_pr = coverage.shared_pr.get(&class).copied().unwrap_or(0);
        let (main_need, pr_need) = if coverage.fit_aware(class) {
            let main_queue = get(&queued, class, Scope::Main);
            let main_floor = get(&floors, class, Scope::Main);
            let from_pr_jobs = coverage.pr_for_main(class);
            let pr_for_floor = main_floor
                .saturating_sub(pending_main.saturating_add(from_pr_jobs))
                .min(shared_pr.saturating_sub(from_pr_jobs));
            let pr_for_main = from_pr_jobs.saturating_add(pr_for_floor);
            let main_need = main_queue
                .saturating_sub(coverage.covered(class, Scope::Main))
                .max(main_floor.saturating_sub(pending_main.saturating_add(pr_for_main)));
            let pending_pr_left = pending_pr.saturating_sub(pr_for_main);
            let pr_need = get(&queued, class, Scope::Pr)
                .saturating_sub(coverage.covered(class, Scope::Pr))
                .max(get(&floors, class, Scope::Pr).saturating_sub(pending_pr_left));
            (main_need, pr_need)
        } else {
            // Main demand uses main-only pending runners first, then spare
            // pull-request runners that also carry the bare label.
            let main_total = get(&queued, class, Scope::Main).max(get(&floors, class, Scope::Main));
            let after_main_pending = main_total.saturating_sub(pending_main);
            let from_pr_pending = after_main_pending.min(shared_pr);
            let main_need = after_main_pending - from_pr_pending;
            let pending_pr_left = pending_pr - from_pr_pending;
            let pr_total = get(&queued, class, Scope::Pr).max(get(&floors, class, Scope::Pr));
            coverage.credit_count(class, Scope::Main, main_total);
            coverage.credit_pr_count(class, from_pr_pending, pr_total);
            (main_need, pr_total.saturating_sub(pending_pr_left))
        };

        need.insert((Scope::Deploy, class), deploy_need);
        need.insert((Scope::Main, class), main_need);
        need.insert((Scope::Pr, class), pr_need);
    }

    (need, promote, queued, coverage)
}

/// Queued demand runners still have to be minted for: the queue less what
/// pending, spare pull-request and standby deploy runners already cover, by
/// the same accounting as a full pass, counting `granted` (grants this pass
/// has already made, such as deploy's) as pending runners too.
pub(crate) fn uncovered_demand(input: &AllocatorInput, granted: &[ActiveLease]) -> Vec<Demand> {
    let mut input = input.clone();
    input.leases.extend(granted.iter().cloned());
    let free = free_by_drone(
        &input.drones,
        &input.leases,
        &input.classes,
        input.admission,
    );
    let (need, _, queued, _) = runner_need(&input, &free);
    need.into_iter()
        .filter_map(|((scope, class), n)| {
            let count = n.min(queued.get(&(class, scope)).copied().unwrap_or(0));
            (count > 0).then_some(Demand {
                class,
                scope,
                count,
            })
        })
        .collect()
}

fn uncovered_counts(need: ScopeClassCounts, queued: &Counts) -> Counts {
    need.into_iter()
        .filter_map(|((scope, class), n)| {
            let count = n.min(queued.get(&(class, scope)).copied().unwrap_or(0));
            (count > 0).then_some(((class, scope), count))
        })
        .collect()
}

fn allocate_inner(
    input: &AllocatorInput,
    inherited: &[Reservation],
    backlog: Option<&[Demand]>,
    scope: Option<Scope>,
    candidate_drone_ids: Option<&BTreeSet<String>>,
    probe: Option<(&[Demand], &[Grant])>,
) -> (Allocation, Vec<usize>) {
    let mut free = free_by_drone(
        &input.drones,
        &input.leases,
        &input.classes,
        input.admission,
    );
    if let Some(candidate_drone_ids) = candidate_drone_ids {
        free.retain(|id, _| candidate_drone_ids.contains(*id));
    }

    // Floors affect the real queue's holds, never the single sampled job.
    let (mut need, mut promote, queued, coverage) = if probe.is_some() {
        runner_need_with_demand(input, &input.demand, &[], &free)
    } else {
        runner_need(input, &free)
    };
    let (remaining, credited) = coverage.into_parts();
    let mut fit = FitLadders::new(remaining);
    let get = |m: &Counts, c, s| m.get(&(c, s)).copied().unwrap_or(0);
    let mut initial_need = need.clone();
    let pressure_backlog = if let Some((queue_demand, prior)) = probe {
        let (backlog_need, _, backlog_queued, _) =
            runner_need_with_demand(input, queue_demand, &input.warm_floors, &free);
        let mut remaining = uncovered_counts(backlog_need, &backlog_queued);
        // These are same-pass grants, not pending runners: charge the exact
        // resources and reduce only their own key after pending coverage.
        for grant in prior {
            let key = (grant.class, grant.scope);
            if let Some(f) = free.get_mut(grant.drone_id.as_str()) {
                f.take(grant.mem_mib, grant.vcpu);
                f.charge_disk(grant.class);
                *f.granted.entry(key).or_default() += 1;
            }
            if let Some(n) = remaining.get_mut(&key) {
                *n = n.saturating_sub(1);
            }
        }
        Some(remaining)
    } else {
        backlog.map(|demand| sum_counts(demand.iter().map(|d| (d.class, d.scope, d.count))))
    };
    let waited = |class, scope, after: Option<u64>| {
        after.is_some_and(|after| {
            input
                .queue_ages
                .iter()
                .any(|a| a.class == class && a.scope == scope && a.oldest_age_secs >= after)
        })
    };
    let aged = |class, scope| waited(class, scope, input.starvation_after_secs);
    // Queued work this pass still has to place, for the larger hold: the
    // uncovered queue, and larger demand of other queues on these drones.
    let mut waiting: Counts = match &pressure_backlog {
        Some(backlog) => backlog.clone(),
        None => initial_need
            .iter()
            .map(|(&(scope, class), &n)| ((class, scope), n.min(get(&queued, class, scope))))
            .collect(),
    };
    for d in &input.larger_hold.elsewhere {
        let n = waiting.entry((d.class, d.scope)).or_default();
        *n = n.saturating_add(d.count);
    }
    let mut pressure: BTreeMap<Class, u16> = BTreeMap::new();
    let mut idle_by_class: Vec<ClassIdle> = Vec::new();
    for class in Class::ALL {
        let spec = &input.class_mint_spec(class);
        let mut shortfall = 0u32;
        let mut starving = false;
        for scope in Scope::ALL {
            let queued_here = get(pressure_backlog.as_ref().unwrap_or(&queued), class, scope);
            let uncovered = if pressure_backlog.is_some() {
                queued_here
            } else {
                queued_here.min(initial_need.get(&(scope, class)).copied().unwrap_or(0))
            };
            shortfall = shortfall.saturating_add(uncovered);
            starving |= queued_here > 0 && aged(class, scope);
        }
        let idle = class_idle(&free, class, spec, input.classes.spec(class).mem_mib);
        pressure.insert(class, demand_pressure(shortfall, idle, starving));
        idle_by_class.push(ClassIdle {
            class,
            idle_slots: idle,
        });
    }
    if let Some(scope) = scope {
        need.retain(|&(s, _), _| s == scope);
        initial_need.retain(|&(s, _), _| s == scope);
        if scope != Scope::Deploy {
            promote.clear();
        }
    }
    let mut out = Allocation {
        pressure: pressure
            .iter()
            .map(|(&class, &pressure)| ClassPressure { class, pressure })
            .collect(),
        idle: idle_by_class,
        admission: free
            .iter()
            .map(|(id, f)| DroneAdmission {
                drone_id: (*id).to_owned(),
                state: f.admission,
                cpu_psi_pm: f.drone.cpu_psi_pm,
                cpu_load_pm: f.drone.cpu_load_pm,
                mem_psi_pm: f.drone.live.mem_psi_pm,
            })
            .collect(),
        promote,
        ..Allocation::default()
    };
    let mut placed: ScopeClassCounts = BTreeMap::new();
    let mut reserved: BTreeMap<String, (Class, Scope)> = inherited
        .iter()
        .map(|r| (r.drone_id.clone(), (r.class, r.scope)))
        .collect();

    // Deploy keeps first claim. Its aged classes go longest unserved first
    // ([`deploy_rank`]), larger first on a tie: with larger first only, a
    // heavy deploy queue that never empties takes every slot that frees before
    // a medium deploy job is looked at, and the medium reservation is made
    // again each pass after heavy has refilled the room (2026-11-14:
    // medium-deploy queued 8 h behind platform-api publishes). Ordering by the
    // oldest job's age alone failed the same way once GitHub gave each new
    // heavy runner to a younger job (2026-11-22: light-deploy behind two heavy
    // builds queued since 21:45; formal: deploy_placement/Placement.MediumPlaced).
    // On shared hosts, reserve larger aged work across Main and PR before a
    // smaller grant or PR turn can refill its draining host. Main stays first
    // within a class, apart from its PR turn.
    // formal: begin deploy_placement/Placement.MediumPlaced
    let mut deploy_order: Vec<Class> = Class::ALL.into_iter().rev().collect();
    // Stable: equal ages (and every key that is not aged) keep larger first.
    deploy_order.sort_by_key(|&class| std::cmp::Reverse(deploy_rank(input, class)));
    // formal: end deploy_placement/Placement.MediumPlaced
    // Pull-request turns: aged PR demand of a class, and main's run of that
    // class since its last PR grant, carried through this pass.
    let pr_turns = |class| {
        get(&queued, class, Scope::Pr) > 0 && waited(class, Scope::Pr, input.pr_turn.after_secs)
    };
    let mut main_since_pr = input.pr_turn.main_grants_since_pr.clone();
    let placement_order = deploy_order
        .into_iter()
        .map(|class| (Scope::Deploy, class))
        .chain(
            Class::ALL
                .into_iter()
                .rev()
                .flat_map(|class| [(Scope::Main, class), (Scope::Pr, class)]),
        );
    for (scope, class) in placement_order {
        // Main shares its grants with aged PR demand of the same class, grant
        // by grant; see [`PrTurn`]. A turn respects larger reservations.
        let wanted = need.get(&(scope, class)).copied().unwrap_or(0);
        let eligible = wanted > 0 && get(&queued, class, scope) > 0 && aged(class, scope);
        let n = if scope == Scope::Main {
            let pr = (Scope::Pr, class);
            let pr_left = if pr_turns(class) {
                need.get(&pr).copied().unwrap_or(0)
            } else {
                0
            };
            let since = main_since_pr.entry(class).or_default();
            let (main, pr_n) = share_with_pr(
                if eligible { wanted } else { 0 },
                pr_left,
                input.pr_turn.between,
                since,
                |scope| {
                    place(
                        input,
                        &mut free,
                        &pressure,
                        &mut reserved,
                        &waiting,
                        &mut fit,
                        (scope, class),
                        1,
                        &mut out,
                    ) == 1
                },
            );
            *placed.entry(pr).or_default() += pr_n;
            *need.entry(pr).or_default() -= pr_n;
            main
        } else if eligible {
            place(
                input,
                &mut free,
                &pressure,
                &mut reserved,
                &waiting,
                &mut fit,
                (scope, class),
                wanted,
                &mut out,
            )
        } else {
            0
        };

        // Aged work that still cannot fit holds the host that can free up
        // soonest. Smaller grants may only use the existing safe backfill.
        if !eligible {
            continue;
        }
        *placed.entry((scope, class)).or_default() += n;
        need.insert((scope, class), 0);
        // A drone already held for a passed-over job of this key drains for it.
        if n < wanted && fit.held((class, scope)).is_none() {
            // Only a host something can drain from is worth holding: one with
            // leases of its own, or on a node pool where another drone has
            // some. Holding an idle host whose room is short for other reasons
            // (memory used outside borg) frees nothing and idles the whole
            // host (2026-11-16: wsl-desktop, 14 vCPU, held empty for heavy for
            // hours while 147 medium main jobs queued).
            let draining: BTreeSet<*const Cell<u64>> = free
                .values()
                .filter(|f| f.in_flight > 0)
                .filter_map(|f| f.pool.as_ref().map(Rc::as_ptr))
                .collect();
            let target = free
                .iter()
                .filter(|(id, f)| {
                    !reserved.contains_key(**id)
                        && (f.in_flight > 0
                            || f.pool
                                .as_ref()
                                .is_some_and(|p| draining.contains(&Rc::as_ptr(p))))
                        && f.could_host(class, scope, input)
                        // A drone at its cap for this class gets a slot back
                        // only when one of those leases ends, and that lease
                        // hands back its own room; holding the rest of the
                        // drone would only idle it.
                        && f.class_left(class) != Some(0)
                })
                .min_by_key(|(id, f)| {
                    // Equally busy hosts can have very different room left
                    // for light checks. Drain the one with less usable light
                    // capacity so the others can keep admitting them.
                    let light = Class::Light;
                    let light_scopes: Vec<Scope> = if class > light {
                        Scope::ALL
                            .into_iter()
                            .filter(|&s| {
                                get(&queued, light, s) > 0
                                    && f.candidate(input, light, s, None).score.is_some()
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let light_room = if light_scopes.is_empty() {
                        0
                    } else {
                        slots_in(
                            u128::from(f.mem_room()),
                            u128::from(f.vcpu),
                            f.leases_left.map(u128::from),
                            &f.drone.sized(&input.class_mint_spec(light)),
                        )
                        .min(u64::from(f.class_left(light).unwrap_or(u32::MAX)))
                        .min(u64::from(f.disk_slots(light)))
                    };
                    (f.in_flight, light_room, **id)
                })
                .map(|(id, _)| (*id).to_owned());
            if let Some(id) = target {
                if let Some(decision) = out.decisions.last_mut()
                    && decision.class == class
                    && decision.scope == scope
                    && decision.winner.is_none()
                {
                    decision.reservation = Some(id.clone());
                }
                reserved.insert(id.clone(), (class, scope));
                out.reserved_for.push(Reservation {
                    drone_id: id,
                    class,
                    scope,
                });
            }
        }
    }

    for scope in Scope::ALL {
        for class in Class::ALL.into_iter().rev() {
            let wanted = need.get(&(scope, class)).copied().unwrap_or(0);
            let n = if scope == Scope::Main && pr_turns(class) {
                let pr = (Scope::Pr, class);
                let since = main_since_pr.entry(class).or_default();
                let (main, pr_n) = share_with_pr(
                    wanted,
                    need.get(&pr).copied().unwrap_or(0),
                    input.pr_turn.between,
                    since,
                    |scope| {
                        place(
                            input,
                            &mut free,
                            &pressure,
                            &mut reserved,
                            &waiting,
                            &mut fit,
                            (scope, class),
                            1,
                            &mut out,
                        ) == 1
                    },
                );
                *placed.entry(pr).or_default() += pr_n;
                *need.entry(pr).or_default() -= pr_n;
                main
            } else {
                place(
                    input,
                    &mut free,
                    &pressure,
                    &mut reserved,
                    &waiting,
                    &mut fit,
                    (scope, class),
                    wanted,
                    &mut out,
                )
            };
            *placed.entry((scope, class)).or_default() += n;
        }
    }

    // Only real queued demand is reported as unmet, not unfilled floors.
    for scope in Scope::ALL {
        for class in Class::ALL.into_iter().rev() {
            let got = placed.get(&(scope, class)).copied().unwrap_or(0);
            let wanted = initial_need.get(&(scope, class)).copied().unwrap_or(0);
            let unmet = get(&queued, class, scope).min(wanted).saturating_sub(got);
            if unmet > 0 {
                out.unmet.push(Unmet {
                    class,
                    scope,
                    count: unmet,
                });
            }
        }
    }
    (out, credited)
}

mod disk;
pub(crate) use disk::{
    DiskLedger, SlotLimit, admissible_slots, disk_held_mib, next_start_disk_mib, slot_limit,
};
mod fit;
use fit::{FitLadders, PendingCoverage};
pub use fit::{FitSkip, FitStep, MintFit, MintFits, SKIP_BOUND_SECS};
mod job_fit;
pub use job_fit::{
    JobFitObservation, JobFitReport, JobFitRequest, JobFitStatus, JobFitUnknownReason,
    MAX_JOB_FIT_PROBES_PER_PASS, diagnose_job_fits,
};
pub(crate) use job_fit::{JobFitTurn, diagnose_job_fits_at_turn};

#[cfg(test)]
mod tests;
