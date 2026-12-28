//! Burst capacity: the rule that decides when the queen should add or remove
//! short-lived cloud drones, and what they have cost.
//!
//! Nothing here touches the network or the clock. `plan` reads what the
//! queen saw this pass (`Observed`) and the remembered timers
//! ([`BurstState`]) and returns [`Action`]s. The queen carries them out
//! (dry-run: it only logs them and applies them to a simulated fleet).
//!
//! The rules, all declared in the `burst` block of the queen config:
//!
//! * **Scale up** when the weighted count of jobs borg could not place (main
//!   jobs weigh more than pull-request jobs) stays at or above
//!   `scale_up.min_weighted_unmet` for `scale_up.sustained_secs`, counting
//!   classes in `scale_up.classes`. A class with more than `max_free_slots`
//!   free slots counts only the jobs those slots cannot take (the
//!   lowest-weight scope is absorbed first). A pass creates `step` drones,
//!   or one per ten times `min_weighted_unmet` of weight when that is more,
//!   up to `max_drones`. The window is not restarted by a create: while
//!   demand holds, the next pass after the new drones enroll may create
//!   more. Before 2026-11-27 every create restarted it, so with `step` 1 a
//!   fleet of six took an hour to rebuild after its drones reached their run
//!   limit together, while weight 704 waited. Nothing is created while a
//!   drone is still provisioning, at `max_drones`, or without budget
//!   headroom. A scope the pool's trust cannot take weighs 0: the single
//!   pool enrolls with shared trust, so deploy jobs never count for it.
//! * **Pools**: `pools` declares several kinds of drone (template, trust,
//!   caps, cost, extra runner labels). Each pool applies the rules above to
//!   its own classes and scopes, its own VMs (by name prefix) and its own
//!   `max_drones`; a class and scope belongs to at most one pool, so two
//!   pools never create for the same jobs. A job pinned to a pool's
//!   `extra_labels` counts for that pool only. `max_drones`, the budget, the
//!   allowance and the breaker are shared by all pools; dollars are each
//!   VM's hours at its own pool's rate. Without `pools` there is one pool,
//!   `default`, from the top-level fields.
//! * **Scale down** when no demand rule holds and a drone this queen created
//!   has held no lease for `scale_down.idle_secs`. It is drained first (it
//!   takes no new lease) and deleted on a later pass, and only when it holds
//!   no lease. A drone is never deleted with a lease, whatever else is true.
//! * **Replace a broken drone**: a drone whose heartbeats report a failing
//!   host invariant (any but `disk`) for `INVARIANT_REPLACE_SECS` while it
//!   holds no lease is drained, never undrained while it still fails, and
//!   deleted on a later pass; the scale-up rule then replaces it. The drone
//!   restarts Docker itself before then when the container network probe is
//!   what fails (`drone::invariants::DockerHeal`). Each such delete counts
//!   toward the pool's enrollment breaker, so drones that keep breaking stop
//!   being created.
//! * **Retire**: a drone within `retire_margin_secs` of its hard maximum run
//!   time is drained, so it does not take a job the cloud will cut short.
//!   Replacements follow the scale-up rule only: a drone is replaced while
//!   demand holds and not otherwise. A retiring drone no longer takes a place
//!   under `max_drones`, so its replacement is created while it finishes its
//!   leases, not after it is deleted; it cannot return to service, and the
//!   cloud ends it within `retire_margin_secs`. It still counts toward the
//!   budget and its headroom until it is deleted.
//! * **Budget**: drone-hours per UTC day and per UTC month. Creation needs
//!   headroom for `reserve_hours` of every drone, old and new. Once a budget
//!   is spent every drone is drained and deleted as it empties; leases already
//!   running finish (bounded by `lease_max_secs`), so overshoot is bounded by
//!   the jobs in flight, never by new work.
//! * **Pacing** (`pacing`, optional): a shared pool creates a drone only when
//!   the part of the day's dollars released so far covers it and every running
//!   drone for some hours, so the money lasts longer into the day. It never
//!   drains a drone and never raises a cap. See `burst/pacing.rs`.
//!
//! Spend is counted from the queen's own records as the time from creation to
//! deletion, capped at the maximum run time (the cloud deletes the VM then),
//! which is an upper bound: a VM deleted early is still counted until
//! the queen deletes its record. Drones created by hand are counted toward
//! `max_drones` but are never drained, deleted or billed here.
//!
//! With `dry_run` (the default) the queen only logs the actions and applies
//! them to a simulated fleet kept in memory. Live (`dry_run = false`, which
//! needs the `gce` credentials and bootstrap inputs), the queen enrolls the
//! drone, creates the VM through [`crate::gce`], drains by quarantining,
//! scrubs the bootstrap secrets from instance metadata once the drone
//! heartbeats, deletes the VM and its record, and persists the VM list in the
//! store so spend survives a restart. A zone whose create failed is skipped
//! by that pool for `ZONE_COOLDOWN_SECS` while another zone is available.
//! `gce.zone_policy` `ordered` always takes the first open zone in the list;
//! `spread` (the default) the one with the fewest of the pool's VMs.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use time::{OffsetDateTime, Time};

use crate::allocator::{ClassIdle, ScopeIdle, Unmet};
use crate::classes::{Class, Scope, Trust};

mod pacing;

const HOUR: f64 = 3600.0;
/// Decisions kept for `/status`.
const RECENT_DECISIONS: usize = 20;
/// Most burst drones across every pool. Each pool keeps its own cap of 10; the
/// total lets several pools run at their caps at once (shared 6, light 6,
/// deploy 3). The USD and drone-hour budgets still bound what they cost.
const MAX_TOTAL_DRONES: u32 = 20;
/// A simulated drone counts as enrolled this long after its simulated creation.
pub(super) const SIMULATED_PROVISION_SECS: i64 = 720;
/// After a failed create, prefer other zones for this long.
pub(crate) const ZONE_COOLDOWN_SECS: i64 = 900;
/// A burst drone whose host invariants have failed this long while it holds
/// no lease is drained and deleted, so a working drone replaces it under the
/// pool's cap. The drone tries a Docker restart first
/// (`drone::invariants::DOCKER_HEAL_AFTER`). On 2026-12-14
/// `gcp-shared-q1c90e65` reported `container_network` failing with 190 GB
/// and 16 vCPU free while heavy jobs queued, and nothing replaced it.
pub(crate) const INVARIANT_REPLACE_SECS: i64 = 600;
/// The `why` of a drain and delete for failing host invariants; the breaker
/// counts these deletes.
pub(crate) const INVARIANTS_FAILING: &str = "host invariants failing";

fn yes() -> bool {
    true
}
fn default_drone_prefix() -> String {
    "gcp-burst-".to_owned()
}
fn default_hourly_cost() -> f64 {
    1.20
}
fn default_step() -> u32 {
    1
}
fn default_reserve() -> f64 {
    2.0
}
fn default_retire_margin() -> i64 {
    1800
}
fn default_provision_grace() -> i64 {
    1500
}
fn default_vm_prefix() -> String {
    "borg-burst-".to_owned()
}
fn default_max_run() -> i64 {
    12 * 3600
}
fn default_api_base() -> String {
    "https://compute.googleapis.com/compute/v1".to_owned()
}
fn default_tailscale_api_base() -> String {
    crate::tskey::DEFAULT_API_BASE.to_owned()
}

/// Where a release build of borg is published; `{version}` is the running
/// build version (`0.1.0+<12 hex>`).
fn default_release_binary_url() -> String {
    "https://github.com/dx-corp/borg/releases/download/v{version}/borg-linux-x64-musl".to_owned()
}

fn default_tailscale_tag() -> String {
    "tag:borg-drone".to_owned()
}
/// Owner caps a burst drone lends, sized for c2d-highcpu-56 (56 vCPU, 112 GiB).
fn default_drone_max_vcpu() -> u32 {
    52
}
fn default_drone_max_mem_mib() -> u64 {
    104_448
}
fn default_breaker_failures() -> u32 {
    2
}
/// One hour between automatic probes of a tripped breaker.
fn default_breaker_retry_secs() -> i64 {
    3600
}

/// The `burst` block of the queen config. Off unless `enabled`; dry-run unless
/// `dry_run` is set to false.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BurstSettings {
    #[serde(default)]
    pub enabled: bool,
    /// Decide and log, but create and delete nothing.
    #[serde(default = "yes")]
    pub(super) dry_run: bool,
    /// Most burst drones at once, counting ones created by hand. With
    /// `pools`, the cap across every pool; each pool also has its own.
    pub max_drones: u32,
    /// Keep room for one deploy-only drone under the global cap and the
    /// launch headroom budgets until a deploy-only drone counts toward the cap.
    #[serde(default)]
    reserve_deploy_slot: bool,
    /// Name prefix of burst drones in the queen. Must be in
    /// `drone_expiry.burst_prefixes` so a dead drone's record goes away.
    /// Default `gcp-burst-`; absent when `pools` is set.
    #[serde(default)]
    pub(super) drone_prefix: Option<String>,
    /// Dollars per drone-hour, for the estimated USD budget and the view.
    /// Default 1.20; absent when `pools` is set.
    #[serde(default)]
    hourly_cost_usd: Option<f64>,
    pub budget: BudgetSettings,
    /// Spread the day's dollars over the UTC budget day (`burst/pacing.rs`).
    /// Absent: first come, first served up to the caps.
    #[serde(default)]
    pacing: Option<pacing::PacingSettings>,
    /// The most the control API may set `max_drones` and the drone-hour
    /// budgets to (see [`crate::control`]). Absent: the configured values.
    #[serde(default)]
    ceilings: Option<crate::control::Ceilings>,
    /// Consecutive burst VMs that may fail to enroll before the circuit
    /// breaker pauses creates in that pool (see [`Breaker`]).
    #[serde(default = "default_breaker_failures")]
    pub(crate) breaker_failures: u32,
    /// Seconds a tripped breaker waits before it lets one probe VM through
    /// (see [`Breaker::probe_due`]). A probe that enrolls closes the breaker;
    /// one that does not restarts the wait.
    #[serde(default = "default_breaker_retry_secs")]
    pub(crate) breaker_retry_secs: i64,
    /// The single pool's scale-up rule. Absent when `pools` is set.
    #[serde(default)]
    scale_up: Option<ScaleUpSettings>,
    scale_down: ScaleDownSettings,
    pub(super) gce: GceSettings,
    /// Several kinds of burst drone, each planned on its own demand (see
    /// [`PoolSettings`]). Absent: one pool, from `drone_prefix`,
    /// `hourly_cost_usd`, `scale_up` and the `gce` block, with shared trust.
    #[serde(default)]
    pools: Option<Vec<PoolSettings>>,
    /// The founder's approval to create Compute Engine drones, with its end.
    /// Absent (the default) or expired, the queen creates no VM even with
    /// `enabled` set, and logs each refusal. Only the config file sets it; the
    /// control API cannot.
    #[serde(default)]
    pub(super) allowance: Option<Allowance>,
}

/// A founder-approved, expiring permission to create burst VMs (founder,
/// 2026-11-21: "you also need to stop them from getting auto-created").
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allowance {
    /// Who approved it: the founder's handle.
    pub(super) approved_by: String,
    /// The founder's words or a link to them.
    pub(super) approval: String,
    /// RFC 3339 UTC end, such as `2026-11-22T03:00:00Z`.
    pub(super) expires_at: String,
}

/// Seconds since the epoch of an RFC 3339 time such as
/// `2026-11-22T03:00:00Z`, or `None` if it does not parse.
fn rfc3339_unix(at: &str) -> Option<i64> {
    OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339)
        .ok()
        .map(OffsetDateTime::unix_timestamp)
}

/// `at` (seconds since the epoch) as RFC 3339 UTC, or `-` when out of range.
pub(crate) fn utc_text(at: i64) -> String {
    OffsetDateTime::from_unix_timestamp(at)
        .ok()
        .and_then(|t| {
            t.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_else(|| "-".to_owned())
}

impl Allowance {
    fn expires_unix(&self) -> Option<i64> {
        rfc3339_unix(&self.expires_at)
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetSettings {
    pub drone_hours_per_day: f64,
    pub drone_hours_per_month: f64,
    /// Optional additional ceilings on estimated all-in dollar spend.
    /// These are estimates, not cloud billing quotas; both must be supplied together.
    #[serde(default)]
    max_estimated_usd_per_day: Option<f64>,
    #[serde(default)]
    max_estimated_usd_per_month: Option<f64>,
    /// Headroom required per drone, old and new, before creating one.
    #[serde(default = "default_reserve")]
    reserve_hours: f64,
    /// Dollars of `max_estimated_usd_per_day` only deploy-only pools may
    /// spend. Shared pools stop at the cap less this, so CI cannot spend the
    /// day's budget and drain the drone a production publish is waiting for.
    /// On 2026-12-09 shared pools spent the day by 08:51Z and the
    /// platform-api publish queued for 6 h 11 min. It moves the line inside
    /// the cap and never raises it. Needs `max_estimated_usd_per_day`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) deploy_reserve_usd_per_day: Option<f64>,
    /// Founder-approved raises that expire independently. A legacy single
    /// object is accepted as a one-entry list; see [`BudgetSettings::at`].
    #[serde(default, deserialize_with = "deserialize_temporary_budgets")]
    pub(super) temporary: Vec<TemporaryBudget>,
    /// Legacy field retained for existing configs. New raises belong in
    /// `temporary`; values from either field are combined by maximum.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) temporary_overrides: Vec<TemporaryBudget>,
}

/// `burst.budget.temporary`: any subset of the budget's values, in force
/// until this entry's `expires_at`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TemporaryBudget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drone_hours_per_day: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drone_hours_per_month: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_estimated_usd_per_day: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_estimated_usd_per_month: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reserve_hours: Option<f64>,
    /// Raises the global `burst.max_drones` cap while it lasts; each pool's
    /// own `max_drones` still binds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_drones: Option<u32>,
    /// Raises named pools' own `max_drones` while it lasts, so a raise that
    /// needs more of one kind of drone can end independently. Every name
    /// must be a configured pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pool_max_drones: Option<BTreeMap<String, u32>>,
    /// RFC 3339 UTC end, such as `2026-12-08T07:30:00Z`.
    pub(super) expires_at: String,
    /// Who approved it: the founder's handle.
    pub(super) approved_by: String,
    /// Why, in the founder's words or a link to them.
    pub(super) reason: String,
}

impl TemporaryBudget {
    fn expires_unix(&self) -> Option<i64> {
        rfc3339_unix(&self.expires_at)
    }

    fn problem(&self) -> Option<&'static str> {
        let positive = |value: f64| value.is_finite() && value > 0.0;
        if self
            .drone_hours_per_day
            .is_some_and(|value| !positive(value))
            || self
                .drone_hours_per_month
                .is_some_and(|value| !positive(value))
        {
            return Some("drone-hour values must be finite and positive");
        }
        if self
            .max_estimated_usd_per_day
            .is_some_and(|value| !positive(value))
            || self
                .max_estimated_usd_per_month
                .is_some_and(|value| !positive(value))
        {
            return Some("estimated USD values must be finite and positive");
        }
        if self
            .reserve_hours
            .is_some_and(|value| !value.is_finite() || value < 0.0)
        {
            return Some("reserve_hours must be finite and nonnegative");
        }
        None
    }

    fn sets_nothing(&self) -> bool {
        self.drone_hours_per_day.is_none()
            && self.drone_hours_per_month.is_none()
            && self.max_estimated_usd_per_day.is_none()
            && self.max_estimated_usd_per_month.is_none()
            && self.reserve_hours.is_none()
            && self.max_drones.is_none()
            && self.pool_max_drones.as_ref().is_none_or(BTreeMap::is_empty)
    }

    /// `base` with the highest value from this raise applied per field.
    fn applied_to(&self, base: &BudgetSettings) -> BudgetSettings {
        BudgetSettings {
            drone_hours_per_day: self
                .drone_hours_per_day
                .map_or(base.drone_hours_per_day, |raise| {
                    base.drone_hours_per_day.max(raise)
                }),
            drone_hours_per_month: self
                .drone_hours_per_month
                .map_or(base.drone_hours_per_month, |raise| {
                    base.drone_hours_per_month.max(raise)
                }),
            max_estimated_usd_per_day: max_optional_f64(
                base.max_estimated_usd_per_day,
                self.max_estimated_usd_per_day,
            ),
            max_estimated_usd_per_month: max_optional_f64(
                base.max_estimated_usd_per_month,
                self.max_estimated_usd_per_month,
            ),
            reserve_hours: self
                .reserve_hours
                .map_or(base.reserve_hours, |raise| base.reserve_hours.max(raise)),
            deploy_reserve_usd_per_day: base.deploy_reserve_usd_per_day,
            temporary: Vec::new(),
            temporary_overrides: Vec::new(),
        }
    }
}

fn deserialize_temporary_budgets<'de, D>(deserializer: D) -> Result<Vec<TemporaryBudget>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Input {
        Single(TemporaryBudget),
        Multiple(Vec<TemporaryBudget>),
        Null(()),
    }

    match Input::deserialize(deserializer)? {
        Input::Single(raise) => Ok(vec![raise]),
        Input::Multiple(raises) => Ok(raises),
        Input::Null(_) => Ok(Vec::new()),
    }
}

fn max_optional_f64(base: Option<f64>, raise: Option<f64>) -> Option<f64> {
    match (base, raise) {
        (Some(base), Some(raise)) => Some(base.max(raise)),
        (Some(base), None) => Some(base),
        (None, Some(raise)) => Some(raise),
        (None, None) => None,
    }
}

impl BudgetSettings {
    /// The budget in force at `now`: the highest value per field from the
    /// base and every unexpired raise. Expired raises stop applying on this
    /// pass.
    pub(super) fn at(&self, now: i64) -> BudgetSettings {
        let active_temporary: Vec<_> = self
            .temporary
            .iter()
            .filter(|raise| raise.expires_unix().is_some_and(|end| now < end))
            .cloned()
            .collect();
        let active_overrides: Vec<_> = self
            .temporary_overrides
            .iter()
            .filter(|raise| raise.expires_unix().is_some_and(|end| now < end))
            .cloned()
            .collect();
        let mut effective = self.clone();
        effective.temporary.clear();
        effective.temporary_overrides.clear();
        for raise in active_temporary.iter().chain(active_overrides.iter()) {
            effective = raise.applied_to(&effective);
        }
        BudgetSettings {
            temporary: active_temporary,
            temporary_overrides: active_overrides,
            ..effective
        }
    }

    /// Why this budget's values are invalid, if they are.
    fn problem(&self) -> Option<&'static str> {
        let positive = |v: f64| v.is_finite() && v > 0.0;
        let hours_ok = positive(self.drone_hours_per_day)
            && positive(self.drone_hours_per_month)
            && self.drone_hours_per_day <= self.drone_hours_per_month
            && self.reserve_hours.is_finite()
            && self.reserve_hours >= 0.0;
        if !hours_ok {
            return Some(
                "needs 0 < drone_hours_per_day <= drone_hours_per_month and reserve_hours >= 0",
            );
        }
        match (
            self.max_estimated_usd_per_day,
            self.max_estimated_usd_per_month,
        ) {
            (None, None) => {}
            (Some(day), Some(month)) if positive(day) && positive(month) && day <= month => {}
            _ => return Some("needs both positive estimated USD limits, day <= month, or neither"),
        }
        match (
            self.deploy_reserve_usd_per_day,
            self.max_estimated_usd_per_day,
        ) {
            (None, _) => None,
            (Some(reserve), Some(day)) if positive(reserve) && reserve < day => None,
            _ => Some(
                "deploy_reserve_usd_per_day needs max_estimated_usd_per_day and 0 < reserve < it",
            ),
        }
    }

    /// The day's dollar cap for a pool: deploy-only pools get all of it,
    /// shared pools all of it less `deploy_reserve_usd_per_day`.
    fn usd_per_day_for(&self, trust: Trust) -> Option<f64> {
        self.max_estimated_usd_per_day.map(|cap| match trust {
            Trust::DeployOnly => cap,
            _ => cap - self.deploy_reserve_usd_per_day.unwrap_or(0.0),
        })
    }
}

/// Weight of one unmet job by scope. A scope the pool's drones cannot take
/// (see [`Trust::admits`]) must weigh 0: the single pool enrolls with shared
/// trust, so its deploy weight is always 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeWeights {
    #[serde(default)]
    deploy: u32,
    main: u32,
    pr: u32,
}

impl ScopeWeights {
    fn of(self, scope: Scope) -> u32 {
        match scope {
            Scope::Deploy => self.deploy,
            Scope::Main => self.main,
            Scope::Pr => self.pr,
        }
    }
}

/// One kind of burst drone: its own template, names, trust, caps, cost and
/// scale-up rule. Each pool plans on its own unmet demand and its own VMs;
/// the budget, ceilings, allowance and breaker are shared by every pool.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSettings {
    /// Lowercase, dashes allowed; the `borg-burst-pool` label of its VMs.
    name: String,
    vm_prefix: String,
    /// Must be covered by `drone_expiry.burst_prefixes`.
    drone_prefix: String,
    instance_template: String,
    /// The template's machine type, for log lines only.
    machine_type: String,
    max_drones: u32,
    hourly_cost_usd: f64,
    /// The trust its drones enroll with (`borg drone install --trust`).
    trust: Trust,
    scale_up: ScaleUpSettings,
    /// Default: `gce.zones`.
    #[serde(default)]
    zones: Option<Vec<String>>,
    /// Default: `gce.drone_max_vcpu` and `gce.drone_max_mem_mib`.
    #[serde(default)]
    drone_max_vcpu: Option<u32>,
    #[serde(default)]
    drone_max_mem_mib: Option<u64>,
    /// Runner labels its drones enroll with (`--extra-label`). A queued job
    /// asking for them is pinned to drones carrying them, and its unmet
    /// demand counts for this pool only.
    #[serde(default)]
    extra_labels: Vec<String>,
    /// Dollars of the shared line (the day's cap less
    /// `deploy_reserve_usd_per_day`) kept for this pool: every other shared
    /// pool stops that much sooner, less what this pool has already spent
    /// today, so the reserve is a floor for this pool and never idles money it
    /// used. Once this pool has spent its reserve, the others still stop early
    /// by what this pool's running drones cost to the end of the UTC day (at
    /// most the reserve), so a busy day's cheap drones are not drained with
    /// the expensive ones when the line is reached. On 2026-12-10 the shared
    /// pool's n2d-highmem-32 drones spent the line by 20:30Z and the light
    /// pool was drained with them, so every pull request's light gate
    /// (`pr-gates` `scope`, `rust-compile` `route`) queued until the next UTC
    /// day; on 2026-12-14 it happened again at 22:51Z after the light pool had
    /// spent its 40 USD reserve early in the day. It moves a line inside the cap and never
    /// raises it. Shared trust only; needs `max_estimated_usd_per_day`.
    #[serde(default)]
    reserve_usd_per_day: Option<f64>,
}

/// The single pool's name, when the config has no `pools`.
pub(crate) const DEFAULT_POOL: &str = "default";

/// A pool with every default resolved: what the rule and the create path use.
#[derive(Debug, Clone, PartialEq)]
pub struct Pool {
    pub(crate) name: String,
    pub(crate) drone_prefix: String,
    pub(crate) vm_prefix: String,
    pub(crate) instance_template: Option<String>,
    pub(crate) machine_type: String,
    pub(crate) max_drones: u32,
    pub(crate) hourly_cost_usd: f64,
    pub(crate) trust: Trust,
    scale_up: ScaleUpSettings,
    pub(crate) zones: Vec<String>,
    pub(crate) drone_max_vcpu: u32,
    pub(crate) drone_max_mem_mib: u64,
    pub(crate) extra_labels: Vec<String>,
    /// See [`PoolSettings::reserve_usd_per_day`]; 0 when unset.
    pub(crate) reserve_usd_per_day: f64,
}

impl Pool {
    pub(crate) fn owns(&self, drone: &str) -> bool {
        drone.starts_with(&self.drone_prefix)
    }
}

/// The pool whose drone prefix `drone` has. Prefixes never nest (checked at
/// load), so at most one does.
pub(crate) fn pool_of<'a>(pools: &'a [Pool], drone: &str) -> Option<(usize, &'a Pool)> {
    pools.iter().enumerate().find(|(_, p)| p.owns(drone))
}

/// How a pool picks a zone for a new VM.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ZonePolicy {
    /// The zone with the fewest of the pool's live VMs; ties to the first.
    #[default]
    Spread,
    /// The first listed zone; a later one only while every earlier one cools
    /// down after a failed create (a stockout).
    Ordered,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleUpSettings {
    /// Classes whose unmet jobs count.
    classes: Vec<Class>,
    weights: ScopeWeights,
    min_weighted_unmet: u32,
    sustained_secs: i64,
    /// A class with more free slots than this has no unmet demand to serve.
    #[serde(default)]
    max_free_slots: u32,
    /// Fewest drones a pass creates once demand is sustained. Heavier demand
    /// creates one per ten times `min_weighted_unmet` of weight when that is
    /// more (`drones_for`); `max_drones` and the budget bound both.
    #[serde(default = "default_step")]
    step: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleDownSettings {
    idle_secs: i64,
    /// Drain a drone this long before its maximum run time.
    #[serde(default = "default_retire_margin")]
    retire_margin_secs: i64,
    /// A created drone that has not enrolled by then is deleted.
    #[serde(default = "default_provision_grace")]
    provision_grace_secs: i64,
}

/// Where and how burst VMs are made. The placement and lifetime fields apply
/// to the simulation too; the credential and bootstrap fields are required
/// only when `dry_run` is false.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GceSettings {
    pub project: String,
    pub(crate) network: String,
    pub(crate) subnet: String,
    pub zones: Vec<String>,
    /// `spread` (default) or `ordered`; see [`ZonePolicy`].
    #[serde(default)]
    pub(crate) zone_policy: ZonePolicy,
    /// The single pool's machine type, for logs. Absent when `pools` is set.
    #[serde(default)]
    pub machine_type: String,
    /// Instance names; the queen's service account is allowed only these.
    /// Default `borg-burst-`; absent when `pools` is set.
    #[serde(default)]
    vm_prefix: Option<String>,
    /// Accepted only as `false`, for configs written before Spot was banned:
    /// burst VMs are always STANDARD (founder, 2026-11-18: Spot drones cost
    /// more in egress than they saved). `true` fails validation.
    #[serde(default)]
    pub(crate) spot: bool,
    /// Hard lifetime; the cloud deletes the VM then.
    #[serde(default = "default_max_run")]
    pub(crate) max_run_secs: i64,
    /// Accepted and ignored, for configs written before burst VMs came from
    /// an instance template: the template decides the disk and the image.
    #[serde(default, rename = "boot_disk_gb")]
    _boot_disk_gb: serde::de::IgnoredAny,
    #[serde(default, rename = "boot_disk_type")]
    _boot_disk_type: serde::de::IgnoredAny,
    #[serde(default, rename = "image_family")]
    _image_family: serde::de::IgnoredAny,
    #[serde(default, rename = "image_project")]
    _image_project: serde::de::IgnoredAny,
    /// Service-account key file (JSON) the queen creates and deletes VMs
    /// with. Required unless `dry_run`.
    #[serde(default)]
    pub credentials_path: Option<PathBuf>,
    /// Compute API base; tests point it at a fake.
    #[serde(default = "default_api_base")]
    pub api_base: String,
    /// Bootstrap download URL; also the drone endpoint when `queen_urls` is empty.
    /// Required unless `dry_run`.
    #[serde(default)]
    pub(crate) queen_url: Option<String>,
    /// Complete ordered drone endpoint list; empty uses `queen_url` alone.
    #[serde(default)]
    pub(crate) queen_urls: Vec<String>,
    /// Accepted and ignored, for configs written before per-VM keys: the
    /// queen never puts a reusable tailnet key in a VM's metadata.
    #[serde(default, rename = "tailscale_authkey_path")]
    _tailscale_authkey_path: serde::de::IgnoredAny,
    /// JSON file on the queen with the tailnet OAuth client
    /// (`{"client_id", "client_secret"}`). For every burst VM the queen mints
    /// a single-use, one-hour, non-ephemeral key for `tailscale_tag` with it
    /// ([`crate::tskey`]), and deletes the VM's tailnet device when it deletes
    /// the VM. Required unless `dry_run`.
    #[serde(default)]
    pub tailscale_oauth_path: Option<PathBuf>,
    /// Tailscale API base; tests point it at a fake.
    #[serde(default = "default_tailscale_api_base")]
    pub tailscale_api_base: String,
    #[serde(default = "default_tailscale_tag")]
    pub(crate) tailscale_tag: String,
    /// File on the queen served to drones as their toolchain installer
    /// (iac `install-owned-runner-toolchain.sh`). Required unless `dry_run`.
    #[serde(default)]
    pub toolchain_script_path: Option<PathBuf>,
    /// The queen's own build as a published release asset, `{version}` filled
    /// with its build version. A burst VM downloads it from there first,
    /// checked against the queen binary's SHA-256, and from the queen only if
    /// that fails: the queen's tailnet path served the 24 MB binary at ~30 KB/s
    /// (12/08), most of a 13-16 minute boot. Empty disables it.
    #[serde(default = "default_release_binary_url")]
    pub(crate) release_binary_url: String,
    /// Owner caps passed to `borg drone install` on the VM.
    #[serde(default = "default_drone_max_vcpu")]
    pub(crate) drone_max_vcpu: u32,
    #[serde(default = "default_drone_max_mem_mib")]
    pub(crate) drone_max_mem_mib: u64,
    /// The instance template every burst VM is created from
    /// (`projects/<project>/global/instanceTemplates/<name>`, or its full
    /// URL): the CI host template, which fixes provisioning, region, network,
    /// image, disk and labels. The queen adds only the VM name, its own
    /// labels and the bootstrap metadata. `network`, `subnet` and
    /// `machine_type` are still required, for configs and log lines written
    /// before the template, but no VM is shaped by them. Live burst creates
    /// nothing without a template.
    #[serde(default)]
    pub instance_template: Option<String>,
}

/// The only region burst VMs may run in: Artifact Registry, the sccache
/// bucket and GKE are in us-central1, so a drone elsewhere pays cross-region
/// transfer on every image and cache pull.
pub(crate) const DATA_REGION: &str = "us-central1";

/// `<region>-<letter>`, e.g. `us-central1-a`, returning the region.
fn zone_region(zone: &str) -> Option<&str> {
    let (region, letter) = zone.rsplit_once('-')?;
    let ok = letter.len() == 1
        && letter.bytes().all(|b| b.is_ascii_lowercase())
        && region.contains('-')
        && dns_label(region);
    ok.then_some(region)
}

fn dns_label(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// At least one zone, every one in [`DATA_REGION`].
fn check_zones(key: &str, zones: &[String]) -> Result<(), String> {
    if zones.is_empty() || zones.iter().any(|z| !dns_label(z)) {
        return Err(format!("burst: {key} must name at least one zone"));
    }
    if zones.iter().any(|z| zone_region(z) != Some(DATA_REGION)) {
        return Err(format!(
            "burst: {key} must all be {DATA_REGION} zones (<region>-<letter>), where the registry and caches are"
        ));
    }
    Ok(())
}

/// Pools never share a name, a prefix (or one nesting in another, which
/// would make a drone's pool ambiguous), or a class and scope they scale up
/// for: two pools counting the same unmet jobs would both create a drone.
fn check_pools_apart(pools: &[Pool]) -> Result<(), String> {
    let nests = |a: &str, b: &str| a.starts_with(b) || b.starts_with(a);
    for (i, a) in pools.iter().enumerate() {
        for b in &pools[i + 1..] {
            if a.name == b.name {
                return Err(format!("burst: two pools are named {:?}", a.name));
            }
            if nests(&a.drone_prefix, &b.drone_prefix) || nests(&a.vm_prefix, &b.vm_prefix) {
                return Err(format!(
                    "burst: pools {:?} and {:?} have overlapping drone_prefix or vm_prefix",
                    a.name, b.name
                ));
            }
            for class in &a.scale_up.classes {
                if !b.scale_up.classes.contains(class) {
                    continue;
                }
                if let Some(scope) = Scope::ALL
                    .into_iter()
                    .find(|s| a.scale_up.weights.of(*s) > 0 && b.scale_up.weights.of(*s) > 0)
                {
                    return Err(format!(
                        "burst: pools {:?} and {:?} both scale up for {} {scope:?} jobs; each class and scope belongs to one pool",
                        a.name,
                        b.name,
                        class.as_str()
                    ));
                }
            }
        }
    }
    Ok(())
}

impl BurstSettings {
    // formal: begin burst_allowance/check_allowance.create_refusal
    /// Why no VM may be created at `now`, or `None` under an unexpired,
    /// founder-approved allowance.
    pub(super) fn create_refusal(&self, now: i64) -> Option<String> {
        let Some(a) = &self.allowance else {
            return Some("no founder-approved burst allowance is recorded".to_owned());
        };
        match a.expires_unix() {
            Some(end) if now < end => None,
            Some(_) => Some(format!("the burst allowance expired at {}", a.expires_at)),
            None => Some(format!(
                "the burst allowance end {:?} is not RFC 3339",
                a.expires_at
            )),
        }
    }
    // formal: end burst_allowance/check_allowance.create_refusal

    /// [`Self::create_refusal`] at the wall clock, never earlier than `now`
    /// (the tick's start). The create site asks again right before the
    /// insert: minting the join key, reading the template and enrolling take
    /// time, and an allowance can end meanwhile.
    pub(super) fn create_refusal_on_wall_clock(&self, now: i64) -> Option<String> {
        self.create_refusal(OffsetDateTime::now_utc().unix_timestamp().max(now))
    }

    pub(super) fn validate(&self) -> Result<(), String> {
        let bad = |m: &str| Err(format!("burst: {m}"));
        if let Some(a) = &self.allowance {
            if a.approved_by.trim().is_empty() || a.approval.trim().is_empty() {
                return bad("allowance needs approved_by and approval");
            }
            if a.expires_unix().is_none() {
                return bad("allowance.expires_at must be an RFC 3339 time");
            }
        }
        let (b, down, gce) = (&self.budget, &self.scale_down, &self.gce);
        if !(1..=MAX_TOTAL_DRONES).contains(&self.max_drones) {
            return bad("max_drones must be between 1 and 20");
        }
        match &self.pools {
            None => {
                if self.scale_up.is_none() {
                    return bad("scale_up is required unless pools is set");
                }
            }
            Some(pools) => {
                if pools.is_empty() {
                    return bad("pools must name at least one pool");
                }
                if self.drone_prefix.is_some()
                    || self.hourly_cost_usd.is_some()
                    || self.scale_up.is_some()
                    || gce.vm_prefix.is_some()
                    || gce.instance_template.is_some()
                    || !gce.machine_type.is_empty()
                {
                    return bad(
                        "with pools, drone_prefix, hourly_cost_usd, scale_up, gce.vm_prefix, gce.instance_template and gce.machine_type are set per pool, not at the top",
                    );
                }
            }
        }
        if self
            .hourly_cost_usd
            .is_some_and(|v| !v.is_finite() || v <= 0.0)
        {
            return bad("hourly_cost_usd must be positive");
        }
        if let Some(why) = b.problem() {
            return bad(&format!("budget {why}"));
        }
        if let Some(pacing) = &self.pacing {
            if let Some(why) = pacing.problem() {
                return bad(&format!("pacing {why}"));
            }
            if b.max_estimated_usd_per_day.is_none() {
                return bad("pacing needs budget.max_estimated_usd_per_day");
            }
        }
        let ceilings = self.ceilings();
        let mut by_expiry = BTreeMap::new();
        for (index, t) in b
            .temporary
            .iter()
            .chain(b.temporary_overrides.iter())
            .enumerate()
        {
            let path = if index < b.temporary.len() {
                format!("budget.temporary[{index}]")
            } else {
                format!("budget.temporary_overrides[{}]", index - b.temporary.len())
            };
            if t.approved_by.trim().is_empty() || t.reason.trim().is_empty() {
                return bad(&format!("{path} needs approved_by and reason"));
            }
            let Some(expiry) = t.expires_unix() else {
                return bad(&format!("{path}.expires_at must be an RFC 3339 time"));
            };
            if t.max_drones
                .is_some_and(|m| !(1..=MAX_TOTAL_DRONES).contains(&m))
            {
                return bad(&format!("{path}.max_drones must be between 1 and 20"));
            }
            for (name, &m) in t.pool_max_drones.iter().flatten() {
                if !self.pools.iter().flatten().any(|p| &p.name == name) {
                    return bad(&format!(
                        "{path}.pool_max_drones names {name:?}, which is not a configured pool"
                    ));
                }
                if !(1..=10).contains(&m) {
                    return bad(&format!(
                        "{path}.pool_max_drones[{name}] must be between 1 and 10"
                    ));
                }
            }
            if t.sets_nothing() {
                return bad(&format!("{path} must set at least one budget value"));
            }
            if let Some(why) = t.problem() {
                return bad(&format!("{path} {why}"));
            }
            let applied = t.applied_to(b);
            let max_drones = t
                .max_drones
                .map_or(self.max_drones, |raise| self.max_drones.max(raise));
            if max_drones > ceilings.max_drones
                || applied.drone_hours_per_day > ceilings.drone_hours_per_day
                || applied.drone_hours_per_month > ceilings.drone_hours_per_month
            {
                return bad(&format!("{path} must stay within the configured ceilings"));
            }
            by_expiry.entry(expiry).or_insert_with(Vec::new).push(t);
        }
        // Walk time backwards. Raises with a common expiry disappear together.
        // Check each reachable budget, including the intervals after shorter
        // approvals expire, without requiring a shorter raise to work alone.
        let mut effective_budget = b.clone();
        for (expiry, group) in by_expiry.into_iter().rev() {
            for raise in group {
                effective_budget = raise.applied_to(&effective_budget);
            }
            if let Some(why) = effective_budget.problem() {
                return bad(&format!("budget before expiry {expiry} {why}"));
            }
        }
        if let Some(c) = &self.ceilings {
            let ok = (self.max_drones..=MAX_TOTAL_DRONES).contains(&c.max_drones)
                && c.drone_hours_per_day.is_finite()
                && c.drone_hours_per_day >= b.drone_hours_per_day
                && c.drone_hours_per_month.is_finite()
                && c.drone_hours_per_month >= b.drone_hours_per_month
                && c.drone_hours_per_day <= c.drone_hours_per_month;
            if !ok {
                return bad(
                    "ceilings must be at least the configured max_drones and budgets, max_drones at most 20, day <= month",
                );
            }
        }
        if self.breaker_failures == 0 {
            return bad("breaker_failures must be at least 1");
        }
        if self.breaker_retry_secs < 60 {
            return bad("breaker_retry_secs must be at least 60");
        }
        if down.idle_secs <= 0 || down.retire_margin_secs < 0 || down.provision_grace_secs <= 0 {
            return bad("scale_down needs positive idle_secs and provision_grace_secs");
        }
        check_zones("gce.zones", &gce.zones)?;
        if gce.spot {
            return bad(
                "gce.spot is not supported: Spot VMs are banned (egress and cost, founder 2026-11-18); burst drones are STANDARD",
            );
        }
        for (name, v) in [
            ("project", &gce.project),
            ("network", &gce.network),
            ("subnet", &gce.subnet),
        ] {
            if v.is_empty() {
                return bad(&format!("gce.{name} is required"));
            }
        }
        if gce.max_run_secs <= down.retire_margin_secs + down.idle_secs {
            return bad("gce.max_run_secs must exceed retire_margin_secs plus idle_secs");
        }
        if !gce.tailscale_tag.starts_with("tag:") {
            return bad("gce.tailscale_tag looks like tag:name");
        }
        if gce.drone_max_vcpu == 0 || gce.drone_max_mem_mib == 0 {
            return bad("gce.drone_max_vcpu and gce.drone_max_mem_mib must be positive");
        }
        let pools = self.pools();
        for p in &pools {
            self.validate_pool(p)?;
        }
        check_pools_apart(&pools)?;
        self.check_pool_reserves(&pools)?;
        if self.reserve_deploy_slot && !pools.iter().any(|p| p.trust == Trust::DeployOnly) {
            return bad("reserve_deploy_slot needs a deploy-only pool");
        }
        if !self.dry_run {
            // The tailnet OAuth client is only used to mint a join key when a
            // VM is created; draining and deleting never need it, and a create
            // without it is refused (`tskey::mint_for_vm`). So a config whose
            // burst is off does not need it. Requiring it there wedged the
            // queen's self-update: every newer binary rejected the installed
            // config (burst off, no OAuth path) while the running binary
            // rejected the new config (a key it did not know), so neither
            // the binary nor the config could change.
            for (name, present) in [
                ("credentials_path", gce.credentials_path.is_some()),
                ("queen_url", gce.queen_url.is_some()),
                (
                    "tailscale_oauth_path",
                    gce.tailscale_oauth_path.is_some() || !self.enabled,
                ),
                ("toolchain_script_path", gce.toolchain_script_path.is_some()),
            ] {
                if !present {
                    return bad(&format!("gce.{name} is required when dry_run is false"));
                }
            }
            if !gce.queen_url.as_deref().is_some_and(valid_http_base_url) {
                return bad("gce.queen_url must be an http(s) URL");
            }
            if self.enabled && pools.iter().any(|p| p.instance_template.is_none()) {
                return bad(
                    "gce.instance_template is required to run burst live: burst VMs are created from the CI host template, never from settings in this file",
                );
            }
        }
        if gce
            .queen_url
            .as_deref()
            .is_some_and(|url| !valid_http_base_url(url))
            || gce.queen_urls.iter().any(|url| !valid_http_base_url(url))
        {
            return bad("gce.queen_url and gce.queen_urls must be absolute http(s) base URLs");
        }
        Ok(())
    }

    /// Pool dollar reserves: positive, on shared pools only, and together
    /// inside the shared line of the base budget and of any temporary one.
    fn check_pool_reserves(&self, pools: &[Pool]) -> Result<(), String> {
        let bad = |m: String| Err(format!("burst: {m}"));
        let mut total = 0.0;
        for p in pools {
            let r = p.reserve_usd_per_day;
            if r == 0.0 {
                continue;
            }
            if !(r.is_finite() && r > 0.0) {
                return bad(format!(
                    "pools[{}].reserve_usd_per_day must be positive",
                    p.name
                ));
            }
            if p.trust == Trust::DeployOnly {
                return bad(format!(
                    "pools[{}].reserve_usd_per_day is for shared pools; deploy-only pools use budget.deploy_reserve_usd_per_day",
                    p.name
                ));
            }
            total += r;
        }
        if total == 0.0 {
            return Ok(());
        }
        let b = &self.budget;
        let mut budgets = vec![b.clone()];
        let mut effective = b.clone();
        for layer in b.temporary.iter().chain(b.temporary_overrides.iter()) {
            effective = layer.applied_to(&effective);
            budgets.push(effective.clone());
        }
        for budget in budgets {
            match budget.usd_per_day_for(Trust::Shared) {
                Some(line) if total < line => {}
                Some(line) => {
                    return bad(format!(
                        "pool reserve_usd_per_day values add up to {total}, which must be under the shared line of {line} USD/day"
                    ));
                }
                None => {
                    return bad(
                        "pools[].reserve_usd_per_day needs budget.max_estimated_usd_per_day"
                            .to_owned(),
                    );
                }
            }
        }
        Ok(())
    }

    /// One pool's own fields. Names in errors are the config's: the single
    /// pool's top-level keys, or `pools[<name>].<key>`.
    fn validate_pool(&self, p: &Pool) -> Result<(), String> {
        let single = self.pools.is_none();
        let key = |k: &str, top: &str| {
            if single {
                top.to_owned()
            } else {
                format!("pools[{}].{k}", p.name)
            }
        };
        let bad = |m: String| Err(format!("burst: {m}"));
        if !single && (!dns_label(&p.name) || p.name.len() > 63 || p.name.ends_with('-')) {
            return bad(format!(
                "pool name {:?} must be lowercase alphanumerics and dashes, at most 63 characters, not ending in a dash",
                p.name
            ));
        }
        if !single && !(1..=10).contains(&p.max_drones) {
            return bad(format!(
                "{} must be between 1 and 10",
                key("max_drones", "")
            ));
        }
        if !dns_label(&p.drone_prefix) || !p.drone_prefix.ends_with('-') {
            return bad(format!(
                "{} must be lowercase alphanumerics and dashes, ending in a dash",
                key("drone_prefix", "drone_prefix")
            ));
        }
        if !dns_label(&p.vm_prefix) || !p.vm_prefix.ends_with('-') {
            return bad(format!(
                "{} must be lowercase alphanumerics and dashes, ending in a dash",
                key("vm_prefix", "gce.vm_prefix")
            ));
        }
        if !(p.hourly_cost_usd.is_finite() && p.hourly_cost_usd > 0.0) {
            return bad(format!(
                "{} must be positive",
                key("hourly_cost_usd", "hourly_cost_usd")
            ));
        }
        let up = &p.scale_up;
        if up.classes.is_empty()
            || up.min_weighted_unmet == 0
            || up.sustained_secs <= 0
            || up.step == 0
            || Scope::ALL.iter().all(|s| up.weights.of(*s) == 0)
        {
            return bad(format!(
                "{} needs classes, a nonzero weight, min_weighted_unmet, sustained_secs and step",
                key("scale_up", "scale_up")
            ));
        }
        if let Some(scope) = Scope::ALL
            .into_iter()
            .find(|s| up.weights.of(*s) > 0 && !p.trust.admits(*s))
        {
            return bad(format!(
                "{} gives {scope:?} jobs weight, but {} drones never take them",
                key("scale_up.weights", "scale_up.weights"),
                p.trust.as_str()
            ));
        }
        if !single {
            check_zones(&key("zones", ""), &p.zones)?;
            if p.machine_type.is_empty() {
                return bad(format!("{} is required", key("machine_type", "")));
            }
            if p.drone_max_vcpu == 0 || p.drone_max_mem_mib == 0 {
                return bad(format!(
                    "{} and drone_max_mem_mib must be positive",
                    key("drone_max_vcpu", "")
                ));
            }
            if let Some(l) = p
                .extra_labels
                .iter()
                .find(|l| !crate::classes::valid_extra_label(l))
            {
                return bad(format!(
                    "{} entry {l:?} is not a valid runner label",
                    key("extra_labels", "")
                ));
            }
        } else if self.gce.machine_type.is_empty() {
            return bad("gce.machine_type is required".to_owned());
        }
        if let Some(template) = &p.instance_template {
            let name = key("instance_template", "gce.instance_template");
            let Some(path) = crate::gce::instance_template_path(template) else {
                return bad(format!(
                    "{name} looks like projects/<project>/global/instanceTemplates/<name>"
                ));
            };
            if path.contains("/regions/") && !path.contains(&format!("/regions/{DATA_REGION}/")) {
                return bad(format!("{name} must be global or a {DATA_REGION} template"));
            }
        }
        Ok(())
    }

    /// How long a created drone has to enroll before its VM is deleted.
    pub(crate) fn provision_grace_secs(&self) -> i64 {
        self.scale_down.provision_grace_secs
    }

    /// Every pool with its defaults resolved, in config order. Without
    /// `pools`, the single pool from the top-level fields, with shared trust;
    /// none when that has no `scale_up` (which validation rejects).
    pub(crate) fn pools(&self) -> Vec<Pool> {
        let g = &self.gce;
        match &self.pools {
            Some(pools) => pools
                .iter()
                .map(|p| Pool {
                    name: p.name.clone(),
                    drone_prefix: p.drone_prefix.clone(),
                    vm_prefix: p.vm_prefix.clone(),
                    instance_template: Some(p.instance_template.clone()),
                    machine_type: p.machine_type.clone(),
                    max_drones: p.max_drones,
                    hourly_cost_usd: p.hourly_cost_usd,
                    trust: p.trust,
                    scale_up: p.scale_up.clone(),
                    zones: p.zones.clone().unwrap_or_else(|| g.zones.clone()),
                    drone_max_vcpu: p.drone_max_vcpu.unwrap_or(g.drone_max_vcpu),
                    drone_max_mem_mib: p.drone_max_mem_mib.unwrap_or(g.drone_max_mem_mib),
                    extra_labels: p.extra_labels.clone(),
                    reserve_usd_per_day: p.reserve_usd_per_day.unwrap_or(0.0),
                })
                .collect(),
            None => self
                .scale_up
                .iter()
                .map(|up| Pool {
                    name: DEFAULT_POOL.to_owned(),
                    drone_prefix: self
                        .drone_prefix
                        .clone()
                        .unwrap_or_else(default_drone_prefix),
                    vm_prefix: g.vm_prefix.clone().unwrap_or_else(default_vm_prefix),
                    instance_template: g.instance_template.clone(),
                    machine_type: g.machine_type.clone(),
                    max_drones: self.max_drones,
                    hourly_cost_usd: self.hourly_cost_usd.unwrap_or_else(default_hourly_cost),
                    trust: Trust::Shared,
                    scale_up: up.clone(),
                    zones: g.zones.clone(),
                    drone_max_vcpu: g.drone_max_vcpu,
                    drone_max_mem_mib: g.drone_max_mem_mib,
                    extra_labels: Vec::new(),
                    reserve_usd_per_day: 0.0,
                })
                .collect(),
        }
    }

    /// The runner labels any pool's drones enroll with: a job asking for one
    /// is pinned, even while no such drone runs (see `queen::pinned`).
    pub(crate) fn pool_labels(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .pools()
            .into_iter()
            .flat_map(|p| p.extra_labels)
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The labels of the pools whose drones may run `scope` work. Another
    /// pool's drones carry their labels too, but can never take these jobs.
    pub(crate) fn pool_labels_for(&self, scope: Scope) -> Vec<String> {
        self.pools()
            .into_iter()
            .filter(|p| p.trust.admits(scope))
            .flat_map(|p| p.extra_labels)
            .collect()
    }

    /// Enabled and not dry-run: the queen creates and deletes real VMs.
    #[cfg(test)]
    fn live(&self) -> bool {
        self.enabled && !self.dry_run
    }

    /// Not dry-run: the queen acts on real VMs. Unlike the test-only `live` helper, this
    /// ignores `enabled`, which the control API can change at runtime; the
    /// Compute Engine client and bootstrap inputs are needed either way
    /// (disabled burst still drains and deletes the drones it made).
    pub fn provisions(&self) -> bool {
        !self.dry_run
    }

    /// These settings with the budget and `max_drones` in force at `now`
    /// (see [`BudgetSettings::at`]). Expired raises stop applying at this pass.
    pub(super) fn at(&self, now: i64) -> BurstSettings {
        let budget = self.budget.at(now);
        let layers = budget
            .temporary
            .iter()
            .chain(budget.temporary_overrides.iter());
        let max_drones = layers
            .clone()
            .filter_map(|t| t.max_drones)
            .fold(self.max_drones, u32::max);
        let pools = self.pools.as_ref().map(|pools| {
            pools
                .iter()
                .map(|p| PoolSettings {
                    max_drones: layers
                        .clone()
                        .filter_map(|t| {
                            t.pool_max_drones
                                .as_ref()
                                .and_then(|m| m.get(&p.name).copied())
                        })
                        .fold(p.max_drones, u32::max),
                    ..p.clone()
                })
                .collect()
        });
        BurstSettings {
            budget,
            max_drones,
            pools,
            ..self.clone()
        }
    }

    /// The control API's limits: `ceilings`, or the configured values.
    pub(super) fn ceilings(&self) -> crate::control::Ceilings {
        self.ceilings.unwrap_or(crate::control::Ceilings {
            max_drones: self.max_drones,
            drone_hours_per_day: self.budget.drone_hours_per_day,
            drone_hours_per_month: self.budget.drone_hours_per_month,
        })
    }

    pub fn gce(&self) -> &GceSettings {
        &self.gce
    }
}

fn valid_http_base_url(value: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(value) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

/// One VM the queen created (or, in dry-run, would have).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BurstVm {
    /// The drone's name in the queen.
    pub(crate) drone: String,
    pub(crate) vm: String,
    pub(crate) zone: String,
    pub(crate) created_at: i64,
    pub(crate) draining_at: Option<i64>,
    pub(crate) ended_at: Option<i64>,
    /// When the bootstrap secrets were removed from instance metadata.
    pub(crate) scrubbed_at: Option<i64>,
    /// First drone heartbeat, independent of the GCE metadata scrub.
    pub(crate) enrolled_at: Option<i64>,
    pub(crate) bootstrap_stage: Option<String>,
}

/// A burst-prefixed drone as the queen sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedDrone {
    pub(super) name: String,
    /// Heartbeating within `drone_stale_secs`.
    pub(super) alive: bool,
    /// Pending and running leases.
    pub(super) leases: u32,
    /// The drone's last heartbeat reported a broken host invariant that
    /// keeps it from taking leases (any but `disk`, which reclaim handles).
    pub(super) invariants_failing: bool,
}

impl ObservedDrone {
    pub(super) fn new(name: impl Into<String>, alive: bool, leases: u32) -> Self {
        Self {
            name: name.into(),
            alive,
            leases,
            invariants_failing: false,
        }
    }
}

/// Queued work units and the class/scope-eligible room that can run them.
#[derive(Debug, Clone, Copy)]
pub(super) struct UnitBurstDemand<'a> {
    pub(super) unmet: &'a [Unmet],
    pub(super) idle: &'a [ClassIdle],
    pub(super) scope_idle: &'a [ScopeIdle],
}

impl<'a> UnitBurstDemand<'a> {
    #[cfg(test)]
    const fn empty() -> Self {
        Self {
            unmet: &[],
            idle: &[],
            scope_idle: &[],
        }
    }
}

pub(super) struct Observed<'a> {
    pub(super) now: i64,
    pub(super) unmet: &'a [Unmet],
    pub(super) units: UnitBurstDemand<'a>,
    /// Unmet jobs pinned to runner labels (see [`PinnedUnmet`]).
    pub(super) pinned: &'a [PinnedUnmet],
    pub(super) idle: &'a [ClassIdle],
    /// Idle slots per class and scope ([`ScopeIdle`]): a free slot absorbs
    /// an unmet job only if a drone that holds it admits the job's scope. A
    /// class and scope with no entry is limited by `idle` alone.
    pub(super) scope_idle: &'a [ScopeIdle],
    pub(super) drones: &'a [ObservedDrone],
    pub(super) vms: &'a [BurstVm],
    /// Live enrollment breakers by pool. Dry runs simulate without a breaker.
    pub(super) breakers: Option<&'a Breakers>,
}

/// Timers the rule remembers between passes, and what it decided.
#[derive(Debug, Default)]
pub struct BurstState {
    /// Per pool, since when its scale-up condition has held.
    demand_since: BTreeMap<String, i64>,
    idle_since: BTreeMap<String, i64>,
    recent: VecDeque<Decision>,
    /// Passes by [`Plan::outcome`] since `counting_since`.
    outcomes: BTreeMap<&'static str, u64>,
    counting_since: Option<i64>,
    /// Per pool and zone, avoid the zone until the given time, after a
    /// failed create there (a stockout is per machine type).
    zone_cooldown: BTreeMap<(String, String), i64>,
    /// Per drone, since when its heartbeats have reported a failing host
    /// invariant without a break.
    invariants_failing_since: BTreeMap<String, i64>,
}

impl BurstState {
    pub(super) fn record(&mut self, d: Decision) {
        if self.recent.len() == RECENT_DECISIONS {
            self.recent.pop_front();
        }
        self.recent.push_back(d);
    }

    /// Count one pass's outcome.
    pub(super) fn count(&mut self, now: i64, outcome: &'static str) {
        self.counting_since.get_or_insert(now);
        *self.outcomes.entry(outcome).or_insert(0) += 1;
    }

    /// Prefer other zones over `zone` for `pool` until `until`.
    pub(super) fn cool_zone(&mut self, pool: &str, zone: &str, until: i64) {
        self.zone_cooldown
            .insert((pool.to_owned(), zone.to_owned()), until);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Decision {
    at: i64,
    dry_run: bool,
    pub(super) action: String,
    pub(super) drone: Option<String>,
    pub(super) detail: String,
}

impl Decision {
    pub(super) fn new(
        at: i64,
        dry_run: bool,
        action: &str,
        drone: Option<String>,
        detail: String,
    ) -> Self {
        Self {
            at,
            dry_run,
            action: action.to_owned(),
            drone,
            detail,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Create {
        pool: String,
        zone: String,
    },
    Drain {
        drone: String,
        why: &'static str,
    },
    Undrain {
        drone: String,
    },
    Delete {
        drone: String,
        why: &'static str,
    },
    /// Remove the bootstrap secrets from the VM's metadata (live only).
    Scrub {
        drone: String,
    },
}

impl Action {
    fn kind(&self) -> &'static str {
        match self {
            Action::Create { .. } => "create",
            Action::Drain { .. } => "drain",
            Action::Undrain { .. } => "undrain",
            Action::Delete { .. } => "delete",
            Action::Scrub { .. } => "scrub",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Spend {
    pub(super) day_hours: f64,
    pub(super) month_hours: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DemandView {
    pub(super) weighted_unmet: u32,
    /// The scale-up condition holds right now.
    pub(super) holds: bool,
    since: Option<i64>,
}

/// Burst drones the rule counted this pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct DroneCounts {
    /// Live VMs this queen created (simulated in dry-run).
    pub(super) managed: u32,
    /// Of those, created and not yet enrolled.
    pub(super) provisioning: u32,
    /// Alive drones with the burst prefix that this queen did not create.
    pub(super) unmanaged: u32,
}

#[derive(Debug)]
pub struct Plan {
    pub(super) actions: Vec<Action>,
    demand: DemandView,
    spend: Spend,
    spend_usd: SpendUsd,
    over_budget: bool,
    drones: DroneCounts,
    /// Each pool's part, in config order.
    pools: Vec<PoolPlan>,
    /// Stable key for why a drone is or is not being created: `disabled`,
    /// `breaker_tripped`, `breaker_probing`, `no_demand`,
    /// `over_budget`, `provisioning`, `at_max_drones`, `sustaining`,
    /// `no_headroom` or `create`.
    pub(super) outcome: &'static str,
    /// The same, with numbers.
    reason: String,
}

fn live(vm: &BurstVm, max_run: i64, now: i64) -> bool {
    vm.ended_at.is_none() && now < vm.created_at + max_run
}

/// Drone-hours inside `[from, to)`.
fn hours_in(vms: &[BurstVm], max_run: i64, now: i64, from: i64, to: i64) -> f64 {
    let secs: i64 = vms
        .iter()
        .map(|v| {
            let end = v
                .ended_at
                .unwrap_or(now)
                .min(now)
                .min(v.created_at + max_run)
                .min(to);
            (end - v.created_at.max(from)).max(0)
        })
        .sum();
    #[allow(
        clippy::cast_precision_loss,
        reason = "seconds in a month are far below 2^52"
    )]
    let h = secs as f64 / HOUR;
    h
}

/// Start of the UTC day and month containing `now`.
fn windows(now: i64) -> (i64, i64) {
    let day = now - now.rem_euclid(86_400);
    let month = OffsetDateTime::from_unix_timestamp(now)
        .ok()
        .and_then(|t| t.replace_time(Time::MIDNIGHT).replace_day(1).ok())
        .map_or(day, OffsetDateTime::unix_timestamp);
    (day, month)
}

fn spend(vms: &[BurstVm], max_run: i64, now: i64) -> Spend {
    let (day, month) = windows(now);
    Spend {
        day_hours: hours_in(vms, max_run, now, day, i64::MAX),
        month_hours: hours_in(vms, max_run, now, month, i64::MAX),
    }
}

/// A queued job pinned to runner labels (`queen::pinned`) that no drone
/// took this pass. Only a pool whose `extra_labels` cover `labels` counts it:
/// no other new drone would carry the labels GitHub needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedUnmet {
    /// The labels the jobs ask for that drones may offer, lower case.
    pub labels: std::collections::BTreeSet<String>,
    pub unmet: Unmet,
}

/// Weighted count of unmet jobs that justify one of `pool`'s drones.
fn weighted_unmet(
    pool: &Pool,
    unmet: &[Unmet],
    (idle, scope_idle): (&[ClassIdle], &[ScopeIdle]),
    units: UnitBurstDemand<'_>,
    pinned: &[PinnedUnmet],
) -> u32 {
    let cfg = &pool.scale_up;
    let carried: std::collections::BTreeSet<String> = pool
        .extra_labels
        .iter()
        .map(|l| l.to_ascii_lowercase())
        .collect();
    let class_jobs = cfg
        .classes
        .iter()
        .map(|c| {
            let free = idle
                .iter()
                .find(|i| i.class == *c)
                .map_or(0, |i| i.idle_slots);
            // Free slots absorb queued jobs, the lowest-weight scope first. A
            // class at or under max_free_slots counts all of its unmet jobs; a
            // class with more free slots counts only the jobs those slots
            // cannot take. Before 11/01 such a class counted nothing, so two
            // free medium slots hid 32 queued medium jobs from scale-up.
            let absorb = if free <= cfg.max_free_slots { 0 } else { free };
            let unit_free = units
                .idle
                .iter()
                .find(|i| i.class == *c)
                .map_or(0, |i| i.idle_slots)
                .min(absorb);
            let mut unit_absorb = unit_free;
            let mut runner_absorb = absorb.saturating_sub(unit_free);
            // Runner jobs can use either kind of room; queued units can use
            // only room on drones allowed to run their class.
            let total_scope: BTreeMap<Scope, u32> = scope_idle
                .iter()
                .filter(|i| i.class == *c)
                .map(|i| (i.scope, i.idle_slots))
                .collect();
            let unit_scope: BTreeMap<Scope, u32> = units
                .scope_idle
                .iter()
                .filter(|i| i.class == *c)
                .map(|i| (i.scope, i.idle_slots))
                .collect();
            let mut runner_scope_free = BTreeMap::new();
            let mut unit_scope_free = BTreeMap::new();
            for scope in Scope::ALL {
                let total = total_scope.get(&scope).copied().unwrap_or(free);
                let eligible = unit_scope
                    .get(&scope)
                    .copied()
                    .unwrap_or(unit_free)
                    .min(total);
                unit_scope_free.insert(scope, eligible);
                runner_scope_free.insert(scope, total.saturating_sub(eligible));
            }
            let mut jobs: Vec<(u32, Scope, bool, u32)> = unmet
                .iter()
                .filter(|u| u.class == *c)
                .map(|u| (cfg.weights.of(u.scope), u.scope, false, u.count))
                .chain(
                    units
                        .unmet
                        .iter()
                        .filter(|u| u.class == *c)
                        .map(|u| (cfg.weights.of(u.scope), u.scope, true, u.count)),
                )
                .collect();
            jobs.sort_unstable();
            jobs.into_iter()
                .map(|(weight, scope, is_unit, count)| {
                    let taken = if is_unit {
                        let usable = unit_scope_free.get(&scope).copied().unwrap_or(0);
                        let taken = count.min(unit_absorb).min(usable);
                        unit_absorb -= taken;
                        if let Some(left) = unit_scope_free.get_mut(&scope) {
                            *left -= taken;
                        }
                        taken
                    } else {
                        let runner_usable = runner_scope_free.get(&scope).copied().unwrap_or(0);
                        let runner_taken = count.min(runner_absorb).min(runner_usable);
                        runner_absorb -= runner_taken;
                        if let Some(left) = runner_scope_free.get_mut(&scope) {
                            *left -= runner_taken;
                        }
                        let remaining = count - runner_taken;
                        let unit_usable = unit_scope_free.get(&scope).copied().unwrap_or(0);
                        let unit_taken = remaining.min(unit_absorb).min(unit_usable);
                        unit_absorb -= unit_taken;
                        if let Some(left) = unit_scope_free.get_mut(&scope) {
                            *left -= unit_taken;
                        }
                        runner_taken.saturating_add(unit_taken)
                    };
                    count.saturating_sub(taken).saturating_mul(weight)
                })
                .fold(0u32, u32::saturating_add)
        })
        .fold(0u32, u32::saturating_add);
    // Free slots elsewhere cannot take a pinned job: none is absorbed.
    let pinned_jobs = pinned
        .iter()
        .filter(|p| {
            !p.labels.is_empty()
                && p.labels.is_subset(&carried)
                && cfg.classes.contains(&p.unmet.class)
        })
        .map(|p| p.unmet.count.saturating_mul(cfg.weights.of(p.unmet.scope)))
        .fold(0u32, u32::saturating_add);
    class_jobs.saturating_add(pinned_jobs)
}

/// Drones one pass may create for `weighted`: `step`, or one per ten times
/// `min_weighted_unmet` when that is more. `max_drones` and the budget bound
/// it further in [`plan`].
fn drones_for(cfg: &ScaleUpSettings, weighted: u32) -> usize {
    let per_drone = cfg.min_weighted_unmet.saturating_mul(10).max(1);
    let by_weight = weighted.div_ceil(per_drone);
    usize::try_from(cfg.step.max(by_weight)).unwrap_or(usize::MAX)
}

/// A zone for a pool's next VM. A zone cooling down after a failed create is
/// skipped while another is open. `Spread`: the zone with the fewest of the
/// pool's live VMs, ties to the first listed. `Ordered`: the first open zone.
fn pick_zone(
    policy: ZonePolicy,
    zones: &[String],
    live_vms: &[&BurstVm],
    planned: &[String],
    cooling: impl Fn(&str) -> bool,
) -> String {
    let open: Vec<&String> = zones.iter().filter(|z| !cooling(z)).collect();
    let candidates: Vec<&String> = if open.is_empty() {
        zones.iter().collect()
    } else {
        open
    };
    match policy {
        ZonePolicy::Ordered => candidates.first().map(|z| (*z).clone()),
        ZonePolicy::Spread => candidates
            .into_iter()
            .min_by_key(|z| {
                live_vms.iter().filter(|v| &v.zone == *z).count()
                    + planned.iter().filter(|p| *p == *z).count()
            })
            .cloned(),
    }
    .unwrap_or_default()
}

/// One pool's part of a pass.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PoolPlan {
    pub(super) name: String,
    pub(super) demand: DemandView,
    pub(super) drones: DroneCounts,
    pub(super) outcome: &'static str,
    reason: String,
}

/// Decide this pass. See the module documentation for the rules.
#[allow(
    clippy::too_many_lines,
    reason = "one linear rule, easier to audit whole"
)]
pub(super) fn plan(cfg: &BurstSettings, st: &mut BurstState, obs: &Observed<'_>) -> Plan {
    let now = obs.now;
    let max_run = cfg.gce.max_run_secs;
    let down = &cfg.scale_down;
    let pools = cfg.pools();
    // Turned off (in the config or through the control API), or with no
    // unexpired founder allowance: create nothing; drain the drones this
    // queen made and delete them once empty.
    let refusal = cfg.create_refusal(now);
    let disabled = !cfg.enabled || refusal.is_some();

    st.demand_since
        .retain(|name, _| pools.iter().any(|p| &p.name == name));
    let demand: Vec<DemandView> = pools
        .iter()
        .map(|p| {
            let weighted = weighted_unmet(
                p,
                obs.unmet,
                (obs.idle, obs.scope_idle),
                obs.units,
                obs.pinned,
            );
            let holds = weighted >= p.scale_up.min_weighted_unmet;
            if holds {
                st.demand_since.entry(p.name.clone()).or_insert(now);
            } else {
                st.demand_since.remove(&p.name);
            }
            DemandView {
                weighted_unmet: weighted,
                holds,
                since: st.demand_since.get(&p.name).copied(),
            }
        })
        .collect();

    // The budget is one, across every pool: hours of every VM, dollars at
    // each VM's own pool's rate.
    let spent = spend(obs.vms, max_run, now);
    let cost = |drone: &str| cost_of(&pools, drone);
    let spent_usd = spend_usd(obs.vms, max_run, now, cost);
    let over_budget = spent.day_hours >= cfg.budget.drone_hours_per_day
        || spent.month_hours >= cfg.budget.drone_hours_per_month
        || cfg
            .budget
            .max_estimated_usd_per_day
            .is_some_and(|cap| spent_usd.day >= cap)
        || cfg
            .budget
            .max_estimated_usd_per_month
            .is_some_and(|cap| spent_usd.month >= cap);
    // Shared pools also stop at the cap less the deploy reserve; deploy-only
    // pools keep the whole day (see `deploy_reserve_usd_per_day`).
    // A shared pool's line also leaves room for every other shared pool's
    // own reserve (see `reserve_usd_per_day`): its unspent part, or, once
    // spent, what that pool's running drones cost to the end of the UTC day,
    // whichever is more, never above the reserve.
    let day_end = windows(now).0 + 86_400;
    let to_day_end = f64::from(u32::try_from(day_end - now).unwrap_or(0)) / HOUR;
    let pool_spent: Vec<f64> = pools
        .iter()
        .map(|p| {
            let own = |d: &str| if p.owns(d) { p.hourly_cost_usd } else { 0.0 };
            spend_usd(obs.vms, max_run, now, own).day
        })
        .collect();
    let unspent_reserve: Vec<f64> = pools
        .iter()
        .zip(&pool_spent)
        .map(|(p, own)| {
            if p.reserve_usd_per_day <= 0.0 {
                return 0.0;
            }
            let running = obs
                .vms
                .iter()
                .filter(|v| p.owns(&v.drone) && v.draining_at.is_none() && live(v, max_run, now))
                .count();
            let keep_running = count_f64(running) * p.hourly_cost_usd * to_day_end;
            let held = (p.reserve_usd_per_day - own)
                .max(keep_running)
                .clamp(0.0, p.reserve_usd_per_day);
            if cfg.pacing.is_some() {
                // Never more than the pool at its cap could still spend today,
                // so the last hours' dollars go to a pool that can use them.
                held.min(f64::from(p.max_drones) * p.hourly_cost_usd * to_day_end)
            } else {
                held
            }
        })
        .collect();
    let held_back: f64 = unspent_reserve.iter().sum();
    let day_line = |i: usize| {
        let p = &pools[i];
        cfg.budget
            .usd_per_day_for(p.trust)
            .map(|line| match p.trust {
                Trust::DeployOnly => line,
                _ => line - (held_back - unspent_reserve[i]),
            })
    };
    let shared_over_budget = over_budget
        || cfg
            .budget
            .usd_per_day_for(Trust::Shared)
            .is_some_and(|cap| spent_usd.day >= cap);
    let pool_over_budget: Vec<bool> = (0..pools.len())
        .map(|i| over_budget || day_line(i).is_some_and(|line| spent_usd.day >= line))
        .collect();

    let drone = |name: &str| obs.drones.iter().find(|d| d.name == name);
    let live_vms: Vec<&BurstVm> = obs.vms.iter().filter(|v| live(v, max_run, now)).collect();
    st.idle_since
        .retain(|name, _| live_vms.iter().any(|v| &v.drone == name));
    st.invariants_failing_since.retain(|name, _| {
        drone(name).is_some_and(|d| d.alive && d.invariants_failing)
            && live_vms.iter().any(|v| &v.drone == name)
    });

    let n_pools = pools.len();
    // A pool above its cap (the cap was lowered, or a temporary raise in
    // `budget.temporary.pool_max_drones` ended) drains its excess: drones with
    // the fewest leases first, idle ones before busy ones, then the newest.
    // Draining takes no new lease and the drone is deleted only once empty,
    // so a running job always finishes. Drained drones still count under the
    // caps until deleted, so their replacements elsewhere wait for the delete.
    let pool_cap: Vec<usize> = pools
        .iter()
        .map(|p| usize::try_from(p.max_drones).unwrap_or(usize::MAX))
        .collect();
    let mut pool_active = vec![0usize; n_pools];
    let mut over_cap: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for (i, cap) in pool_cap.iter().enumerate() {
        let mut active: Vec<&BurstVm> = live_vms
            .iter()
            .copied()
            .filter(|v| {
                pool_of(&pools, &v.drone).is_some_and(|(j, _)| j == i)
                    && v.draining_at.is_none()
                    && now - v.created_at < max_run - down.retire_margin_secs
                    // A broken drone's replacement is already allowed (see
                    // `replacing` below), so it must not push the pool over.
                    && st
                        .invariants_failing_since
                        .get(&v.drone)
                        .is_none_or(|since| now - since < INVARIANT_REPLACE_SECS)
            })
            .collect();
        pool_active[i] = active.len().min(*cap);
        if active.len() > *cap {
            active.sort_by_key(|v| {
                (
                    drone(&v.drone).map_or(0, |d| d.leases),
                    std::cmp::Reverse(v.created_at),
                )
            });
            let excess = active.len() - cap;
            over_cap.extend(active[..excess].iter().map(|v| v.drone.as_str()));
        }
    }
    let mut actions = Vec::new();
    let mut provisioning = 0u32;
    let mut retiring_vms = 0usize;
    let mut pool_live = vec![0usize; n_pools];
    let mut pool_retiring = vec![0usize; n_pools];
    let mut pool_provisioning = vec![0u32; n_pools];
    for vm in &live_vms {
        let pool = pool_of(&pools, &vm.drone).map(|(i, _)| i);
        let vm_over_budget = pool.map_or(shared_over_budget, |i| pool_over_budget[i]);
        // A VM of no configured pool (its pool was removed) has no demand.
        let holds = pool.is_some_and(|i| demand[i].holds);
        let seen = drone(&vm.drone);
        let alive = seen.is_some_and(|d| d.alive);
        let leases = seen.map_or(0, |d| d.leases);
        let failing = alive && seen.is_some_and(|d| d.invariants_failing);
        if failing {
            st.invariants_failing_since
                .entry(vm.drone.clone())
                .or_insert(now);
        }
        let broken = failing
            && st
                .invariants_failing_since
                .get(&vm.drone)
                .is_some_and(|since| now - since >= INVARIANT_REPLACE_SECS);
        let age = now - vm.created_at;
        let retiring = age >= max_run - down.retire_margin_secs;
        let replacing = retiring || broken || (failing && vm.draining_at.is_some());
        if let Some(i) = pool {
            pool_live[i] += 1;
        }
        if replacing {
            retiring_vms += 1;
            if let Some(i) = pool {
                pool_retiring[i] += 1;
            }
        }
        if !alive
            && vm.enrolled_at.is_none()
            && age < down.provision_grace_secs
            && vm.draining_at.is_none()
        {
            provisioning += 1;
            if let Some(i) = pool {
                pool_provisioning[i] += 1;
            }
        }
        if !cfg.dry_run && alive && vm.scrubbed_at.is_none() {
            actions.push(Action::Scrub {
                drone: vm.drone.clone(),
            });
        }
        if holds || leases > 0 || !alive || vm.draining_at.is_some() {
            st.idle_since.remove(&vm.drone);
        } else {
            st.idle_since.entry(vm.drone.clone()).or_insert(now);
        }
        match vm.draining_at {
            Some(_)
                if holds
                    && !disabled
                    && !vm_over_budget
                    && !retiring
                    && alive
                    && !failing
                    && pool.is_some_and(|i| pool_active[i] < pool_cap[i]) =>
            {
                if let Some(i) = pool {
                    pool_active[i] += 1;
                }
                actions.push(Action::Undrain {
                    drone: vm.drone.clone(),
                });
            }
            Some(at) if leases == 0 && at < now => actions.push(Action::Delete {
                drone: vm.drone.clone(),
                why: if failing {
                    INVARIANTS_FAILING
                } else {
                    "drained and empty"
                },
            }),
            Some(_) => {}
            None if !alive && age >= down.provision_grace_secs && leases == 0 => {
                actions.push(Action::Delete {
                    drone: vm.drone.clone(),
                    why: "never enrolled or gone silent",
                });
            }
            // A drone that cannot take a lease holds a place under the cap
            // and bills by the hour: drain it once empty so the delete makes
            // room for a replacement. Its running leases always finish.
            None if broken && leases == 0 => actions.push(Action::Drain {
                drone: vm.drone.clone(),
                why: INVARIANTS_FAILING,
            }),
            None if disabled => actions.push(Action::Drain {
                drone: vm.drone.clone(),
                why: "burst disabled",
            }),
            None if vm_over_budget => actions.push(Action::Drain {
                drone: vm.drone.clone(),
                why: "budget spent",
            }),
            None if retiring => actions.push(Action::Drain {
                drone: vm.drone.clone(),
                why: "near its maximum run time",
            }),
            None if over_cap.contains(vm.drone.as_str()) => actions.push(Action::Drain {
                drone: vm.drone.clone(),
                why: "over its pool's cap",
            }),
            None if st
                .idle_since
                .get(&vm.drone)
                .is_some_and(|since| now - since >= down.idle_secs) =>
            {
                actions.push(Action::Drain {
                    drone: vm.drone.clone(),
                    why: "idle",
                });
            }
            None => {}
        }
    }

    let pool_unmanaged: Vec<usize> = pools
        .iter()
        .map(|p| {
            obs.drones
                .iter()
                .filter(|d| {
                    d.alive && p.owns(&d.name) && !obs.vms.iter().any(|v| v.drone == d.name)
                })
                .count()
        })
        .collect();
    let unmanaged: usize = pool_unmanaged.iter().sum();
    // A retiring or invariant-broken drone takes no new lease and is never
    // undrained, so it holds no place under the cap: its replacement must not
    // wait for its delete (or for its remaining leases to finish).
    let counted = live_vms.len().saturating_sub(retiring_vms) + unmanaged;
    let mut global_room = usize::try_from(cfg.max_drones)
        .unwrap_or(usize::MAX)
        .saturating_sub(counted);
    let mut deploy_reserve_rate = if cfg.reserve_deploy_slot {
        pools
            .iter()
            .enumerate()
            .filter(|(_, p)| p.trust == Trust::DeployOnly)
            .try_fold(0.0_f64, |rate, (i, p)| {
                let counted = pool_live[i].saturating_sub(pool_retiring[i]) + pool_unmanaged[i];
                (counted == 0).then_some(rate.max(p.hourly_cost_usd))
            })
            .filter(|rate| *rate > 0.0)
    } else {
        None
    };
    // Every drone that will be live, and its hourly rate, for the headroom
    // reserve; creates of earlier pools this pass are added as they are made.
    let mut planned_drones = live_vms.len();
    let mut planned_rate: f64 = live_vms.iter().map(|v| cost(&v.drone)).sum();

    let small = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    let mut pool_plans = Vec::with_capacity(n_pools);
    for (i, p) in pools.iter().enumerate() {
        let (breaker_held, probe_limit) = obs.breakers.map_or((false, None), |breakers| {
            let breaker = breakers.get(&p.name).cloned().unwrap_or_default();
            let failures = never_enrolled_deletes(&actions, &live_vms, p);
            if breaker.probe_due(cfg.breaker_retry_secs, now) {
                // A probe tests this pool. Provisioning elsewhere is independent.
                (
                    false,
                    Some(usize::from(failures == 0 && pool_provisioning[i] == 0)),
                )
            } else {
                (
                    breaker.tripped()
                        || failures >= cfg.breaker_failures.saturating_sub(breaker.counted()),
                    None,
                )
            }
        });
        let up = &p.scale_up;
        let d = &demand[i];
        let pool_room = usize::try_from(p.max_drones)
            .unwrap_or(usize::MAX)
            .saturating_sub(pool_live[i].saturating_sub(pool_retiring[i]) + pool_unmanaged[i]);
        let reserve_rate = deploy_reserve_rate.filter(|_| p.trust != Trust::DeployOnly);
        let reserved_slots = usize::from(reserve_rate.is_some());
        let room = pool_room.min(global_room.saturating_sub(reserved_slots));
        let (outcome, reason) = if !cfg.enabled {
            ("disabled", "burst is disabled".to_owned())
        } else if let Some(why) = &refusal {
            if d.holds {
                tracing::warn!(
                    "burst: refused to create a Compute Engine drone for pool {}: {why}",
                    p.name
                );
            }
            ("no_allowance", why.clone())
        } else if breaker_held {
            (
                "breaker_tripped",
                "enrollment circuit breaker tripped; reset with borg queen-ctl burst reset-breaker"
                    .to_owned(),
            )
        } else if !d.holds {
            (
                "no_demand",
                format!(
                    "weighted unmet {} below {}",
                    d.weighted_unmet, up.min_weighted_unmet
                ),
            )
        } else if pool_over_budget[i] {
            ("over_budget", "budget spent".to_owned())
        } else if probe_limit == Some(0) {
            (
                "breaker_probing",
                "enrollment circuit breaker tripped; one probe VM at a time until a drone enrolls"
                    .to_owned(),
            )
        } else if pool_provisioning[i] > 0 {
            (
                "provisioning",
                format!("{} drone(s) still provisioning", pool_provisioning[i]),
            )
        } else if room == 0 && pool_room > 0 && global_room > 0 {
            (
                "reserved_for_deploy",
                "holding the last slot for deploy".to_owned(),
            )
        } else if room == 0 {
            let cap = if pool_room == 0 {
                p.max_drones
            } else {
                cfg.max_drones
            };
            (
                "at_max_drones",
                format!(
                    "at max_drones ({cap}), {} made by hand",
                    if pool_room == 0 {
                        pool_unmanaged[i]
                    } else {
                        unmanaged
                    }
                ),
            )
        } else if let Some(since) = d.since.filter(|since| now - since < up.sustained_secs) {
            (
                "sustaining",
                format!(
                    "demand sustained {}s of {}s",
                    now - since,
                    up.sustained_secs
                ),
            )
        } else {
            let mut n = room.min(drones_for(up, d.weighted_unmet));
            if let Some(left) = probe_limit {
                n = n.min(left);
            }
            // Reserve headroom for every drone that would then be live.
            let (day, month) = (
                cfg.budget.drone_hours_per_day,
                cfg.budget.drone_hours_per_month,
            );
            let reserve = cfg.budget.reserve_hours;
            // Hours past midnight UTC are the next day's money: with pacing
            // they are not held back, or the last of today's would go unspent.
            let day_reserve = if cfg.pacing.is_some() {
                reserve.min(to_day_end)
            } else {
                reserve
            };
            while n > 0 {
                let drones = count_f64(planned_drones + n + reserved_slots);
                let rate =
                    planned_rate + count_f64(n) * p.hourly_cost_usd + reserve_rate.unwrap_or(0.0);
                let (reserved, reserved_usd) = (drones * reserve, rate * reserve);
                let within_usd = day_line(i)
                    .is_none_or(|cap| spent_usd.day + rate * day_reserve <= cap)
                    && cfg
                        .budget
                        .max_estimated_usd_per_month
                        .is_none_or(|cap| spent_usd.month + reserved_usd <= cap);
                if spent.day_hours + drones * day_reserve <= day
                    && spent.month_hours + reserved <= month
                    && within_usd
                {
                    break;
                }
                n -= 1;
            }
            let affordable = n;
            if let (Some(pacing), Some(line)) = (&cfg.pacing, day_line(i))
                && p.trust != Trust::DeployOnly
            {
                let at = (day_end - 86_400, now);
                let own_rate = count_f64(pool_live[i]) * p.hourly_cost_usd;
                // `planned_rate` runs every live drone for the whole span, but
                // the cloud ends a retiring one sooner: take that part back.
                let span = pacing.span(at);
                let past_end: f64 = live_vms
                    .iter()
                    .filter(|v| now - v.created_at >= max_run - down.retire_margin_secs)
                    .map(|v| {
                        let left =
                            f64::from(u32::try_from(v.created_at + max_run - now).unwrap_or(0))
                                / HOUR;
                        cost(&v.drone) * (span - left).max(0.0)
                    })
                    .sum();
                let paced = |n: usize| {
                    let new = count_f64(n) * p.hourly_cost_usd;
                    let own = pool_spent[i] + (own_rate + new) * to_day_end;
                    own <= p.reserve_usd_per_day
                        || pacing.covers(line, spent_usd.day - past_end, planned_rate + new, at)
                };
                while n > 0 && !paced(n) {
                    n -= 1;
                }
            }
            let pool_vms: Vec<&BurstVm> = live_vms
                .iter()
                .filter(|v| p.owns(&v.drone))
                .copied()
                .collect();
            let cooling = |z: &str| {
                st.zone_cooldown
                    .get(&(p.name.clone(), z.to_owned()))
                    .is_some_and(|until| now < *until)
            };
            let mut zones: Vec<String> = Vec::new();
            for _ in 0..n {
                let zone = pick_zone(cfg.gce.zone_policy, &p.zones, &pool_vms, &zones, cooling);
                zones.push(zone);
            }
            if zones.is_empty() && affordable > 0 {
                (
                    "paced",
                    "keeping the rest of the day's budget for later hours".to_owned(),
                )
            } else if zones.is_empty() {
                (
                    "no_headroom",
                    "no budget headroom for another drone".to_owned(),
                )
            } else {
                let made = zones.len();
                planned_drones += made;
                planned_rate += count_f64(made) * p.hourly_cost_usd;
                global_room = global_room.saturating_sub(made);
                if p.trust == Trust::DeployOnly {
                    deploy_reserve_rate = None;
                }
                actions.extend(zones.into_iter().map(|zone| Action::Create {
                    pool: p.name.clone(),
                    zone,
                }));
                ("create", format!("creating {made}"))
            }
        };
        pool_plans.push(PoolPlan {
            name: p.name.clone(),
            demand: d.clone(),
            drones: DroneCounts {
                managed: small(pool_live[i]),
                provisioning: pool_provisioning[i],
                unmanaged: small(pool_unmanaged[i]),
            },
            outcome,
            reason,
        });
    }

    let (outcome, reason) = overall(&pool_plans);
    Plan {
        actions,
        demand: DemandView {
            weighted_unmet: demand
                .iter()
                .map(|d| d.weighted_unmet)
                .fold(0, u32::saturating_add),
            holds: demand.iter().any(|d| d.holds),
            since: demand.iter().filter_map(|d| d.since).min(),
        },
        spend: spent,
        spend_usd: spent_usd,
        over_budget,
        drones: DroneCounts {
            managed: small(live_vms.len()),
            provisioning,
            unmanaged: small(unmanaged),
        },
        outcome,
        reason,
        pools: pool_plans,
    }
}

/// A drone count as a float, exactly (counts are far below 2^32).
fn count_f64(n: usize) -> f64 {
    f64::from(u32::try_from(n).unwrap_or(u32::MAX))
}

/// The pass's outcome from its pools': the single pool's as it is; with
/// several, `create` when any pool creates, else the first pool whose demand
/// holds, else the first pool's. The reason names each pool.
fn overall(pools: &[PoolPlan]) -> (&'static str, String) {
    match pools {
        [] => ("no_demand", "no burst pool is configured".to_owned()),
        [one] => (one.outcome, one.reason.clone()),
        many => {
            let lead = many
                .iter()
                .find(|p| p.outcome == "create")
                .or_else(|| many.iter().find(|p| p.demand.holds))
                .unwrap_or(&many[0]);
            let reason = many
                .iter()
                .map(|p| format!("{}: {}", p.name, p.reason))
                .collect::<Vec<_>>()
                .join("; ");
            (lead.outcome, reason)
        }
    }
}

/// The hourly rate of `drone`'s pool; a drone of no configured pool is
/// charged the highest rate, so the budget never undercounts it.
fn cost_of(pools: &[Pool], drone: &str) -> f64 {
    pool_of(pools, drone).map_or_else(
        || pools.iter().map(|p| p.hourly_cost_usd).fold(0.0, f64::max),
        |(_, p)| p.hourly_cost_usd,
    )
}

/// Estimated dollars this UTC day and month, each VM at `cost` of its drone.
/// VMs of one rate are summed in hours first, so a single pool's dollars
/// are its hours times its rate exactly.
fn spend_usd(vms: &[BurstVm], max_run: i64, now: i64, cost: impl Fn(&str) -> f64) -> SpendUsd {
    let mut by_rate: Vec<(f64, Vec<BurstVm>)> = Vec::new();
    for v in vms {
        let rate = cost(&v.drone);
        match by_rate.iter_mut().find(|(r, _)| *r == rate) {
            Some((_, group)) => group.push(v.clone()),
            None => by_rate.push((rate, vec![v.clone()])),
        }
    }
    let mut out = SpendUsd {
        day: 0.0,
        month: 0.0,
    };
    for (rate, group) in &by_rate {
        let s = spend(group, max_run, now);
        out.day += s.day_hours * rate;
        out.month += s.month_hours * rate;
    }
    out
}

/// Forget VMs that ended (or hit their maximum run time) before the current
/// UTC month: they no longer count toward any budget window.
pub(super) fn prune(vms: &mut Vec<BurstVm>, max_run: i64, now: i64) {
    let (_, month) = windows(now);
    vms.retain(|v| v.ended_at.unwrap_or(i64::MAX).min(v.created_at + max_run) >= month);
}

/// `/status` view of the burst rule after a pass.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BurstView {
    /// Effective `enabled` (config or control override); see
    /// [`crate::control`]. Disabled burst creates nothing and drains its drones.
    pub(super) enabled: bool,
    pub(super) dry_run: bool,
    max_drones: u32,
    pub(super) budget: BudgetView,
    /// Drone-hours this UTC day and month (simulated in dry-run).
    pub(super) spend: Spend,
    spend_usd: SpendUsd,
    over_budget: bool,
    pub(super) demand: DemandView,
    pub(super) drones: DroneCounts,
    outcome: &'static str,
    reason: String,
    /// Live VMs this queen created (simulated in dry-run).
    vms: Vec<BurstVm>,
    /// Passes by outcome since `counting_since` (the queen's start).
    pub(super) outcomes: BTreeMap<&'static str, u64>,
    counting_since: Option<i64>,
    /// Newest last.
    recent: Vec<Decision>,
    /// VMs that ended within [`NEVER_ENROLLED_WINDOW_SECS`] without their
    /// drone ever heartbeating (live mode only), newest last. On 2026-10-27..30
    /// every burst VM crashed at boot (`GLIBC_2.38 not found` in the queen's
    /// own binary) and was deleted as "never enrolled" for three days with no
    /// alert; this list is what the alert reads.
    pub(super) never_enrolled: Vec<NeverEnrolled>,
    /// Each pool after this pass, in config order: which one is active.
    pub(super) pools: Vec<PoolView>,
}

/// One pool in [`BurstView`]. `drones` counts this pass's creates and
/// excludes its deletes, like the totals.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PoolView {
    pub(super) name: String,
    trust: Trust,
    machine_type: String,
    pub(super) max_drones: u32,
    hourly_cost_usd: f64,
    zones: Vec<String>,
    extra_labels: Vec<String>,
    pub(super) demand: DemandView,
    pub(super) drones: DroneCounts,
    pub(super) outcome: &'static str,
    reason: String,
}

/// One Prometheus gauge: name, help, and its labelled values.
type Gauge = (&'static str, &'static str, Vec<(String, f64)>);

/// The demand gauges, totals then per pool, for `/metrics`. Pool names are
/// DNS labels (checked at load), so they need no escaping.
pub(crate) fn demand_and_pool_gauges(b: &BurstView) -> Vec<Gauge> {
    let pool = |p: &PoolView| format!("pool=\"{}\"", p.name);
    let per_pool = |f: &dyn Fn(&PoolView) -> f64| -> Vec<(String, f64)> {
        b.pools.iter().map(|p| (pool(p), f(p))).collect()
    };
    vec![
        (
            "borg_burst_weighted_unmet",
            "Weighted unmet jobs the burst rule counted at the last pass.",
            vec![(String::new(), f64::from(b.demand.weighted_unmet))],
        ),
        (
            "borg_burst_demand_holds",
            "1 while the burst scale-up condition holds.",
            vec![(String::new(), f64::from(u8::from(b.demand.holds)))],
        ),
        (
            "borg_burst_pool_drones",
            "Burst drones per pool by kind: managed, provisioning, unmanaged (as borg_burst_drones).",
            b.pools
                .iter()
                .flat_map(|p| {
                    [
                        ("managed", p.drones.managed),
                        ("provisioning", p.drones.provisioning),
                        ("unmanaged", p.drones.unmanaged),
                    ]
                    .map(|(k, n)| (format!("{},kind=\"{k}\"", pool(p)), f64::from(n)))
                })
                .collect(),
        ),
        (
            "borg_burst_pool_max_drones",
            "Most drones a burst pool may run at once.",
            per_pool(&|p| f64::from(p.max_drones)),
        ),
        (
            "borg_burst_pool_weighted_unmet",
            "Weighted unmet jobs a burst pool counted at the last pass.",
            per_pool(&|p| f64::from(p.demand.weighted_unmet)),
        ),
        (
            "borg_burst_pool_demand_holds",
            "1 while a burst pool's scale-up condition holds.",
            per_pool(&|p| f64::from(u8::from(p.demand.holds))),
        ),
        (
            "borg_burst_pool_outcome",
            "1 for each burst pool's outcome at the last pass.",
            b.pools
                .iter()
                .map(|p| (format!("{},outcome=\"{}\"", pool(p), p.outcome), 1.0))
                .collect(),
        ),
    ]
}

/// How long a never-enrolled VM stays listed after it ended.
const NEVER_ENROLLED_WINDOW_SECS: i64 = 24 * 3600;

/// A burst VM that was created and ended without its drone ever heartbeating.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NeverEnrolled {
    pub(super) drone: String,
    pub(super) vm: String,
    pub(super) zone: String,
    created_at: i64,
    pub(super) ended_at: i64,
    pub(super) bootstrap_stage: Option<String>,
}

/// VMs in `vms` that ended within the window without ever enrolling.
/// A create that failed outright ends in the pass that made it
/// (`ended_at == created_at`) and is not counted: no VM booted.
fn never_enrolled(vms: &[BurstVm], dry_run: bool, now: i64) -> Vec<NeverEnrolled> {
    if dry_run {
        return Vec::new();
    }
    let mut out: Vec<NeverEnrolled> = vms
        .iter()
        .filter(|v| v.enrolled_at.is_none() && v.draining_at.is_none())
        .filter_map(|v| {
            let ended = v.ended_at?;
            (ended > v.created_at && now - ended <= NEVER_ENROLLED_WINDOW_SECS).then(|| {
                NeverEnrolled {
                    drone: v.drone.clone(),
                    vm: v.vm.clone(),
                    zone: v.zone.clone(),
                    created_at: v.created_at,
                    ended_at: ended,
                    bootstrap_stage: v.bootstrap_stage.clone(),
                }
            })
        })
        .collect();
    out.sort_by_key(|n| (n.ended_at, n.created_at));
    out
}

/// The enrollment circuit breaker, persisted in the queen store.
///
/// A burst VM that the queen deletes because its drone never heartbeated
/// within `provision_grace_secs` is a failed enrollment. After
/// `breaker_failures` consecutive failures the breaker trips: the burst rule
/// creates nothing for that pool (outcome `breaker_tripped`) for `breaker_retry_secs`, then
/// lets one probe VM through (outcome `breaker_probing` while it provisions).
/// A drone's first heartbeat sets this pool's count back to zero and closes
/// its breaker. A probe that never enrolls restarts the wait, so a broken image costs one VM's
/// grace period per `breaker_retry_secs`. An operator can still close it
/// early through the audited control API. On 2026-10-27..30 every burst VM
/// crashed at boot and the queen kept creating them for three days; on
/// 2026-12-07 two intermittent misses held a breaker that needed a manual
/// reset shut for 8.5 hours while main CI starved.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Breaker {
    /// Consecutive failed enrollments since the last success or reset.
    pub(super) failures: u32,
    pub(super) tripped_at: Option<i64>,
    /// Why it tripped, with the last VM that failed.
    pub(super) reason: Option<String>,
    /// Consecutive enrolled VMs deleted for failing host invariants
    /// ([`INVARIANTS_FAILING`]). A replacement enrolling does not clear it, so
    /// an image or zone whose drones keep breaking after enrollment trips the
    /// breaker too; a VM of the pool that ends any other way clears it.
    #[serde(default)]
    pub(super) unhealthy: u32,
}

pub(crate) type Breakers = BTreeMap<String, Breaker>;

/// The legacy aggregate reports the most recently tripped active pool, or
/// the highest failure count if every pool is closed.
pub(crate) fn breaker_summary(breakers: &Breakers) -> Breaker {
    breakers
        .values()
        .max_by_key(|b| (b.tripped_at, b.failures))
        .cloned()
        .unwrap_or_default()
}

impl Breaker {
    pub(super) fn tripped(&self) -> bool {
        self.tripped_at.is_some()
    }

    /// Failures that count toward the trip threshold.
    pub(super) fn counted(&self) -> u32 {
        self.failures.saturating_add(self.unhealthy)
    }

    /// When a tripped breaker next lets a probe VM through.
    pub(crate) fn next_probe_at(&self, retry_secs: i64) -> Option<i64> {
        self.tripped_at.map(|t| t.saturating_add(retry_secs))
    }

    /// Tripped, and `retry_secs` have passed since it tripped or since the
    /// last probe failed.
    pub(super) fn probe_due(&self, retry_secs: i64, now: i64) -> bool {
        self.next_probe_at(retry_secs).is_some_and(|at| now >= at)
    }
}

/// Deletes in `actions` of VMs that never enrolled: what [`update_breaker`]
/// will count as failures once they are carried out.
fn never_enrolled_deletes(actions: &[Action], live_vms: &[&BurstVm], pool: &Pool) -> u32 {
    let n = actions
        .iter()
        .filter(|a| {
            matches!(a, Action::Delete { drone, .. } if pool.owns(drone) && live_vms.iter().any(|v| {
                &v.drone == drone && v.enrolled_at.is_none() && v.draining_at.is_none()
            }))
        })
        .count();
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// Fold one live pass into the breaker. `before` is the VM list the pass
/// started from and `after` the list once its actions were carried out;
/// `unhealthy` names the drones this pass deleted for [`INVARIANTS_FAILING`].
/// A failure is a VM deleted this pass as never enrolled (no heartbeat, no
/// drain) or one of `unhealthy`. A first heartbeat closes a tripped breaker
/// and clears the never-enrolled count; the unhealthy count is cleared only
/// when an enrolled VM of the pool ends any other way, so drones that keep
/// breaking after enrollment still trip it. A failure while tripped (a probe
/// that never enrolled) restarts its wait.
/// Returns whether this pass tripped it or re-tripped it.
pub(super) fn update_breaker(
    b: &mut Breaker,
    pool: &Pool,
    threshold: u32,
    (before, after): (&[BurstVm], &[BurstVm]),
    unhealthy: &[String],
    now: i64,
) -> bool {
    let was = |drone: &str| before.iter().find(|v| v.drone == drone);
    let ended_now = |v: &&BurstVm| {
        pool.owns(&v.drone)
            && v.ended_at == Some(now)
            && v.created_at < now
            && was(&v.drone).is_some_and(|o| o.ended_at.is_none())
    };
    if after.iter().any(|v| {
        pool.owns(&v.drone)
            && v.enrolled_at.is_some()
            && was(&v.drone).is_some_and(|o| o.enrolled_at.is_none())
    }) {
        b.failures = 0;
        b.tripped_at = None;
        b.reason = None;
    }
    if after
        .iter()
        .filter(ended_now)
        .any(|v| v.enrolled_at.is_some() && !unhealthy.contains(&v.drone))
    {
        b.unhealthy = 0;
    }
    let mut tripped_now = false;
    for v in after.iter().filter(ended_now) {
        let why = if unhealthy.contains(&v.drone) {
            b.unhealthy = b.unhealthy.saturating_add(1);
            "failed host invariants"
        } else if v.enrolled_at.is_none() && v.draining_at.is_none() {
            b.failures = b.failures.saturating_add(1);
            "never enrolled"
        } else {
            continue;
        };
        if b.counted() >= threshold {
            b.tripped_at = Some(now);
            b.reason = Some(format!(
                "{} consecutive burst VMs never enrolled or failed host invariants (last: {} in {}, {why}, deleted after {}s, bootstrap: {})",
                b.counted(),
                v.vm,
                v.zone,
                now - v.created_at,
                v.bootstrap_stage.as_deref().unwrap_or("unavailable")
            ));
            tripped_now = true;
        }
    }
    tripped_now
}

/// [`Spend`] in dollars at `hourly_cost_usd`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct SpendUsd {
    day: f64,
    month: f64,
}

/// The budget in force this pass (temporary raises applied while they last,
/// then any control override).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BudgetView {
    pub(super) drone_hours_per_day: f64,
    pub(super) drone_hours_per_month: f64,
    reserve_hours: f64,
    hourly_cost_usd: f64,
    pub(super) max_estimated_usd_per_day: Option<f64>,
    pub(super) max_estimated_usd_per_month: Option<f64>,
    /// Active raises, with each approval and expiry; absent when the base
    /// budget applies.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) temporary: Vec<TemporaryBudget>,
    /// Legacy `temporary_overrides` entries that remain active.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) temporary_overrides: Vec<TemporaryBudget>,
}

/// The view after `p`'s actions were applied to `vms`: drone counts include
/// this pass's creates and exclude its deletes.
pub(super) fn view(
    cfg: &BurstSettings,
    st: &BurstState,
    vms: &[BurstVm],
    p: &Plan,
    now: i64,
) -> BurstView {
    let max_run = cfg.gce.max_run_secs;
    let live_vms: Vec<BurstVm> = vms
        .iter()
        .filter(|v| live(v, max_run, now))
        .cloned()
        .collect();
    let small = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    let created_in = |pool: Option<&str>| {
        small(
            p.actions
                .iter()
                .filter(|a| {
                    matches!(a, Action::Create { pool: made_in, .. }
                        if pool.is_none_or(|want| want == made_in.as_str()))
                })
                .count(),
        )
    };
    let created = created_in(None);
    let pools = cfg.pools();
    let pool_views: Vec<PoolView> = pools
        .iter()
        .zip(&p.pools)
        .map(|(pool, pp)| PoolView {
            name: pool.name.clone(),
            trust: pool.trust,
            machine_type: pool.machine_type.clone(),
            max_drones: pool.max_drones,
            hourly_cost_usd: pool.hourly_cost_usd,
            zones: pool.zones.clone(),
            extra_labels: pool.extra_labels.clone(),
            demand: pp.demand.clone(),
            drones: DroneCounts {
                managed: small(live_vms.iter().filter(|v| pool.owns(&v.drone)).count()),
                provisioning: pp
                    .drones
                    .provisioning
                    .saturating_add(created_in(Some(&pool.name))),
                unmanaged: pp.drones.unmanaged,
            },
            outcome: pp.outcome,
            reason: pp.reason.clone(),
        })
        .collect();
    BurstView {
        enabled: cfg.enabled,
        dry_run: cfg.dry_run,
        max_drones: cfg.max_drones,
        budget: BudgetView {
            drone_hours_per_day: cfg.budget.drone_hours_per_day,
            drone_hours_per_month: cfg.budget.drone_hours_per_month,
            reserve_hours: cfg.budget.reserve_hours,
            hourly_cost_usd: pools.iter().map(|p| p.hourly_cost_usd).fold(0.0, f64::max),
            max_estimated_usd_per_day: cfg.budget.max_estimated_usd_per_day,
            max_estimated_usd_per_month: cfg.budget.max_estimated_usd_per_month,
            temporary: cfg.budget.temporary.clone(),
            temporary_overrides: cfg.budget.temporary_overrides.clone(),
        },
        spend: p.spend,
        spend_usd: p.spend_usd,
        over_budget: p.over_budget,
        demand: p.demand.clone(),
        drones: DroneCounts {
            managed: small(live_vms.len()),
            provisioning: p.drones.provisioning.saturating_add(created),
            unmanaged: p.drones.unmanaged,
        },
        outcome: p.outcome,
        reason: p.reason.clone(),
        vms: live_vms,
        outcomes: st.outcomes.clone(),
        counting_since: st.counting_since,
        recent: st.recent.iter().cloned().collect(),
        never_enrolled: never_enrolled(vms, cfg.dry_run, now),
        pools: pool_views,
    }
}

/// `<prefix>q<minute in hex>[-<n>]`, with the first `n` that `taken` does not
/// already hold.
fn new_name(prefix: &str, now: i64, taken: impl Fn(&str) -> bool) -> String {
    let minute = now / 60;
    let mut name = format!("{prefix}q{minute:x}");
    let mut n = 1u32;
    while taken(&name) {
        name = format!("{prefix}q{minute:x}-{n}");
        n += 1;
    }
    name
}

/// The drone and VM names for a new VM of `pool`, avoiding names `taken`
/// holds.
pub(super) fn new_vm_names(
    pool: &Pool,
    now: i64,
    taken: impl Fn(&str) -> bool,
) -> (String, String) {
    let drone = new_name(&pool.drone_prefix, now, taken);
    let vm = drone.replacen(&pool.drone_prefix, &pool.vm_prefix, 1);
    (drone, vm)
}

/// A fresh record for a VM created now.
pub(super) fn new_vm(drone: String, vm: String, zone: String, now: i64) -> BurstVm {
    BurstVm {
        drone,
        vm,
        zone,
        created_at: now,
        draining_at: None,
        ended_at: None,
        scrubbed_at: None,
        enrolled_at: None,
        bootstrap_stage: None,
    }
}

/// Carry `actions` out on a simulated fleet (dry-run). Returns what was done,
/// as decisions to log.
pub(super) fn apply_simulated(
    cfg: &BurstSettings,
    vms: &mut Vec<BurstVm>,
    actions: &[Action],
    now: i64,
) -> Vec<Decision> {
    let mut out = Vec::new();
    let pools = cfg.pools();
    for a in actions {
        let (drone, detail) = match a {
            Action::Create { pool, zone } => {
                let Some(pool) = pools.iter().find(|p| &p.name == pool) else {
                    continue;
                };
                let (drone, vm) = new_vm_names(pool, now, |n| vms.iter().any(|v| v.drone == n));
                vms.push(new_vm(drone.clone(), vm, zone.clone(), now));
                let detail = if pools.len() == 1 {
                    format!("zone {zone}")
                } else {
                    format!("zone {zone}, pool {} ({})", pool.name, pool.machine_type)
                };
                (Some(drone), detail)
            }
            Action::Drain { drone, why } => {
                set(vms, drone, |v| v.draining_at = Some(now));
                (Some(drone.clone()), (*why).to_owned())
            }
            Action::Undrain { drone } => {
                set(vms, drone, |v| v.draining_at = None);
                (Some(drone.clone()), "demand returned".to_owned())
            }
            Action::Delete { drone, why } => {
                set(vms, drone, |v| v.ended_at = Some(now));
                (Some(drone.clone()), (*why).to_owned())
            }
            Action::Scrub { drone } => {
                set(vms, drone, |v| v.scrubbed_at = Some(now));
                (Some(drone.clone()), "secrets removed".to_owned())
            }
        };
        out.push(Decision::new(now, true, a.kind(), drone, detail));
    }
    out
}

/// The quarantine reason a burst drain writes, followed by why.
pub(super) const DRAIN_REASON_PREFIX: &str = "burst: ";

/// Restore the drain marker of each live VM whose drone holds a burst drain
/// quarantine but has no `draining_at`. A drain quarantines the drone first
/// and records the marker when the pass's VM records are saved; a queen that
/// stops between the two writes would otherwise leave the drone quarantined
/// and seen as serving, so demand never undrains it and it is never deleted.
/// `quarantined` lists each quarantined drone with its reason; an operator's
/// quarantine (any other reason) is left alone.
pub(super) fn adopt_interrupted_drains<'a>(
    vms: &mut [BurstVm],
    quarantined: impl IntoIterator<Item = (&'a str, &'a str)>,
    now: i64,
) {
    for (drone, reason) in quarantined {
        if reason.starts_with(DRAIN_REASON_PREFIX) {
            set(vms, drone, |v| {
                if v.ended_at.is_none() && v.draining_at.is_none() {
                    tracing::warn!(
                        "burst: {drone} was drained without its marker; adopting the drain"
                    );
                    v.draining_at = Some(now);
                }
            });
        }
    }
}

pub(super) fn set(vms: &mut [BurstVm], drone: &str, f: impl FnOnce(&mut BurstVm)) {
    if let Some(v) = vms.iter_mut().find(|v| v.drone == drone) {
        f(v);
    }
}

#[cfg(test)]
mod tests;
