//! Queen configuration, read from a TOML or JSON file (see
//! [`crate::configfile`]). Nothing org-specific is baked in: the organization,
//! repositories, label prefix and class sizes all come from here.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::allocator::{AdmissionThresholds, WarmFloor, default_warm_floors};
use crate::classes::{Class, Classes, ClassesError, Scope};
use crate::envcontract::ContractSettings;
use crate::health::HealthSettings;
use crate::preempt::PreemptSettings;
use crate::profile::ProfileSettings;
use crate::rollout::RolloutSettings;
use crate::units::UnitSettings;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("parse config: {0}")]
    Parse(#[from] serde_json::Error),
    #[error("parse config {0}")]
    File(#[from] crate::configfile::ParseError),
    #[error("invalid classes: {0}")]
    Classes(#[from] ClassesError),
    #[error("{0}")]
    Invalid(String),
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubSettings {
    /// Organization that owns the self-hosted runners.
    pub org: String,
    /// GitHub App id (or client id).
    pub app_id: String,
    /// Local PEM key file. If neither key source is configured, use
    /// `BORG_APP_PRIVATE_KEY` for development.
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    /// Google Secret Manager resource name for the App private key. Mutually
    /// exclusive with private_key_path; requires Secret Accessor permission.
    #[serde(default)]
    pub private_key_secret: Option<String>,
    #[serde(default = "default_api_base")]
    pub api_base: String,
    #[serde(default = "default_runner_group")]
    pub runner_group_id: u64,
}

impl std::fmt::Debug for GithubSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GithubSettings")
            .field("org", &self.org)
            .field("app_id", &self.app_id)
            .field("runner_group_id", &self.runner_group_id)
            .finish_non_exhaustive()
    }
}

impl GithubSettings {
    fn validate(&self) -> Result<(), String> {
        match (&self.private_key_path, &self.private_key_secret) {
            (Some(_), Some(_)) => {
                return Err(
                    "github.private_key_path and github.private_key_secret are mutually exclusive"
                        .to_owned(),
                );
            }
            (_, Some(resource)) => {
                crate::gcp_secret_manager::validate_resource(resource).map_err(|_| {
                    "github.private_key_secret is not a valid Secret Manager resource name"
                        .to_owned()
                })?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn default_api_base() -> String {
    "https://api.github.com".to_owned()
}
fn default_runner_group() -> u64 {
    1
}

/// The opt-in supersede janitor (see [`crate::janitor`]). Present means
/// enabled; it starts in dry-run so enabling it cannot cancel anything until
/// the operator has read its log and set `dry_run` to false.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JanitorSettings {
    /// File holding a token with `actions: write` on the listed repositories.
    /// If absent, `BORG_JANITOR_TOKEN` must hold the token.
    #[serde(default)]
    pub token_path: Option<PathBuf>,
    /// Log what would be cancelled without cancelling.
    #[serde(default = "yes")]
    pub dry_run: bool,
    #[serde(default = "default_janitor_interval")]
    pub interval_secs: u64,
    /// Hard cap on cancellations (or dry-run matches) per pass.
    #[serde(default = "default_janitor_max")]
    pub max_cancels_per_pass: u32,
    /// Also cancel superseded runs that are already `in_progress`.
    #[serde(default)]
    pub cancel_running: bool,
    /// Cancel queued runs that duplicate another run of the same workflow,
    /// commit, event and pull request.
    #[serde(default)]
    pub dedupe_same_sha: bool,
    /// Workflows, by file path (`.github/workflows/ci.yml`) or name, whose
    /// pull-request runs are cancelled once the pull request is closed or
    /// merged. Leave out workflows that run on the `closed` event.
    #[serde(default)]
    pub(crate) closed_pr_workflows: Vec<String>,
    /// Workflows, by file path or name, whose `pull_request` runs are cancelled
    /// while the pull request conflicts with its base, and re-run on their own
    /// if the same head merges again (`janitor_conflicts.rs`). List only
    /// workflows whose result is useless until the conflict is gone.
    #[serde(default)]
    pub(crate) conflicting_pr_workflows: Vec<String>,
    /// Branches whose queued `push` runs are cancelled when a newer run of the
    /// same workflow on the branch is queued or running. Running push runs
    /// are never cancelled.
    #[serde(default)]
    pub(crate) superseded_push_branches: Vec<String>,
    /// Workflows, by file path (`.github/workflows/platform-ci.yml`) or name,
    /// whose push runs on `superseded_push_branches` may be superseded. Empty
    /// means every workflow. Delivery workflows (image publication,
    /// promotion) must not be listed: their runs are not a batch verdict,
    /// each commit has its own concurrency group, and their own supersession
    /// and catch-up jobs only run if the run is left to finish (2026-11-09: a
    /// red publish run was cancelled before its catch-up re-dispatch ran).
    #[serde(default)]
    pub(crate) superseded_push_workflows: Vec<String>,
    /// Delivery workflows (image publication, releases), by file path or
    /// name, whose push runs on `superseded_push_branches` are cancelled when
    /// a newer run of the same workflow on the branch is queued or running,
    /// but only while none of their jobs has started. A started delivery run
    /// is never cancelled here, whatever `cancel_running` says: its
    /// supersession and catch-up jobs run only if it is left to finish
    /// (2026-11-09). List a workflow only when its newest run covers what an
    /// older one would publish (for publish.yml: images selected by a missing
    /// registry closure tag, Maestro included since #26522).
    #[serde(default)]
    pub(crate) superseded_unstarted_workflows: Vec<String>,
    /// Per `superseded_unstarted_workflows` entry (the same path or name),
    /// the jobs that do not count as the run having started, by name (a
    /// parenthesized matrix or display suffix also matches). List only jobs
    /// that decide what to publish and publish nothing themselves, such as
    /// publish.yml's `changes` selection. Those get a light runner within
    /// seconds of every push, so without this list every run counts as
    /// started and none is superseded while its publish jobs wait for a
    /// runner. Any job not listed still protects its run once it starts. A
    /// workflow with no entry keeps the rule above: any started job.
    #[serde(default)]
    pub(crate) superseded_unstarted_light_jobs: BTreeMap<String, Vec<String>>,
    /// Minutes after which a delivery run the janitor cancelled, and that
    /// GitHub still lists as unfinished with none of its counted jobs
    /// started, is force-cancelled. Unset: never.
    #[serde(default)]
    pub(crate) superseded_unstarted_force_cancel_after_mins: Option<u64>,
    /// Cancel `merge_group` runs whose merge-queue branch
    /// (`gh-readonly-queue/...`) no longer exists: the queue entry merged or
    /// left the queue, so the run's verdict is moot. Running ones too only
    /// with `cancel_running`. A run's own self-cancel step cannot do this for
    /// jobs that never get a runner (2026-11-16: 185 such jobs, from runs of
    /// already-merged pull requests, took main's runners ahead of main).
    #[serde(default)]
    pub(crate) dead_merge_queue_runs: bool,
    /// Repositories the janitor passes over. Default: every queen `repos`
    /// entry. Set it when the queen watches repositories (for alias lanes)
    /// whose runs must not be deduplicated or superseded by these generic
    /// rules, for example a deploy repository's audit or apply runs.
    #[serde(default)]
    repos: Option<Vec<String>>,
    /// Promotion workflows whose superseded and stale runs are cancelled (see
    /// [`PromotionSupersede`]). Each block names its own repository and
    /// workflow; nothing else in that repository is touched.
    #[serde(default)]
    pub(crate) superseded_promotions: Vec<PromotionSupersede>,
    /// App credential for reading source repositories' contents (the
    /// promotion rules' ancestry compare). The janitor's own token usually
    /// has `actions` only, and GitHub answers 403 to a compare without
    /// `contents: read`. Tokens are down-scoped to `contents: read` on the
    /// listed repositories.
    #[serde(default)]
    pub compare_auth: Option<MirrorAuthSettings>,
}

/// One promotion workflow the janitor thins (see `crate::janitor`). Runs are
/// matched by the workflow's run name, `Promote runtime images sha-<sha>
/// services=<a,b> ... source-event=<event>`, so one service set's runs are
/// only ever compared with runs that cover the same services.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionSupersede {
    /// Repository holding the workflow, `owner/name`.
    pub(crate) repo: String,
    /// Log what this block would cancel without cancelling. Defaults to true
    /// even when the janitor itself is live; the janitor's own `dry_run` also
    /// applies.
    #[serde(default = "yes")]
    pub(crate) dry_run: bool,
    /// Workflow file path, for example `.github/workflows/promote-runtime-images.yml`.
    pub(crate) workflow: String,
    /// Source repository per `source-event`, used to prove that a newer run's
    /// sha is the same as or ahead of an older run's. An event with no entry
    /// is never cancelled.
    #[serde(default)]
    pub(crate) source_repos: BTreeMap<String, String>,
    /// A run older than this is cancelled once a newer run covering its
    /// services has succeeded, unless a mutation job of it is running.
    #[serde(default = "default_promotion_stale_hours")]
    pub(crate) stale_after_hours: u64,
    /// A run cancelled by the janitor that is still not finished this long
    /// afterwards is force-cancelled.
    #[serde(default = "default_promotion_force_mins")]
    pub(crate) force_cancel_after_mins: u64,
    /// A queued run with no job records this old is cancelled whatever its
    /// name says.
    #[serde(default = "default_promotion_ghost_hours")]
    pub(crate) ghost_after_hours: u64,
    /// Seconds between sweeps of this workflow (each costs a few API reads per
    /// queued run).
    #[serde(default = "default_promotion_sweep_secs")]
    pub(crate) sweep_secs: u64,
    /// The job that mutates production. A pending run whose apply job ran is
    /// only cancelled by the stale rule.
    #[serde(default = "default_promotion_apply_job")]
    pub(crate) apply_job: String,
    /// Jobs a run is never cancelled during.
    #[serde(default = "default_promotion_mutation_jobs")]
    pub(crate) mutation_jobs: Vec<String>,
}

fn default_promotion_stale_hours() -> u64 {
    6
}
fn default_promotion_force_mins() -> u64 {
    10
}
fn default_promotion_ghost_hours() -> u64 {
    24
}
fn default_promotion_sweep_secs() -> u64 {
    300
}
fn default_promotion_apply_job() -> String {
    "apply-platform-production".into()
}
fn default_promotion_mutation_jobs() -> Vec<String> {
    vec![
        "apply-platform-production".into(),
        "rollback-verified-bad".into(),
    ]
}

impl JanitorSettings {
    /// The repositories one pass covers, given the queen's own list.
    pub(crate) fn pass_repos<'a>(&'a self, queen_repos: &'a [String]) -> &'a [String] {
        self.repos.as_deref().unwrap_or(queen_repos)
    }
}

fn yes() -> bool {
    true
}
fn default_janitor_interval() -> u64 {
    60
}
fn default_janitor_max() -> u32 {
    20
}

/// Cost-aware placement. A paid cloud drone (one whose name matches
/// `drone_expiry.burst_prefixes`) scores `burst_cost_permille - 1000` below an
/// otherwise equal owned host (the allocator's cost term), so the
/// allocator fills idle owned hosts first and a burst drone only gets work
/// owned hosts have no room or admission for. A burst drone that stops getting
/// leases then drains on the burst rule's idle timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PlacementSettings {
    /// Accepted and ignored when `false`, so a config written for the removed
    /// comparison mode still loads; `true` is rejected.
    dry_run: bool,
    /// Relative slot-hour cost of a burst drone (1000 = owned). The default,
    /// 5000, outweighs the largest speed and idle terms, so a faster idle
    /// burst drone still loses to an owned host with room.
    pub(crate) burst_cost_permille: u32,
}

impl Default for PlacementSettings {
    fn default() -> Self {
        Self {
            dry_run: false,
            burst_cost_permille: 5000,
        }
    }
}

impl PlacementSettings {
    /// The cost the allocator should see for `drone` when the cost applies.
    pub(crate) fn cost_for(&self, expiry: &DroneExpirySettings, drone: &str) -> u32 {
        if expiry.is_burst(drone) {
            self.burst_cost_permille
        } else {
            crate::allocator::OWNED_COST_PERMILLE
        }
    }
}

/// A drone silent past `drone_stale_secs` is `stale`: it holds no
/// schedulable capacity. One silent past its expiry is removed (token and
/// lease records with it) and the removal is logged as a health event.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DroneExpirySettings {
    /// Remove a drone silent this long; 0 never removes.
    after_secs: i64,
    /// Name prefixes of short-lived cloud drones (for example `gcp-burst-`).
    burst_prefixes: Vec<String>,
    /// Remove a drone matching `burst_prefixes` silent this long; 0 never.
    burst_after_secs: i64,
}

impl Default for DroneExpirySettings {
    fn default() -> Self {
        Self {
            after_secs: 7 * 86_400,
            burst_prefixes: Vec::new(),
            burst_after_secs: 1800,
        }
    }
}

impl DroneExpirySettings {
    /// A short-lived, paid cloud drone (its name has a `burst_prefixes`
    /// prefix), as opposed to owned hardware.
    pub(crate) fn is_burst(&self, name: &str) -> bool {
        self.burst_prefixes
            .iter()
            .any(|p| name.starts_with(p.as_str()))
    }

    /// The silence after which `name` is removed, if ever.
    pub(crate) fn expiry_for(&self, name: &str) -> Option<i64> {
        let secs = if self.is_burst(name) {
            self.burst_after_secs
        } else {
            self.after_secs
        };
        (secs > 0).then_some(secs)
    }
}

/// Raise a `capacity_starved` health event when main demand of a class stays
/// unmet while the fleet's schedulable slots for it are at most `max_slots`
/// for `after_secs`, and `capacity_restored` when that ends.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CapacityAlarmSettings {
    pub(crate) enabled: bool,
    pub(crate) classes: Vec<Class>,
    pub(crate) max_slots: u32,
    pub(crate) after_secs: i64,
    /// A main job queued this long raises `job_stuck`, naming the job,
    /// whatever class demand says; 0 turns it off.
    pub(crate) job_wait_secs: i64,
    /// The same for a deploy job. Shorter: a deploy job normally starts
    /// within minutes, and production waits on it.
    pub(crate) deploy_job_wait_secs: i64,
}

impl CapacityAlarmSettings {
    /// How long a job of `scope` may queue before it is stuck. `None`: never,
    /// as for pull-request jobs, which yield to main by design.
    pub(crate) fn job_wait_for(&self, scope: Scope) -> Option<i64> {
        let secs = match scope {
            Scope::Deploy => self.deploy_job_wait_secs,
            Scope::Main => self.job_wait_secs,
            Scope::Pr => 0,
        };
        (self.enabled && secs > 0).then_some(secs)
    }
}

impl Default for CapacityAlarmSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            classes: vec![Class::Heavy, Class::Medium],
            max_slots: 2,
            after_secs: 600,
            job_wait_secs: 3600,
            deploy_job_wait_secs: 720,
        }
    }
}

/// Standby deploy runners; present means enabled. See `docs/operations.md`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandbySettings {
    /// Classes each deploy or deploy-only drone keeps standby runners for.
    pub classes: Vec<Class>,
    /// Standby runners per drone and class, 1 to 4.
    pub per_drone: u32,
}

impl StandbySettings {
    fn validate(&self) -> Result<(), String> {
        if self.classes.is_empty() {
            return Err("standby.classes must not be empty".to_owned());
        }
        if !(1..=4).contains(&self.per_drone) {
            return Err("standby.per_drone must be between 1 and 4".to_owned());
        }
        Ok(())
    }
}

/// Admission by CPU pressure; present means enabled. See
/// [`crate::allocator::AdmissionThresholds`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionSettings {
    /// From this `cpu some avg10` (permille) a drone takes no new
    /// pull-request grants.
    pub psi_soft_pm: u16,
    /// From this pressure a drone takes, besides deploy work, only light main
    /// grants: no medium or heavy main work. Optional; between `psi_soft_pm`
    /// and `psi_hard_pm`. Unset, the drone goes from pull-request blocked
    /// straight to closed.
    #[serde(default)]
    psi_light_only_pm: Option<u16>,
    /// From this pressure a drone takes no new grants at all.
    pub psi_hard_pm: u16,
    /// A drone's reported pressure older than this counts as unknown.
    pub facts_max_age_secs: i64,
    /// From this `memory some avg10` (permille; the higher of what the drone
    /// sees and its host view) a drone takes only light main and deploy work.
    #[serde(default = "default_mem_psi_light_only_pm")]
    mem_psi_light_only_pm: u16,
    /// From this memory pressure a drone takes no new grant.
    #[serde(default = "default_mem_psi_hard_pm")]
    mem_psi_hard_pm: u16,
    /// A drone leaves a restrictive admission state only once its pressure is
    /// this far below the threshold (permille of it), so it does not flap.
    #[serde(default = "default_hysteresis_pm")]
    hysteresis_pm: u16,
    /// Memory kept free on a node whose drones report a host view, for the
    /// node's other guests (MiB). One fleet-wide value, not per host.
    #[serde(default = "default_host_reserve_mem_mib")]
    pub(crate) host_reserve_mem_mib: u64,
}

fn default_mem_psi_light_only_pm() -> u16 {
    100
}

fn default_mem_psi_hard_pm() -> u16 {
    250
}

fn default_hysteresis_pm() -> u16 {
    200
}

fn default_host_reserve_mem_mib() -> u64 {
    4096
}

impl AdmissionSettings {
    pub fn thresholds(&self) -> AdmissionThresholds {
        AdmissionThresholds {
            psi_soft_pm: self.psi_soft_pm,
            psi_light_only_pm: self.psi_light_only_pm.unwrap_or(self.psi_hard_pm),
            psi_hard_pm: self.psi_hard_pm,
            mem_psi_light_only_pm: self.mem_psi_light_only_pm,
            mem_psi_hard_pm: self.mem_psi_hard_pm,
            hysteresis_pm: self.hysteresis_pm,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if self.psi_soft_pm == 0 || self.psi_soft_pm > self.psi_hard_pm || self.psi_hard_pm > 1000 {
            return Err("admission needs 0 < psi_soft_pm <= psi_hard_pm <= 1000".to_owned());
        }
        if let Some(l) = self.psi_light_only_pm
            && !(self.psi_soft_pm..=self.psi_hard_pm).contains(&l)
        {
            return Err(
                "admission needs psi_soft_pm <= psi_light_only_pm <= psi_hard_pm".to_owned(),
            );
        }
        if self.facts_max_age_secs <= 0 {
            return Err("admission.facts_max_age_secs must be positive".to_owned());
        }
        if self.mem_psi_light_only_pm == 0
            || self.mem_psi_light_only_pm > self.mem_psi_hard_pm
            || self.mem_psi_hard_pm > 1000
        {
            return Err(
                "admission needs 0 < mem_psi_light_only_pm <= mem_psi_hard_pm <= 1000".to_owned(),
            );
        }
        if self.hysteresis_pm >= 1000 {
            return Err("admission.hysteresis_pm must be below 1000".to_owned());
        }
        Ok(())
    }
}

/// Pull-request fairness; present means on. Main demand is served before
/// pull-request demand, so a main queue that never empties starves pull
/// requests forever. With this block, once main has taken
/// `main_grants_between` grants of a class in a row, the next grant of that
/// class goes to pull-request demand that has waited `after_secs`; main
/// keeps every other grant. See [`crate::allocator::PrTurn`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrFairnessSettings {
    /// Pull-request demand that has waited this long is starving.
    pub(crate) after_secs: u64,
    /// Consecutive main grants of a class before its starving pull-request
    /// demand gets one. 0 gives pull requests one grant every pass.
    #[serde(default = "default_main_grants_between")]
    pub(crate) main_grants_between: u32,
}

fn default_main_grants_between() -> u32 {
    2
}

fn default_pr_fairness() -> Option<PrFairnessSettings> {
    Some(PrFairnessSettings {
        after_secs: 900,
        main_grants_between: default_main_grants_between(),
    })
}

/// Each lease runs under a memory limit of its class's memory plus
/// `headroom_pct`, with `memory.high` at `high_pct` of that limit
/// ([`crate::drone::memlimit`]). One job over it is OOM-killed alone instead
/// of taking the whole host or container with it.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeaseMemorySettings {
    pub(crate) headroom_pct: u32,
    pub(crate) high_pct: u32,
}

impl Default for LeaseMemorySettings {
    fn default() -> Self {
        Self {
            headroom_pct: 50,
            high_pct: 90,
        }
    }
}

impl LeaseMemorySettings {
    /// The limit of a lease whose class reserves `class_mem_mib`.
    pub(crate) fn limit(&self, class_mem_mib: u64) -> crate::drone::memlimit::LeaseMemory {
        let max_mib = class_mem_mib.saturating_mul(100 + u64::from(self.headroom_pct)) / 100;
        let max_bytes = max_mib.saturating_mul(1 << 20);
        crate::drone::memlimit::LeaseMemory {
            max_bytes,
            high_bytes: max_bytes / 100 * u64::from(self.high_pct),
        }
    }

    fn validate(&self) -> Result<(), String> {
        if !(1..=100).contains(&self.high_pct) {
            return Err("lease_memory.high_pct must be between 1 and 100".to_owned());
        }
        Ok(())
    }
}

fn default_lease_memory() -> Option<LeaseMemorySettings> {
    Some(LeaseMemorySettings::default())
}

/// `false`/`null` turns a settings block off; `true` is an error.
fn settings_or_off<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum SettingsOrOff<T> {
        Settings(T),
        Off(bool),
    }
    match Option::<SettingsOrOff<T>>::deserialize(d)? {
        None | Some(SettingsOrOff::Off(false)) => Ok(None),
        Some(SettingsOrOff::Settings(s)) => Ok(Some(s)),
        Some(SettingsOrOff::Off(true)) => Err(serde::de::Error::custom(
            "expected a settings block, or false to disable",
        )),
    }
}

impl PrFairnessSettings {
    fn validate(&self) -> Result<(), String> {
        if self.after_secs == 0 {
            return Err("pr_fairness.after_secs must be positive".to_owned());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueenConfig {
    pub github: GithubSettings,
    /// Repositories (`owner/name`) whose queued jobs are served.
    pub repos: Vec<String>,
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    pub db_path: PathBuf,
    /// Cross-host GCS lease and authority snapshot used by the Queen armada.
    #[serde(default)]
    pub leadership: Option<LeadershipSettings>,
    /// Let two processes on this host take turns serving the same SQLite file.
    /// Kept for development and the local single-host failover harness only.
    #[serde(default)]
    pub local_leader: Option<crate::lead::LeadSettings>,
    #[serde(default = "default_runner_prefix")]
    pub runner_prefix: String,
    #[serde(default = "default_work_folder")]
    pub work_folder: String,
    #[serde(default = "ten")]
    pub poll_interval_secs: u64,
    /// A lease whose runner has not come online within this long is expired.
    #[serde(default = "default_lease_ttl")]
    pub lease_ttl_secs: i64,
    /// Hard ceiling on a lease's lifetime.
    #[serde(default = "default_lease_max")]
    pub lease_max_secs: i64,
    /// A pending lease whose runner has been online and idle this long, with
    /// no queued job of its class and scope left for it (beyond the warm
    /// floor), is released so its slot and its drone free up.
    #[serde(default = "default_idle_pending_release")]
    pub idle_pending_release_secs: i64,
    /// A drone silent for longer than this gets no new leases.
    #[serde(default = "default_drone_stale")]
    pub drone_stale_secs: i64,
    /// When silent drones are removed; see [`DroneExpirySettings`].
    #[serde(default)]
    pub(crate) drone_expiry: DroneExpirySettings,
    /// The fleet-capacity alarm; see [`CapacityAlarmSettings`].
    #[serde(default)]
    pub(crate) capacity_alarm: CapacityAlarmSettings,
    /// Demand older than this triggers the starvation guard. `false` (or JSON
    /// `null`) disables it; TOML has no null.
    #[serde(default = "default_starvation", deserialize_with = "secs_or_off")]
    pub starvation_after_secs: Option<u64>,
    /// Pull-request turns while main demand never runs dry; on by default
    /// (900 s, 2 main grants between). `false` (or JSON `null`) disables it.
    #[serde(default = "default_pr_fairness", deserialize_with = "settings_or_off")]
    pub(crate) pr_fairness: Option<PrFairnessSettings>,
    /// The memory limit sent with each lease grant; on by default. `false`
    /// (or JSON `null`) sends none, so leases run without a limit.
    #[serde(default = "default_lease_memory", deserialize_with = "settings_or_off")]
    pub(crate) lease_memory: Option<LeaseMemorySettings>,
    #[serde(default)]
    pub classes: Classes,
    #[serde(default = "default_warm_floors")]
    pub warm_floors: Vec<WarmFloor>,
    /// The build environment contract checked before work is placed on a drone;
    /// off by default. See [`crate::envcontract`].
    #[serde(default)]
    pub env_contract: ContractSettings,
    /// Work units (gate and hook runs) and their API; off by default. See
    /// [`crate::units`].
    #[serde(default)]
    pub units: UnitSettings,
    /// Gating of the rollout of `rollout_target_version`; see
    /// [`crate::rollout`]. Gated only when `previous_version` is set.
    #[serde(default)]
    pub rollout: RolloutSettings,
    /// Learned per-drone profiles that feed placement; see [`crate::profile`].
    #[serde(default)]
    pub profiles: ProfileSettings,
    /// Learned per-job memory reservations; on by default. See
    /// [`crate::jobmem`].
    #[serde(default)]
    pub job_memory: crate::jobmem::JobMemorySettings,
    /// Cost-aware placement: owned hosts before paid cloud drones.
    #[serde(default)]
    pub(crate) placement: PlacementSettings,
    /// Written after each successful pass once a drone has heartbeated to
    /// this process; `borg update` waits for it after a swap and rolls back
    /// without it. Absent: not written.
    #[serde(default)]
    pub(crate) health_file: Option<PathBuf>,
    /// Host-health thresholds, decay and cooldown; see [`crate::health`].
    #[serde(default)]
    pub health: HealthSettings,
    /// Jobs whose runner host was lost: classification, the suspect
    /// cool-down and the one automatic rerun; on by default. See
    /// [`crate::hostlost`].
    #[serde(default)]
    pub host_lost: crate::hostlost::HostLostSettings,
    /// Job telemetry older than this is deleted.
    #[serde(default = "default_telemetry_days")]
    pub telemetry_retention_days: u32,
    /// The borg version drones should run. Only reported (`/metrics`,
    /// `/status`): drones update themselves, the queen never forces it.
    #[serde(default)]
    pub rollout_target_version: Option<String>,
    /// Absent (the default) disables standby deploy runners.
    #[serde(default)]
    pub standby: Option<StandbySettings>,
    /// Absent (the default) disables admission by CPU pressure.
    #[serde(default)]
    pub admission: Option<AdmissionSettings>,
    /// Absent (the default) disables the supersede janitor.
    #[serde(default)]
    pub supersede_janitor: Option<JanitorSettings>,
    /// Absent (the default) disables preemption; see [`crate::preempt`].
    #[serde(default)]
    pub preemption: Option<PreemptSettings>,
    /// Absent (the default) disables git mirror credentials; see
    /// [`crate::mirror_auth`].
    #[serde(default)]
    pub mirror_auth: Option<MirrorAuthSettings>,
    /// Absent (the default) disables the git copy; see [`crate::git_copy`].
    #[serde(default)]
    pub git_copy: Option<crate::git_copy::GitCopySettings>,
    /// Absent disables burst capacity; see [`crate::burst`]. Dry-run by
    /// default; `dry_run: false` needs the `gce` credential and bootstrap
    /// inputs and makes the queen create and delete real VMs.
    #[serde(default)]
    pub burst: Option<crate::burst::BurstSettings>,
    /// Absent (the default) disables the authenticated control API; see
    /// [`crate::control`].
    #[serde(default)]
    pub control: Option<ControlSettings>,
    /// Absent (the default) disables the head watcher; see [`crate::heads`].
    #[serde(default)]
    pub heads: Option<crate::heads::HeadsSettings>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeadershipSettings {
    /// Set false while provisioning the shared store and seeding its first
    /// authority object. An omitted value enables shared leadership.
    #[serde(default = "leadership_enabled_by_default")]
    pub enabled: bool,
    pub bucket: String,
    pub renew_secs: u64,
    pub ttl_secs: u64,
    /// Base URL drones and sibling queens can reach this instance at.
    #[serde(default)]
    pub advertise_url: Option<String>,
    #[serde(default)]
    pub credentials_path: Option<PathBuf>,
}

fn leadership_enabled_by_default() -> bool {
    true
}

impl LeadershipSettings {
    pub fn lease_settings(&self) -> crate::lead::LeadSettings {
        crate::lead::LeadSettings {
            renew_secs: self.renew_secs,
            ttl_secs: self.ttl_secs,
        }
    }

    fn validate(&self) -> Result<(), String> {
        let lease = self.lease_settings();
        lease.validate().map_err(|e| e.to_string())?;
        if !(3..=63).contains(&self.bucket.len())
            || !self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        {
            return Err("leadership.bucket must be a valid lowercase GCS bucket name".into());
        }
        if self.enabled {
            let Some(url) = self.advertise_url.as_deref() else {
                return Err(
                    "leadership.advertise_url is required when shared leadership is enabled".into(),
                );
            };
            let parsed = reqwest::Url::parse(url)
                .map_err(|_| "leadership.advertise_url must be an absolute http(s) URL")?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.query().is_some()
                || parsed.fragment().is_some()
            {
                return Err("leadership.advertise_url must be an absolute http(s) base URL without credentials, query or fragment".into());
            }
        }
        if self
            .credentials_path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err("leadership.credentials_path must not be empty".into());
        }
        Ok(())
    }
}

/// The authenticated control API (`/v1/control/*`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlSettings {
    /// File holding the bearer token (first line), readable only by the
    /// queen's user. Read once at start.
    pub token_path: PathBuf,
}

/// A second GitHub App, held by the queen only, whose short-lived read-only
/// installation tokens let drones refresh private git mirrors.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MirrorAuthSettings {
    /// The mirror App's id (or client id).
    pub app_id: String,
    /// PEM private key file. If absent, `BORG_MIRROR_APP_PRIVATE_KEY` must
    /// hold the PEM text.
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    /// Bare repository names in `github.org` the token may read.
    pub repositories: Vec<String>,
}

impl MirrorAuthSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        let bad = |msg: &str| Err(ConfigError::Invalid(msg.to_owned()));
        if self.app_id.is_empty() {
            return bad("mirror_auth.app_id is required");
        }
        if self.repositories.is_empty() {
            return bad("mirror_auth.repositories must name at least one repository");
        }
        if self.repositories.iter().any(|r| {
            r.is_empty()
                || r.contains('/')
                || r.chars().any(|c| c.is_whitespace() || c.is_control())
        }) {
            return bad("every mirror_auth.repositories entry must be a bare repository name");
        }
        Ok(())
    }

    /// The App private key: `private_key_path`, else `env_pem` (the value of
    /// `BORG_MIRROR_APP_PRIVATE_KEY`).
    pub fn private_key(&self, env_pem: Option<String>) -> Result<Vec<u8>, ConfigError> {
        match (&self.private_key_path, env_pem) {
            (Some(path), _) => std::fs::read(path).map_err(|e| {
                ConfigError::Invalid(format!(
                    "read mirror_auth.private_key_path {}: {e}",
                    path.display()
                ))
            }),
            (None, Some(pem)) if !pem.trim().is_empty() => Ok(pem.into_bytes()),
            (None, _) => Err(ConfigError::Invalid(
                "set mirror_auth.private_key_path or BORG_MIRROR_APP_PRIVATE_KEY".to_owned(),
            )),
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}
fn default_runner_prefix() -> String {
    "borg".to_owned()
}
fn default_work_folder() -> String {
    "_work".to_owned()
}
fn ten() -> u64 {
    10
}
fn default_lease_ttl() -> i64 {
    300
}
fn default_lease_max() -> i64 {
    6 * 3600
}
fn default_idle_pending_release() -> i64 {
    180
}
fn default_drone_stale() -> i64 {
    60
}
#[allow(
    clippy::unnecessary_wraps,
    reason = "serde default for an Option field"
)]
fn default_telemetry_days() -> u32 {
    30
}
fn default_starvation() -> Option<u64> {
    Some(120)
}

/// Seconds, or `false`/`null` for off.
fn secs_or_off<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum SecsOrOff {
        Secs(u64),
        Off(bool),
    }
    match Option::<SecsOrOff>::deserialize(d)? {
        None | Some(SecsOrOff::Off(false)) => Ok(None),
        Some(SecsOrOff::Secs(s)) => Ok(Some(s)),
        Some(SecsOrOff::Off(true)) => Err(serde::de::Error::custom(
            "expected seconds, or false to disable",
        )),
    }
}

impl QueenConfig {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        let cfg: Self = crate::configfile::parse(path, &text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let cfg: Self = crate::configfile::parse(Path::new("config.toml"), text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_json(json: &str) -> Result<Self, ConfigError> {
        let cfg: Self = serde_json::from_str(json)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        self.classes.validate()?;
        let bad = |msg: &str| Err(ConfigError::Invalid(msg.to_owned()));
        if let Some(leadership) = &self.leadership {
            leadership.validate().map_err(ConfigError::Invalid)?;
        }
        if let Some(problem) = self
            .heads
            .as_ref()
            .and_then(crate::heads::HeadsSettings::problem)
        {
            return Err(ConfigError::Invalid(problem));
        }
        if let Some(lead) = &self.local_leader {
            lead.validate()
                .map_err(|e| ConfigError::Invalid(e.to_string()))?;
        }
        if self
            .leadership
            .as_ref()
            .is_some_and(|settings| settings.enabled)
            && self.local_leader.is_some()
        {
            return bad("leadership and local_leader cannot both be configured");
        }
        if let Some(m) = &self.mirror_auth {
            m.validate()?;
        }
        if let Some(copy) = &self.git_copy {
            copy.validate().map_err(ConfigError::Invalid)?;
        }
        if self.github.org.is_empty() || self.github.app_id.is_empty() {
            return bad("github.org and github.app_id are required");
        }
        self.github.validate().map_err(ConfigError::Invalid)?;
        if self.repos.is_empty() {
            return bad("repos must name at least one owner/name repository");
        }
        if self
            .repos
            .iter()
            .any(|r| r.split('/').filter(|p| !p.is_empty()).count() != 2)
        {
            return bad("every repos entry must look like owner/name");
        }
        let prefix_ok = !self.runner_prefix.is_empty()
            && self
                .runner_prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if !prefix_ok {
            return bad("runner_prefix must be non-empty alphanumerics and dashes");
        }
        if self.poll_interval_secs == 0
            || self.lease_ttl_secs <= 0
            || self.lease_max_secs <= 0
            || self.idle_pending_release_secs <= 0
        {
            return bad(
                "poll_interval_secs, lease_ttl_secs, lease_max_secs and idle_pending_release_secs must be positive",
            );
        }
        if self.telemetry_retention_days == 0 {
            return bad("telemetry_retention_days must be at least 1");
        }
        self.env_contract.validate().map_err(ConfigError::Invalid)?;
        self.units.validate().map_err(ConfigError::Invalid)?;
        self.rollout.validate().map_err(ConfigError::Invalid)?;
        if let Some(m) = &self.lease_memory {
            m.validate().map_err(ConfigError::Invalid)?;
        }
        self.profiles.validate().map_err(ConfigError::Invalid)?;
        self.job_memory.validate().map_err(ConfigError::Invalid)?;
        self.health.validate().map_err(ConfigError::Invalid)?;
        self.host_lost.validate().map_err(ConfigError::Invalid)?;
        if let Some(a) = &self.admission {
            a.validate().map_err(ConfigError::Invalid)?;
        }
        if let Some(f) = &self.pr_fairness {
            f.validate().map_err(ConfigError::Invalid)?;
        }
        if let Some(st) = &self.standby {
            st.validate().map_err(ConfigError::Invalid)?;
        }
        if let Some(j) = &self.supersede_janitor
            && (j.interval_secs == 0 || j.max_cancels_per_pass == 0)
        {
            return bad(
                "supersede_janitor interval_secs and max_cancels_per_pass must be positive",
            );
        }
        if let Some(j) = &self.supersede_janitor
            && let Some(repos) = &j.repos
            && repos.iter().any(|r| !self.repos.contains(r))
        {
            return bad("supersede_janitor repos must be a subset of the queen's repos");
        }
        if let Some(m) = self
            .supersede_janitor
            .as_ref()
            .and_then(|j| j.compare_auth.as_ref())
        {
            m.validate()?;
        }
        if let Some(p) = &self.preemption {
            p.validate().map_err(ConfigError::Invalid)?;
        }
        if self.placement.dry_run {
            return bad("placement.dry_run was removed: the burst cost always applies");
        }
        if !(crate::allocator::OWNED_COST_PERMILLE..=100_000)
            .contains(&self.placement.burst_cost_permille)
        {
            return bad("placement.burst_cost_permille must be between 1000 and 100000");
        }
        if let Some(b) = &self.burst {
            b.validate().map_err(ConfigError::Invalid)?;
            for pool in b.pools() {
                if !self
                    .drone_expiry
                    .burst_prefixes
                    .iter()
                    .any(|p| pool.drone_prefix.starts_with(p.as_str()))
                {
                    return Err(ConfigError::Invalid(format!(
                        "burst.drone_prefix {:?} (pool {}) must be covered by drone_expiry.burst_prefixes",
                        pool.drone_prefix, pool.name
                    )));
                }
                // A class or disk label would be dropped from the drone's
                // runners, so a job asking for it would never be pinned.
                if self.classes.sanitize_extra_labels(&pool.extra_labels) != pool.extra_labels {
                    return Err(ConfigError::Invalid(format!(
                        "burst pool {} extra_labels must be distinct runner labels that are not class or disk labels",
                        pool.name
                    )));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classes::Scope;

    const MIN: &str = r#"{"github":{"org":"example-org","app_id":"1"},"repos":["example-org/app"],"db_path":"/tmp/q.db"}"#;

    #[test]
    fn github_private_key_secret_requires_a_valid_exclusive_resource_reference() {
        let valid = MIN.replace(
            r#""app_id":"1""#,
            r#""app_id":"1","private_key_secret":"projects/example-project/secrets/borg-app-key/versions/latest""#,
        );
        let settings = QueenConfig::from_json(&valid).unwrap().github;
        assert!(!format!("{settings:?}").contains("borg-app-key"));

        for fields in [
            r#""private_key_secret":"projects/example-project/secrets/borg-app-key/versions/0""#,
            r#""private_key_path":"/etc/borg/app.pem","private_key_secret":"projects/example-project/secrets/borg-app-key/versions/latest""#,
        ] {
            let invalid = MIN.replace(r#""app_id":"1""#, &format!(r#""app_id":"1",{fields}"#));
            assert!(QueenConfig::from_json(&invalid).is_err(), "{fields}");
        }
    }

    #[test]
    fn minimal_config_gets_defaults() {
        let c = QueenConfig::from_json(MIN).unwrap();
        assert_eq!(c.poll_interval_secs, 10);
        assert_eq!(c.starvation_after_secs, Some(120));
        assert_eq!(c.github.api_base, "https://api.github.com");
        assert_eq!(c.warm_floors, default_warm_floors());
        assert_eq!(c.listen.ip().to_string(), "127.0.0.1");
    }

    #[test]
    fn shared_leadership_defaults_enabled_and_can_be_staged_off() {
        let leadership = r#"{"bucket":"borg-leadership","renew_secs":10,"ttl_secs":30,"advertise_url":"https://queen.example.test"}"#;
        let enabled = MIN.replace(
            "\"repos\"",
            &format!("\"leadership\":{leadership},\"repos\""),
        );
        assert!(
            QueenConfig::from_json(&enabled)
                .unwrap()
                .leadership
                .unwrap()
                .enabled
        );

        let staged = leadership.replace("{", "{\"enabled\":false,");
        let staged = MIN.replace("\"repos\"", &format!("\"leadership\":{staged},\"repos\""));
        assert!(
            !QueenConfig::from_json(&staged)
                .unwrap()
                .leadership
                .unwrap()
                .enabled
        );
    }

    fn with_mirror(block: &str) -> String {
        MIN.replace("\"repos\"", &format!("\"mirror_auth\":{block},\"repos\""))
    }

    #[test]
    fn git_copy_is_off_unless_present_and_validated() {
        assert!(QueenConfig::from_json(MIN).unwrap().git_copy.is_none());
        let with =
            |block: &str| MIN.replace("\"repos\"", &format!("\"git_copy\":{block},\"repos\""));
        let c = QueenConfig::from_json(&with(
            r#"{"root":"/var/lib/borg/git","repositories":["example-org/app"]}"#,
        ))
        .unwrap();
        let copy = c.git_copy.unwrap();
        assert_eq!(copy.follow_interval_secs, 15);
        assert_eq!(copy.upstream_base, "https://github.com");
        for bad in [
            r#"{"root":"git","repositories":["example-org/app"]}"#,
            r#"{"root":"/var/lib/borg/git","repositories":[]}"#,
            r#"{"root":"/var/lib/borg/git","repositories":["app"]}"#,
            r#"{"root":"/var/lib/borg/git","repositories":["example-org/app"],"follow_interval_secs":0}"#,
        ] {
            assert!(QueenConfig::from_json(&with(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn mirror_auth_is_off_unless_present_and_validated() {
        assert!(QueenConfig::from_json(MIN).unwrap().mirror_auth.is_none());
        let ok = with_mirror(
            r#"{"app_id":"12345","private_key_path":"/etc/borg/mirror-app.pem","repositories":["app"]}"#,
        );
        let c = QueenConfig::from_json(&ok).unwrap();
        assert_eq!(c.mirror_auth.unwrap().repositories, ["app"]);
        for bad in [
            r#"{"app_id":"12345","repositories":[]}"#,
            r#"{"app_id":"12345","repositories":["example-org/app"]}"#,
            r#"{"app_id":"12345","repositories":[""]}"#,
            r#"{"app_id":"12345","repositories":["a b"]}"#,
            r#"{"app_id":"","repositories":["app"]}"#,
            r#"{"app_id":"12345","repositories":["app"],"nope":1}"#,
            r#"{"repositories":["app"]}"#,
        ] {
            assert!(QueenConfig::from_json(&with_mirror(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn mirror_key_comes_from_the_file_or_the_environment_value() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mirror-app.pem");
        std::fs::write(&file, "PEM-FROM-FILE").unwrap();
        let settings = |path: Option<PathBuf>| MirrorAuthSettings {
            app_id: "12345".to_owned(),
            private_key_path: path,
            repositories: vec!["app".to_owned()],
        };
        let from_file = settings(Some(file)).private_key(Some("ignored".to_owned()));
        assert_eq!(from_file.unwrap(), b"PEM-FROM-FILE");
        let from_env = settings(None).private_key(Some("PEM-FROM-ENV".to_owned()));
        assert_eq!(from_env.unwrap(), b"PEM-FROM-ENV");
        assert!(settings(None).private_key(None).is_err());
        assert!(settings(None).private_key(Some("  \n".to_owned())).is_err());
        assert!(
            settings(Some(dir.path().join("missing.pem")))
                .private_key(None)
                .is_err()
        );
    }

    #[test]
    fn rejects_bad_repos_unknown_fields_and_empty_org() {
        for bad in [
            MIN.replace("example-org/app", "app"),
            MIN.replace("\"repos\"", "\"nope\":1,\"repos\""),
            MIN.replace("\"org\":\"example-org\"", "\"org\":\"\""),
            MIN.replace("\"repos\":[\"example-org/app\"]", "\"repos\":[]"),
        ] {
            assert!(QueenConfig::from_json(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn host_lost_is_on_by_default_and_rejects_unknown_keys_and_bad_values() {
        let c = QueenConfig::from_json(MIN).unwrap();
        assert!(c.host_lost.rerun && !c.host_lost.dry_run);
        let with = |block: &str| {
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", &format!("\"host_lost\":{block},\"repos\"")),
            )
        };
        let c = with(r#"{"rerun":false,"max_reruns_per_run_per_hour":1}"#).unwrap();
        assert!(!c.host_lost.rerun);
        assert_eq!(c.host_lost.max_reruns_per_run_per_hour, 1);
        assert_eq!(
            c.host_lost.backoff_secs, 60,
            "unset keys keep their defaults"
        );
        assert!(with(r#"{"reruns":3}"#).is_err());
        assert!(with(r#"{"interval_secs":0}"#).is_err());
    }

    #[test]
    fn superseded_promotions_take_defaults_and_reject_unknown_keys() {
        let block = |extra: &str| {
            MIN.replace(
                "\"repos\"",
                &format!(
                    "\"supersede_janitor\":{{\"superseded_promotions\":[{{\"repo\":\"o/k8s\",\"workflow\":\"w.yml\"{extra}}}]}},\"repos\""
                ),
            )
        };
        let c = QueenConfig::from_json(&block("")).unwrap();
        let j = c.supersede_janitor.unwrap();
        assert!(j.dry_run);
        let p = &j.superseded_promotions[0];
        assert_eq!(
            (
                p.stale_after_hours,
                p.force_cancel_after_mins,
                p.ghost_after_hours,
                p.sweep_secs
            ),
            (6, 10, 24, 300)
        );
        assert_eq!(p.apply_job, "apply-platform-production");
        assert!(p.dry_run, "a new block starts in dry-run");
        assert!(p.source_repos.is_empty());
        assert!(QueenConfig::from_json(&block(",\"nope\":1")).is_err());
    }

    #[test]
    fn janitor_is_off_by_default_and_dry_run_when_enabled() {
        assert!(
            QueenConfig::from_json(MIN)
                .unwrap()
                .supersede_janitor
                .is_none()
        );
        let c =
            QueenConfig::from_json(&MIN.replace("\"repos\"", "\"supersede_janitor\":{},\"repos\""))
                .unwrap();
        let j = c.supersede_janitor.unwrap();
        assert!(j.dry_run);
        assert!(!j.cancel_running && !j.dedupe_same_sha);
        assert_eq!((j.interval_secs, j.max_cancels_per_pass), (60, 20));
        let all = vec!["a/b".to_owned(), "a/deploy".to_owned()];
        assert_eq!(
            j.pass_repos(&all),
            all.as_slice(),
            "default: every queen repo"
        );
        let scoped = QueenConfig::from_json(&MIN.replace(
            "\"repos\"",
            &format!(
                "\"supersede_janitor\":{{\"repos\":[{:?}]}},\"repos\"",
                c.repos[0]
            ),
        ))
        .unwrap();
        let sj = scoped.supersede_janitor.as_ref().unwrap();
        assert_eq!(sj.pass_repos(&all), &c.repos[..1], "explicit list wins");
        for bad in [
            "{\"interval_secs\":0}",
            "{\"max_cancels_per_pass\":0}",
            "{\"nope\":1}",
            "{\"repos\":[\"not/watched\"]}",
        ] {
            let json = MIN.replace(
                "\"repos\"",
                &format!("\"supersede_janitor\":{bad},\"repos\""),
            );
            assert!(QueenConfig::from_json(&json).is_err(), "{bad}");
        }
    }

    #[test]
    fn health_settings_default_and_validate() {
        let c = QueenConfig::from_json(MIN).unwrap();
        assert!(c.health.auto_quarantine);
        let with = |h: &str| {
            QueenConfig::from_json(&MIN.replace("\"repos\"", &format!("\"health\":{h},\"repos\"")))
        };
        assert!(with(r#"{"half_life_secs":0}"#).is_err());
        assert!(with(r#"{"nope":1}"#).is_err());
        assert!(
            !with(r#"{"auto_quarantine":false}"#)
                .unwrap()
                .health
                .auto_quarantine
        );
    }

    #[test]
    fn standby_is_off_by_default_and_validated() {
        assert!(QueenConfig::from_json(MIN).unwrap().standby.is_none());
        let with = |a: &str| {
            QueenConfig::from_json(&MIN.replace("\"repos\"", &format!("\"standby\":{a},\"repos\"")))
        };
        let ok = with(r#"{"classes":["medium"],"per_drone":1}"#).unwrap();
        let st = ok.standby.unwrap();
        assert_eq!((st.classes, st.per_drone), (vec![Class::Medium], 1));
        for bad in [
            r#"{"classes":[],"per_drone":1}"#,
            r#"{"classes":["medium"],"per_drone":0}"#,
            r#"{"classes":["medium"],"per_drone":5}"#,
            r#"{"classes":["huge"],"per_drone":1}"#,
            r#"{"classes":["medium"],"per_drone":1,"nope":1}"#,
            r#"{"per_drone":1}"#,
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn admission_is_off_by_default_and_validated() {
        assert!(QueenConfig::from_json(MIN).unwrap().admission.is_none());
        let with = |a: &str| {
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", &format!("\"admission\":{a},\"repos\"")),
            )
        };
        let ok = with(r#"{"psi_soft_pm":300,"psi_hard_pm":600,"facts_max_age_secs":180}"#).unwrap();
        let t = ok.admission.unwrap().thresholds();
        assert_eq!((t.psi_soft_pm, t.psi_hard_pm), (300, 600));
        assert_eq!(t.psi_light_only_pm, 600, "unset means no light-only tier");
        let t = with(r#"{"psi_soft_pm":300,"psi_light_only_pm":500,"psi_hard_pm":600,"facts_max_age_secs":180}"#)
            .unwrap()
            .admission
            .unwrap();
        assert_eq!(t.thresholds().psi_light_only_pm, 500);
        for bad in [
            r#"{"psi_soft_pm":700,"psi_hard_pm":600,"facts_max_age_secs":180}"#,
            r#"{"psi_soft_pm":0,"psi_hard_pm":600,"facts_max_age_secs":180}"#,
            r#"{"psi_soft_pm":300,"psi_hard_pm":1001,"facts_max_age_secs":180}"#,
            r#"{"psi_soft_pm":300,"psi_hard_pm":600,"facts_max_age_secs":0}"#,
            r#"{"psi_soft_pm":300,"psi_hard_pm":600,"facts_max_age_secs":180,"nope":1}"#,
            r#"{"psi_soft_pm":300,"psi_hard_pm":600}"#,
            r#"{"psi_soft_pm":300,"psi_light_only_pm":200,"psi_hard_pm":600,"facts_max_age_secs":180}"#,
            r#"{"psi_soft_pm":300,"psi_light_only_pm":700,"psi_hard_pm":600,"facts_max_age_secs":180}"#,
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn pr_fairness_is_on_by_default_and_turns_off() {
        let f = QueenConfig::from_json(MIN).unwrap().pr_fairness.unwrap();
        assert_eq!((f.after_secs, f.main_grants_between), (900, 2));
        let with = |a: &str| {
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", &format!("\"pr_fairness\":{a},\"repos\"")),
            )
        };
        assert!(with("false").unwrap().pr_fairness.is_none());
        assert!(with("null").unwrap().pr_fairness.is_none());
        let f = with(r#"{"after_secs":600}"#).unwrap().pr_fairness.unwrap();
        assert_eq!((f.after_secs, f.main_grants_between), (600, 2));
        let f = with(r#"{"after_secs":600,"main_grants_between":0}"#)
            .unwrap()
            .pr_fairness
            .unwrap();
        assert_eq!(f.main_grants_between, 0);
        for bad in [
            "true",
            r#"{"after_secs":0}"#,
            r#"{"main_grants_between":1}"#,
            r#"{"after_secs":600,"nope":1}"#,
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn zero_telemetry_retention_is_rejected() {
        let json = MIN.replace("\"repos\"", "\"telemetry_retention_days\":0,\"repos\"");
        assert!(QueenConfig::from_json(&json).is_err());
    }

    #[test]
    fn preemption_is_off_by_default_and_validated() {
        assert!(QueenConfig::from_json(MIN).unwrap().preemption.is_none());
        let with = |p: &str| {
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", &format!("\"preemption\":{p},\"repos\"")),
            )
        };
        let ok = with(r#"{"after_secs":600,"max_per_pass":1,"min_victim_age_secs":60}"#).unwrap();
        let p = ok.preemption.unwrap();
        assert_eq!(p.after_secs, 600);
        // Every scope may preempt unless the config narrows it.
        assert_eq!(p.for_scopes, Scope::ALL.to_vec());
        let deploy = with(
            r#"{"after_secs":60,"max_per_pass":1,"min_victim_age_secs":60,"for_scopes":["deploy"]}"#,
        )
        .unwrap();
        assert_eq!(deploy.preemption.unwrap().for_scopes, vec![Scope::Deploy]);
        for bad in [
            r#"{"after_secs":0,"max_per_pass":1,"min_victim_age_secs":60}"#,
            r#"{"after_secs":600,"max_per_pass":0,"min_victim_age_secs":60}"#,
            r#"{"after_secs":600,"max_per_pass":1,"min_victim_age_secs":0}"#,
            r#"{"after_secs":600,"max_per_pass":1}"#,
            r#"{"after_secs":600,"max_per_pass":1,"min_victim_age_secs":60,"nope":1}"#,
            r#"{"after_secs":600,"max_per_pass":1,"min_victim_age_secs":60,"for_scopes":[]}"#,
            r#"{"after_secs":600,"max_per_pass":1,"min_victim_age_secs":60,"for_scopes":["release"]}"#,
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn burst_is_off_by_default_dry_run_only_and_needs_drone_expiry() {
        assert!(QueenConfig::from_json(MIN).unwrap().burst.is_none());
        let block = |extra: &str| {
            format!(
                r#"{{"enabled":true,{extra}"max_drones":3,
                "budget":{{"drone_hours_per_day":24,"drone_hours_per_month":150}},
                "scale_up":{{"classes":["heavy"],"weights":{{"main":3,"pr":1}},"min_weighted_unmet":6,"sustained_secs":600}},
                "scale_down":{{"idle_secs":900}},
                "gce":{{"project":"p","network":"n","subnet":"s","zones":["us-central1-b"],"machine_type":"c2d-highcpu-56"}}}}"#
            )
        };
        let with = |expiry: &str, extra: &str| {
            QueenConfig::from_json(&MIN.replace(
                "\"repos\"",
                &format!("{expiry}\"burst\":{},\"repos\"", block(extra)),
            ))
        };
        let expiry = r#""drone_expiry":{"burst_prefixes":["gcp-burst-"]},"#;
        let ok = with(expiry, "").unwrap().burst.unwrap();
        assert!(ok.enabled && ok.dry_run);
        let err = |r: Result<QueenConfig, ConfigError>| {
            r.err().map(|e| e.to_string()).unwrap_or_default()
        };
        assert!(err(with("", "")).contains("drone_expiry.burst_prefixes"));
        assert!(err(with(expiry, r#""dry_run":false,"#)).contains("credentials_path"));
    }

    #[test]
    fn lease_memory_limits_follow_the_class_with_headroom_and_turn_off() {
        let c = QueenConfig::from_json(MIN).unwrap();
        let m = c.lease_memory.as_ref().unwrap();
        // Heavy (20 GiB) gets 30 GiB, throttled from 27 GiB.
        let heavy = m.limit(20 << 10);
        assert_eq!(heavy.max_bytes, 30u64 << 30);
        assert_eq!(heavy.high_bytes, (30u64 << 30) / 100 * 90);
        let off =
            QueenConfig::from_json(&MIN.replace("\"repos\"", "\"lease_memory\":false,\"repos\""))
                .unwrap();
        assert!(off.lease_memory.is_none());
        let custom = QueenConfig::from_json(&MIN.replace(
            "\"repos\"",
            "\"lease_memory\":{\"headroom_pct\":25,\"high_pct\":80},\"repos\"",
        ))
        .unwrap();
        assert_eq!(
            custom.lease_memory.unwrap().limit(8 << 10).max_bytes,
            10u64 << 30
        );
        assert!(
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", "\"lease_memory\":{\"high_pct\":0},\"repos\"")
            )
            .is_err()
        );
    }

    #[test]
    fn starvation_can_be_disabled() {
        let c = QueenConfig::from_json(
            &MIN.replace("\"repos\"", "\"starvation_after_secs\":null,\"repos\""),
        )
        .unwrap();
        assert_eq!(c.starvation_after_secs, None);
        let c = QueenConfig::from_json(
            &MIN.replace("\"repos\"", "\"starvation_after_secs\":false,\"repos\""),
        )
        .unwrap();
        assert_eq!(c.starvation_after_secs, None);
        assert!(
            QueenConfig::from_json(
                &MIN.replace("\"repos\"", "\"starvation_after_secs\":true,\"repos\"")
            )
            .is_err()
        );
    }

    const FULL_JSON: &str = r#"{
      "github": {"org": "example-org", "app_id": "7", "private_key_path": "/etc/borg/app.pem", "runner_group_id": 3},
      "repos": ["example-org/app", "example-org/lib"],
      "db_path": "/var/lib/borg/queen.db",
      "listen": "192.0.2.5:8080",
      "classes": {"label_prefix": "example-ci-", "heavy": {"mem_mib": 20480, "vcpu": 6, "docker": true}},
      "warm_floors": [{"class": "medium", "scope": "main", "count": 2}],
      "starvation_after_secs": null,
      "health": {"auto_quarantine": false},
      "units": {"enabled": true},
      "admission": {"psi_soft_pm": 300, "psi_hard_pm": 600, "facts_max_age_secs": 180},
      "supersede_janitor": {"dry_run": false, "cancel_running": true, "dedupe_same_sha": true}
    }"#;

    const FULL_TOML: &str = r#"
repos = ["example-org/app", "example-org/lib"]
db_path = "/var/lib/borg/queen.db"
listen = "192.0.2.5:8080"
starvation_after_secs = false

[github]
org = "example-org"
app_id = "7"
private_key_path = "/etc/borg/app.pem"
runner_group_id = 3

[classes]
label_prefix = "example-ci-"
heavy = { mem_mib = 20480, vcpu = 6, docker = true }

[[warm_floors]]
class = "medium"
scope = "main"
count = 2

[health]
auto_quarantine = false

[units]
enabled = true

[admission]
psi_soft_pm = 300
psi_hard_pm = 600
facts_max_age_secs = 180

[supersede_janitor]
dry_run = false
cancel_running = true
dedupe_same_sha = true
"#;

    #[test]
    fn toml_and_json_give_the_same_config() {
        let j = QueenConfig::from_json(FULL_JSON).unwrap();
        let t = QueenConfig::from_toml(FULL_TOML).unwrap();
        assert_eq!(format!("{j:?}"), format!("{t:?}"));
        assert_eq!(t.repos.len(), 2);
        assert_eq!(t.starvation_after_secs, None);
        assert!(t.units.enabled);
        assert_eq!(t.admission.unwrap().psi_hard_pm, 600);
        let j = t.supersede_janitor.unwrap();
        assert!(!j.dry_run && j.cancel_running && j.dedupe_same_sha);
    }

    /// The queen fetches `config/borg/queen.json` from main and keeps its
    /// old config when the new one fails validation, without a visible
    /// error. Validate the committed file here so CI refuses it instead.
    #[cfg(borg_mono)]
    #[test]
    fn the_committed_queen_config_validates() {
        let text = include_str!("../../../../config/borg/queen.json");
        let cfg = QueenConfig::from_json(text).unwrap_or_else(|e| {
            panic!("config/borg/queen.json: {e}");
        });
        assert!(!cfg.leadership.expect("leadership is configured").enabled);
    }

    /// Delivery jobs (publish queue sweeps, UI catch-up, repository
    /// projections, release dispatch) took the GKE ARC delivery lane until
    /// dx-corp/k8s#2404 retired it. On borg they must schedule ahead of main
    /// CI, on deploy capacity, so a jammed main queue never holds a publish.
    /// The labels come from the projections workflow itself, so a renamed
    /// lane fails here rather than queueing behind main CI.
    #[cfg(borg_mono)]
    #[test]
    fn the_committed_delivery_lane_is_deploy_scoped() {
        let text = include_str!("../../../../config/borg/queen.json");
        let cfg = QueenConfig::from_json(text).expect("config/borg/queen.json validates");
        let workflow = include_str!("../../../../.github/workflows/repository-projections.yml");
        let delivery: std::collections::BTreeSet<&str> = workflow
            .lines()
            .filter_map(|line| line.trim().strip_prefix("runs-on:"))
            .map(str::trim)
            .filter(|label| label.contains("delivery"))
            .collect();
        assert!(
            !delivery.is_empty(),
            "the projections workflow names no delivery lane"
        );
        let deploy_labels = cfg
            .classes
            .runner_labels(Class::Light, crate::classes::Scope::Deploy);
        let main_labels = cfg
            .classes
            .runner_labels(Class::Light, crate::classes::Scope::Main);
        for label in delivery {
            assert_eq!(
                cfg.classes.parse_label(label),
                Some((Class::Light, crate::classes::Scope::Deploy)),
                "{label}"
            );
            assert!(deploy_labels.iter().any(|l| l == label), "{label}");
            assert!(!main_labels.iter().any(|l| l == label), "{label}");
        }
    }

    /// The compile check of main (pr-gates.yml `main-break-check`) reports a
    /// main that does not compile. On the plain heavy label it waited 70
    /// minutes behind main's own CI on 2026-12-23, so its label is an alias
    /// for a heavy runner at deploy scope, which the queen places first. The
    /// label comes from the workflow, so a renamed or re-routed job fails
    /// here rather than queueing behind main CI again.
    #[cfg(borg_mono)]
    #[test]
    fn the_committed_main_break_check_lane_is_deploy_scoped() {
        let text = include_str!("../../../../config/borg/queen.json");
        let cfg = QueenConfig::from_json(text).expect("config/borg/queen.json validates");
        let workflow = include_str!("../../../../.github/workflows/pr-gates.yml");
        let label = workflow
            .lines()
            .skip_while(|line| *line != "  main-break-check:")
            .find_map(|line| line.trim().strip_prefix("runs-on:"))
            .map(str::trim)
            .expect("pr-gates.yml has a main-break-check job with a runner");
        assert_eq!(
            cfg.classes.parse_label(label),
            Some((Class::Heavy, crate::classes::Scope::Deploy)),
            "{label}"
        );
        let deploy_labels = cfg
            .classes
            .runner_labels(Class::Heavy, crate::classes::Scope::Deploy);
        let main_labels = cfg
            .classes
            .runner_labels(Class::Heavy, crate::classes::Scope::Main);
        assert!(deploy_labels.iter().any(|l| l == label), "{label}");
        assert!(!main_labels.iter().any(|l| l == label), "{label}");
    }

    #[test]
    fn load_picks_the_format_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let toml_path = dir.path().join("queen.toml");
        std::fs::write(&toml_path, FULL_TOML).unwrap();
        let json_path = dir.path().join("queen.json");
        std::fs::write(&json_path, FULL_JSON).unwrap();
        let t = QueenConfig::load(&toml_path).unwrap();
        let j = QueenConfig::load(&json_path).unwrap();
        assert_eq!(format!("{j:?}"), format!("{t:?}"));

        let bad = dir.path().join("bad.toml");
        std::fs::write(&bad, FULL_TOML.replace("repos = [", "nope = 1\nrepos = [")).unwrap();
        let e = QueenConfig::load(&bad).unwrap_err().to_string();
        assert!(e.contains("bad.toml") && e.contains("nope"), "{e}");

        let empty = dir.path().join("empty.toml");
        std::fs::write(
            &empty,
            FULL_TOML.replace("\"example-org/app\", \"example-org/lib\"", ""),
        )
        .unwrap();
        assert!(matches!(
            QueenConfig::load(&empty),
            Err(ConfigError::Invalid(_))
        ));
    }
}
