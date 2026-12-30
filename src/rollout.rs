//! Quorum rollout of a new drone version, queen side.
//!
//! The queen decides which drones are *told* to run the target version
//! (`desired_version` in the heartbeat response); drones update themselves. A
//! version number alone never promotes anything: each step is gated on what the
//! fleet observed.
//!
//! Stages (configured by [`RolloutSettings`]):
//!
//! 1. **Canary.** One fresh, schedulable drone per canary OS (default one Linux
//!    and one macOS host, then kept) is told the target. The stage passes when
//!    every canary reports the target and has completed `canary_jobs`
//!    successful jobs on it, with all checks agreeing. A canary is an owned
//!    host that takes leases, never a burst drone: a burst VM is deleted when
//!    it goes idle, and it gets work only when owned hosts are full.
//!
//!    A canary updates only once the work it holds has finished, so the host
//!    chosen is the one that can update soonest (`canary_preference`): one
//!    holding no work, else the one whose work is expected to finish first
//!    (`DroneView::drain_eta_secs`). A host expected to hold work past
//!    `drain_timeout_secs` is the last choice.
//!
//!    A canary that can prove nothing is replaced by another host of its OS:
//!    one that left the fleet, went silent before it ran the target, finished
//!    no job for `canary_idle_timeout_secs` while holding none, or still
//!    holds work `canary_stuck_secs` after it began to drain. The last is
//!    released only for a host that is free sooner: one holding no work, or
//!    whose work is expected to end before the canary's. A released host is
//!    told to keep the version it runs ([`RolloutState::released`]), so it is
//!    no longer cordoned or draining and takes work again; its running jobs
//!    are never stopped. A host whose idle trial ended is not tried again
//!    ([`RolloutState::canary_idle_tried`]); every other host of the OS is
//!    tried before the rollout halts. With no host left to try, an idle, gone
//!    or silent canary halts the rollout after `canary_idle_timeout_secs`; a
//!    draining one is waited for. Each replacement is logged and counted by
//!    reason ([`RolloutState::canary_replacements`]).
//! 2. **Waves.** Then `waves_pct` percent of the eligible fleet at a time
//!    (default 25, 50, 100). A wave passes after `soak_secs` and `wave_jobs`
//!    jobs on the new version, with all checks agreeing. A wave is told when
//!    that share of the drones that can update now is told: a member that
//!    left the fleet, went silent or is held is not counted. After the last
//!    wave the rollout is complete. A drone still on another version is then
//!    told the target under the same capacity rules as in a wave, and keeps
//!    its version meanwhile ([`RolloutState::deferred`]); every other drone,
//!    including new ones, is told the target. The last wave does not wait
//!    for a busy drone that is the last in service for a scope or a label:
//!    nothing bounds that wait, so it is told after completion, once idle.
//!
//! Checks, evaluated every pass against a control group (the drones still on the
//! previous version, same period):
//! * **update**: a told drone must report the target within `update_timeout_secs`
//!   of the queen seeing its active leases finish. A told drone still holding
//!   leases is *draining*: it updates as soon as it is idle. A draining canary
//!   holds the canary stage (it must run the target to prove anything), but a
//!   draining wave member does not hold its wave: the members already on the
//!   target supply the wave's evidence. One that is still draining after
//!   `drain_timeout_secs` is *cordoned*: the queen grants it no new leases or
//!   units, so it drains within the length of its running jobs. Running jobs
//!   are never stopped;
//! * **heartbeat health**: drones on the target stay fresh and out of health
//!   quarantine. An operator's maintenance quarantine is not a verdict on the
//!   version: a canary under maintenance is replaced by another host of its OS,
//!   and a wave member under maintenance is skipped (neither waited for nor
//!   judged) until it is released;
//! * **host failures**: the host-failure rate on the target may not exceed the
//!   control's by more than `max_host_failure_increase_pm`; with too little
//!   control data an absolute cap applies;
//! * **success rate**: the job success rate may not fall below the control's by
//!   more than `max_success_drop_pm`;
//! * **independence**: in the canary stage every canary host is also checked on
//!   its own, so one clean host cannot vouch for a failing one.
//!
//! Capacity: a told drone stops taking work until it updates, so a wave tells
//! its drones a few at a time. While a member is still draining or updating, a
//! further drone is told only if the capacity then out of service (members
//! not yet on the target, and drones not accepting work) stays within
//! `max_unavailable_pct` of every class it can run. One drone may always be in
//! flight, so the rollout cannot deadlock. And while the queue of a class has
//! waited `pause_when_queued_secs`, no drone that can run that class is told,
//! for at most `max_pause_secs` of a stage, except a drone holding no active
//! runner lease or work unit: it has nothing to drain and updates at once. The canary stage is
//! unchanged. Every drone a pass does not tell is named in `waiting` with its
//! reason. The same rules hold once the rollout is complete; there, a told
//! drone that does not update within `update_timeout_secs` of going idle (or
//! still takes work that long after it was told) is no longer waited for,
//! since a complete rollout halts nothing.
//!
//! Any failing check **halts** the rollout and **rolls back**: every drone is
//! told the previous version. A halted rollout stays halted until an operator
//! resets it or the target changes. A newer target that only follows the queen's
//! build waits for the rollout in flight, unless that rollout's stage has not
//! moved for `soak_secs + supersede_stalled_after_secs` (see
//! `settled_target`); the canary stage is timed from the start of the
//! rollout, so replacing a canary does not put the newer build off. The module
//! is pure: the caller supplies the clock, the
//! fleet view and the job outcomes, and persists the returned state.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::allocator::QueueAge;
use crate::classes::{Class, Scope, Trust};
use crate::health::{Outcome, OutcomeKind};

mod matched;
mod supersede;
use matched::{Matched, observe_matched};
use supersede::superseded_builds;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RolloutSettings {
    /// The version drones run today. Setting it (together with the top-level
    /// `rollout_target_version`) turns on the gated rollout; without it the
    /// target is only reported and every drone is told the target.
    pub previous_version: Option<String>,
    /// With no `rollout_target_version`, roll the drones out to the build the
    /// queen itself runs, so a queen self-update carries the fleet with it
    /// through the same gate. The previous version is then the one the fleet
    /// was on when that rollout started.
    pub(crate) follow_queen: bool,
    /// OSes that each need a canary host, as reported by the drone probe.
    pub canary_oses: Vec<String>,
    /// Successful jobs each canary must complete on the target.
    pub canary_jobs: u32,
    /// How long a canary on the target may go without finishing a job, while
    /// it holds none, before another host of its OS takes its place. A canary
    /// that left the fleet or went silent and has no replacement halts the
    /// rollout after the same time.
    pub canary_idle_timeout_secs: u64,
    /// How long a told canary may go on holding work, from when the queen
    /// first saw it draining, before a host of its OS that is free sooner
    /// takes its place. The default is the default `drain_timeout_secs` plus
    /// the default `update_timeout_secs`. 2026-12-01: a canary holding a six-hour
    /// mutation-testing lease held a rollout, and its own idle slots, for
    /// 80 minutes.
    pub canary_stuck_secs: u64,
    /// Cumulative share of eligible drones per wave; ascending, ends at 100.
    pub waves_pct: Vec<u32>,
    /// Jobs the new-version drones must complete in a wave.
    pub wave_jobs: u32,
    /// Minimum duration of a wave. 5 minutes since 2026-12-28 (was 30): three
    /// soaks were 90 of a rollout's 120 minutes, and a fix waits for the
    /// rollout in flight as well as its own. `wave_jobs` and every check still
    /// have to pass.
    pub soak_secs: u64,
    /// How long a told drone has to report the target after its active leases drain.
    pub update_timeout_secs: u64,
    /// How long a told drone may keep holding leases before the queen cordons
    /// it (grants it nothing new) so that it drains. Running jobs finish.
    pub drain_timeout_secs: u64,
    /// A stage that has not moved for `soak_secs` plus this long is stalled: a
    /// newer queen build then supersedes the rollout in flight, starting a
    /// fresh canary. 45 minutes with the soak since 2026-11-27: a rollout of
    /// a queen-only change sat paused behind the light backlog while the
    /// drone-side slot and git fixes waited for it and one more rollout.
    pub supersede_stalled_after_secs: u64,
    pub max_host_failure_increase_pm: u32,
    pub max_success_drop_pm: u32,
    /// Host-failure cap (permille) when the control group is too small.
    pub absolute_host_failure_pm: u32,
    /// Control-group jobs needed to compare against.
    pub min_baseline_jobs: u32,
    /// Share of each class's capacity (slots of fresh, schedulable drones)
    /// that may be out of service while a wave tells another drone.
    pub max_unavailable_pct: u32,
    /// A queue of a class that has waited this long holds back telling any
    /// busy drone that can run the class; an idle drone (no active runner
    /// lease or work unit) is still told. `null` turns the pause off.
    pub pause_when_queued_secs: Option<u64>,
    /// How long into a stage queues may hold telling drones back. A queue that
    /// never clears would otherwise add this to every wave;
    /// `max_unavailable_pct` still limits what one takes out of service.
    pub max_pause_secs: u64,
}

impl Default for RolloutSettings {
    fn default() -> Self {
        Self {
            previous_version: None,
            follow_queen: false,
            canary_oses: vec!["linux".into(), "macos".into()],
            canary_jobs: 5,
            canary_idle_timeout_secs: 1800,
            canary_stuck_secs: 1800,
            waves_pct: vec![25, 50, 100],
            wave_jobs: 10,
            soak_secs: 300,
            update_timeout_secs: 900,
            drain_timeout_secs: 900,
            supersede_stalled_after_secs: 2400,
            max_host_failure_increase_pm: 20,
            max_success_drop_pm: 50,
            absolute_host_failure_pm: 100,
            min_baseline_jobs: 5,
            max_unavailable_pct: 25,
            pause_when_queued_secs: Some(600),
            max_pause_secs: 300,
        }
    }
}

impl RolloutSettings {
    pub fn validate(&self) -> Result<(), String> {
        if self.canary_oses.is_empty() || self.canary_jobs == 0 {
            return Err(
                "rollout canary_oses and canary_jobs must be non-empty and positive".into(),
            );
        }
        let ascending = self.waves_pct.windows(2).all(|w| w[0] < w[1]);
        if self.waves_pct.is_empty()
            || !ascending
            || self.waves_pct.last() != Some(&100)
            || self.waves_pct.contains(&0)
        {
            return Err("rollout waves_pct must be ascending percentages ending at 100".into());
        }
        if self.max_unavailable_pct > 100 {
            return Err("rollout max_unavailable_pct must be at most 100".into());
        }
        if self.update_timeout_secs == 0 || self.wave_jobs == 0 || self.drain_timeout_secs == 0 {
            return Err(
                "rollout update_timeout_secs, drain_timeout_secs and wave_jobs must be positive"
                    .into(),
            );
        }
        if self.canary_idle_timeout_secs == 0 || self.canary_stuck_secs == 0 {
            return Err(
                "rollout canary_idle_timeout_secs and canary_stuck_secs must be positive".into(),
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Canary,
    Wave,
    Complete,
    Halted,
}

impl Phase {
    pub const ALL: [Self; 4] = [Self::Canary, Self::Wave, Self::Complete, Self::Halted];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Canary => "canary",
            Self::Wave => "wave",
            Self::Complete => "complete",
            Self::Halted => "halted",
        }
    }
}

/// Whether a drone reporting `reported` runs `target`. Drones report SemVer
/// build metadata (`0.1.0+<binary hash>`); a target without it names a
/// release and matches every build of it, a target with it names one build.
pub(crate) fn same_release(reported: &str, target: &str) -> bool {
    if target.contains('+') {
        return reported == target;
    }
    reported.split('+').next() == Some(target)
}

/// The version a rollout to `target` rolls back to when nothing configures
/// one. An unchanged target keeps the previous it started with; a new target
/// starts from where the last rollout left the fleet (its target if it
/// completed, its previous otherwise); with no history, the version most
/// fresh drones run, other than `target`. `None` when nothing is known.
pub(crate) fn previous_for(
    target: &str,
    stored: Option<&RolloutState>,
    drones: &[DroneView],
) -> Option<String> {
    match stored {
        Some(s) if s.target == target => return Some(s.previous.clone()),
        Some(s) if s.phase == Phase::Complete => return Some(s.target.clone()),
        Some(s) => return Some(s.previous.clone()),
        None => {}
    }
    let mut counts: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for d in drones.iter().filter(|d| d.fresh) {
        if let Some(v) = d.version.as_deref().filter(|v| !same_release(v, target)) {
            *counts.entry(v).or_default() += 1;
        }
    }
    counts
        .into_iter()
        .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(a.0)))
        .map(|(v, _)| v.to_owned())
}

/// The target a pass works toward when the target follows the queen's own
/// build. Every borg merge restarts the queen on a new build, and starting a
/// fresh rollout on each one restarted the canary stage before it could
/// finish. So a rollout in progress keeps its target until it completes or
/// halts, including every wave's observation period. The next pass then
/// adopts the current queen build.
///
/// A rollout whose current stage has not moved for `soak_secs` plus
/// `supersede_stalled_after_secs` is stalled, and the newer build supersedes
/// it: holding every later fix behind a stage that cannot finish helps no one.
/// The new rollout starts from the stalled one's previous version, the last
/// one the whole fleet ran, with a fresh canary.
pub(crate) fn settled_target(
    target: String,
    stored: Option<&RolloutState>,
    now: i64,
    s: &RolloutSettings,
) -> String {
    match stored {
        Some(st) if matches!(st.phase, Phase::Canary | Phase::Wave) && !stalled(st, now, s) => {
            st.target.clone()
        }
        _ => target,
    }
}

fn secs(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Whether the rollout's current stage has gone without moving for longer
/// than its soak plus `supersede_stalled_after_secs`. The canary stage is the
/// first, so it is timed from the start of the rollout: replacing a canary
/// restarts the stage clock, and a stage that only swaps canaries has not
/// moved.
fn stalled(st: &RolloutState, now: i64, s: &RolloutSettings) -> bool {
    let since = if st.phase == Phase::Canary {
        st.started_at
    } else {
        st.stage_started_at
    };
    now.saturating_sub(since)
        > secs(s.soak_secs).saturating_add(secs(s.supersede_stalled_after_secs))
}

/// Whether the queen must grant `name` nothing new: a told member of a rollout
/// in flight that kept its leases past `drain_timeout_secs`.
pub fn cordoned(state: &RolloutState, name: &str) -> bool {
    matches!(state.phase, Phase::Canary | Phase::Wave) && state.cordoned.iter().any(|c| c == name)
}

/// The persisted state of one rollout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolloutState {
    pub target: String,
    pub previous: String,
    pub phase: Phase,
    /// Canary hosts chosen so far, in `canary_oses` order.
    pub canaries: Vec<String>,
    /// Drones told to run the target (grows monotonically).
    pub members: Vec<String>,
    /// Index into `waves_pct` while in `Wave`.
    pub wave: usize,
    pub started_at: i64,
    pub stage_started_at: i64,
    /// When the queen first saw each updating drone without active leases.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub update_started_at: BTreeMap<String, i64>,
    /// When the queen first saw each told member, not yet on the target,
    /// holding active leases.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drain_started_at: BTreeMap<String, i64>,
    /// Told members still draining after `drain_timeout_secs`: granted no new
    /// leases or units until they drain. Running jobs are never stopped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cordoned: Vec<String>,
    /// Canaries replaced in this rollout, by reason
    /// (`CANARY_REPLACEMENT_REASONS`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub canary_replacements: BTreeMap<String, u32>,
    /// Canaries that ran the target and finished no job for
    /// `canary_idle_timeout_secs`: not tried again in this rollout. The
    /// canary is chosen by how soon it can update, not in a fixed order, so
    /// which hosts were tried is recorded, not inferred from the order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub canary_idle_tried: Vec<String>,
    /// Hosts released as stuck canaries, and the version each ran then,
    /// where that is not `previous` (a build a superseded rollout left it
    /// on). Each is told to keep that version while the rollout is in flight
    /// and it is not a member: told `previous` it would go on draining, to
    /// downgrade, and take no work.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub released: BTreeMap<String, String>,
    /// Once the rollout is complete: drones not yet told the target, and
    /// the version each runs. Each is told to keep that version until a pass
    /// can tell it the target within the capacity rules of a wave; a
    /// drone not named here, a new one included, is told the target.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deferred: BTreeMap<String, String>,
    pub halted_reason: Option<String>,
}

impl RolloutState {
    /// The `borg_rollout_canary_replacements` series: a label set and count
    /// for every reason, also those with none, so a first replacement is a
    /// change from 0.
    pub(crate) fn canary_replacement_series(&self) -> Vec<(String, f64)> {
        CANARY_REPLACEMENT_REASONS
            .iter()
            .map(|&reason| {
                let n = self.canary_replacements.get(reason).copied().unwrap_or(0);
                (format!("reason=\"{reason}\""), f64::from(n))
            })
            .collect()
    }
}

/// The fleet as the rollout sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroneView {
    pub name: String,
    pub os: String,
    pub fresh: bool,
    /// The queen could not have heard this drone's heartbeats lately: it has
    /// not listened long enough for a drone retrying a down queen to reach it,
    /// or it hears no drone at all. A silence then says nothing about the
    /// version, so it never halts a rollout.
    pub(crate) queen_blind: bool,
    /// Quarantined or otherwise not schedulable.
    pub held: bool,
    /// Held by an operator (maintenance), not by health evidence. Such a hold
    /// says nothing about the version the drone runs.
    pub(crate) maintenance: bool,
    /// Work already granted to this drone, excluding unused standby runners.
    pub(crate) has_active_leases: bool,
    /// How long the work it holds is expected to go on, seconds: the longest
    /// of its jobs, each by how long that job usually runs and how long it
    /// has run. 0 when it holds none. Only orders the choice of a canary.
    pub(crate) drain_eta_secs: u64,
    pub version: Option<String>,
    /// When the queen first saw the drone report `version`.
    pub version_since: Option<i64>,
    /// The scopes it may run ([`Trust::admits`]). Canaries are chosen among
    /// shared drones first: a deploy-only drone runs few jobs, so it proves
    /// little and stalls the canary stage. A wave never drains the last busy
    /// drone of a class and scope ([`last_of_scope`]).
    pub(crate) trust: Trust,
    /// Takes leases now. A canary must run jobs to prove anything, so a
    /// reclaim-only drone or one that stopped accepting is
    /// never picked; it still updates with the waves.
    pub(crate) runs_jobs: bool,
    /// A short-lived, paid cloud drone
    /// ([`crate::config::DroneExpirySettings::is_burst`]). Never a canary: it
    /// is deleted when idle and gets work only when owned hosts are full. It
    /// still updates with the waves.
    pub(crate) burst: bool,
    /// Placement admits work on it now: it runs jobs and is not in a
    /// suspect cool-down or otherwise refused by the allocator. Capacity of a
    /// drone out of service is already lost before the rollout tells it.
    pub(crate) in_service: bool,
    /// Leases of each class the drone holds when empty; capacity a told drone
    /// takes out of service until it updates.
    pub(crate) slots: BTreeMap<Class, u32>,
    /// Its extra placement labels (`cgroup-host-ns`, `gcp-usc1`, ...). A job
    /// that asks for one runs only on a drone that carries it, so
    /// a busy drone that is the last in-service carrier of one among the
    /// drones serving its work waits ([`last_label_carrier`]).
    pub(crate) labels: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Check {
    pub name: &'static str,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct Observed {
    pub jobs: u32,
    pub ok: u32,
    pub host_failures: u32,
}

impl Observed {
    fn rate(part: u32, whole: u32) -> u32 {
        if whole == 0 {
            0
        } else {
            u32::try_from(u64::from(part) * 1000 / u64::from(whole)).unwrap_or(1000)
        }
    }

    fn host_pm(&self) -> u32 {
        Self::rate(self.host_failures, self.jobs)
    }

    fn success_pm(&self) -> u32 {
        Self::rate(self.ok, self.jobs)
    }
}

/// The result of one pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advance {
    pub state: RolloutState,
    /// Audit-trail lines for transitions made in this pass.
    pub events: Vec<String>,
    pub checks: Vec<Check>,
    /// Why the rollout is not moving yet.
    pub waiting: Option<String>,
    pub new_group: Observed,
    pub control_group: Observed,
}

/// The version `name` should run under `state`: the target for a member of
/// a rollout in flight, else the previous version, or for a released stuck
/// canary the version it runs.
pub fn desired_for<'a>(state: &'a RolloutState, name: &str) -> &'a str {
    match state.phase {
        // A drone the capacity rules still hold back keeps the version it
        // runs; every other drone, a new one included, gets the target.
        Phase::Complete => state.deferred.get(name).unwrap_or(&state.target),
        Phase::Halted => &state.previous,
        Phase::Canary | Phase::Wave => {
            if state.members.iter().any(|m| m == name) {
                &state.target
            } else {
                // A released stuck canary keeps the version it runs.
                state.released.get(name).unwrap_or(&state.previous)
            }
        }
    }
}

/// Rebuild the drain clocks and cordons of `st.members`: a told member that is
/// fresh, not in maintenance, not yet on `target` and holding leases is
/// draining since the queen first saw it so; past `drain_timeout` it is
/// cordoned. A member that drained, updated or went silent drops out.
fn track_drains(
    st: &mut RolloutState,
    drones: &[DroneView],
    target: &str,
    now: i64,
    drain_timeout: i64,
) {
    let before = std::mem::take(&mut st.drain_started_at);
    st.cordoned.clear();
    for n in &st.members {
        let draining = drones.iter().find(|d| d.name == *n).is_some_and(|d| {
            d.fresh
                && !d.maintenance
                && d.has_active_leases
                && !d
                    .version
                    .as_deref()
                    .is_some_and(|v| same_release(v, target))
        });
        if !draining {
            continue;
        }
        let since = before.get(n).copied().unwrap_or(now);
        st.drain_started_at.insert(n.clone(), since);
        if now.saturating_sub(since) > drain_timeout {
            st.cordoned.push(n.clone());
        }
    }
}

/// Per class: the slots of fresh, schedulable drones, and of those the ones
/// out of service (members not yet on `target`, or not accepting work); and
/// whether any member is still on its way to the target.
fn out_of_service(
    st: &RolloutState,
    drones: &[DroneView],
    target: &str,
) -> (BTreeMap<Class, u64>, BTreeMap<Class, u64>, bool) {
    let (mut total, mut lost) = (BTreeMap::new(), BTreeMap::new());
    let mut in_flight = false;
    for d in drones.iter().filter(|d| d.fresh && !d.held) {
        let updating = st.members.contains(&d.name)
            && !d.maintenance
            && !d
                .version
                .as_deref()
                .is_some_and(|v| same_release(v, target));
        in_flight |= updating;
        for (&class, &n) in &d.slots {
            *total.entry(class).or_default() += u64::from(n);
            if updating || !d.in_service {
                *lost.entry(class).or_default() += u64::from(n);
            }
        }
    }
    (total, lost, in_flight)
}

/// The class and scope `d` is the last to serve, if telling it now would
/// leave none: no other fresh, schedulable drone in service and not already
/// updating runs that class in a scope `d`'s trust admits. On 12/05 a wave
/// drained borg-deploy-pve50, the only deploy-trusted drone, behind one long
/// lease, and every deploy job waited 70 minutes. An idle drone updates at
/// once, so only a busy one is held back. Labels are judged apart, by
/// [`last_label_carrier`].
fn last_of_scope(
    st: &RolloutState,
    drones: &[DroneView],
    target: &str,
    d: &DroneView,
) -> Option<(Class, Scope)> {
    if !d.in_service || !d.has_active_leases {
        return None;
    }
    let updating = |o: &DroneView| {
        st.members.contains(&o.name)
            && !o
                .version
                .as_deref()
                .is_some_and(|v| same_release(v, target))
    };
    let serves = |o: &DroneView, c: Class, scope: Scope| {
        o.trust.admits(scope) && o.slots.get(&c).is_some_and(|&n| n > 0)
    };
    for (&c, _) in d.slots.iter().filter(|&(_, &n)| n > 0) {
        for scope in [Scope::Deploy, Scope::Main, Scope::Pr] {
            if !d.trust.admits(scope) {
                continue;
            }
            let other = drones.iter().any(|o| {
                o.name != d.name
                    && o.fresh
                    && !o.held
                    && o.in_service
                    && !updating(o)
                    && serves(o, c, scope)
            });
            if !other {
                return Some((c, scope));
            }
        }
    }
    None
}

/// The extra label `d` is the last busy carrier of, if telling it now would
/// leave none: no other fresh, schedulable drone in service and not already
/// updating carries it and runs a class `d` runs in the most trusted scope
/// `d` admits. A job that asks for the label runs only there: on 12/07 GCP
/// deploy drones counted for pve50, which alone carries `cgroup-host-ns`;
/// the wave cordoned it behind a promotion finalizer that waited on a Dex
/// gate only pve50 could run, and every promotion stalled. A label is judged
/// apart from the class and scope ([`last_of_scope`]): requiring every other
/// home of a scope to carry it held pve50 for main jobs that never ask for
/// it.
fn last_label_carrier<'a>(
    st: &RolloutState,
    drones: &[DroneView],
    target: &str,
    d: &'a DroneView,
) -> Option<&'a str> {
    if !d.in_service || !d.has_active_leases {
        return None;
    }
    let updating = |o: &DroneView| {
        st.members.contains(&o.name)
            && !o
                .version
                .as_deref()
                .is_some_and(|v| same_release(v, target))
    };
    // The most trusted scope `d` runs: its label's jobs there have the fewest
    // homes. A shared drone with the label is no home for deploy work.
    let scope = [Scope::Deploy, Scope::Main, Scope::Pr]
        .into_iter()
        .find(|&scope| d.trust.admits(scope))?;
    let shares_work = |o: &DroneView| {
        o.trust.admits(scope)
            && d.slots
                .iter()
                .any(|(c, &n)| n > 0 && o.slots.get(c).is_some_and(|&n| n > 0))
    };
    d.labels.iter().map(String::as_str).find(|label| {
        !drones.iter().any(|o| {
            o.name != d.name
                && o.fresh
                && !o.held
                && o.in_service
                && !updating(o)
                && o.labels.contains(*label)
                && shares_work(o)
        })
    })
}

/// A drone that could be told the target and was not, this pass.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Refusal {
    name: String,
    why: String,
    /// It waits for its own work to end or for another host to take that
    /// work (the last drone in service for a scope or a label), not for the
    /// drones now updating. Nothing bounds that wait, so the last wave does
    /// not hold the rollout for it: the drone is told once the rollout is
    /// complete, under the same rules ([`settle`]).
    until_idle: bool,
}

/// How many of the drones that can update now (fresh and schedulable) are
/// told the target. A member that left the fleet, went silent or is held is
/// not one of them: [`wave_want`] does not count it either. Counting every
/// name in `members` let a wave pass for told with drones untold: on
/// 2026-12-30 two deleted burst drones and one just quarantined made 12
/// members of a fleet of 12, and three busy owned hosts were never told.
fn told(st: &RolloutState, drones: &[DroneView]) -> usize {
    drones
        .iter()
        .filter(|d| d.fresh && !d.held && st.members.contains(&d.name))
        .count()
}

/// Tell drones the target, by name, until `want` of the drones that can
/// update now are told, as far as capacity allows (see the module docs).
/// `skip` names drones never told here. Returns the drones it did not tell
/// and why, in name order.
#[allow(
    clippy::too_many_arguments,
    reason = "the fleet, its queues and the stage are each one input of the capacity rules"
)]
fn tell_within_capacity(
    st: &mut RolloutState,
    s: &RolloutSettings,
    drones: &[DroneView],
    target: &str,
    now: i64,
    queued: &[QueueAge],
    want: usize,
    skip: &BTreeSet<String>,
) -> Vec<Refusal> {
    let paused: BTreeSet<Class> = match s.pause_when_queued_secs {
        Some(after) if now.saturating_sub(st.stage_started_at) < secs(s.max_pause_secs) => queued
            .iter()
            .filter(|q| q.oldest_age_secs >= after)
            .map(|q| q.class)
            .collect(),
        _ => BTreeSet::new(),
    };
    let mut candidates: Vec<&DroneView> = drones
        .iter()
        .filter(|d| d.fresh && !d.held && !st.members.contains(&d.name))
        .filter(|d| !skip.contains(&d.name))
        .collect();
    candidates.sort_by(|a, b| a.name.cmp(&b.name));
    let mut refused = Vec::new();
    let mut count = told(st, drones);
    for d in candidates {
        if count >= want {
            break;
        }
        let mut refuse = |why: String, until_idle: bool| {
            refused.push(Refusal {
                name: d.name.clone(),
                why,
                until_idle,
            });
        };
        let on_target = d
            .version
            .as_deref()
            .is_some_and(|v| same_release(v, target));
        // A drone already on the target takes nothing out of service.
        if !on_target {
            let runs = |c: &Class| d.slots.get(c).is_some_and(|&n| n > 0);
            // An idle drone drains nothing, so a backlog does not hold it
            // back (2026-11-27: a rollout of a queen-only change sat in wave 0
            // behind the light backlog, holding the drone-side fixes after it).
            if let Some(c) = paused
                .iter()
                .find(|c| runs(c))
                .filter(|_| d.has_active_leases)
            {
                let why = format!(
                    "{} waits: {} jobs have queued for {}s or more",
                    d.name,
                    c.as_str(),
                    s.pause_when_queued_secs.unwrap_or_default()
                );
                refuse(why, false);
                continue;
            }
            if let Some((c, scope)) = last_of_scope(st, drones, target, d) {
                let why = format!(
                    "{} waits: it is the last drone in service for {} {} jobs",
                    d.name,
                    c.as_str(),
                    scope.as_str()
                );
                refuse(why, true);
                continue;
            }
            if let Some(label) = last_label_carrier(st, drones, target, d) {
                let why = format!(
                    "{} waits: it is the last drone in service carrying {label}",
                    d.name
                );
                refuse(why, true);
                continue;
            }
            let (total, lost, in_flight) = out_of_service(st, drones, target);
            let over = in_flight
                .then(|| {
                    // A drone already out of service is already in `lost`;
                    // telling it takes nothing more out.
                    let adds = |n: u32| if d.in_service { u64::from(n) } else { 0 };
                    d.slots.iter().find(|&(c, &n)| {
                        let all = total.get(c).copied().unwrap_or(0);
                        let out = lost.get(c).copied().unwrap_or(0) + adds(n);
                        adds(n) > 0 && out * 100 > all * u64::from(s.max_unavailable_pct)
                    })
                })
                .flatten();
            if let Some((c, _)) = over {
                let why = format!(
                    "{} waits: telling it now would take more than {}% of {} capacity out of service",
                    d.name,
                    s.max_unavailable_pct,
                    c.as_str()
                );
                refuse(why, false);
                continue;
            }
        }
        st.members.push(d.name.clone());
        count += 1;
    }
    refused
}

/// One pass over a complete rollout: tell the drones still on another
/// version the target, within the same capacity rules as a wave
/// ([`tell_within_capacity`]), and record the ones that wait in
/// [`RolloutState::deferred`], each with the version it keeps. Returns why
/// any still wait.
///
/// Before this, completion told every drone at once. On 2026-12-30 three busy
/// owned hosts that no wave had told (see [`told`]), most of the heavy
/// capacity, stopped taking work in the same minute, with a fourth still
/// draining, while pull request units had queued for 19 minutes.
///
/// A complete rollout halts nothing, so a told drone that does not update
/// must not hold the others back for good. One that has held no work for
/// `update_timeout_secs` and still runs another version, or that still takes
/// work that long after it was told (its updater gave up on this target), is
/// no longer counted as updating; it stays told.
fn settle(
    st: &mut RolloutState,
    s: &RolloutSettings,
    drones: &[DroneView],
    target: &str,
    now: i64,
    queued: &[QueueAge],
    events: &mut Vec<String>,
) -> Option<String> {
    let on_target = |d: &DroneView| {
        d.version
            .as_deref()
            .is_some_and(|v| same_release(v, target))
    };
    track_drains(st, drones, target, now, secs(s.drain_timeout_secs));
    // Nothing is cordoned once the rollout is complete: a told drone stops
    // taking work by itself, and one whose updater gave up must go on.
    st.cordoned.clear();
    st.released.clear();
    // Told drones that are heard and still run another version.
    let pending: Vec<&DroneView> = drones
        .iter()
        .filter(|d| st.members.contains(&d.name))
        .filter(|d| d.fresh && !d.held && !d.maintenance && !on_target(d))
        .collect();
    // Since when each has held no work without updating. Kept while it
    // takes work again: it had its chance to update.
    st.update_started_at
        .retain(|n, _| pending.iter().any(|d| d.name == *n));
    for d in pending.iter().filter(|d| !d.has_active_leases) {
        st.update_started_at.entry(d.name.clone()).or_insert(now);
    }
    let timeout = secs(s.update_timeout_secs);
    let overdue = |since: Option<&i64>| since.is_some_and(|t| now.saturating_sub(*t) > timeout);
    let stuck: BTreeSet<String> = pending
        .iter()
        .filter(|d| {
            overdue(st.update_started_at.get(&d.name))
                || (d.in_service && overdue(st.drain_started_at.get(&d.name)))
        })
        .map(|d| d.name.clone())
        .collect();
    // The capacity rules see a stuck drone as any other drone: in service or
    // not as it reports, and not on its way to the target.
    let mut view = st.clone();
    view.members.retain(|m| !stuck.contains(m));
    let refused = tell_within_capacity(
        &mut view,
        s,
        drones,
        target,
        now,
        queued,
        usize::MAX,
        &stuck,
    );
    for name in view.members {
        if !st.members.contains(&name) {
            events.push(format!(
                "rollout of {target}: {name} told after completion, as capacity allows"
            ));
            st.members.push(name);
        }
    }
    // A silent drone is judged when it is heard again and keeps its version
    // until then. A held one takes no work, so telling it takes nothing out
    // of service: it is told, as before. A drone that reports no version has
    // none to keep.
    st.deferred = drones
        .iter()
        .filter(|d| !st.members.contains(&d.name) && !on_target(d))
        .filter(|d| !d.fresh || refused.iter().any(|r| r.name == d.name))
        .filter_map(|d| Some((d.name.clone(), d.version.clone()?)))
        .collect();
    let mut waits: Vec<String> = refused.into_iter().map(|r| r.why).collect();
    waits.extend(stuck.iter().map(|n| {
        format!("{n} was told {target} and has not updated; other drones no longer wait for it")
    }));
    (!waits.is_empty()).then(|| waits.join("; "))
}

/// Why each drone that was not told waits, for `waiting` in `/status`: every
/// one of them, so that no drone is passed over without its reason shown.
fn reasons(refused: &[Refusal]) -> Option<String> {
    let all: Vec<&str> = refused.iter().map(|r| r.why.as_str()).collect();
    (!all.is_empty()).then(|| all.join("; "))
}

/// Drones a wave of `pct` percent tells: that share of the drones that can
/// update now (fresh and schedulable), rounded up.
fn wave_want(drones: &[DroneView], pct: u32) -> usize {
    let eligible = drones.iter().filter(|d| d.fresh && !d.held).count();
    (eligible * usize::try_from(pct).unwrap_or(100)).div_ceil(100)
}

fn observe<'a>(outcomes: &'a [Outcome], pick: impl Fn(&Outcome) -> bool + 'a) -> Observed {
    let mut o = Observed::default();
    for x in outcomes.iter().filter(|x| pick(x)) {
        match x.kind {
            OutcomeKind::Ok => {
                o.jobs += 1;
                o.ok += 1;
            }
            OutcomeKind::HostFailure => {
                o.jobs += 1;
                o.host_failures += 1;
            }
            OutcomeKind::Other => o.jobs += 1,
        }
    }
    o
}

/// Host failures are judged on every job; the success rate job for job
/// ([`Matched`]).
fn compare(
    s: &RolloutSettings,
    label: &str,
    new: &Observed,
    control: &Observed,
    matched: &Matched,
) -> Vec<Check> {
    let have_control = control.jobs >= s.min_baseline_jobs;
    let host_limit = if have_control {
        control.host_pm() + s.max_host_failure_increase_pm
    } else {
        s.absolute_host_failure_pm
    };
    let mut checks = vec![Check {
        name: "host_failures",
        ok: new.host_pm() <= host_limit,
        detail: format!(
            "{label}: {} host failures in {} jobs ({} permille, limit {host_limit}{})",
            new.host_failures,
            new.jobs,
            new.host_pm(),
            if have_control {
                ", vs control"
            } else {
                ", absolute"
            }
        ),
    }];
    // One job's own test failure is not a success rate: the new version is
    // judged on as many jobs as the control needs. Host failures above still
    // count from the first job.
    if matched.control_jobs >= s.min_baseline_jobs && matched.new.jobs >= s.min_baseline_jobs {
        let floor = matched.expected_pm.saturating_sub(s.max_success_drop_pm);
        checks.push(Check {
            name: "success_rate",
            ok: matched.new.success_pm() >= floor,
            detail: format!(
                "{label}: success {} permille over {} jobs the control also ran, floor {floor} (control {} on the same jobs, {} control jobs)",
                matched.new.success_pm(),
                matched.new.jobs,
                matched.expected_pm,
                matched.control_jobs
            ),
        });
    }
    checks
}

/// Whether `d` can be chosen as the canary for `os` now: a fresh, schedulable
/// owned host that takes leases.
fn canary_candidate(d: &DroneView, os: &str) -> bool {
    d.fresh && !d.held && d.runs_jobs && !d.burst && d.os == os
}

/// The fixed order hosts are tried in after an idle canary: shared drones
/// first, then by name.
fn canary_rank(d: &DroneView) -> (bool, &str) {
    (d.trust != Trust::Shared, d.name.as_str())
}

/// Whether `d` is expected to still hold work when a told drone is cordoned:
/// telling it would take its free slots out of service that long for nothing.
fn drains_slowly(d: &DroneView, s: &RolloutSettings) -> bool {
    d.has_active_leases && d.drain_eta_secs > s.drain_timeout_secs
}

/// The order a canary is chosen in, lowest first: a host that updates soon
/// before one that drains slowly; then shared drones; then a host holding no
/// work, else the one whose work ends soonest; then by name.
fn canary_preference<'a>(
    d: &'a DroneView,
    s: &RolloutSettings,
) -> (bool, bool, bool, u64, &'a str) {
    let eta = if d.has_active_leases {
        d.drain_eta_secs
    } else {
        0
    };
    (
        drains_slowly(d, s),
        d.trust != Trust::Shared,
        d.has_active_leases,
        eta,
        d.name.as_str(),
    )
}

/// The reasons a canary is replaced for, as counted in
/// [`RolloutState::canary_replacements`].
pub(crate) const CANARY_REPLACEMENT_REASONS: [&str; 6] =
    ["maintenance", "gone", "burst", "silent", "idle", "stuck"];

/// Why a chosen canary can prove nothing about the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanaryFault {
    /// An operator took it out; not a verdict on the version.
    Maintenance,
    /// No longer in the fleet (a removed or expired drone).
    Gone,
    /// A burst drone, chosen by a queen that still picked them.
    Burst,
    /// Stopped heartbeating before it reported the target.
    Silent,
    /// Runs the target, holds no work and finished no job for
    /// `canary_idle_timeout_secs`.
    Idle,
    /// Told the target and still holding work `canary_stuck_secs` after it
    /// began to drain.
    Stuck,
}

impl CanaryFault {
    /// The reason label, one of [`CANARY_REPLACEMENT_REASONS`].
    fn reason(self) -> &'static str {
        match self {
            Self::Maintenance => "maintenance",
            Self::Gone => "gone",
            Self::Burst => "burst",
            Self::Silent => "silent",
            Self::Idle => "idle",
            Self::Stuck => "stuck",
        }
    }

    fn describe(self, target: &str, s: &RolloutSettings) -> String {
        match self {
            Self::Maintenance => "is in maintenance".into(),
            Self::Gone => "left the fleet".into(),
            Self::Burst => "is a burst drone".into(),
            Self::Silent => format!("went silent before it ran {target}"),
            Self::Idle => format!("finished no job in {}s", s.canary_idle_timeout_secs),
            Self::Stuck => format!(
                "still holds work {}s after it began to drain for {target}",
                s.canary_stuck_secs
            ),
        }
    }
}

/// The fault of canary `name`, if it has one. `d` is its view, `None` when it
/// is no longer in the fleet.
fn canary_fault(
    now: i64,
    s: &RolloutSettings,
    st: &RolloutState,
    target: &str,
    name: &str,
    d: Option<&DroneView>,
    outcomes: &[Outcome],
) -> Option<CanaryFault> {
    let Some(d) = d else {
        return Some(CanaryFault::Gone);
    };
    if d.maintenance {
        return Some(CanaryFault::Maintenance);
    }
    if d.burst {
        return Some(CanaryFault::Burst);
    }
    if !d
        .version
        .as_deref()
        .is_some_and(|v| same_release(v, target))
    {
        // A queen that could not have heard it knows nothing from its
        // silence.
        if !d.fresh {
            return (!d.queen_blind).then_some(CanaryFault::Silent);
        }
        // Fresh and not yet on the target: updating, which the member checks
        // time, or draining, since the pass that first saw it hold work.
        let draining_for = st
            .drain_started_at
            .get(name)
            .filter(|_| d.has_active_leases)
            .map(|since| now.saturating_sub(*since));
        return draining_for
            .is_some_and(|t| t > secs(s.canary_stuck_secs))
            .then_some(CanaryFault::Stuck);
    }
    // On the target and silent is the heartbeat check's to judge.
    if !d.fresh || d.has_active_leases {
        return None;
    }
    // The last sign of work: when the stage began, when it got the target,
    // or the newest job it finished on it.
    let on_target_since = d.version_since.unwrap_or(i64::MAX);
    let last = outcomes
        .iter()
        .filter(|o| o.drone == name && o.finished_at >= on_target_since)
        .map(|o| o.finished_at)
        .chain([st.stage_started_at, d.version_since.unwrap_or(0)])
        .max()
        .unwrap_or(st.stage_started_at);
    (now.saturating_sub(last) > secs(s.canary_idle_timeout_secs)).then_some(CanaryFault::Idle)
}

/// Advance the rollout by one pass. `state` is the persisted state (or `None`
/// before the first pass for this target).
#[allow(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "one linear state machine over the fleet, its jobs and its queues; splitting it would scatter the stage rules"
)]
pub fn advance(
    now: i64,
    s: &RolloutSettings,
    previous: &str,
    target: &str,
    state: Option<RolloutState>,
    drones: &[DroneView],
    outcomes: &[Outcome],
    queued: &[QueueAge],
) -> Advance {
    let mut events = Vec::new();
    let mut st = match state {
        Some(st) if st.target == target => st,
        old => {
            if let Some(o) = old
                .as_ref()
                .filter(|o| matches!(o.phase, Phase::Canary | Phase::Wave))
            {
                events.push(format!(
                    "rollout of {} superseded by {target} in its {} stage (unchanged for {}s)",
                    o.target,
                    o.phase.as_str(),
                    now.saturating_sub(o.stage_started_at)
                ));
            }
            events.push(format!("rollout of {target} started (from {previous})"));
            let mut released = superseded_builds(old.as_ref(), previous, drones);
            // A drone the completed rollout had not told yet never ran its
            // target, which is now `previous`: it keeps the build it runs
            // until a wave tells it this target. Told `previous`, every such
            // drone would drain at once, for a build already replaced.
            if let Some(o) = old.as_ref().filter(|o| o.phase == Phase::Complete) {
                for (name, version) in &o.deferred {
                    let runs = drones
                        .iter()
                        .any(|d| d.name == *name && d.version.as_deref() == Some(version.as_str()));
                    if runs && !same_release(version, previous) {
                        released.insert(name.clone(), version.clone());
                    }
                }
            }
            RolloutState {
                target: target.to_owned(),
                previous: previous.to_owned(),
                phase: Phase::Canary,
                canaries: Vec::new(),
                members: Vec::new(),
                wave: 0,
                started_at: now,
                stage_started_at: now,
                update_started_at: BTreeMap::new(),
                drain_started_at: BTreeMap::new(),
                cordoned: Vec::new(),
                canary_replacements: BTreeMap::new(),
                canary_idle_tried: Vec::new(),
                released,
                deferred: BTreeMap::new(),
                halted_reason: None,
            }
        }
    };
    let done = |st: RolloutState, events: Vec<String>, waiting: Option<String>| Advance {
        state: st,
        events,
        checks: Vec::new(),
        waiting,
        new_group: Observed::default(),
        control_group: Observed::default(),
    };
    if st.phase == Phase::Complete {
        let waiting = settle(&mut st, s, drones, target, now, queued, &mut events);
        return done(st, events, waiting);
    }
    if st.phase == Phase::Halted {
        st.drain_started_at.clear();
        st.cordoned.clear();
        st.released.clear();
        st.deferred.clear();
        return done(st, events, None);
    }

    // A canary that can prove nothing (see [`CanaryFault`]) is replaced with
    // another candidate of its OS, in place, so the canaries stay in
    // `canary_oses` order. An idle canary is followed by the first candidate
    // in [`canary_rank`] order whose idle trial has not ended
    // (`canary_idle_tried`), so a quiet fleet is tried once through, whatever
    // host the stage began with, and the rollout then halts. The others are
    // followed by the best choice now ([`canary_preference`]), and a stuck
    // canary only by a host that is free sooner than it: one holding no
    // work, or whose work is expected to end first. With no candidate free the
    // canary is kept: one in maintenance or still draining holds the stage
    // (see the member checks), a burst drone goes on serving, and the others
    // halt after `canary_idle_timeout_secs`.
    let mut canary_wait: Option<String> = None;
    let mut canary_halt: Option<String> = None;
    if st.phase == Phase::Canary {
        for i in 0..st.canaries.len() {
            let Some(os) = s.canary_oses.get(i) else {
                continue;
            };
            let name = st.canaries[i].clone();
            let old = drones.iter().find(|d| d.name == name);
            let Some(fault) = canary_fault(now, s, &st, target, &name, old, outcomes) else {
                continue;
            };
            let free = || {
                drones
                    .iter()
                    .filter(|d| canary_candidate(d, os) && !st.canaries.contains(&d.name))
            };
            let replacement = match (fault, old) {
                (CanaryFault::Idle, _) => free()
                    .filter(|d| !st.canary_idle_tried.contains(&d.name))
                    .min_by_key(|d| canary_rank(d)),
                (CanaryFault::Stuck, Some(old)) => free()
                    .filter(|d| !d.has_active_leases || d.drain_eta_secs < old.drain_eta_secs)
                    .min_by_key(|d| canary_preference(d, s)),
                _ => free().min_by_key(|d| canary_preference(d, s)),
            }
            .map(|d| d.name.clone());
            if fault == CanaryFault::Idle && !st.canary_idle_tried.contains(&name) {
                st.canary_idle_tried.push(name.clone());
            }
            let what = fault.describe(target, s);
            if let Some(new) = replacement {
                // A stuck canary on neither version keeps the one it runs.
                let runs = old
                    .and_then(|d| d.version.as_deref())
                    .filter(|v| fault == CanaryFault::Stuck && !same_release(v, &st.previous));
                if let Some(version) = runs {
                    st.released.insert(name.clone(), version.to_owned());
                }
                // The old canary is no longer a member: it is told the
                // previous version again (a stuck one, the version it runs)
                // and its cordon lifts this pass ([`track_drains`]). Its
                // running jobs go on.
                events.push(format!(
                    "canary {name} {what}; canary for {os}: {new} (canary replaced, reason {})",
                    fault.reason()
                ));
                *st.canary_replacements
                    .entry(fault.reason().to_owned())
                    .or_default() += 1;
                st.update_started_at.remove(&name);
                st.canaries[i] = new;
                st.members = st.canaries.clone();
                st.stage_started_at = now;
                continue;
            }
            let limit = s.canary_idle_timeout_secs;
            match fault {
                CanaryFault::Maintenance | CanaryFault::Burst => {}
                // Its jobs end within their own limits, and it is cordoned
                // meanwhile: never a halt.
                CanaryFault::Stuck => {
                    canary_wait.get_or_insert(format!(
                        "canary {name} {what} and no other {os} host would be free sooner"
                    ));
                }
                CanaryFault::Idle => {
                    canary_halt.get_or_insert(format!(
                        "canary {name} {what} on {target} and no other {os} host is left to try"
                    ));
                }
                CanaryFault::Gone | CanaryFault::Silent => {
                    if now.saturating_sub(st.stage_started_at) > secs(limit) {
                        canary_halt.get_or_insert(format!(
                            "canary {name} {what} and no other {os} host could replace it within {limit}s"
                        ));
                    } else {
                        canary_wait.get_or_insert(format!(
                            "canary {name} {what} and no other {os} host is free to replace it"
                        ));
                    }
                }
            }
        }
    }

    // A released host keeps its version only while it still runs it and is
    // not told the target.
    st.released.retain(|n, v| {
        !st.members.contains(n)
            && drones
                .iter()
                .any(|d| d.name == *n && d.version.as_deref() == Some(v.as_str()))
    });

    // Canary selection: per OS the candidate ([`canary_candidate`]) that can
    // update soonest ([`canary_preference`]), kept while it can prove
    // something.
    if st.phase == Phase::Canary && st.canaries.len() < s.canary_oses.len() {
        let chosen: BTreeSet<String> = st.canaries.iter().cloned().collect();
        let mut picked = st.canaries.clone();
        for os in s.canary_oses.iter().skip(st.canaries.len()) {
            let pick = drones
                .iter()
                .filter(|d| canary_candidate(d, os) && !chosen.contains(&d.name))
                .min_by_key(|d| canary_preference(d, s))
                .map(|d| d.name.clone());
            match pick {
                Some(name) => {
                    events.push(format!("canary for {os}: {name}"));
                    picked.push(name);
                }
                None => {
                    st.canaries = picked;
                    st.members = st.canaries.clone();
                    // The canaries already chosen keep their drain clock and
                    // are cordoned on time, so they are ready when the
                    // missing host appears.
                    track_drains(&mut st, drones, target, now, secs(s.drain_timeout_secs));
                    let why = format!("waiting for a fresh {os} host to use as canary");
                    return done(st, events, Some(why));
                }
            }
        }
        st.canaries = picked;
        st.members = st.canaries.clone();
        st.stage_started_at = now;
    }

    track_drains(&mut st, drones, target, now, secs(s.drain_timeout_secs));
    let by_name = |n: &str| drones.iter().find(|d| d.name == n);
    let members: BTreeSet<&str> = st.members.iter().map(String::as_str).collect();
    let on_target = |d: &DroneView| {
        d.version
            .as_deref()
            .is_some_and(|v| same_release(v, target))
    };
    // Since when `n` has run the target. A member that was told but still
    // runs another version has run it never: its jobs on the old build are
    // not evidence about the new one (a deploy drone told mid-drain once
    // halted a rollout with failures from hours before it was told).
    let since_of = |n: &str| {
        by_name(n)
            .filter(|&d| on_target(d))
            .and_then(|d| d.version_since)
            .unwrap_or(i64::MAX)
    };
    let timeout = secs(s.update_timeout_secs);
    let overdue = now.saturating_sub(st.stage_started_at) > timeout;

    // Observations: members on the target, since they got it (and since the
    // stage began for wave gating); control = everyone not told the target.
    let stage_start = st.stage_started_at;
    let new_group = observe(outcomes, |o| {
        members.contains(o.drone.as_str()) && o.finished_at >= since_of(&o.drone)
    });
    let control_group = observe(outcomes, |o| {
        !members.contains(o.drone.as_str()) && o.finished_at >= stage_start
    });
    let stage_jobs = observe(outcomes, |o| {
        members.contains(o.drone.as_str()) && o.finished_at >= since_of(&o.drone).max(stage_start)
    });

    let mut checks = Vec::new();
    let mut halt: Option<String> = canary_halt;
    let mut wait: Option<String> = canary_wait;
    // Rebuilt every pass, so a member that drained, updated or went silent
    // drops out of both.
    let mut draining = Vec::new();

    for n in &st.members {
        let Some(d) = by_name(n) else {
            continue;
        };
        if d.maintenance {
            // Not evidence about the version. A wave member is skipped until
            // released; a canary that could not be replaced holds the stage.
            if st.phase == Phase::Canary {
                wait.get_or_insert(format!(
                    "canary {n} is in maintenance and no other {} host is free to replace it",
                    d.os
                ));
            }
            continue;
        }
        if !on_target(d) {
            // A drone that went silent before reporting the target never ran
            // it: a burst drone retired mid-rollout is not evidence against
            // the new version.
            if !d.fresh {
                continue;
            }
            if d.has_active_leases {
                st.update_started_at.remove(n);
                let cordon = st.cordoned.contains(n);
                let label = if cordon {
                    format!("{n} (cordoned)")
                } else {
                    n.clone()
                };
                if st.phase == Phase::Canary {
                    // A canary proves nothing until it runs the target.
                    wait.get_or_insert(format!("waiting for {label} to drain its active leases"));
                } else {
                    // The members already on the target supply the wave's
                    // evidence; this one updates once it is idle.
                    draining.push(label);
                }
                continue;
            }
            let started_at = *st.update_started_at.entry(n.clone()).or_insert(now);
            if now.saturating_sub(started_at) > timeout {
                halt.get_or_insert(format!(
                    "{n} did not report {target} within {}s after draining its active leases",
                    s.update_timeout_secs
                ));
            } else {
                wait.get_or_insert(format!("waiting for {n} to update to {target}"));
            }
            continue;
        }
        // Maintenance holds were skipped above: this is a health quarantine.
        if d.held {
            halt.get_or_insert(format!("{n} is quarantined on {target}"));
        } else if !d.fresh {
            if overdue && !d.queen_blind {
                halt.get_or_insert(format!("{n} stopped heartbeating on {target}"));
            } else {
                wait.get_or_insert(format!("waiting for {n} to heartbeat on {target}"));
            }
        }
    }
    checks.push(Check {
        name: "update_and_heartbeat",
        ok: halt.is_none(),
        detail: halt.clone().or_else(|| wait.clone()).unwrap_or_else(|| {
            if draining.is_empty() {
                "all told drones run the target and heartbeat".into()
            } else {
                format!(
                    "told drones on the target heartbeat; still draining, updating when idle: {}",
                    draining.join(", ")
                )
            }
        }),
    });

    let new_pick =
        |o: &Outcome| members.contains(o.drone.as_str()) && o.finished_at >= since_of(&o.drone);
    let control_pick =
        |o: &Outcome| !members.contains(o.drone.as_str()) && o.finished_at >= stage_start;
    let matched = observe_matched(outcomes, new_pick, control_pick);
    checks.extend(compare(
        s,
        "new version",
        &new_group,
        &control_group,
        &matched,
    ));
    if st.phase == Phase::Canary {
        // Independence: each canary host must pass on its own.
        for n in &st.canaries {
            let own = observe(outcomes, |o| o.drone == *n && o.finished_at >= since_of(n));
            let own_matched = observe_matched(
                outcomes,
                |o| o.drone == *n && o.finished_at >= since_of(n),
                control_pick,
            );
            let own_checks = compare(s, n, &own, &control_group, &own_matched);
            for c in own_checks {
                if !c.ok && own.jobs >= 3 {
                    let others_ok = st.canaries.len() > 1;
                    halt.get_or_insert(format!(
                        "canary {n} failed {}{}: {}",
                        c.name,
                        if others_ok {
                            " while another canary did not"
                        } else {
                            ""
                        },
                        c.detail
                    ));
                }
                checks.push(c);
            }
        }
    }
    if let Some(bad) = checks.iter().find(|c| !c.ok) {
        halt.get_or_insert(format!("{}: {}", bad.name, bad.detail));
    }

    if let Some(reason) = halt {
        st.phase = Phase::Halted;
        st.halted_reason = Some(reason.clone());
        st.drain_started_at.clear();
        st.cordoned.clear();
        st.released.clear();
        st.deferred.clear();
        events.push(format!(
            "rollout of {target} HALTED, rolled back to {}: {reason}",
            st.previous
        ));
        return Advance {
            state: st,
            events,
            checks,
            waiting: None,
            new_group,
            control_group,
        };
    }

    // Promotion.
    let promote = match st.phase {
        Phase::Canary => {
            let enough = st.canaries.iter().all(|n| {
                observe(outcomes, |o| o.drone == *n && o.finished_at >= since_of(n)).ok
                    >= s.canary_jobs
            });
            let all_on = wait.is_none();
            if !enough {
                wait.get_or_insert(format!(
                    "observing canaries: need {} successful jobs on each",
                    s.canary_jobs
                ));
            }
            enough && all_on
        }
        Phase::Wave => {
            let soaked = now.saturating_sub(st.stage_started_at)
                >= i64::try_from(s.soak_secs).unwrap_or(i64::MAX);
            let enough = stage_jobs.jobs >= s.wave_jobs;
            // The wave tells its drones as capacity allows; it is not done
            // until all of them are told.
            let want = wave_want(drones, s.waves_pct[st.wave]);
            let before = st.members.len();
            let refused = tell_within_capacity(
                &mut st,
                s,
                drones,
                target,
                now,
                queued,
                want,
                &BTreeSet::new(),
            );
            // This pass's update and heartbeat checks ran before these drones
            // were told, so the wave waits a pass to check them too.
            let added = st.members.len() > before;
            // The last wave does not wait for a drone that waits for its own
            // work to end: it is told once the rollout is complete.
            let last = st.wave + 1 >= s.waves_pct.len();
            let parked = refused.iter().filter(|r| last && r.until_idle).count();
            let reached = told(&st, drones);
            let told = reached + parked >= want;
            if wait.is_none() && !told {
                wait = Some(reasons(&refused).unwrap_or_else(|| {
                    format!("wave {}: {reached} of {want} drones told", st.wave + 1)
                }));
            } else if wait.is_none() && added {
                wait = Some(format!(
                    "wave {}: {} drone(s) just told; checking them first",
                    st.wave + 1,
                    st.members.len() - before
                ));
            } else if wait.is_none() && !soaked {
                wait = Some(format!("soaking wave {} for {}s", st.wave + 1, s.soak_secs));
            } else if wait.is_none() && !enough {
                wait = Some(format!(
                    "wave {}: {} of {} jobs observed",
                    st.wave + 1,
                    stage_jobs.jobs,
                    s.wave_jobs
                ));
            }
            told && !added && soaked && enough && wait.is_none()
        }
        _ => false,
    };
    if promote {
        let next = if st.phase == Phase::Canary {
            0
        } else {
            st.wave + 1
        };
        if next >= s.waves_pct.len() {
            st.phase = Phase::Complete;
            // In this same pass, so that no heartbeat is answered from a
            // complete rollout that has not yet said which drones wait.
            let mut told_now = Vec::new();
            wait = settle(&mut st, s, drones, target, now, queued, &mut told_now);
            if st.deferred.is_empty() {
                events.push(format!("rollout of {target} complete"));
            } else {
                let names: Vec<&str> = st.deferred.keys().map(String::as_str).collect();
                events.push(format!(
                    "rollout of {target} complete; {} drone(s) keep their version until capacity allows: {}",
                    names.len(),
                    names.join(", ")
                ));
            }
            events.extend(told_now);
        } else {
            // Only drones that can update now: a silent one would only stall
            // the wave until it timed out. The rest of the wave is told on
            // later passes as capacity allows.
            let pct = s.waves_pct[next];
            st.phase = Phase::Wave;
            st.wave = next;
            st.stage_started_at = now;
            wait = reasons(&tell_within_capacity(
                &mut st,
                s,
                drones,
                target,
                now,
                queued,
                wave_want(drones, pct),
                &BTreeSet::new(),
            ));
            events.push(format!(
                "rollout of {target}: wave {} ({pct}%), {} drone(s) told",
                next + 1,
                st.members.len()
            ));
        }
    }
    Advance {
        state: st,
        events,
        checks,
        waiting: wait,
        new_group,
        control_group,
    }
}

#[cfg(test)]
mod tests;
