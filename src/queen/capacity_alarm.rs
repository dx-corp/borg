//! The text of the `capacity_starved` alarm, and the `deploy_uncovered`
//! watch on the deploy scope.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::allocator::{
    ActiveLease, AdmissionState, ClassIdle, DroneAdmission, DroneState, LeaseState, QueueAge, Unmet,
};
use crate::classes::{Class, Scope};
use crate::config::CapacityAlarmSettings;
use crate::store::DroneRow;

/// A health event for drone `fleet` or a named drone: (drone, event, reason).
pub(super) type FleetEvent = (String, &'static str, String);

/// One pass of the `capacity_starved` alarm per class: raise it when main
/// demand of a class in `alarm.classes` has been unmet for `after_secs` with
/// at most `max_slots` free admitting slots, and `capacity_restored` when that
/// ends. `(starved_since, raised)` is the watch's memory between passes.
pub(super) fn starved_pass(
    (starved_since, raised): (&mut BTreeMap<Class, i64>, &mut BTreeSet<Class>),
    alarm: &CapacityAlarmSettings,
    now: i64,
    (idle, queue_ages, unmet): (&[ClassIdle], &[QueueAge], &[Unmet]),
    stale: &str,
    events: &mut Vec<FleetEvent>,
) {
    for class in Class::ALL {
        let main: u32 = unmet
            .iter()
            .filter(|u| u.class == class && u.scope == Scope::Main)
            .map(|u| u.count)
            .sum();
        // Effective capacity: free slots on drones that admit every
        // scope of the class, not what the fleet could hold if empty.
        let have = idle
            .iter()
            .find(|i| i.class == class)
            .map_or(0, |i| i.idle_slots);
        // The oldest queued main job of the class says how long the
        // starvation has really lasted, whatever this queen has seen.
        let oldest = queue_ages
            .iter()
            .filter(|a| a.class == class && a.scope == Scope::Main)
            .map(|a| i64::try_from(a.oldest_age_secs).unwrap_or(i64::MAX))
            .max()
            .unwrap_or(0);
        if alarm.enabled && alarm.classes.contains(&class) && main > 0 && have <= alarm.max_slots {
            let since = starved_since.entry(class).or_insert(now);
            *since = (*since).min(now.saturating_sub(oldest));
            let since = *since;
            if now - since >= alarm.after_secs && raised.insert(class) {
                events.push((
                    "fleet".to_owned(),
                    "capacity_starved",
                    format!(
                        "{class}: {main} main jobs unmet for {}s with {have} free admitting slots; stale drones: {stale}",
                        now - since,
                    ),
                ));
            }
        } else {
            starved_since.remove(&class);
            if raised.remove(&class) {
                events.push((
                    "fleet".to_owned(),
                    "capacity_restored",
                    format!("{class}: {have} free admitting slots, {main} main jobs unmet"),
                ));
            }
        }
    }
}

/// The drones that can take a deploy job now: accepting this pass (fresh,
/// schedulable, not cordoned or disk-blocked), with a trust that admits
/// deploy, and either a CPU-pressure `admission` state that admits some
/// deploy class (see [`admits_deploy`]) or a deploy standby to start.
pub(super) fn live_deploy_drones(
    drones: &[DroneState],
    admission: &[DroneAdmission],
    leases: &[ActiveLease],
) -> Vec<String> {
    drones
        .iter()
        .filter(|d| {
            d.accepting
                && d.trust.serves_deploy()
                && (admits_deploy(
                    admission
                        .iter()
                        .find(|a| a.drone_id == d.id)
                        .map(|a| a.state),
                ) || holds_standby(leases, &d.id))
        })
        .map(|d| d.id.clone())
        .collect()
}

/// A drone holding a deploy standby still covers deploy work under pressure:
/// promotion starts a standby without asking CPU admission.
fn holds_standby(leases: &[ActiveLease], drone: &str) -> bool {
    leases
        .iter()
        .any(|l| l.drone_id == drone && l.state == LeaseState::Standby)
}

/// Whether a drone in this admission state takes any deploy job. `Closed`
/// (sustained CPU pressure past `psi_hard_pm`) refuses every class, so a deploy
/// drone held there covers nothing, however long it keeps heartbeating. A
/// drone the pass judged no admission for is open.
fn admits_deploy(state: Option<AdmissionState>) -> bool {
    state.is_none_or(|s| Class::ALL.into_iter().any(|c| s.admits(c, Scope::Deploy)))
}

/// One pass of the deploy-coverage watch over `rows` and the `live` deploy
/// drones; see [`DeployCoverage::observe`]. Coverage is expected once a deploy
/// drone is enrolled or deploy work waits; a fleet that never runs deploy
/// jobs is not alarmed.
pub(super) fn deploy_pass(
    coverage: &mut DeployCoverage,
    alarm: &CapacityAlarmSettings,
    now: i64,
    (rows, fresh): (&[DroneRow], &BTreeSet<String>),
    live: Vec<String>,
    unmet: &[Unmet],
) -> Option<FleetEvent> {
    let queued: u32 = unmet
        .iter()
        .filter(|u| u.scope == Scope::Deploy)
        .map(|u| u.count)
        .sum();
    let missing = missing_deploy_drones(rows, fresh, &live, now);
    let expected = queued > 0 || rows.iter().any(|d| d.trust.serves_deploy());
    let after = (alarm.enabled && expected).then_some(alarm.after_secs);
    coverage
        .observe(now, live, queued, &missing, after)
        .map(|(event, reason)| ("fleet".to_owned(), event, reason))
}

/// A drone silent this long was removed or switched off, not lost: it is not
/// why capacity is short now, so the capacity alarm counts it without a name.
const STALE_NEWS_SECS: i64 = 86_400;

/// The stale drones a `capacity_starved` reason names: `rows` not in `fresh`;
/// see [`describe`].
pub(super) fn stale_drones(rows: &[DroneRow], fresh: &BTreeSet<String>, now: i64) -> String {
    describe(
        rows.iter()
            .filter(|d| !fresh.contains(&d.name))
            .map(|d| (d.name.as_str(), d.last_heartbeat)),
        now,
    )
}

/// The stale drones a `capacity_starved` reason names: those that
/// heartbeated within `STALE_NEWS_SECS`. A record that never heartbeated or
/// has been silent longer (2026-11-19: `borg-pr-1` and `borg-heavy-1`,
/// removed the day before, and a burst record that never enrolled, in every
/// alarm) is counted, so the list reads as what went missing recently.
fn describe<'a>(silent: impl Iterator<Item = (&'a str, Option<i64>)>, now: i64) -> String {
    let (mut recent, mut old) = (Vec::new(), 0usize);
    for (name, last_heartbeat) in silent {
        if last_heartbeat.is_some_and(|t| now - t <= STALE_NEWS_SECS) {
            recent.push(name);
        } else {
            old += 1;
        }
    }
    let mut text = format!("[{}]", recent.join(", "));
    if old > 0 {
        text.push_str(&format!(" and {old} silent over a day or never seen"));
    }
    text
}

/// Whether any drone can take a deploy job now. Deploy jobs queue forever
/// without a fresh, accepting `deploy` or `deploy-only` drone, and the
/// `capacity_starved` alarm, which watches main demand, never says so
/// (2026-11-30: borg-deploy-1 stopped with the rest of GCP left
/// borg-deploy-pve50 as the only deploy drone).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DeployCoverage {
    /// Fresh, accepting drones whose trust admits deploy jobs, by name.
    pub live_drones: Vec<String>,
    /// Since when no such drone has been live; `None` while one is.
    pub uncovered_since: Option<i64>,
    /// The `deploy_uncovered` health event is raised and not yet cleared.
    pub alarm: bool,
}

impl DeployCoverage {
    /// Fold in one pass: `live` deploy drones, `queued` deploy jobs left
    /// unmet, and `missing`, the words naming the deploy drones that are not
    /// live (see [`missing_deploy_drones`]). Returns the health event to record, if the alarm is
    /// raised (`deploy_uncovered`, after `after_secs` with no live deploy
    /// drone) or cleared: `deploy_covered` when a deploy drone is live again,
    /// `deploy_not_required` when coverage stops being expected (`alarm`
    /// `None`: disabled, or no deploy drone enrolled and no deploy job
    /// unmet). Liveness is still tracked for `/status` and `/metrics` then,
    /// but nothing is raised.
    pub(super) fn observe(
        &mut self,
        now: i64,
        live: Vec<String>,
        queued: u32,
        missing: &str,
        alarm: Option<i64>,
    ) -> Option<(&'static str, String)> {
        self.live_drones = live;
        if let Some(name) = self.live_drones.first() {
            self.uncovered_since = None;
            let n = self.live_drones.len();
            return std::mem::take(&mut self.alarm).then(|| {
                (
                    "deploy_covered",
                    format!("{n} live deploy drone(s), first {name}; {queued} deploy jobs unmet"),
                )
            });
        }
        let since = *self.uncovered_since.get_or_insert(now);
        let Some(after_secs) = alarm else {
            return std::mem::take(&mut self.alarm).then(|| {
                (
                    "deploy_not_required",
                    format!(
                        "still no live deploy drone, but none is expected: no deploy drone enrolled and {queued} deploy jobs unmet, or the alarm is disabled"
                    ),
                )
            });
        };
        if now - since < after_secs || self.alarm {
            return None;
        }
        self.alarm = true;
        Some((
            "deploy_uncovered",
            format!(
                "no live deploy drone for {}s; {queued} deploy jobs unmet; {missing}",
                now - since
            ),
        ))
    }
}

/// The deploy drones a `deploy_uncovered` reason names: `rows` that serve the
/// deploy scope and are not in `live`; see [`describe`].
fn missing_deploy_drones(
    rows: &[DroneRow],
    fresh: &BTreeSet<String>,
    live: &[String],
    now: i64,
) -> String {
    let deploy = || {
        rows.iter()
            .filter(|d| d.trust.serves_deploy() && !live.contains(&d.name))
    };
    let stale = describe(
        deploy()
            .filter(|d| !fresh.contains(&d.name))
            .map(|d| (d.name.as_str(), d.last_heartbeat)),
        now,
    );
    let idle: Vec<&str> = deploy()
        .filter(|d| fresh.contains(&d.name))
        .map(|d| d.name.as_str())
        .collect();
    format!(
        "stale deploy drones: {stale}; fresh but taking no deploy job (not accepting, or admission closed by CPU pressure): [{}]",
        idle.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-11-30: the founder stopped every GCP drone, borg-deploy-1 among
    /// them. Had borg-deploy-pve50 also gone, nothing would have said deploy
    /// jobs could no longer run.
    #[test]
    fn deploy_uncovered_is_raised_after_the_delay_once_and_cleared_by_a_live_deploy_drone() {
        let mut c = DeployCoverage::default();
        let pve50 = || vec!["borg-deploy-pve50".to_owned()];
        assert_eq!(c.observe(1_000, pve50(), 0, "[]", Some(600)), None);
        assert_eq!(c.live_drones, pve50());
        assert_eq!(c.uncovered_since, None);

        // The last deploy drone stops: tracked at once, raised after 600s.
        let stale = "stale deploy drones: [borg-deploy-1, borg-deploy-pve50]";
        assert_eq!(c.observe(1_060, vec![], 3, stale, Some(600)), None);
        assert_eq!(c.uncovered_since, Some(1_060));
        assert!(!c.alarm);
        assert_eq!(c.observe(1_600, vec![], 3, stale, Some(600)), None);
        let raised = c.observe(1_660, vec![], 12, stale, Some(600));
        assert_eq!(
            raised,
            Some((
                "deploy_uncovered",
                "no live deploy drone for 600s; 12 deploy jobs unmet; stale deploy drones: [borg-deploy-1, borg-deploy-pve50]".to_owned()
            ))
        );
        assert!(c.alarm);
        // Raised once, not every pass.
        assert_eq!(c.observe(1_720, vec![], 12, stale, Some(600)), None);
        assert_eq!(c.uncovered_since, Some(1_060));

        // A deploy drone heartbeats and accepts again: cleared once.
        let cleared = c.observe(1_780, pve50(), 12, "[]", Some(600));
        assert_eq!(
            cleared,
            Some((
                "deploy_covered",
                "1 live deploy drone(s), first borg-deploy-pve50; 12 deploy jobs unmet".to_owned()
            ))
        );
        assert_eq!(
            c,
            DeployCoverage {
                live_drones: pve50(),
                uncovered_since: None,
                alarm: false,
            }
        );
        assert_eq!(c.observe(1_840, pve50(), 0, "[]", Some(600)), None);
    }

    /// A deploy drone that keeps heartbeating while sustained CPU pressure
    /// holds its admission `Closed` takes no deploy job, so it does not count
    /// as live; every other admission state still takes deploy work.
    #[test]
    fn a_deploy_drone_whose_admission_is_closed_is_not_live() {
        assert!(!admits_deploy(Some(AdmissionState::Closed)));
        for open in [
            AdmissionState::Open,
            AdmissionState::PrBlocked,
            AdmissionState::LightOnly,
        ] {
            assert!(admits_deploy(Some(open)), "{open:?}");
        }
        assert!(admits_deploy(None));
    }

    /// The alarm was raised by waiting deploy work on a fleet with no deploy
    /// drone enrolled; then the work was cancelled. Coverage is no longer
    /// expected, so the alarm clears with its own event, not as a recovery,
    /// while liveness is still tracked.
    #[test]
    fn a_demand_raised_deploy_alarm_clears_when_coverage_is_no_longer_expected() {
        let alarm = CapacityAlarmSettings::default();
        let queued = |count| {
            vec![Unmet {
                class: Class::Light,
                scope: Scope::Deploy,
                count,
            }]
        };
        let fresh = BTreeSet::new();
        let mut c = DeployCoverage::default();
        assert_eq!(
            deploy_pass(&mut c, &alarm, 1_000, (&[], &fresh), vec![], &queued(2)),
            None
        );
        let raised = deploy_pass(&mut c, &alarm, 1_600, (&[], &fresh), vec![], &queued(2));
        assert_eq!(raised.map(|(_, event, _)| event), Some("deploy_uncovered"));
        assert!(c.alarm);

        // The deploy workflow is cancelled: nothing unmet, no deploy drone.
        let cleared = deploy_pass(&mut c, &alarm, 1_660, (&[], &fresh), vec![], &[]);
        assert_eq!(
            cleared.map(|(_, event, _)| event),
            Some("deploy_not_required")
        );
        assert!(!c.alarm);
        assert_eq!(c.uncovered_since, Some(1_000), "liveness is still tracked");
        assert_eq!(
            deploy_pass(&mut c, &alarm, 1_720, (&[], &fresh), vec![], &[]),
            None
        );

        // Deploy work queues again: the alarm comes back once, at once,
        // because the uncovered clock kept running.
        let again = deploy_pass(&mut c, &alarm, 1_780, (&[], &fresh), vec![], &queued(1));
        assert_eq!(again.map(|(_, event, _)| event), Some("deploy_uncovered"));
    }

    #[test]
    fn deploy_coverage_is_tracked_but_never_raised_with_the_alarm_disabled() {
        let mut c = DeployCoverage::default();
        assert_eq!(c.observe(0, vec![], 5, "[]", None), None);
        assert_eq!(c.observe(86_400, vec![], 5, "[]", None), None);
        assert_eq!(c.uncovered_since, Some(0));
        assert!(!c.alarm);
    }

    #[test]
    fn the_capacity_alarm_names_recently_lost_drones_and_counts_long_gone_ones() {
        let now = 1_000_000;
        assert_eq!(describe(std::iter::empty(), now), "[]");
        let silent = [
            ("borg-main-1", Some(now - 700)),
            ("borg-pr-1", Some(now - 91_678)),
            ("at-the-edge", Some(now - STALE_NEWS_SECS)),
            ("gcp-burst-q1c80614", None),
        ];
        assert_eq!(
            describe(silent.into_iter(), now),
            "[borg-main-1, at-the-edge] and 2 silent over a day or never seen"
        );
        assert_eq!(
            describe([("borg-main-1", Some(now - 700))].into_iter(), now),
            "[borg-main-1]"
        );
    }
}
