//! The `job_stuck` alarm: one health event per main or deploy job that has
//! waited in GitHub's queue for `capacity_alarm.job_wait_secs`, naming the job.
//!
//! The class alarm (`capacity_starved`) judges class demand only, and a job
//! pinned to labelled drones is split out of class demand (see
//! [`super::pinned`]). On 2026-12-08 `rust-visibility-scan (rust)`
//! (`cgroup-host-ns`, `borg-mem-18g`) queued for over three hours while
//! `capacity_starved` kept reporting heavy as restored with "0 main jobs
//! unmet". This alarm reads every queued job the poll returned, pinned or not,
//! so no demand split can hide one.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::classes::{Class, Classes, Scope};
use crate::config::CapacityAlarmSettings;
use crate::github::QueuedJob;

use super::capacity_alarm::FleetEvent;

/// A queued job past `capacity_alarm.job_wait_secs`, as `/status` shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StuckJob {
    pub repo: String,
    pub run_id: u64,
    pub job_id: u64,
    pub name: String,
    pub labels: Vec<String>,
    pub class: Class,
    pub scope: Scope,
    /// When GitHub queued the job (unix seconds).
    pub queued_at: i64,
    /// How long it has waited at this pass.
    pub waited_secs: i64,
}

impl StuckJob {
    fn describe(&self) -> String {
        format!(
            "{} run {} job {} \"{}\" [{}] ({} {}) queued {}s",
            self.repo,
            self.run_id,
            self.job_id,
            self.name,
            self.labels.join(","),
            self.class,
            self.scope.as_str(),
            self.waited_secs,
        )
    }
}

/// One pass: the main and deploy jobs of `jobs` that have waited at least
/// `job_wait_secs`, longest first. Raises `job_stuck` once per job, and
/// `job_unstuck` when a raised job leaves the queue (it started or was
/// cancelled). `raised` is the watch's memory between passes. Pull-request
/// jobs are left out: they yield to main by design.
pub(super) fn stuck_pass(
    raised: &mut BTreeMap<u64, StuckJob>,
    alarm: &CapacityAlarmSettings,
    classes: &Classes,
    now: i64,
    jobs: &[QueuedJob],
    events: &mut Vec<FleetEvent>,
) -> Vec<StuckJob> {
    let mut stuck: Vec<StuckJob> = if alarm.enabled && alarm.job_wait_secs > 0 {
        jobs.iter()
            .filter_map(|j| {
                let (class, scope) = j.labels.iter().find_map(|l| classes.parse_label(l))?;
                let queued_at = j.created_at.unix_timestamp();
                let waited_secs = now.saturating_sub(queued_at);
                (scope != Scope::Pr && waited_secs >= alarm.job_wait_secs).then(|| StuckJob {
                    repo: j.repo.clone(),
                    run_id: j.run_id,
                    job_id: j.id,
                    name: j.name.clone(),
                    labels: j.labels.clone(),
                    class,
                    scope,
                    queued_at,
                    waited_secs,
                })
            })
            .collect()
    } else {
        Vec::new()
    };
    stuck.sort_by(|a, b| {
        b.waited_secs
            .cmp(&a.waited_secs)
            .then(a.job_id.cmp(&b.job_id))
    });
    for s in &stuck {
        if !raised.contains_key(&s.job_id) {
            events.push(("fleet".to_owned(), "job_stuck", s.describe()));
        }
    }
    let queued: BTreeSet<u64> = jobs.iter().map(|j| j.id).collect();
    for (id, was) in std::mem::take(raised) {
        if !queued.contains(&id) {
            events.push((
                "fleet".to_owned(),
                "job_unstuck",
                format!(
                    "{} run {} job {} \"{}\" left the queue after {}s",
                    was.repo,
                    was.run_id,
                    was.job_id,
                    was.name,
                    now.saturating_sub(was.queued_at),
                ),
            ));
        }
    }
    raised.extend(stuck.iter().map(|s| (s.job_id, s.clone())));
    stuck
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::OffsetDateTime;

    const NOW: i64 = 1_796_707_153;

    fn job(id: u64, labels: &[&str], age: i64) -> QueuedJob {
        QueuedJob {
            listed_at: None,
            workflow_id: None,
            id,
            repo: "dx-corp/mono".to_owned(),
            run_id: 47_961_089_612,
            name: format!("job {id}"),
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
            created_at: OffsetDateTime::from_unix_timestamp(NOW - age).unwrap(),
        }
    }

    fn kinds(events: &[FleetEvent]) -> Vec<&'static str> {
        events.iter().map(|(_, kind, _)| *kind).collect()
    }

    #[test]
    fn a_pinned_main_job_past_the_bound_raises_once_and_clears_when_it_leaves_the_queue() {
        let alarm = CapacityAlarmSettings::default();
        let classes = Classes::default();
        let pinned = job(
            147_142_300_407,
            &["borg-ci-heavy", "cgroup-host-ns", "borg-mem-18g"],
            alarm.job_wait_secs + 60,
        );
        let young = job(2, &["borg-ci-heavy"], alarm.job_wait_secs - 600);
        let pr = job(3, &["borg-ci-light-pr"], alarm.job_wait_secs * 3);
        let jobs = vec![pinned.clone(), young, pr];
        let mut raised = BTreeMap::new();
        let mut events = Vec::new();

        let stuck = stuck_pass(&mut raised, &alarm, &classes, NOW, &jobs, &mut events);
        assert_eq!(
            stuck.iter().map(|s| s.job_id).collect::<Vec<_>>(),
            [pinned.id]
        );
        assert_eq!(stuck[0].class, Class::Heavy);
        assert_eq!(stuck[0].scope, Scope::Main);
        assert_eq!(kinds(&events), ["job_stuck"]);
        assert!(events[0].2.contains("run 47961089612 job 147142300407"));
        assert!(events[0].2.contains("cgroup-host-ns,borg-mem-18g"));

        // Still queued a minute later: listed, not raised again.
        events.clear();
        let stuck = stuck_pass(&mut raised, &alarm, &classes, NOW + 60, &jobs, &mut events);
        assert_eq!(stuck.len(), 1);
        assert_eq!(stuck[0].waited_secs, alarm.job_wait_secs + 120);
        assert!(events.is_empty());

        // Started or cancelled: it leaves the queue and the alarm clears.
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW + 120,
            &jobs[1..],
            &mut events,
        );
        assert!(stuck.is_empty());
        assert_eq!(kinds(&events), ["job_unstuck"]);
        assert!(raised.is_empty());
    }

    #[test]
    fn deploy_jobs_count_and_a_disabled_alarm_raises_nothing() {
        let classes = Classes::default();
        let deploy = job(9, &["borg-ci-heavy-deploy"], 7200);
        let mut alarm = CapacityAlarmSettings::default();
        let mut raised = BTreeMap::new();
        let mut events = Vec::new();
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW,
            std::slice::from_ref(&deploy),
            &mut events,
        );
        assert_eq!(stuck.len(), 1);
        assert_eq!(stuck[0].scope, Scope::Deploy);

        alarm.job_wait_secs = 0;
        events.clear();
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW,
            std::slice::from_ref(&deploy),
            &mut events,
        );
        assert!(stuck.is_empty());
        // Still queued, so no `job_unstuck`: the alarm only stopped watching.
        assert!(events.is_empty());
    }
}
