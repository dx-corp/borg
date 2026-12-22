//! The `job_stuck` alarm: one health event per main or deploy job that has
//! waited in GitHub's queue for its scope's bound (`capacity_alarm.job_wait_secs`
//! for main, `deploy_job_wait_secs` for deploy), naming the job.
//!
//! The class alarm (`capacity_starved`) judges class demand only, and a job
//! pinned to labelled drones is split out of class demand (see
//! [`super::pinned`]). On 2026-12-08 `rust-visibility-scan (rust)`
//! (`cgroup-host-ns`, `borg-mem-18g`) queued for over three hours while
//! `capacity_starved` kept reporting heavy as restored with "0 main jobs
//! unmet". This alarm reads every queued job the poll returned, pinned or not,
//! so no demand split can hide one.
//!
//! Each stuck job carries the queen's reason it is still waiting. On
//! 2026-12-15 `record-promotion-evidence` (dx-corp/k8s run 49481470419) waited
//! 21.7h while the queen kept an online, idle runner carrying its label for
//! it: GitHub never assigned the job, and the alert said only "1 deploy
//! job(s) queued over an hour". The reason tells that case (GitHub is not
//! assigning) from a missing label carrier and from no runner at all.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::classes::{Class, Classes, Scope};
use crate::config::CapacityAlarmSettings;
use crate::github::QueuedJob;

use super::capacity_alarm::FleetEvent;

/// An online runner of ours with no job, as the stuck pass sees it: the
/// runner of a pending lease that GitHub reports online and not busy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IdleRunner {
    pub name: String,
    /// The labels GitHub reports for the runner.
    pub labels: Vec<String>,
    pub class: Class,
    pub scope: Scope,
    /// When the queen minted the runner (unix seconds).
    pub minted_at: i64,
}

/// A job a runner took, as the stuck pass sees it: one GitHub routed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PickedJob {
    pub name: String,
    pub labels: Vec<String>,
    /// When GitHub queued it (unix seconds).
    pub created_at: i64,
}

/// An idle runner that carries every label a job asks for and has been up
/// this long without GitHub assigning the job is GitHub's failure to route
/// it, not a capacity shortfall. A fresh JIT runner takes a queued job within
/// seconds.
const GITHUB_ASSIGN_GRACE_SECS: i64 = 300;

/// Why a stuck job is still queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StuckReason {
    /// Jobs queued after it, asking for the same labels, were picked up by
    /// runners while it waited: GitHub routed them and skipped this one.
    GithubSkipping,
    /// An idle runner matched every label for the full assignment grace
    /// period, but GitHub has yet to assign the job.
    GithubNotAssigning,
    /// Idle runners of the job's class and scope exist, but none carries
    /// every label the job asks for.
    NoLabelCarrier,
    /// No idle runner of the job's class and scope is online: the queen has
    /// not placed one (`/explain?key=<runner label>` gives each drone's
    /// rejection) or it is still starting.
    NoIdleRunner,
}

impl StuckReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GithubNotAssigning => "github_not_assigning",
            Self::GithubSkipping => "github_skipping",
            Self::NoLabelCarrier => "no_label_carrier",
            Self::NoIdleRunner => "no_idle_runner",
        }
    }
}

/// A queued job past its scope's wait bound, as `/status` shows it.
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
    pub reason: StuckReason,
    /// The reason in words, naming the runner or the missing labels.
    pub reason_detail: String,
}

impl StuckJob {
    fn describe(&self) -> String {
        format!(
            "{} run {} job {} \"{}\" [{}] ({} {}) queued {}s: {}",
            self.repo,
            self.run_id,
            self.job_id,
            self.name,
            self.labels.join(","),
            self.class,
            self.scope.as_str(),
            self.waited_secs,
            self.reason_detail,
        )
    }
}

/// Why `job` of `class` and `scope` is still queued, given the idle runners.
fn reason(
    job: &QueuedJob,
    class: Class,
    scope: Scope,
    (idle, picked): (&[IdleRunner], &[PickedJob]),
    now: i64,
) -> (StuckReason, String) {
    let same: Vec<&IdleRunner> = idle
        .iter()
        .filter(|r| r.class == class && r.scope == scope)
        .collect();
    let carriers: Vec<&IdleRunner> = same
        .iter()
        .copied()
        .filter(|r| job.labels.iter().all(|l| r.labels.contains(l)))
        .collect();
    if let Some(r) = carriers
        .iter()
        .filter(|r| now.saturating_sub(r.minted_at) >= GITHUB_ASSIGN_GRACE_SECS)
        .min_by_key(|r| r.minted_at)
    {
        return (
            StuckReason::GithubNotAssigning,
            format!(
                "GitHub has not assigned it to idle runner {} (online, carries every label it asks for, minted {}s ago); force-cancel the run and re-run it",
                r.name,
                now.saturating_sub(r.minted_at),
            ),
        );
    }
    // 2026-12-16: admit-canonical-observation (light deploy) waited 22.6h
    // while newer light deploy jobs took every runner the queen minted.
    let queued_at = job.created_at.unix_timestamp();
    let newer: Vec<&PickedJob> = picked
        .iter()
        .filter(|p| p.created_at > queued_at && job.labels.iter().all(|l| p.labels.contains(l)))
        .collect();
    if let Some(latest) = newer.iter().max_by_key(|p| p.created_at) {
        return (
            StuckReason::GithubSkipping,
            format!(
                "{} job(s) queued after it with its labels were picked up (latest \"{}\"); GitHub is not routing it; force-cancel the run and re-run it",
                newer.len(),
                latest.name,
            ),
        );
    }
    if let Some(r) = same.first().filter(|_| carriers.is_empty()) {
        let missing: Vec<&str> = job
            .labels
            .iter()
            .filter(|l| !r.labels.contains(l))
            .map(String::as_str)
            .collect();
        return (
            StuckReason::NoLabelCarrier,
            format!(
                "idle {class} {} runners lack label(s) {}",
                scope.as_str(),
                missing.join(","),
            ),
        );
    }
    (
        StuckReason::NoIdleRunner,
        format!(
            "no idle {class} {} runner is online for it; /explain gives each drone's rejection",
            scope.as_str(),
        ),
    )
}

/// One pass: the main and deploy jobs of `jobs` that have waited at least
/// their scope's wait bound, longest first. Raises `job_stuck` once per job, and
/// `job_unstuck` when a raised job leaves the queue (it started or was
/// cancelled). `raised` is the watch's memory between passes. Pull-request
/// jobs are left out: they yield to main by design.
pub(super) fn stuck_pass(
    raised: &mut BTreeMap<u64, StuckJob>,
    alarm: &CapacityAlarmSettings,
    classes: &Classes,
    now: i64,
    (jobs, idle, picked): (&[QueuedJob], &[IdleRunner], &[PickedJob]),
    events: &mut Vec<FleetEvent>,
) -> Vec<StuckJob> {
    let mut stuck: Vec<StuckJob> = jobs
        .iter()
        .filter_map(|j| {
            let (class, scope) = j.labels.iter().find_map(|l| classes.parse_label(l))?;
            let queued_at = j.created_at.unix_timestamp();
            let waited_secs = now.saturating_sub(queued_at);
            (waited_secs >= alarm.job_wait_for(scope)?).then(|| {
                let (reason, reason_detail) = reason(j, class, scope, (idle, picked), now);
                StuckJob {
                    repo: j.repo.clone(),
                    run_id: j.run_id,
                    job_id: j.id,
                    name: j.name.clone(),
                    labels: j.labels.clone(),
                    class,
                    scope,
                    queued_at,
                    waited_secs,
                    reason,
                    reason_detail,
                }
            })
        })
        .collect();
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

        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW,
            (&jobs, &[], &[]),
            &mut events,
        );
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
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW + 60,
            (&jobs, &[], &[]),
            &mut events,
        );
        assert_eq!(stuck.len(), 1);
        assert_eq!(stuck[0].waited_secs, alarm.job_wait_secs + 120);
        assert!(events.is_empty());

        // Started or cancelled: it leaves the queue and the alarm clears.
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW + 120,
            (&jobs[1..], &[], &[]),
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
            (std::slice::from_ref(&deploy), &[], &[]),
            &mut events,
        );
        assert_eq!(stuck.len(), 1);
        assert_eq!(stuck[0].scope, Scope::Deploy);

        alarm.deploy_job_wait_secs = 0;
        events.clear();
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW,
            (std::slice::from_ref(&deploy), &[], &[]),
            &mut events,
        );
        assert!(stuck.is_empty());
        // Still queued, so no `job_unstuck`: the alarm only stopped watching.
        assert!(events.is_empty());
    }

    #[test]
    fn a_deploy_job_is_stuck_after_twelve_minutes_and_a_main_job_after_an_hour() {
        let alarm = CapacityAlarmSettings::default();
        let stuck_after = |age: i64| {
            let jobs = [
                job(1, &["borg-ci-medium-deploy"], age),
                job(2, &["borg-ci-medium"], age),
                job(3, &["borg-ci-medium-pr"], age),
            ];
            stuck_pass(
                &mut BTreeMap::new(),
                &alarm,
                &Classes::default(),
                NOW,
                (&jobs, &[], &[]),
                &mut Vec::new(),
            )
            .iter()
            .map(|s| s.job_id)
            .collect::<Vec<_>>()
        };
        assert!(stuck_after(719).is_empty());
        assert_eq!(stuck_after(720), [1]);
        assert_eq!(stuck_after(3599), [1]);
        assert_eq!(stuck_after(3600), [1, 2]);
    }

    fn runner(name: &str, labels: &[&str], class: Class, scope: Scope, age: i64) -> IdleRunner {
        IdleRunner {
            name: name.to_owned(),
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
            class,
            scope,
            minted_at: NOW - age,
        }
    }

    #[test]
    fn a_job_github_will_not_assign_to_an_idle_carrier_says_so_and_names_the_runner() {
        // 2026-12-15: record-promotion-evidence waited 21.7h beside an idle
        // runner carrying its label.
        let alarm = CapacityAlarmSettings::default();
        let classes = Classes::default();
        let stuck_job = job(152_366_653_329, &["borg-ci-medium-deploy"], 78_000);
        let carrier = runner(
            "borg-gcp-deploy-a",
            &["self-hosted", "borg-ci-medium-deploy"],
            Class::Medium,
            Scope::Deploy,
            GITHUB_ASSIGN_GRACE_SECS + 60,
        );
        let mut raised = BTreeMap::new();
        let mut events = Vec::new();
        let stuck = stuck_pass(
            &mut raised,
            &alarm,
            &classes,
            NOW,
            (
                std::slice::from_ref(&stuck_job),
                std::slice::from_ref(&carrier),
                &[],
            ),
            &mut events,
        );
        assert_eq!(stuck[0].reason, StuckReason::GithubNotAssigning);
        assert!(
            stuck[0].reason_detail.contains("borg-gcp-deploy-a"),
            "{}",
            stuck[0].reason_detail
        );
        assert!(
            events[0].2.contains("GitHub has not assigned it"),
            "{}",
            events[0].2
        );

        // A runner minted a minute ago may still take it: not GitHub's fault yet.
        let fresh = runner(
            "b",
            &["borg-ci-medium-deploy"],
            Class::Medium,
            Scope::Deploy,
            60,
        );
        let (why, _) = reason(
            &stuck_job,
            Class::Medium,
            Scope::Deploy,
            (&[fresh], &[]),
            NOW,
        );
        assert_eq!(why, StuckReason::NoIdleRunner);
    }

    #[test]
    fn a_missing_label_and_no_runner_at_all_are_told_apart() {
        let pinned = job(7, &["borg-ci-heavy", "cgroup-host-ns"], 7200);
        let plain = runner("c", &["borg-ci-heavy"], Class::Heavy, Scope::Main, 3600);
        let (why, detail) = reason(&pinned, Class::Heavy, Scope::Main, (&[plain], &[]), NOW);
        assert_eq!(why, StuckReason::NoLabelCarrier);
        assert!(detail.contains("cgroup-host-ns"), "{detail}");

        let (why, _) = reason(&pinned, Class::Heavy, Scope::Main, (&[], &[]), NOW);
        assert_eq!(why, StuckReason::NoIdleRunner);
    }

    #[test]
    fn newer_jobs_with_its_labels_picked_up_mean_github_is_skipping_it() {
        // 2026-12-16: a light deploy job waited 22.6h while newer ones ran.
        let stuck_job = job(152_349_875_447, &["borg-ci-light-deploy"], 81_000);
        let older = PickedJob {
            name: "older".to_owned(),
            labels: vec!["borg-ci-light-deploy".to_owned()],
            created_at: NOW - 90_000,
        };
        let newer = PickedJob {
            name: "promotion-apply-precheck".to_owned(),
            labels: vec!["self-hosted".to_owned(), "borg-ci-light-deploy".to_owned()],
            created_at: NOW - 600,
        };
        let other_label = PickedJob {
            name: "x".to_owned(),
            labels: vec!["borg-ci-heavy".to_owned()],
            created_at: NOW - 60,
        };
        let (why, detail) = reason(
            &stuck_job,
            Class::Light,
            Scope::Deploy,
            (&[], &[older.clone(), newer, other_label.clone()]),
            NOW,
        );
        assert_eq!(why, StuckReason::GithubSkipping);
        assert!(
            detail.contains("1 job(s)") && detail.contains("promotion-apply-precheck"),
            "{detail}"
        );

        // Only an older job, or one with other labels, ran: no skip shown.
        let (why, _) = reason(
            &stuck_job,
            Class::Light,
            Scope::Deploy,
            (&[], &[older, other_label]),
            NOW,
        );
        assert_eq!(why, StuckReason::NoIdleRunner);
    }
}
