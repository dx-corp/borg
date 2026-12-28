//! One pass of the quorum rollout gate ([`crate::rollout`]): the fleet and
//! queue as the rollout sees them, and the persisted result.

use std::collections::{BTreeMap, HashMap, HashSet};

use super::{MAX_REPORT_ROWS, Queen, QueenError, RolloutView, outcome_of};
use crate::allocator::{QueueAge, max_slots};
use crate::classes::Class;
use crate::github::WorkflowJob;
use crate::health::Outcome;
use crate::jobmem::{JobKey, JobRef, JobSample};
use crate::rollout::{DroneView, Phase, advance};
use crate::store::{LeaseRow, LeaseStatus};
use crate::telemetry::JobDuration;
use crate::units::UnitState;

/// Finished jobs this recent say how long a job usually runs.
const DURATION_WINDOW_SECS: i64 = 7 * 86_400;
/// The percentile of a job's past durations taken as how long it runs: high,
/// so a job that is sometimes cancelled early still reads as long.
const DURATION_PERCENTILE: u32 = 90;

/// How long jobs usually run, learned from finished ones: per job and per
/// class. A job is the shared job identity ([`JobKey`]: repository, workflow,
/// job name and class), as job memory tells jobs apart. Two workflows can
/// each have a job of one name that run for very different times, and by
/// name alone a drone running the long one read as about to drain.
#[derive(Debug, Default)]
struct JobDurations {
    by_job: HashMap<JobKey, u64>,
    by_class: BTreeMap<Class, u64>,
}

impl JobDurations {
    /// `leases` are the finished leases whose job is recorded on them
    /// ([`crate::store::Store::job_memory_samples`]); `by_class` every
    /// finished job with its class, which needs no job identity.
    fn learn(leases: &[JobSample], by_class: &[JobDuration]) -> Self {
        let typical = |mut v: Vec<u64>| {
            v.sort_unstable();
            crate::jobmem::percentile(&v, DURATION_PERCENTILE)
        };
        let mut jobs: HashMap<JobKey, Vec<u64>> = HashMap::new();
        for lease in leases {
            // A lease with no workflow recorded is evidence for no job.
            if let Some(key) = lease.key() {
                jobs.entry(key).or_default().push(lease.duration_secs);
            }
        }
        let mut classes: BTreeMap<Class, Vec<u64>> = BTreeMap::new();
        for s in by_class {
            classes.entry(s.class).or_default().push(s.duration_secs);
        }
        Self {
            by_job: jobs.into_iter().map(|(k, v)| (k, typical(v))).collect(),
            by_class: classes.into_iter().map(|(k, v)| (k, typical(v))).collect(),
        }
    }

    /// How long a lease of `class` running `job` (when GitHub has reported
    /// it, with its workflow) usually runs: that job's durations, else its
    /// class's, else `ceiling`, the longest a lease may live.
    fn typical(&self, job: Option<JobRef<'_>>, class: Class, ceiling: u64) -> u64 {
        job.and_then(JobRef::key)
            .and_then(|key| self.by_job.get(&key))
            .or_else(|| self.by_class.get(&class))
            .copied()
            .unwrap_or(ceiling)
    }
}

/// How much longer a job that usually runs `typical` seconds and has run
/// `elapsed` is expected to run. One past its usual time has shown the usual
/// does not hold for it: it is expected to go on as long as it has overrun.
/// Never 0, which is a drone holding nothing.
fn remaining_secs(typical: u64, elapsed: u64) -> u64 {
    typical.abs_diff(elapsed).max(1)
}

fn unsigned(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

impl Queen {
    /// One pass of the quorum rollout gate (only when both the target and
    /// `rollout.previous_version` are configured).
    pub(super) async fn advance_rollout(
        &self,
        now: i64,
        active: &[LeaseRow],
        observed: &[(&str, WorkflowJob)],
        queued: &[QueueAge],
    ) -> Result<(), QueenError> {
        let Some(target) = self.rollout_target() else {
            return Ok(());
        };
        if self.cfg.rollout.previous_version.is_none() && !self.cfg.rollout.follow_queen {
            return Ok(());
        }
        let stored = self.store.rollout_state().await?;
        let target = self.settled_target(target, stored.as_ref(), now);
        let rows = self.store.drones().await?;
        // A drone is busy while it holds a runner lease or a work unit: it
        // updates only once all of its held jobs finish, so both keep the
        // update clock from starting and both hold it out of a paused wave.
        let units = self
            .store
            .units_in(&[UnitState::Leased, UnitState::Running])
            .await?;
        let busy_drones: HashSet<&str> = active
            .iter()
            .filter(|lease| lease.state != LeaseStatus::Standby)
            .map(|lease| lease.drone.as_str())
            .chain(units.iter().filter_map(|u| u.drone.as_deref()))
            .collect();
        // How long each busy drone's work is expected to go on, for choosing
        // a canary: read only while one may be chosen.
        let choosing = stored
            .as_ref()
            .is_none_or(|s| s.target != target || s.phase == Phase::Canary);
        let (leases, by_class) = if choosing {
            let since = now.saturating_sub(DURATION_WINDOW_SECS);
            (
                self.store
                    .job_memory_samples(since, MAX_REPORT_ROWS)
                    .await?,
                self.store.job_durations(since, MAX_REPORT_ROWS).await?,
            )
        } else {
            (Vec::new(), Vec::new())
        };
        let mut drain_eta: HashMap<&str, u64> = HashMap::new();
        if choosing {
            let durations = JobDurations::learn(&leases, &by_class);
            // Per runner, the job in progress on it: repository, workflow, name.
            let running: HashMap<&str, (&str, Option<u64>, &str)> = observed
                .iter()
                .filter(|(_, j)| j.status == "in_progress")
                .filter_map(|(repo, j)| {
                    let job = (*repo, j.workflow_id, j.name.as_str());
                    Some((j.runner_name.as_deref()?, job))
                })
                .collect();
            let ceiling = unsigned(self.cfg.lease_max_secs);
            let leases = active
                .iter()
                .filter(|lease| lease.state != LeaseStatus::Standby)
                .map(|lease| {
                    let job = running.get(lease.runner_name.as_str()).map(
                        |&(repo, workflow_id, job_name)| JobRef {
                            repo,
                            workflow_id,
                            job_name,
                            class: lease.class,
                        },
                    );
                    let typical = durations.typical(job, lease.class, ceiling);
                    let elapsed = unsigned(now.saturating_sub(lease.created_at));
                    (lease.drone.as_str(), remaining_secs(typical, elapsed))
                });
            // A unit runs to its own timeout at most.
            let held_units = units.iter().filter_map(|u| {
                let since = u.started_at.or(u.leased_at).unwrap_or(now);
                let elapsed = unsigned(now.saturating_sub(since));
                Some((
                    u.drone.as_deref()?,
                    u.timeout_secs.saturating_sub(elapsed).max(1),
                ))
            });
            for (drone, eta) in leases.chain(held_units) {
                let longest = drain_eta.entry(drone).or_default();
                *longest = (*longest).max(eta);
            }
        }
        let fresh = |t: Option<i64>| t.is_some_and(|t| now - t <= self.cfg.drone_stale_secs);
        let queen_blind = queen_blind(
            now,
            self.started_at(),
            self.cfg.drone_stale_secs,
            rows.iter().any(|d| fresh(d.last_heartbeat)),
        );
        let views: Vec<DroneView> = rows
            .iter()
            .map(|d| DroneView {
                name: d.name.clone(),
                os: d
                    .capacity
                    .as_ref()
                    .map(|c| c.os.clone())
                    .unwrap_or_default(),
                fresh: fresh(d.last_heartbeat),
                queen_blind,
                held: d.held(),
                maintenance: d.hold() == crate::health::Hold::Operator,
                has_active_leases: busy_drones.contains(d.name.as_str()),
                drain_eta_secs: drain_eta.get(d.name.as_str()).copied().unwrap_or(0),
                version: d.version.clone(),
                version_since: d.version_since,
                trust: d.trust,
                runs_jobs: d.accepting,
                burst: self.cfg.drone_expiry.is_burst(&d.name),
                // What placement admits: a suspect cool-down or a contract
                // block clears `accepting` in the allocator's view.
                in_service: d.accepting
                    && d.capacity
                        .as_ref()
                        .is_some_and(|cap| d.allocator_state(cap, now).accepting),
                slots: d
                    .capacity
                    .as_ref()
                    .map(|cap| {
                        let state = d.allocator_state(cap, now);
                        Class::ALL
                            .into_iter()
                            .map(|c| (c, max_slots(&state, c, self.cfg.classes.spec(c))))
                            .filter(|&(_, n)| n > 0)
                            .collect()
                    })
                    .unwrap_or_default(),
                labels: self
                    .cfg
                    .classes
                    .sanitize_extra_labels(&d.extra_labels)
                    .into_iter()
                    .collect(),
            })
            .collect();
        let Some(previous) = self
            .cfg
            .rollout
            .previous_version
            .clone()
            .or_else(|| crate::rollout::previous_for(&target, stored.as_ref(), &views))
        else {
            // A reset can leave no baseline when all fresh drones already run
            // the target. Clear the old view and its heartbeat instructions.
            self.update_snapshot(|s| s.rollout = None);
            return Ok(());
        };
        let since = stored
            .as_ref()
            .filter(|s| s.target == target)
            .map_or(now.saturating_sub(86_400), |s| s.started_at);
        let outcomes: Vec<Outcome> = self
            .store
            .telemetry_since(since, MAX_REPORT_ROWS)
            .await?
            .iter()
            .filter_map(outcome_of)
            .collect();
        let adv = advance(
            now,
            &self.cfg.rollout,
            &previous,
            &target,
            stored.clone(),
            &views,
            &outcomes,
            queued,
        );
        if stored.as_ref() != Some(&adv.state)
            && !self
                .store
                .save_rollout_state_if_current(stored.as_ref(), &adv.state, now)
                .await?
        {
            return Ok(());
        }
        for e in &adv.events {
            tracing::warn!("rollout: {e}");
            self.store.log_rollout(now, e).await?;
        }
        self.update_snapshot(|s| {
            s.rollout = Some(RolloutView {
                state: adv.state,
                checks: adv.checks,
                waiting: adv.waiting,
                new_group: adv.new_group,
                control_group: adv.control_group,
            });
        });
        Ok(())
    }
}

/// Whether this queen could not have heard the fleet lately, so a drone's
/// silence is no evidence against the version it runs: it hears no drone at
/// all, or it has not listened long enough for every live drone to reach it
/// (`listening_since` is `None` when unknown). A host-lost rerun skips a queen
/// restart the same way ([`crate::hostlost::EndClass::QueenBlind`]).
fn queen_blind(now: i64, listening_since: Option<i64>, stale_secs: i64, any_heard: bool) -> bool {
    let listening_for = listening_since.map_or(i64::MAX, |t| now.saturating_sub(t));
    listening_for <= restart_grace_secs(stale_secs) || !any_heard
}

/// How long after the queen starts listening every live drone has reached it.
/// A drone heartbeats every `I` seconds, and `I` is at most `stale_secs`: a
/// slower drone is never fresh, so the queen grants it nothing. After failing
/// against a down queen it waits [`backoff`] (at most the larger of `I` and
/// [`MAX_BACKOFF_SECS`]) and retries on its next interval tick, up to `I`
/// later.
///
/// [`backoff`]: crate::drone::selfupdate::backoff
/// [`MAX_BACKOFF_SECS`]: crate::drone::selfupdate::MAX_BACKOFF_SECS
fn restart_grace_secs(stale_secs: i64) -> i64 {
    let retry_cap = i64::try_from(crate::drone::selfupdate::MAX_BACKOFF_SECS).unwrap_or(i64::MAX);
    stale_secs.max(retry_cap).saturating_add(stale_secs)
}

#[cfg(test)]
mod tests {
    use super::{JobDurations, queen_blind, remaining_secs, restart_grace_secs};
    use crate::classes::Class;
    use crate::drone::selfupdate::backoff;
    use crate::jobmem::{JobRef, JobSample};
    use crate::telemetry::JobDuration;

    const WORKFLOW: u64 = 7;

    /// A finished lease that ran `job` of workflow `workflow` for `secs`.
    fn ran(workflow: Option<u64>, job: &str, class: Class, secs: u64) -> JobSample {
        JobSample {
            repo: Some("o/r".into()),
            workflow_id: workflow,
            workflow: None,
            job_name: Some(job.into()),
            class,
            peak_rss_mib: Some(1000),
            peak_held_mib: None,
            oom_killed: false,
            reserve_mib: None,
            duration_secs: secs,
            finished_at: 0,
        }
    }

    fn job(workflow: Option<u64>, name: &str, class: Class) -> JobRef<'_> {
        JobRef {
            repo: "o/r",
            workflow_id: workflow,
            job_name: name,
            class,
        }
    }

    /// Every lease as the class-level reading sees it.
    fn by_class(leases: &[JobSample]) -> Vec<JobDuration> {
        leases
            .iter()
            .map(|l| JobDuration {
                class: l.class,
                duration_secs: l.duration_secs,
            })
            .collect()
    }

    #[test]
    fn a_job_is_expected_to_run_as_long_as_it_usually_does() {
        let w = Some(WORKFLOW);
        // A mutation-testing job that is often cancelled early still reads
        // as long: nine short runs and three that ran for hours.
        let mut leases: Vec<JobSample> = (0..9)
            .map(|_| ran(w, "mutants", Class::Heavy, 600))
            .chain((0..3).map(|_| ran(w, "mutants", Class::Heavy, 20_000)))
            .collect();
        leases.extend((0..20).map(|_| ran(w, "build", Class::Heavy, 300)));
        leases.extend((0..20).map(|_| ran(w, "lint", Class::Light, 90)));
        let d = JobDurations::learn(&leases, &by_class(&leases));
        let day = 86_400;
        let typical = |name| d.typical(Some(job(w, name, Class::Heavy)), Class::Heavy, day);
        assert_eq!(typical("mutants"), 20_000);
        assert_eq!(typical("build"), 300);
        // A job never seen, or not reported yet, runs as long as its class.
        assert_eq!(typical("new"), 600);
        assert_eq!(d.typical(None, Class::Light, day), 90);
        // The same name in another repository is another job.
        let elsewhere = JobRef {
            repo: "o/x",
            ..job(w, "mutants", Class::Heavy)
        };
        assert_eq!(d.typical(Some(elsewhere), Class::Heavy, day), 600);
        // Nothing known for the class: the longest a lease may live.
        assert_eq!(d.typical(None, Class::Medium, day), day);

        assert_eq!(remaining_secs(20_000, 2_200), 17_800);
        // Past its usual time, it goes on as long as it has overrun.
        assert_eq!(remaining_secs(90, 3_690), 3_600);
        // Work held is never free now.
        assert_eq!(remaining_secs(90, 90), 1);
    }

    /// Two workflows each have a job named `sweep` (2026-12-01): one takes
    /// two minutes, "Rust visibility sweep" over an hour. By name alone the
    /// short one's many runs made a drone running the long one read as
    /// about to drain.
    #[test]
    fn two_workflows_with_a_job_of_one_name_run_for_their_own_times() {
        let (light_sweep, visibility_sweep) = (Some(41), Some(42));
        let mut leases: Vec<JobSample> = (0..200)
            .map(|_| ran(light_sweep, "sweep", Class::Heavy, 120))
            .collect();
        leases.extend((0..10).map(|_| ran(visibility_sweep, "sweep", Class::Heavy, 4_000)));
        // Leases from before workflows were recorded belong to neither.
        leases.extend((0..50).map(|_| ran(None, "sweep", Class::Heavy, 9_000)));
        let d = JobDurations::learn(&leases, &by_class(&leases));
        let day = 86_400;
        let typical = |workflow| {
            d.typical(
                Some(job(workflow, "sweep", Class::Heavy)),
                Class::Heavy,
                day,
            )
        };
        assert_eq!(typical(light_sweep), 120);
        assert_eq!(typical(visibility_sweep), 4_000);
        // A `sweep` of a workflow never seen, or of none known, is no known
        // job: it runs as long as its class usually does (the 90th
        // percentile of all 260 runs).
        assert_eq!(typical(Some(43)), 9_000);
        assert_eq!(typical(None), 9_000);
        // The same job in another class is another job.
        let medium = job(light_sweep, "sweep", Class::Medium);
        assert_eq!(d.typical(Some(medium), Class::Medium, day), day);
    }

    #[test]
    fn the_restart_grace_covers_the_slowest_interval_a_fresh_drone_can_have() {
        for stale in [10_i64, 60, 120, 600] {
            // Every interval a drone can heartbeat at and still read fresh,
            // after any run of failures against a down queen: its retry wait
            // plus the wait for the next tick of its interval.
            for interval in 1..=stale {
                for failures in 1..=10 {
                    let wait = backoff(interval as u64, failures) as i64;
                    let heard_by = wait + interval;
                    assert!(
                        heard_by <= restart_grace_secs(stale),
                        "stale {stale}, interval {interval}, failures {failures}"
                    );
                }
            }
        }
        assert!(queen_blind(1_240, Some(1_000), 120, true));
        assert!(!queen_blind(1_241, Some(1_000), 120, true));
        assert!(queen_blind(1_241, Some(1_000), 120, false));
        assert!(!queen_blind(1_241, None, 120, true));
    }
}
