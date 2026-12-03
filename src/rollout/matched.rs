//! The rollout's success comparison, job for job (see [`Matched`]).

use std::collections::{BTreeMap, BTreeSet};

use super::{Observed, Outcome, OutcomeKind, observe};

/// The success comparison, job for job. A job's own failure follows the
/// commit it tests, not the host: on 2026-12-03 a canary drew main's red
/// `platform-ui-e2e` and `platform-ui-quality` shards (every lease exited 0)
/// and halted the rollout at 400 permille against a control of 946 whose
/// jobs were mostly other, passing work. So only jobs (repository and job
/// name) that both groups ran count, and the new group is held to the rate
/// the control reached on the new group's own mix: each of its jobs expects
/// the control's success rate for that job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Matched {
    /// The new group's jobs that the control also ran.
    pub(super) new: Observed,
    /// The control's jobs that the new group also ran.
    pub(super) control_jobs: u32,
    /// Permille the control would reach on the new group's mix.
    pub(super) expected_pm: u32,
}

pub(super) fn observe_matched<'a>(
    outcomes: &'a [Outcome],
    new_pick: impl Fn(&Outcome) -> bool + 'a,
    control_pick: impl Fn(&Outcome) -> bool + 'a,
) -> Matched {
    let key = |o: &'a Outcome| (o.repo.as_str(), o.job_name.as_str());
    // Per job: (jobs, ok) in the control.
    let mut control: BTreeMap<(&str, &str), (u64, u64)> = BTreeMap::new();
    for o in outcomes.iter().filter(|o| control_pick(o)) {
        let e = control.entry(key(o)).or_default();
        e.0 += 1;
        e.1 += u64::from(o.kind == OutcomeKind::Ok);
    }
    let new_keys: BTreeSet<_> = outcomes.iter().filter(|o| new_pick(o)).map(key).collect();
    let matched_new: Vec<Outcome> = outcomes
        .iter()
        .filter(|o| new_pick(o) && control.contains_key(&key(o)))
        .cloned()
        .collect();
    let new = observe(&matched_new, |_| true);
    let control_jobs = control
        .iter()
        .filter(|(k, _)| new_keys.contains(*k))
        .map(|(_, &(n, _))| n)
        .sum::<u64>();
    // Sum over the new group's matched jobs of the control's rate for each,
    // in permille.
    let expected_milli: u64 = outcomes
        .iter()
        .filter(|o| new_pick(o))
        .filter_map(|o| control.get(&key(o)))
        .map(|&(n, ok)| ok * 1000 / n)
        .sum();
    Matched {
        expected_pm: u32::try_from(expected_milli / u64::from(new.jobs.max(1))).unwrap_or(1000),
        new,
        control_jobs: u32::try_from(control_jobs).unwrap_or(u32::MAX),
    }
}
