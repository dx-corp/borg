//! Each grant sized for one queued job that fits ([`MintFit`]).
//!
//! A runner minted at the most any queued job of its class and scope needs
//! ([`MintMem`](super::MintMem)) holds that much on whatever drone takes it.
//! On 2026-12-04 two light families known to need 3.4 and 3.6 GiB sat in the
//! light queue, so every light runner was minted at 3.6 GiB while most light
//! jobs need about 1.4 GiB: drones with 1.4 to 3.4 GiB free took nothing,
//! light/main queued 78 jobs (the oldest 13 h) and light/pr 56, and the fleet
//! granted about one light runner a minute against 1.8 a minute of demand.
//!
//! So each grant is sized for one queued job: the oldest one not yet given a
//! runner, or, when no drone has room for it, the oldest smaller one that
//! fits. GitHub, not the queen, chooses which job a runner takes, so the
//! pairing is the queen's best estimate: once a runner's job is known, its
//! lease is resized to that job's need ([`crate::jobmem`]). A runner sized
//! under a larger queued job may still be handed it, so no grant is sized
//! further under the largest job its runner could take than
//! [`MintFit::floor_mib`] allows.
//!
//! A large job passed over is not starved: once it has waited
//! [`SKIP_BOUND_SECS`], each pass that still cannot place it holds the
//! drone closest to fitting it ([`super::Reservation`]), and smaller work of
//! its key is kept off that drone until it drains enough to take it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{ActiveLease, AllocatorInput, Demand, LeaseState};
use crate::classes::{Class, Scope};

/// How long a queued job may be passed over for smaller ones before a drone
/// is held for it. The larger hold's wait ([`super::LARGER_HOLD_SECS`]), so
/// a large job waits behind small ones of its own key no longer than small
/// work waits behind a larger class.
pub const SKIP_BOUND_SECS: u64 = super::LARGER_HOLD_SECS;

/// One queued job a grant can be sized for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FitStep {
    /// The job's family ([`crate::profile::family_of`]), as `/status` names it.
    pub family: String,
    /// What the job is known to need, MiB: its learned reservation, or its
    /// class size when nothing is known.
    pub need_mib: u64,
    /// How long it has been queued, seconds.
    pub age_secs: u64,
}

/// The queued jobs of one `(class, scope)`, oldest first, and the least a
/// runner of that key is minted at.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintFit {
    /// No grant is sized under this, MiB: the most a job its runner could be
    /// handed can use under its lease's memory limit, less what a drone keeps
    /// back for its own system ([`crate::jobmem::MISPAIR_SLACK_MIB`]). A
    /// runner handed a larger job than it was sized for so overshoots its
    /// reservation by at most that, until its lease is resized.
    pub floor_mib: u64,
    /// Per-job disk size used by the read-only fit probe; normal scheduling
    /// leaves this unset and keeps the configured class floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_mib: Option<u64>,
    pub steps: Vec<FitStep>,
}

impl MintFit {
    pub(crate) fn pr_only_floor(&self) -> u64 {
        self.steps
            .iter()
            .map(|s| s.need_mib)
            .max()
            .map_or(self.floor_mib, |need| self.floor_mib.min(need))
    }
}

/// Per `(class, scope)`: the jobs its grants are sized for. A key missing
/// here is sized by [`MintMem`](super::MintMem) as before.
pub type MintFits = BTreeMap<(Class, Scope), MintFit>;

#[derive(Clone, Copy)]
struct PendingJob {
    need_mib: u64,
    pr_only_need_mib: u64,
    step_index: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PendingRunner {
    held: u64,
    lease_index: Option<usize>, // Standbys promote separately and never spend a pending lease.
    pr_only: bool,
}

/// Jobs already covered by pending runners or deploy standbys that can run them.
pub(super) struct PendingCoverage {
    credited: Vec<usize>,
    counted: BTreeMap<(Class, Scope), Vec<PendingRunner>>,
    pr_only: BTreeMap<Class, Vec<PendingRunner>>,
    exact_classes: BTreeSet<Class>,
    covered: BTreeMap<(Class, Scope), u32>,
    standby_covered: BTreeMap<(Class, Scope), u32>,
    pub(super) shared_pr: BTreeMap<Class, u32>,
    pr_for_main: BTreeMap<Class, u32>,
    remaining: MintFits,
}

impl PendingCoverage {
    pub(super) fn new(
        input: &AllocatorInput,
        demand: &[Demand],
        free: &BTreeMap<&str, super::Free<'_>>,
        standbys: &[&ActiveLease],
    ) -> Self {
        let queued = super::sum_counts(demand.iter().map(|d| (d.class, d.scope, d.count)));
        let mut exact_classes = BTreeSet::new();
        let mut jobs = BTreeMap::new();
        for class in Class::ALL {
            let keys: Vec<((Class, Scope), u32)> = queued
                .iter()
                .filter_map(|(&(c, scope), &count)| {
                    (c == class && count > 0).then_some(((c, scope), count))
                })
                .collect();
            if !keys.is_empty()
                && keys.iter().all(|&(key, count)| {
                    input
                        .mint_fit
                        .get(&key)
                        .is_some_and(|fit| fit.steps.len() == count as usize)
                })
            {
                exact_classes.insert(class);
                for &(key, count) in &keys {
                    let fit = &input.mint_fit[&key];
                    let cover = input.mint_spec(key.0, key.1).mem_mib.max(1);
                    let pr_only_floor = fit.pr_only_floor();
                    jobs.insert(
                        key,
                        fit.steps
                            .iter()
                            .enumerate()
                            .map(|(step_index, step)| PendingJob {
                                need_mib: step.need_mib.max(fit.floor_mib).min(cover).max(1),
                                pr_only_need_mib: step
                                    .need_mib
                                    .max(pr_only_floor)
                                    .min(cover)
                                    .max(1),
                                step_index,
                            })
                            .take(count as usize)
                            .collect::<Vec<_>>(),
                    );
                }
            }
        }

        let mut pending: BTreeMap<(Class, Scope), Vec<PendingRunner>> = BTreeMap::new();
        let mut pr_only: BTreeMap<Class, Vec<PendingRunner>> = BTreeMap::new();
        let mut shared_pr = BTreeMap::new();
        for (index, lease) in input
            .leases
            .iter()
            .enumerate()
            .filter(|(_, l)| l.state == LeaseState::Pending)
        {
            let Some(host) = free.get(lease.drone_id.as_str()) else {
                continue;
            };
            let runner = PendingRunner {
                held: lease.mem_on(&input.classes),
                lease_index: Some(index),
                pr_only: lease.scope == Scope::Pr
                    && !host.drone.trust.pr_runner_carries_main_label(),
            };
            if lease.scope == Scope::Pr {
                if runner.pr_only {
                    pr_only.entry(lease.class).or_default().push(runner);
                    continue;
                }
                *shared_pr.entry(lease.class).or_default() += 1;
            }
            pending
                .entry((lease.class, lease.scope))
                .or_default()
                .push(runner);
        }
        for capacities in pending.values_mut() {
            capacities.sort_unstable();
        }
        let mut standby_mem: BTreeMap<Class, Vec<PendingRunner>> = BTreeMap::new();
        for lease in standbys {
            standby_mem
                .entry(lease.class)
                .or_default()
                .push(PendingRunner {
                    held: lease.mem_on(&input.classes),
                    lease_index: None,
                    pr_only: false,
                });
        }
        for capacities in standby_mem.values_mut() {
            capacities.sort_unstable();
        }

        let mut removed: BTreeMap<(Class, Scope), BTreeSet<usize>> = BTreeMap::new();
        let mut covered = BTreeMap::new();
        let mut standby_covered = BTreeMap::new();
        let mut pr_for_main = BTreeMap::new();
        let mut credited = Vec::new();
        for &class in &exact_classes {
            assign_pending_jobs(
                class,
                Scope::Main,
                pending.remove(&(class, Scope::Main)).unwrap_or_default(),
                &mut jobs,
                &mut removed,
                &mut covered,
                &mut credited,
            );
            let (from_pr, mut pr_left) = assign_pending_jobs(
                class,
                Scope::Main,
                pending.remove(&(class, Scope::Pr)).unwrap_or_default(),
                &mut jobs,
                &mut removed,
                &mut covered,
                &mut credited,
            );
            pr_for_main.insert(class, from_pr);
            if let Some(restricted) = pr_only.remove(&class) {
                pr_left.extend(restricted);
                pr_left.sort_unstable();
            }
            assign_pending_jobs(
                class,
                Scope::Pr,
                pr_left,
                &mut jobs,
                &mut removed,
                &mut covered,
                &mut credited,
            );
            assign_pending_jobs(
                class,
                Scope::Deploy,
                pending.remove(&(class, Scope::Deploy)).unwrap_or_default(),
                &mut jobs,
                &mut removed,
                &mut covered,
                &mut credited,
            );
            let (from_standby, _) = assign_pending_jobs(
                class,
                Scope::Deploy,
                standby_mem.remove(&class).unwrap_or_default(),
                &mut jobs,
                &mut removed,
                &mut standby_covered,
                &mut credited,
            );
            standby_covered.insert((class, Scope::Deploy), from_standby);
        }

        let mut remaining = input.mint_fit.clone();
        for (key, indexes) in removed {
            if let Some(fit) = remaining.get_mut(&key) {
                fit.steps = fit
                    .steps
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| !indexes.contains(index))
                    .map(|(_, step)| step.clone())
                    .collect();
            }
        }

        let mut legacy_pending: Vec<&ActiveLease> = input
            .leases
            .iter()
            .filter(|l| {
                l.state == LeaseState::Pending
                    && free.contains_key(l.drone_id.as_str())
                    && !exact_classes.contains(&l.class)
            })
            .collect();
        legacy_pending.sort_by_key(|l| std::cmp::Reverse(l.mem_on(&input.classes)));
        for lease in legacy_pending {
            let cover = input.mint_spec(lease.class, lease.scope).mem_mib;
            let Some(fit) = remaining.get_mut(&(lease.class, lease.scope)) else {
                continue;
            };
            let held = lease.mem_on(&input.classes);
            let size = |step: &FitStep| step.need_mib.max(fit.floor_mib).min(cover);
            let covered = fit
                .steps
                .iter()
                .position(|step| size(step) <= held)
                .or_else(|| {
                    (0..fit.steps.len())
                        .min_by_key(|&i| (size(&fit.steps[i]), std::cmp::Reverse(i)))
                });
            if let Some(index) = covered {
                fit.steps.remove(index);
            }
        }

        Self {
            credited,
            counted: pending,
            pr_only,
            exact_classes,
            covered,
            standby_covered,
            shared_pr,
            pr_for_main,
            remaining,
        }
    }

    // Without an exact ladder, runner_need decides how many pending
    // runners cover each queue. Leave any surplus for later groups.
    pub(super) fn credit_count(&mut self, class: Class, scope: Scope, count: u32) {
        if let Some(runners) = self.counted.get(&(class, scope)) {
            self.credited.extend(
                runners
                    .iter()
                    .take(count as usize)
                    .filter_map(|r| r.lease_index),
            );
        }
    }

    pub(super) fn credit_pr_count(&mut self, class: Class, for_main: u32, for_pr: u32) {
        let key = (class, Scope::Pr);
        let mut shared = self.counted.remove(&key).unwrap_or_default();
        // Main can use only shared runners. For PR, spend the smallest
        // remaining capacities first, preferring PR-only on ties.
        self.credited.extend(
            shared
                .drain(..for_main as usize)
                .filter_map(|r| r.lease_index),
        );
        if for_pr > 0 {
            let mut candidates = self.pr_only.remove(&class).unwrap_or_default();
            candidates.extend(shared);
            candidates.sort_by_key(|r| r.held);
            self.credited.extend(
                candidates
                    .iter()
                    .take(for_pr as usize)
                    .filter_map(|r| r.lease_index),
            );
        }
    }

    pub(super) fn fit_aware(&self, class: Class) -> bool {
        self.exact_classes.contains(&class)
    }

    pub(super) fn covered(&self, class: Class, scope: Scope) -> u32 {
        self.covered.get(&(class, scope)).copied().unwrap_or(0)
    }

    pub(super) fn standby_covered(&self, class: Class) -> u32 {
        self.standby_covered
            .get(&(class, Scope::Deploy))
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn pr_for_main(&self, class: Class) -> u32 {
        self.pr_for_main.get(&class).copied().unwrap_or(0)
    }

    pub(super) fn into_parts(self) -> (MintFits, Vec<usize>) {
        (self.remaining, self.credited)
    }
}

fn assign_pending_jobs(
    class: Class,
    scope: Scope,
    pending: Vec<PendingRunner>,
    jobs: &mut BTreeMap<(Class, Scope), Vec<PendingJob>>,
    removed: &mut BTreeMap<(Class, Scope), BTreeSet<usize>>,
    covered: &mut BTreeMap<(Class, Scope), u32>,
    credited: &mut Vec<usize>,
) -> (u32, Vec<PendingRunner>) {
    let key = (class, scope);
    let mut count = 0;
    let mut leftover = Vec::new();
    for runner in pending {
        let Some(queue) = jobs.get_mut(&key) else {
            leftover.push(runner);
            continue;
        };
        let Some(index) = queue.iter().position(|job| {
            let need = if runner.pr_only {
                job.pr_only_need_mib
            } else {
                job.need_mib
            };
            need <= runner.held.saturating_add(crate::jobmem::MISPAIR_SLACK_MIB)
        }) else {
            leftover.push(runner);
            continue;
        };
        credited.extend(runner.lease_index);
        removed
            .entry(key)
            .or_default()
            .insert(queue.remove(index).step_index);
        count += 1;
    }
    if count > 0 {
        *covered.entry(key).or_default() += count;
    }
    (count, leftover)
}

/// A larger queued job a grant was not sized for, because no drone had room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FitSkip {
    pub family: String,
    pub need_mib: u64,
    /// The most room any drone short of memory had, MiB, and which drone.
    pub most_room_mib: u64,
    pub drone_id: Option<String>,
    pub waited_secs: u64,
    /// The drone held for it, once it has waited [`SKIP_BOUND_SECS`].
    pub reserved: Option<String>,
}

/// One size to try for the next grant of a key.
pub(super) struct Try {
    pub(super) mem_mib: u64,
    /// The step it is sized for and its index; `None` sizes by the mint.
    pub(super) step: Option<(usize, FitStep)>,
}

/// The steps of each key still without a runner, through one pass.
pub(super) struct FitLadders {
    left: MintFits,
    /// Per key: the drone held for a passed-over job, and that job's need.
    held: BTreeMap<(Class, Scope), (String, u64)>,
}

impl FitLadders {
    /// The input's ladders less jobs covered by eligible existing capacity.
    pub(super) fn new(left: MintFits) -> Self {
        Self {
            left,
            held: BTreeMap::new(),
        }
    }

    /// The sizes to try for the next grant of `key`, in order: the oldest
    /// job left, then each older-first job smaller than every size before
    /// it. Each is at least the key's floor and at most `cover`. Without
    /// jobs left, the one try is `cover`.
    pub(super) fn tries(&self, key: (Class, Scope), cover: u64) -> Vec<Try> {
        let Some(fit) = self.left.get(&key).filter(|f| !f.steps.is_empty()) else {
            return vec![Try {
                mem_mib: cover,
                step: None,
            }];
        };
        let mut out: Vec<Try> = Vec::new();
        for (i, step) in fit.steps.iter().enumerate() {
            let mem_mib = step.need_mib.max(fit.floor_mib).min(cover).max(1);
            if out.last().is_none_or(|t| mem_mib < t.mem_mib) {
                out.push(Try {
                    mem_mib,
                    step: Some((i, step.clone())),
                });
            }
        }
        out
    }

    /// A runner was granted for step `index` of `key`.
    pub(super) fn take(&mut self, key: (Class, Scope), index: usize) {
        if let Some(fit) = self.left.get_mut(&key)
            && index < fit.steps.len()
        {
            fit.steps.remove(index);
        }
    }

    /// The drone held this pass for a passed-over job of `key`, and its need.
    pub(super) fn held(&self, key: (Class, Scope)) -> Option<(&str, u64)> {
        self.held.get(&key).map(|(id, need)| (id.as_str(), *need))
    }

    /// The drone a grant of `key` sized `mem_mib` must stay off: the one
    /// held for a larger job of the same key.
    pub(super) fn kept_off(&self, key: (Class, Scope), mem_mib: u64) -> Option<&str> {
        self.held(key)
            .filter(|&(_, need)| mem_mib < need)
            .map(|(id, _)| id)
    }

    pub(super) fn hold(&mut self, key: (Class, Scope), drone: String, need_mib: u64) {
        self.held.insert(key, (drone, need_mib));
    }
}
