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

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{ActiveLease, AllocatorInput, LeaseState};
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
    pub steps: Vec<FitStep>,
}

/// Per `(class, scope)`: the jobs its grants are sized for. A key missing
/// here is sized by [`MintMem`](super::MintMem) as before.
pub type MintFits = BTreeMap<(Class, Scope), MintFit>;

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
    /// The input's ladders, less the jobs pending runners already cover: each
    /// pending runner, largest first, covers the oldest job it is sized for,
    /// else the smallest job left. A large job no pending runner can hold
    /// stays uncovered, so it keeps its turn.
    pub(super) fn new(input: &AllocatorInput, known: impl Fn(&str) -> bool) -> Self {
        let mut left = input.mint_fit.clone();
        let mut pending: Vec<&ActiveLease> = input
            .leases
            .iter()
            .filter(|l| l.state == LeaseState::Pending && known(&l.drone_id))
            .collect();
        pending.sort_by_key(|l| std::cmp::Reverse(l.mem_on(&input.classes)));
        for lease in pending {
            let cover = input.mint_spec(lease.class, lease.scope).mem_mib;
            let Some(fit) = left.get_mut(&(lease.class, lease.scope)) else {
                continue;
            };
            let held = lease.mem_on(&input.classes);
            let size = |s: &FitStep| s.need_mib.max(fit.floor_mib).min(cover);
            let covered = fit.steps.iter().position(|s| size(s) <= held).or_else(|| {
                (0..fit.steps.len()).min_by_key(|&i| (size(&fit.steps[i]), std::cmp::Reverse(i)))
            });
            if let Some(i) = covered {
                fit.steps.remove(i);
            }
        }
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
