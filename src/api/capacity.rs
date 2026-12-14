//! Free capacity as a waiting job sees it.

use crate::classes::{Class, Scope};

use super::DroneStatus;

/// How many more jobs of `class` and `scope`, at the class's mint size (the
/// size a new runner is granted at), fit now: free slots on drones whose
/// trust admits the scope and whose CPU pressure does not shed it. A drone's
/// `free_slots` already holds memory, vCPU, disk and lease caps to the
/// allocator's rule. Raw free slots also count room no waiting job can use
/// (a deploy-only drone's for pull-request work, a `pr_blocked` drone's), so
/// "free 4" could sit beside a queue nothing would take.
pub(super) fn usable_free_slots(drones: &[DroneStatus], class: Class, scope: Scope) -> u32 {
    drones
        .iter()
        .filter(|d| d.trust.admits(scope))
        .filter(|d| {
            d.admission
                .as_ref()
                .is_none_or(|a| a.state.admits(class, scope))
        })
        .map(|d| d.free_slots.get(&class).copied().unwrap_or(0))
        .sum()
}
