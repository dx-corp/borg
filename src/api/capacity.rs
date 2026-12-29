//! Free capacity as a waiting job sees it.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::allocator::{
    ActiveLease, DroneState, MintMem, Reservation, SlotLimit, disk_held_mib, slot_limit,
};
use crate::classes::{Class, Classes, Scope};
use crate::envcontract::DiskAdmissions;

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

/// What holds a drone's `free_slots` down, as `/status` reports it beside
/// them. On 2026-12-29 six cloud drones showed 0 free slots of every class
/// with 10 to 30 vCPU and 35 to 109 GiB of memory free, and nothing in
/// `/status` said that disk was the reason or how much of it was held.
#[derive(Debug, Default, Serialize)]
pub(crate) struct DroneLimits {
    /// Per class, what leaves it its free slots here: the first of `cpu`,
    /// `memory`, `disk` and `cap` a new lease would run out of, or
    /// `reservation`, `admission`, `environment` or `not_accepting`; see
    /// [`SlotLimit`]. Empty for a drone that is not fresh.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    limited_by: BTreeMap<Class, SlotLimit>,
    /// Work disk the drone's leases hold against new starts, MiB: the
    /// running reserve of each running lease, or what is left of the disk
    /// its job asked for, and the whole floor of each lease not yet running.
    /// `disk_admission.work_free_bytes` less this is what a new lease's
    /// floor is checked against.
    #[serde(skip_serializing_if = "Option::is_none")]
    disk_held_mib: Option<u64>,
}

impl DroneLimits {
    /// The limits of a fresh drone `state` beside `held`, each class sized
    /// by `sizes`. `seen` is what the status pass already knows of it: its
    /// disk admission, the fleet's reservations and its free slots by the
    /// budget rule.
    pub(super) fn of(
        state: &DroneState,
        held: &[ActiveLease],
        sizes: (&Classes, &MintMem),
        (disk, reserved, free): (&DiskAdmissions, &[Reservation], &BTreeMap<Class, u32>),
    ) -> Self {
        let limit = |class: Class| {
            let free = free.get(&class).copied().unwrap_or(0);
            if disk.global.blocked() || disk.blocked_classes.contains(&class) {
                SlotLimit::Disk
            } else if state.blocked_classes.contains(&class) {
                SlotLimit::Environment
            } else if free > 0
                && reserved
                    .iter()
                    .any(|r| r.drone_id == state.id && r.class != class)
            {
                // Room only the starving job it is held for, and backfill
                // that cannot delay it, may take.
                SlotLimit::Reservation
            } else {
                slot_limit(state, held, class, sizes)
            }
        };
        Self {
            limited_by: Class::ALL.into_iter().map(|c| (c, limit(c))).collect(),
            disk_held_mib: Some(disk_held_mib(state, held)),
        }
    }

    /// The free slots of `class` once live readings admit `admitted` of the
    /// `free` its budget holds: the fewer of the two. When that is the live
    /// reading, admission is what limits the class.
    pub(super) fn admit(&mut self, class: Class, free: u32, admitted: u32) -> u32 {
        if admitted < free {
            self.limited_by.insert(class, SlotLimit::Admission);
        }
        free.min(admitted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_admission_below_the_budget_is_named_as_the_limit() {
        let mut limits = DroneLimits {
            limited_by: BTreeMap::from([(Class::Heavy, SlotLimit::Disk)]),
            disk_held_mib: Some(24_576),
        };
        // Live readings admit the three the budget holds: disk stays the
        // first thing a fourth would run out of.
        assert_eq!(limits.admit(Class::Heavy, 3, 3), 3);
        assert_eq!(limits.limited_by[&Class::Heavy], SlotLimit::Disk);
        assert_eq!(limits.admit(Class::Heavy, 3, 1), 1);
        assert_eq!(
            serde_json::to_value(&limits).expect("limits"),
            serde_json::json!({"limited_by": {"heavy": "admission"}, "disk_held_mib": 24_576})
        );
        // A drone that is not fresh reports neither.
        assert_eq!(
            serde_json::to_value(DroneLimits::default()).expect("limits"),
            serde_json::json!({})
        );
    }
}
