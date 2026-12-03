//! A drone whose whole budget holds one heavy lease drains to that slot only
//! when it empties. Small work that has waited out the larger hold must not
//! keep refilling it: on 2026-12-02 build-heavy-1 (VM 162, 8 vCPU, 20975 MiB
//! budget) ran 44 light and medium leases in two hours and no heavy one while
//! heavy work queued (20 jobs in main), because light work had waited 75000 s and
//! was no longer held off. A drone with room for two or more heavy leases
//! keeps the exemption, and starved small work still goes everywhere else.

use super::*;

/// VM 162 as the queen saw it: 8 vCPU, 20975 MiB budget, one heavy slot.
fn single_slot_vm() -> DroneState {
    sized("build-heavy-1", 8, 20_975, 0)
}

/// wsl-desktop's budget: room for two heavy leases.
fn two_slot_host() -> DroneState {
    sized("wsl-desktop", 14, 48_174, 0)
}

/// A light-only drone (too small for heavy) with room for three light leases.
fn light_host() -> DroneState {
    sized("pve50-vm240", 6, 7_936, 0)
}

/// Heavy main work waits (900 s, short of starving so no
/// reservation is made) and light main work has waited far past the hold.
fn outwaited_light(
    drones: Vec<DroneState>,
    leases: Vec<ActiveLease>,
    light: u32,
) -> AllocatorInput {
    let age = |class, scope, oldest_age_secs| QueueAge {
        class,
        scope,
        oldest_age_secs,
    };
    AllocatorInput {
        classes: live_classes(),
        leases,
        queue_ages: vec![
            age(Class::Heavy, Scope::Main, 900),
            age(Class::Light, Scope::Main, 75_000),
        ],
        starvation_after_secs: Some(3_600),
        ..input(
            &[
                (Class::Heavy, Scope::Main, 3),
                (Class::Light, Scope::Main, light),
            ],
            drones,
        )
    }
}

fn held_for_larger(a: &Allocation, drone: &str) -> bool {
    a.decisions
        .iter()
        .filter(|d| d.class == Class::Light)
        .flat_map(|d| &d.candidates)
        .any(|c| c.drone_id == drone && c.rejection_reasons.contains(&Rejection::HeldForLarger))
}

#[test]
fn a_single_heavy_slot_drone_is_not_refilled_by_outwaited_light_work() {
    let running = || {
        lease(
            "build-heavy-1",
            Class::Light,
            Scope::Main,
            LeaseState::Running,
        )
    };
    let i = outwaited_light(vec![single_slot_vm(), light_host()], vec![running()], 6);
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert_eq!(on(&a, "build-heavy-1", Class::Light), 0, "{:?}", a.grants);
    assert!(held_for_larger(&a, "build-heavy-1"), "{:?}", a.decisions);
    // Starved light work still fills the drone heavy cannot use.
    assert_eq!(on(&a, "pve50-vm240", Class::Light), 3, "{:?}", a.grants);

    // Its light lease ends: the heavy job takes the slot it drained to.
    let drained = outwaited_light(vec![single_slot_vm(), light_host()], vec![], 6);
    let b = allocate(&drained);
    assert_within_budget(&drained, &b);
    assert_eq!(on(&b, "build-heavy-1", Class::Heavy), 1, "{:?}", b.grants);
    assert_eq!(on(&b, "build-heavy-1", Class::Light), 0, "{:?}", b.grants);
}

#[test]
fn a_multi_slot_drone_keeps_the_outwaited_exemption() {
    let leases = vec![lease(
        "wsl-desktop",
        Class::Light,
        Scope::Main,
        LeaseState::Running,
    )];
    // Older than the hold: the two-slot host takes light work, as before.
    let i = outwaited_light(vec![two_slot_host()], leases, 4);
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert!(on(&a, "wsl-desktop", Class::Light) > 0, "{:?}", a.grants);
    assert!(!held_for_larger(&a, "wsl-desktop"), "{:?}", a.decisions);
}

#[test]
fn outwaited_light_work_goes_to_another_drone_with_room() {
    let leases = vec![
        lease(
            "build-heavy-1",
            Class::Light,
            Scope::Main,
            LeaseState::Running,
        ),
        lease(
            "wsl-desktop",
            Class::Heavy,
            Scope::Main,
            LeaseState::Running,
        ),
    ];
    // wsl-desktop takes its second heavy lease and has room for three light
    // leases beside the two; the VM, held, takes none.
    let i = outwaited_light(vec![single_slot_vm(), two_slot_host()], leases, 3);
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert_eq!(on(&a, "build-heavy-1", Class::Light), 0, "{:?}", a.grants);
    assert_eq!(on(&a, "wsl-desktop", Class::Light), 3, "{:?}", a.grants);
    assert_eq!(count(&a, Class::Light, Scope::Main), 3, "{:?}", a.grants);
}
