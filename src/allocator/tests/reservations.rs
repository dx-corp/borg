use super::*;

#[test]
fn heavy_reservation_preserves_light_capacity_on_equally_busy_hosts() {
    let mut i = crowded();
    i.drones[1].class_caps.insert(Class::Light, 0);
    i.leases.retain(|lease| lease.class == Class::Medium);
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    let allocation = allocate(&i);
    assert_eq!(allocation.reserved_for[0].drone_id, "b");
    assert!(count(&allocation, Class::Light, Scope::Main) > 1);
    assert_within_budget(&i, &allocation);

    i.leases.retain(|lease| lease.drone_id != "b");
    let next = allocate(&i);
    assert!(
        next.grants
            .iter()
            .any(|grant| grant.drone_id == "b" && grant.class == Class::Heavy)
    );
}

/// Two equally busy hosts with the same physical room, where `b` bids for one
/// more light main job only. The heavy hold goes to `b`: `a` can start many
/// light jobs and `b` just one, so physical room alone (ties by name, holding
/// `a`) would leave one light job running where ten could.
#[test]
fn heavy_reservation_counts_light_room_a_bid_allows() {
    let mut i = crowded();
    i.leases.retain(|lease| lease.class == Class::Medium);
    let mut light = bid(Class::Light, Scope::Main);
    light.available_slots = 1;
    i.drones[1].bids = vec![bid(Class::Heavy, Scope::Pr), light];
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    let allocation = allocate(&i);
    assert_eq!(allocation.reserved_for[0].drone_id, "b", "{allocation:?}");
    assert!(
        allocation
            .grants
            .iter()
            .filter(|g| g.class == Class::Light && g.drone_id == "a")
            .count()
            > 1,
        "{allocation:?}"
    );
    assert_within_budget(&i, &allocation);
}

/// A bid counts only as far as its queue: `a` bids five light pull-request
/// slots with one such job waiting, `b` three light main slots with three
/// waiting. `a` can start one light job and `b` three, so the heavy hold
/// goes to `a` and `b` starts all three main jobs.
#[test]
fn heavy_reservation_counts_a_bid_only_up_to_its_queue() {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Pr, 1),
            (Class::Light, Scope::Pr, 1),
            (Class::Light, Scope::Main, 3),
        ],
        vec![host("a"), host("b")],
    );
    for id in ["a", "b"] {
        i.leases
            .push(lease(id, Class::Medium, Scope::Pr, LeaseState::Running));
        i.leases
            .push(lease(id, Class::Light, Scope::Pr, LeaseState::Running));
    }
    let mut a_light = bid(Class::Light, Scope::Pr);
    a_light.available_slots = 5;
    let mut b_light = bid(Class::Light, Scope::Main);
    b_light.available_slots = 3;
    i.drones[0].bids = vec![bid(Class::Heavy, Scope::Pr), a_light];
    i.drones[1].bids = vec![bid(Class::Heavy, Scope::Pr), b_light];
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    let allocation = allocate(&i);
    assert_eq!(allocation.reserved_for[0].drone_id, "a", "{allocation:?}");
    assert_eq!(
        allocation
            .grants
            .iter()
            .filter(|g| g.class == Class::Light && g.scope == Scope::Main && g.drone_id == "b")
            .count(),
        3,
        "{allocation:?}"
    );
    assert_within_budget(&i, &allocation);
}

/// One shared drone whose budget holds a single heavy lease, running
/// `running`, with heavy main work and light pull-request work both queued
/// for over an hour.
fn drained_for_heavy(running: Class, leases: usize) -> AllocatorInput {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 4),
            (Class::Light, Scope::Pr, 187),
        ],
        vec![host("build-heavy-1")],
    );
    i.leases = vec![lease("build-heavy-1", running, Scope::Main, LeaseState::Running); leases];
    aged(&mut i, Class::Heavy, Scope::Main, 11_549);
    aged(&mut i, Class::Light, Scope::Pr, 3_996);
    i
}

#[test]
fn aged_light_work_runs_on_a_reserved_drone_while_a_larger_lease_drains() {
    // 2026-12-21 21:49Z: every shared drone was reserved for some aged key,
    // and light pull-request jobs got no runner while this one had room.
    let i = drained_for_heavy(Class::Medium, 1);
    let a = allocate(&i);
    assert_eq!(
        a.reserved_for,
        [Reservation {
            drone_id: "build-heavy-1".into(),
            class: Class::Heavy,
            scope: Scope::Main,
        }],
        "the heavy job keeps its drone"
    );
    // One fits beside the reservation; the rest use room it cannot use yet.
    assert!(count(&a, Class::Light, Scope::Pr) > 1, "{:?}", a.decisions);
    assert_within_budget(&i, &a);
}

#[test]
fn light_work_stops_refilling_a_reserved_drone_once_its_larger_leases_end() {
    // Only light work left on it: the drone is a minute or two from empty,
    // and a stream of light jobs would keep the heavy one out for good
    // (2026-12-02).
    let i = drained_for_heavy(Class::Light, 5);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    assert_eq!(a.reserved_for.len(), 1, "{:?}", a.reserved_for);
    assert_eq!(count(&a, Class::Light, Scope::Pr), 0, "{:?}", a.grants);

    // Light work that has not waited past the hold gets only the backfill the
    // reservation can spare, as before.
    let waited = drained_for_heavy(Class::Medium, 1);
    let mut fresh = waited.clone();
    for age in &mut fresh.queue_ages {
        if age.class == Class::Light {
            age.oldest_age_secs = LARGER_HOLD_SECS - 1;
        }
    }
    let light = |i| count(&allocate(i), Class::Light, Scope::Pr);
    assert_eq!(light(&fresh), 1);
    assert!(light(&waited) > 1);
}
