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
