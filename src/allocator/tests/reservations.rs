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
