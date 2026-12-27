//! Host-invariant failure replacement and cap accounting.

use super::*;

#[test]
fn a_broken_drone_still_running_jobs_does_not_get_its_replacement_drained() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut vms = vec![vm("gcp-burst-qa", "us-central1-b", T0 - 3600)];
    let broken = ObservedDrone {
        invariants_failing: true,
        ..drone("gcp-burst-qa", true, 3)
    };
    let mut st = BurstState {
        demand_since: [(DEFAULT_POOL.to_owned(), T0 - 600)].into(),
        invariants_failing_since: [("gcp-burst-qa".to_owned(), T0 - INVARIANT_REPLACE_SECS)].into(),
        ..BurstState::default()
    };
    // The broken drone holds no place under the cap, so it is replaced.
    let p = run(&c, &mut st, T0, &heavy, std::slice::from_ref(&broken), &vms);
    assert_eq!(
        p.actions.iter().map(Action::kind).collect::<Vec<_>>(),
        ["create"],
        "{:?}",
        p.actions
    );
    apply_simulated(&c, &mut vms, &p.actions, T0);

    // The next pass must not count the broken drone against the cap and
    // drain the replacement that is still provisioning.
    let p = run(&c, &mut st, T0 + 60, &heavy, &[broken], &vms);
    assert!(p.actions.is_empty(), "{:?}", p.actions);
    assert_eq!(p.outcome, "provisioning");
}

#[test]
fn an_invariant_broken_drone_does_not_hold_a_cap_slot_against_its_replacement() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 9)];
    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-a", "us-central1-a", T0 - 3600)];

    // Before INVARIANT_REPLACE_SECS elapses, the failing drone still holds its
    // cap slot so transient probe hiccups do not spin up extra VMs.
    let p = run(&c, &mut st, T0, &heavy, &[broken("gcp-burst-a", 1)], &vms);
    assert!(created(&p).is_empty(), "created too early: {:?}", p.actions);

    // Once broken (>= INVARIANT_REPLACE_SECS), even while its running lease
    // finishes (so it cannot be drained yet), it frees its cap slot so the
    // replacement boots immediately instead of leaving the pool down.
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS,
        &heavy,
        &[broken("gcp-burst-a", 1)],
        &vms,
    );
    assert!(drained(&p).is_empty());
    assert_eq!(
        created(&p).len(),
        1,
        "expected replacement create: {:?}",
        p.actions
    );

    // While drained and awaiting delete on the next tick, it still does not
    // hold a cap slot against its replacement.
    let mut drained_vm = vms[0].clone();
    drained_vm.draining_at = Some(T0 + INVARIANT_REPLACE_SECS);
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS + 60,
        &heavy,
        &[broken("gcp-burst-a", 0)],
        std::slice::from_ref(&drained_vm),
    );
    assert_eq!(deletes(&p), [("gcp-burst-a", INVARIANTS_FAILING)]);
    assert_eq!(
        created(&p).len(),
        1,
        "expected replacement create while deleting: {:?}",
        p.actions
    );
}
