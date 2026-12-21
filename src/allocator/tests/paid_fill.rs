//! Work fills one paid cloud drone before the next (`ScoreWeights::paid_fill`).

use super::*;

#[test]
fn paid_drones_fill_one_machine_before_the_next() {
    // Two equal cloud drones; the busier one is also under some CPU pressure.
    let busy = DroneState {
        cpu_psi_pm: Some(200),
        ..burst("gcp-shared-b", Class::Heavy, 5000)
    };
    let empty = burst("gcp-shared-a", Class::Heavy, 5000);
    let mut i = input(
        &[(Class::Heavy, Scope::Pr, 1)],
        vec![empty.clone(), busy.clone()],
    );
    i.leases = vec![lease(
        "gcp-shared-b",
        Class::Heavy,
        Scope::Pr,
        LeaseState::Running,
    )];
    assert_eq!(only_drone(&allocate(&i)), "gcp-shared-b");

    // The empty one takes what no longer fits, and only that.
    let slots = max_slots(&busy, Class::Heavy, Classes::default().spec(Class::Heavy));
    i.demand[0].count = slots;
    let a = allocate(&i);
    let on = |d: &str| a.grants.iter().filter(|g| g.drone_id == d).count();
    assert_eq!(on("gcp-shared-b"), slots as usize - 1);
    assert_eq!(on("gcp-shared-a"), 1);

    // A saturated machine is still closed by admission, not by the score.
    let mut saturated = i.clone();
    saturated.demand[0].count = 1;
    saturated.admission = Some(AdmissionThresholds {
        psi_soft_pm: 300,
        psi_light_only_pm: 500,
        psi_hard_pm: 600,
        mem_psi_light_only_pm: 100,
        mem_psi_hard_pm: 250,
        hysteresis_pm: 200,
    });
    saturated.drones[1].cpu_psi_pm = Some(450);
    assert_eq!(only_drone(&allocate(&saturated)), "gcp-shared-a");

    // An idle owned host still comes before a part-full paid one.
    i.demand[0].count = 1;
    i.drones.push(host("owned"));
    assert_eq!(only_drone(&allocate(&i)), "owned");
}
