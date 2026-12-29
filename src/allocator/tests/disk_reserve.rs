//! Running leases keep a disk reserve: jobs on one drone share its work
//! filesystem, so a floor checked at each start does not stop them from
//! filling it together.

use super::*;

/// A burst drone (52 vCPU, 102 GiB budget) late in its life: sixteen jobs
/// running on a work filesystem they share, each keeping `reserve_gib`.
fn shared_disk_burst(free_gib: u64, reserve_gib: u64) -> (DroneState, Vec<ActiveLease>) {
    let drone = DroneState {
        vcpu: 52,
        mem_mib: 102 * 1024,
        work_free_mib: Some(free_gib * 1024),
        disk_reserve_mib: Class::ALL
            .into_iter()
            .map(|c| (c, reserve_gib * 1024))
            .collect(),
        ..disk_bound_main_1()
    };
    let running = |class, n: usize| {
        std::iter::repeat_n(
            lease("borg-main-1", class, Scope::Main, LeaseState::Running),
            n,
        )
    };
    // 90 GiB and 44 vCPU of the budget: four more light leases would fit.
    let leases = running(Class::Heavy, 1)
        .chain(running(Class::Medium, 3))
        .chain(running(Class::Light, 12))
        .collect();
    (drone, leases)
}

#[test]
fn running_leases_keep_their_disk_reserve_out_of_new_admissions() {
    // 40 GiB free is four light floors, and memory and vCPU have room, but
    // the sixteen jobs already running may still write 4 GiB each (64 GiB).
    let demand = [(Class::Light, Scope::Main, 3)];
    let (drone, leases) = shared_disk_burst(40, 4);
    let i = AllocatorInput {
        leases,
        ..input(&demand, vec![drone])
    };
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Light, Scope::Main), 0, "{:?}", a.grants);
    let refused = a
        .decisions
        .iter()
        .flat_map(|d| &d.candidates)
        .all(|c| c.rejection_reasons.contains(&Rejection::Disk));
    assert!(refused, "{:?}", a.decisions);
    let idle = idle_after(&i.drones, &i.leases, (&i.classes, &MintMem::new()), None);
    assert!(idle.iter().all(|c| c.idle_slots == 0), "{idle:?}");

    // 78 GiB less the 64 reserved holds one more light floor; that lease's
    // own 10 GiB then leaves no second.
    let (drone, leases) = shared_disk_burst(78, 4);
    let a = allocate(&AllocatorInput {
        leases,
        ..input(&demand, vec![drone])
    });
    assert_eq!(count(&a, Class::Light, Scope::Main), 1, "{:?}", a.grants);

    // With no reserve the reading alone decides, as before.
    let (drone, leases) = shared_disk_burst(40, 0);
    let a = allocate(&AllocatorInput {
        leases,
        ..input(&demand, vec![drone])
    });
    assert_eq!(count(&a, Class::Light, Scope::Main), 3, "{:?}", a.grants);
}

#[test]
fn a_running_lease_holds_its_class_reserve_not_its_floor() {
    // borg-main-1 with three heavy jobs running and 69 GiB free: at 8 GiB a
    // running heavy lease, 45 GiB is left for one more heavy floor (32).
    // Charging a running lease its whole floor would have admitted none.
    let drone = DroneState {
        disk_reserve_mib: BTreeMap::from([(Class::Heavy, 8 * 1024)]),
        ..disk_bound_main_1()
    };
    let heavy = lease(
        "borg-main-1",
        Class::Heavy,
        Scope::Main,
        LeaseState::Running,
    );
    let i = AllocatorInput {
        leases: vec![heavy.clone(); 3],
        ..input(&[(Class::Heavy, Scope::Main, 2)], vec![drone.clone()])
    };
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1, "{:?}", a.grants);
    assert!(drone.disk_admits(&i.leases, Class::Heavy));
    // Five running heavy leases keep 40 GiB: 29 is under the heavy floor.
    let mut five = vec![heavy; 5];
    assert!(!drone.disk_admits(&five, Class::Heavy));
    assert!(drone.disk_admits(&five, Class::Light));
    // Leases on another drone hold nothing here.
    five.iter_mut()
        .for_each(|l| l.drone_id = "elsewhere".into());
    assert!(drone.disk_admits(&five, Class::Heavy));
}

#[test]
fn a_standby_the_running_reserve_leaves_no_room_for_covers_no_deploy_demand() {
    // A running medium job keeps 4 GiB of 35: 31 is under the heavy floor,
    // so the heavy standby cannot start and must not hide the queued deploy
    // job. One GiB more and it is promoted.
    let drone = |free_gib: u64| DroneState {
        trust: Trust::Deploy,
        work_free_mib: Some(free_gib * 1024),
        disk_reserve_mib: Class::ALL.into_iter().map(|c| (c, 4 * 1024)).collect(),
        ..disk_bound_main_1()
    };
    let leases = vec![
        lease(
            "borg-main-1",
            Class::Medium,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "borg-main-1",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Standby,
        ),
    ];
    let promoted = |free_gib| {
        allocate(&AllocatorInput {
            leases: leases.clone(),
            ..input(&[(Class::Heavy, Scope::Deploy, 1)], vec![drone(free_gib)])
        })
        .promote
    };
    assert_eq!(promoted(35), vec![]);
    assert_eq!(
        promoted(36),
        vec![Promotion {
            class: Class::Heavy,
            count: 1
        }]
    );
}

#[test]
fn a_reserve_above_the_floor_is_what_a_new_lease_needs_and_holds() {
    // Medium starts at 10 GiB free but its running jobs keep 16. Two grants
    // on 24 GiB would owe 32 once both run: the second waits, at placement
    // and while the first is still pending.
    let drone = DroneState {
        work_free_mib: Some(24 * 1024),
        disk_reserve_mib: BTreeMap::from([(Class::Medium, 16 * 1024)]),
        ..disk_bound_main_1()
    };
    assert_eq!(drone.disk_need(Class::Medium), 16 * 1024);
    let demand = [(Class::Medium, Scope::Main, 2)];
    let a = allocate(&input(&demand, vec![drone.clone()]));
    assert_eq!(count(&a, Class::Medium, Scope::Main), 1, "{:?}", a.grants);
    let pending = lease("borg-main-1", Class::Medium, Scope::Main, LeaseState::Held);
    assert_eq!(pending.disk_hold_on(&drone), 16 * 1024);
    assert!(!drone.disk_admits(std::slice::from_ref(&pending), Class::Medium));
    let idle = idle_after(
        std::slice::from_ref(&drone),
        &[],
        (&Classes::default(), &MintMem::new()),
        None,
    );
    let medium = idle
        .iter()
        .find(|c| c.class == Class::Medium)
        .expect("medium");
    assert_eq!(medium.idle_slots, 1);
    assert_eq!(
        admissible_slots(
            &drone,
            &[],
            Class::Medium,
            (&Classes::default(), &MintMem::new())
        ),
        1
    );
    assert_eq!(
        admissible_slots(
            &drone,
            &[pending],
            Class::Medium,
            (&Classes::default(), &MintMem::new())
        ),
        0
    );
}

#[test]
fn a_running_lease_keeps_what_its_job_asked_for_and_has_not_written() {
    // Two heavy jobs asked for 72 GiB each on 150 GiB and have written 40
    // each: the 70 GiB left is theirs but for 6, under a medium's floor. At
    // the class's 4 GiB reserve, medium jobs would have joined and filled it.
    let drone = DroneState {
        work_free_mib: Some(70 * 1024),
        disk_reserve_mib: Class::ALL.into_iter().map(|c| (c, 4 * 1024)).collect(),
        ..disk_bound_main_1()
    };
    let running = |left_gib: Option<u64>| ActiveLease {
        disk_mib: left_gib.map(|gib| gib * 1024),
        ..lease(
            "borg-main-1",
            Class::Heavy,
            Scope::Main,
            LeaseState::Running,
        )
    };
    let admits = |left| drone.disk_admits(&vec![running(left); 2], Class::Medium);
    assert!(!admits(Some(32)));
    // A drone that does not report writes keeps the class's reserve.
    assert!(admits(None));
    // A job that wrote all it asked for still keeps the reserve.
    assert_eq!(running(Some(0)).disk_hold_on(&drone), 4 * 1024);
}

/// gcp-shared-q1c962d8 at 2026-12-29 08:59 UTC: 46 vCPU and 184 GiB of
/// budget, 137,755 MiB of work disk free, six heavy jobs running. None of the
/// six asked for disk. `label_held` of them are charged the 48 GiB of a
/// runner minted for a `borg-disk-48g` job, less the 2.5 GiB written under
/// the lease's own directory.
fn stranded_shared(label_held: usize) -> (DroneState, Vec<ActiveLease>) {
    let drone = DroneState {
        vcpu: 46,
        mem_mib: 188_416,
        work_free_mib: Some(137_755),
        disk_reserve_mib: Class::ALL.into_iter().map(|c| (c, 4 * 1024)).collect(),
        ..disk_bound_main_1()
    };
    let running = |disk_mib| ActiveLease {
        disk_mib,
        mem_mib: Some(14 * 1024),
        ..lease("borg-main-1", Class::Heavy, Scope::Pr, LeaseState::Running)
    };
    let leases = (0..6)
        .map(|i| running((i < label_held).then_some(48 * 1024 - 2560)))
        .collect();
    (drone, leases)
}

#[test]
fn a_job_that_asked_for_no_disk_does_not_strand_the_drone_that_runs_it() {
    let classes = live_classes();
    let mint = MintMem::new();
    let sizes = (&classes, &mint);
    let slots = |drone: &DroneState, leases: &[ActiveLease]| {
        Class::ALL.map(|class| admissible_slots(drone, leases, class, sizes))
    };
    // Charged what the runners that took them were minted with, three of
    // the six hold more than the disk has free: nothing starts, of any
    // class, beside 22 idle vCPU and 100 GiB of idle memory.
    let (drone, leases) = stranded_shared(3);
    assert_eq!(disk_held_mib(&drone, &leases), 152_064);
    assert_eq!(slots(&drone, &leases), [0, 0, 0]);
    for class in Class::ALL {
        assert_eq!(slot_limit(&drone, &leases, class, sizes), SlotLimit::Disk);
    }
    // Holding the running reserve, as the same jobs do on any other runner,
    // they leave 113,179 MiB: three heavy floors, and eleven light or medium
    // ones. Disk is still the first thing a new lease runs out of.
    let (drone, leases) = stranded_shared(0);
    assert_eq!(disk_held_mib(&drone, &leases), 6 * 4096);
    assert_eq!(slots(&drone, &leases), [11, 11, 3]);
    assert_eq!(
        slot_limit(&drone, &leases, Class::Heavy, sizes),
        SlotLimit::Disk
    );
    // With disk to spare a heavy lease runs out of vCPU first (five slots,
    // as many as memory holds), and under an owner's cap of six leases, of
    // the cap.
    let roomy = DroneState {
        work_free_mib: Some(400 * 1024),
        ..drone
    };
    assert_eq!(slots(&roomy, &leases), [22, 11, 5]);
    assert_eq!(
        slot_limit(&roomy, &leases, Class::Heavy, sizes),
        SlotLimit::Cpu
    );
    let capped = DroneState {
        max_leases: Some(6),
        ..roomy
    };
    assert_eq!(
        slot_limit(&capped, &leases, Class::Heavy, sizes),
        SlotLimit::Cap
    );
    let draining = DroneState {
        accepting: false,
        ..capped
    };
    assert_eq!(
        slot_limit(&draining, &leases, Class::Heavy, sizes),
        SlotLimit::NotAccepting
    );
}
