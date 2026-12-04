//! Leases sized by their jobs ([`crate::jobmem`]): a grant takes the mint
//! size of its class, a held lease its own reservation.

use super::*;

/// A lease of `class` on drone `a` running a job that reserves `mem_mib`.
fn sized(class: Class, mem_mib: Option<u64>) -> ActiveLease {
    ActiveLease {
        mem_mib,
        ..ActiveLease::running("a".into(), class, Scope::Main)
    }
}

fn medium_main(n: u32) -> AllocatorInput {
    input(&[(Class::Medium, Scope::Main, n)], vec![host("a")])
}

#[test]
fn learned_mint_sizes_fit_more_leases_on_the_same_drone() {
    // 28 GiB and 16 vCPU: two 12 GiB medium leases by class size.
    let by_class = medium_main(8);
    assert_eq!(count(&allocate(&by_class), Class::Medium, Scope::Main), 2);
    // The queued medium jobs are known to need 2 GiB: the 16 vCPU now bound
    // the drone at four (4 vCPU each), and each grant reserves 2 GiB.
    let learned = AllocatorInput {
        mint_mem_mib: MintMem::from([((Class::Medium, Scope::Main), 2048)]),
        ..medium_main(8)
    };
    let a = allocate(&learned);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 4);
    assert!(a.grants.iter().all(|g| g.mem_mib == 2048 && g.vcpu == 4));
    assert_eq!(a.decisions[0].requested.mem_mib, 2048);
}

#[test]
fn a_class_without_a_mint_size_is_placed_at_its_class_size() {
    // Light jobs are learned; a queued medium job nothing is known about
    // keeps medium at its class size.
    let i = AllocatorInput {
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Main), 512)]),
        ..medium_main(8)
    };
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 2);
    let medium = Classes::default().medium.mem_mib;
    assert!(a.grants.iter().all(|g| g.mem_mib == medium));
}

/// A queued heavy job known to need more than its class (2026-12-01: 22 GiB
/// in a 20 GiB class). A runner that may be handed it holds that size from
/// its grant, so nothing is placed in room the job will use before the queen
/// learns which job the runner took.
#[test]
fn a_runner_minted_over_its_class_holds_that_from_the_start() {
    let heavy = Classes::default().heavy.mem_mib;
    let demand = [
        (Class::Heavy, Scope::Main, 1),
        (Class::Light, Scope::Main, 1),
    ];
    let minted = |mint: MintMem| {
        let a = allocate(&AllocatorInput {
            mint_mem_mib: mint,
            ..input(&demand, vec![host("a")])
        });
        let heavy_mem: Vec<u64> = a
            .grants
            .iter()
            .filter(|g| g.class == Class::Heavy)
            .map(|g| g.mem_mib)
            .collect();
        (heavy_mem, count(&a, Class::Light, Scope::Main))
    };
    // By class size (24 GiB of 28) a light lease fits beside it.
    assert_eq!(minted(MintMem::new()), (vec![heavy], 1));
    // Known to need 27 GiB: the heavy runner holds it, and the light job
    // (2.5 GiB) no longer fits in the 1 GiB left.
    let known = MintMem::from([((Class::Heavy, Scope::Main), 27 * 1024)]);
    assert_eq!(minted(known), (vec![27 * 1024], 0));
    // Known to need more than the drone has: it takes the whole drone, the
    // most the drone can give it.
    let huge = MintMem::from([((Class::Heavy, Scope::Main), 64 * 1024)]);
    assert_eq!(minted(huge.clone()), (vec![28 * 1024], 0));
    // A slot is counted the same way: one on an empty drone, none beside
    // any other lease.
    let classes = Classes::default();
    assert_eq!(
        admissible_slots(&host("a"), &[], Class::Heavy, (&classes, &huge)),
        1
    );
    let beside = [sized(Class::Light, None)];
    assert_eq!(
        admissible_slots(&host("a"), &beside, Class::Heavy, (&classes, &huge)),
        0
    );
}

#[test]
fn a_held_lease_holds_its_own_reservation() {
    let classes = Classes::default();
    let drone = host("a");
    // Two medium leases by class size leave 4 GiB of 28: no third.
    let by_class = vec![sized(Class::Medium, None), sized(Class::Medium, None)];
    assert_eq!(
        free_room(&drone, &by_class, &classes).mem_mib,
        28 * 1024 - 2 * classes.medium.mem_mib
    );
    let i = AllocatorInput {
        leases: by_class,
        ..medium_main(1)
    };
    assert!(allocate(&i).grants.is_empty());
    // One of them runs a job known to need 1 GiB: a third medium fits.
    let one_learned = vec![sized(Class::Medium, Some(1024)), sized(Class::Medium, None)];
    assert_eq!(
        free_room(&drone, &one_learned, &classes).mem_mib,
        28 * 1024 - 1024 - classes.medium.mem_mib
    );
    let i = AllocatorInput {
        leases: one_learned,
        ..medium_main(1)
    };
    assert_eq!(count(&allocate(&i), Class::Medium, Scope::Main), 1);
}

#[test]
fn a_lease_that_outgrows_its_class_keeps_other_work_off_its_drone() {
    // A heavy job known to need the whole drone: by class size (24 GiB) a
    // light lease would be placed beside it.
    let beside = |mem_mib| AllocatorInput {
        leases: vec![sized(Class::Heavy, mem_mib)],
        ..input(&[(Class::Light, Scope::Main, 1)], vec![host("a")])
    };
    assert_eq!(allocate(&beside(None)).grants.len(), 1);
    let a = allocate(&beside(Some(28 * 1024)));
    assert!(a.grants.is_empty());
    assert_eq!(
        a.decisions[0].candidates[0].rejection_reasons,
        [Rejection::Memory]
    );
}

#[test]
fn a_drone_under_the_class_size_hosts_none_whatever_the_mint_size() {
    // 8 GiB cannot host a medium job by its class size (12 GiB). A runner
    // minted small could still be handed a queued job that needs it all.
    let mut small = host("a");
    small.mem_mib = 8 * 1024;
    let mint = MintMem::from([((Class::Medium, Scope::Main), 1024)]);
    let i = AllocatorInput {
        mint_mem_mib: mint.clone(),
        ..input(&[(Class::Medium, Scope::Main, 1)], vec![small.clone()])
    };
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert_eq!(
        a.decisions[0].candidates[0].rejection_reasons,
        [Rejection::Memory]
    );
    let classes = Classes::default();
    let idle = |drone: &DroneState| {
        idle_after(std::slice::from_ref(drone), &[], (&classes, &mint), None)
            .into_iter()
            .find(|c| c.class == Class::Medium)
            .map(|c| c.idle_slots)
    };
    assert_eq!(idle(&small), Some(0));
    assert_eq!(
        admissible_slots(&small, &[], Class::Medium, (&classes, &mint)),
        0
    );
    // A drone that fits the class counts its free slots by the mint size.
    assert_eq!(idle(&host("a")), Some(4));
    assert_eq!(
        admissible_slots(&host("a"), &[], Class::Medium, (&classes, &mint)),
        4
    );
    assert_eq!(
        admitting_by_drone(&[host("a")], &[], (&classes, &mint), None)["a"][&Class::Medium],
        4
    );
}

#[test]
fn class_sized_mints_and_reservations_are_the_allocation_without_them() {
    // The kill switch: no mint sizes and no lease reservations. Naming every
    // class's own size changes nothing either.
    let classes = Classes::default();
    let demand = [
        (Class::Heavy, Scope::Main, 1),
        (Class::Medium, Scope::Pr, 2),
        (Class::Light, Scope::Main, 6),
    ];
    let off = AllocatorInput {
        leases: vec![sized(Class::Medium, None)],
        ..input(&demand, vec![host("a"), host("b")])
    };
    let named = AllocatorInput {
        leases: vec![sized(Class::Medium, Some(classes.medium.mem_mib))],
        mint_mem_mib: Class::ALL
            .into_iter()
            .flat_map(|c| Scope::ALL.map(|s| ((c, s), classes.spec(c).mem_mib)))
            .collect(),
        ..input(&demand, vec![host("a"), host("b")])
    };
    assert!(off.mint_mem_mib.is_empty());
    let (a, b) = (allocate(&off), allocate(&named));
    assert!(!a.grants.is_empty());
    assert_eq!(a.grants, b.grants);
    assert_eq!(a.unmet, b.unmet);
    assert_eq!(a.idle, b.idle);
}

#[test]
fn learned_light_leases_leave_room_for_a_heavy_job() {
    // Heavy main work waits while the drone runs light leases. Held at their
    // learned 512 MiB they leave room for the heavy job now.
    let lights =
        |mem_mib| -> Vec<ActiveLease> { (0..4).map(|_| sized(Class::Light, mem_mib)).collect() };
    let mut drone = host("a");
    drone.mem_mib = 26 * 1024;
    let waiting = |leases| AllocatorInput {
        leases,
        ..input(&[(Class::Heavy, Scope::Main, 1)], vec![drone.clone()])
    };
    // 26 GiB less four 2.5 GiB light leases is under the 24 GiB heavy size.
    assert!(allocate(&waiting(lights(None))).grants.is_empty());
    assert_eq!(allocate(&waiting(lights(Some(512)))).grants.len(), 1);
}

#[test]
fn a_warm_runner_is_not_sized_by_jobs_it_cannot_take() {
    // Only pull-request medium jobs are queued, all known to need 1 GiB. The
    // main-only warm runner cannot take them: it is minted at its class
    // size, while the pull-request runners take the learned size.
    let i = AllocatorInput {
        mint_mem_mib: MintMem::from([((Class::Medium, Scope::Pr), 1024)]),
        warm_floors: vec![WarmFloor {
            class: Class::Medium,
            scope: Scope::Main,
            count: 1,
        }],
        ..input(&[(Class::Medium, Scope::Pr, 2)], vec![host("a")])
    };
    let a = allocate(&i);
    let sizes = |scope| -> Vec<u64> {
        a.grants
            .iter()
            .filter(|g| g.scope == scope)
            .map(|g| g.mem_mib)
            .collect()
    };
    assert_eq!(sizes(Scope::Main), [Classes::default().medium.mem_mib]);
    assert_eq!(sizes(Scope::Pr), [1024, 1024]);
}

#[test]
fn a_class_counts_its_free_slots_by_the_largest_scope_being_minted() {
    let classes = Classes::default();
    let idle = |mint: &MintMem| {
        idle_after(&[host("a")], &[], (&classes, mint), None)
            .into_iter()
            .find(|c| c.class == Class::Medium)
            .map(|c| c.idle_slots)
    };
    // Main at 2 GiB, pull requests at 8 GiB: a slot is one any of them fits.
    let mixed = MintMem::from([
        ((Class::Medium, Scope::Main), 2048),
        ((Class::Medium, Scope::Pr), 8192),
    ]);
    assert_eq!(idle(&mixed), Some(3));
    assert_eq!(idle(&MintMem::new()), Some(2));
}

/// A job known to need more than the drone's whole budget takes the drone
/// alone. The drone's own system memory is charged to its room, so an idle
/// drone shows less than its budget free; the job must still be placed there,
/// and only there while nothing else runs. The live case: platform-api's
/// publish learned at 34368 MiB, the deploy drone's budget 30044 MiB with
/// about 2.1 GiB used by its own system, and every pass refused it.
#[test]
fn a_whole_drone_lease_takes_an_idle_drone_whose_system_uses_some_memory() {
    let mut drone = host("a");
    drone.mem_mib = 30044;
    drone.live.mem_used_mib = Some(2157);
    let learned = MintMem::from([((Class::Heavy, Scope::Main), 34368)]);
    let idle = AllocatorInput {
        mint_mem_mib: learned.clone(),
        ..input(&[(Class::Heavy, Scope::Main, 1)], vec![drone.clone()])
    };
    let a = allocate(&idle);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    assert_eq!(a.grants[0].mem_mib, 30044);
    // Beside any other lease it still waits for the drone to empty.
    let busy = AllocatorInput {
        leases: vec![sized(Class::Light, Some(512))],
        mint_mem_mib: learned,
        ..input(&[(Class::Heavy, Scope::Main, 1)], vec![drone])
    };
    let a = allocate(&busy);
    assert!(a.grants.is_empty());
    assert_eq!(
        a.decisions[0].candidates[0].rejection_reasons,
        [Rejection::Memory]
    );
}
