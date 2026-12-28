//! Backfill beside a reserved job (2026-12-08: light deploy behind a held
//! GCP deploy drone).

use super::*;

/// Whatever existing leases end first, the reserved heavy still starts the
/// moment it would have without the backfill.
fn assert_backfill_never_delays_heavy(i: &AllocatorInput, a: &Allocation, scope: Scope) {
    let existing = i.leases.clone();
    let backfill: Vec<ActiveLease> = a
        .grants
        .iter()
        .map(|g| ActiveLease::of_grant(g, LeaseState::Running))
        .collect();
    for still_running in 0..1_u32 << existing.len() {
        let mut next = i.clone();
        next.demand
            .retain(|d| d.class == Class::Heavy && d.scope == scope);
        next.leases = existing
            .iter()
            .enumerate()
            .filter(|&(n, _)| still_running & (1 << n) != 0)
            .map(|(_, l)| l.clone())
            .collect();
        if count(&allocate(&next), Class::Heavy, scope) == 0 {
            continue;
        }
        next.leases.extend(backfill.iter().cloned());
        assert_eq!(
            count(&allocate(&next), Class::Heavy, scope),
            1,
            "backfill delayed the reserved heavy with leases {still_running:b} still running"
        );
    }
}

#[test]
fn pr_only_backfill_excludes_main_but_covers_every_eligible_job() {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Pr, 1),
            (Class::Medium, Scope::Main, 1),
            (Class::Medium, Scope::Pr, 1),
        ],
        vec![DroneState {
            mem_mib: 29_696,
            vcpu: 10,
            trust: Trust::PrOnly,
            ..host("a")
        }],
    );
    i.classes.heavy = ClassSpec {
        mem_mib: 20_480,
        vcpu: 4,
        docker: true,
    };
    i.classes.medium = ClassSpec {
        mem_mib: 8192,
        vcpu: 2,
        docker: true,
    };
    let mut running = lease("a", Class::Heavy, Scope::Pr, LeaseState::Running);
    running.mem_mib = Some(18_257);
    i.leases.push(running);
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    let step = |need_mib| FitStep {
        family: "medium".into(),
        need_mib,
        age_secs: 30,
    };
    for (scope, need) in [(Scope::Main, 10_000), (Scope::Pr, 8512)] {
        let key = (Class::Medium, scope);
        i.mint_mem_mib.insert(key, 10_000);
        i.mint_fit.insert(
            key,
            MintFit {
                floor_mib: 10_000 - crate::jobmem::MISPAIR_SLACK_MIB,
                disk_mib: None,
                steps: vec![step(need)],
            },
        );
    }
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1);
    assert_eq!(a.reserved_for[0].class, Class::Heavy);
    assert_eq!(count(&a, Class::Medium, Scope::Pr), 1, "{a:?}");
    assert_eq!(a.grants.len(), 1);
    assert_eq!(a.grants[0].mem_mib, 8512);
    assert!(
        !a.grants[0]
            .labels
            .contains(&i.classes.job_label(Class::Medium, Scope::Main))
    );
    assert_backfill_never_delays_heavy(&i, &a, Scope::Pr);

    // Only 9216 MiB can coexist with the heavy. A surviving lease can
    // shrink that room even though the backfill would fit right now.
    let mut other = lease("a", Class::Light, Scope::Pr, LeaseState::Running);
    other.mem_mib = Some(800);
    i.leases.push(other);
    assert!(allocate(&i).grants.is_empty());
    i.leases.pop();
    i.drones[0].trust = Trust::Shared;
    assert!(allocate(&i).grants.is_empty());
    i.drones[0].trust = Trust::PrOnly;
    // Neither the 10,000 MiB combined mint nor the 8512 MiB grant
    // covers a pending runner's 12 GiB fallback if the PR leaves.
    let mut below_class = i.clone();
    below_class.classes.medium.mem_mib = 12 * 1024;
    assert!(allocate(&below_class).grants.is_empty());
    let key = (Class::Medium, Scope::Pr);
    i.mint_fit.get_mut(&key).unwrap().floor_mib = 9500;
    assert!(allocate(&i).grants.is_empty());
    i.mint_fit.get_mut(&key).unwrap().floor_mib = 7952;
    i.demand.last_mut().unwrap().count = 2;
    assert!(allocate(&i).grants.is_empty(), "incomplete PR sizes");
    i.mint_fit.get_mut(&key).unwrap().steps.push(step(10_000));
    assert!(allocate(&i).grants.is_empty(), "larger eligible PR");
}

#[test]
fn reservation_with_several_leases_backfills_only_beside_what_may_still_run() {
    let mut i = backfill_input();
    i.leases
        .push(lease("a", Class::Light, Scope::Main, LeaseState::Running));
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1);
    // 26 GiB less the reserved heavy (14) and the light that may outlive
    // the running heavy (2) leaves five 2 GiB backfills.
    assert_eq!(count(&a, Class::Light, Scope::Pr), 5);
    assert_within_budget(&i, &a);
    assert_backfill_never_delays_heavy(&i, &a, Scope::Main);
}

#[test]
fn reservation_refuses_backfill_that_could_outlast_into_the_reserved_room() {
    let mut i = backfill_input();
    // Two 8 GiB mediums and a light leave 8 GiB free now, room for four
    // backfills. But once one medium ends, the 14 GiB heavy fits beside the
    // other and the light with 2 GiB to spare: only one backfill keeps it
    // from waiting longer.
    i.leases = vec![
        lease("a", Class::Medium, Scope::Main, LeaseState::Running),
        lease("a", Class::Medium, Scope::Main, LeaseState::Running),
        lease("a", Class::Light, Scope::Main, LeaseState::Running),
    ];
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1, "{a:?}");
    assert_eq!(count(&a, Class::Light, Scope::Pr), 1, "{a:?}");
    assert_within_budget(&i, &a);
    assert_backfill_never_delays_heavy(&i, &a, Scope::Main);
}

/// 2026-12-08 20:18Z: the only GCP deploy drone (14 vCPU, 56 GiB) was held
/// for a pinned heavy publish while two 1 vCPU light deploy jobs waited
/// beside 2 free vCPU. The hold covers the heavy job's room only.
#[test]
fn a_heavy_deploy_reservation_lets_light_deploy_use_the_room_beside_it() {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Deploy, 1),
            (Class::Light, Scope::Deploy, 2),
        ],
        vec![DroneState {
            vcpu: 14,
            mem_mib: 56 * 1024,
            trust: Trust::DeployOnly,
            ..host("gcp-deploy")
        }],
    );
    i.leases = vec![
        lease(
            "gcp-deploy",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "gcp-deploy",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "gcp-deploy",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "gcp-deploy",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "gcp-deploy",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "gcp-deploy",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running,
        ),
    ];
    i.classes.light = ClassSpec {
        mem_mib: 2048,
        vcpu: 1,
        docker: false,
    };
    i.classes.heavy = ClassSpec {
        mem_mib: 20480,
        vcpu: 4,
        docker: true,
    };
    aged(&mut i, Class::Heavy, Scope::Deploy, 1200);
    let a = allocate(&i);
    assert!(a.reserved_for.contains(&Reservation {
        drone_id: "gcp-deploy".into(),
        class: Class::Heavy,
        scope: Scope::Deploy,
    }));
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 2, "{a:?}");
    assert_within_budget(&i, &a);
    assert_backfill_never_delays_heavy(&i, &a, Scope::Deploy);
}
