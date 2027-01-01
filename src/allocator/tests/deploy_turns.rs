//! Deploy classes take turns (2026-11-22: light-deploy behind heavy builds).

use super::*;

/// borg-deploy-1 as it stood on 2026-11-22: deploy-only, 8 vCPU, 30045 MiB,
/// the live class sizes.
fn deploy_1() -> DroneState {
    DroneState {
        trust: Trust::DeployOnly,
        vcpu: 8,
        mem_mib: 30_045,
        ..host("borg-deploy-1")
    }
}

fn served(class: Class, since_granted_secs: u64) -> ServedAge {
    ServedAge {
        class,
        scope: Scope::Deploy,
        since_granted_secs,
    }
}

/// 2026-11-22: two heavy-deploy builds queued since 21:45 never cleared,
/// because GitHub gave each new heavy runner to a younger platform-api
/// publish. Ordered by the oldest job's age, heavy went first every pass,
/// reserved the only deploy drone, and the light-deploy IaC apply queued at
/// 22:37 never got a slot. Ordered by time since borg last served the class,
/// light goes first once heavy has just been granted.
#[test]
fn light_deploy_is_not_starved_by_a_heavy_deploy_backlog() {
    let mut i = AllocatorInput {
        classes: live_classes(),
        ..input(
            &[
                (Class::Heavy, Scope::Deploy, 2),
                (Class::Light, Scope::Deploy, 2),
            ],
            vec![deploy_1()],
        )
    };
    // One heavy build and one earlier light job run: 7517 MiB left.
    i.leases = vec![
        lease(
            "borg-deploy-1",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Running,
        ),
        lease(
            "borg-deploy-1",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running,
        ),
    ];
    aged(&mut i, Class::Heavy, Scope::Deploy, 7_851);
    aged(&mut i, Class::Light, Scope::Deploy, 4_637);

    // By job age alone heavy goes first, cannot fit, and holds the drone.
    // The hold covers the heavy build's room only (2026-12-08): both lights
    // fit beside it and the light still running once the build ends.
    let by_age = allocate(&i);
    assert_eq!(count(&by_age, Class::Light, Scope::Deploy), 2, "{by_age:?}");
    assert_eq!(by_age.reserved_for.len(), 1);
    assert_eq!(by_age.reserved_for[0].class, Class::Heavy);

    // Heavy was granted a runner a minute ago (the one GitHub gave to a
    // younger publish); light has had nothing since its job queued.
    i.served = vec![served(Class::Heavy, 60)];
    let a = allocate(&i);
    // Both light jobs fit beside the running build.
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 2, "{a:?}");
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 0, "{a:?}");
    assert_within_budget(&i, &a);
    // Heavy still holds the drone for its next slot.
    assert_eq!(a.reserved_for.len(), 1);
    assert_eq!(a.reserved_for[0].class, Class::Heavy);
}

/// The other side of taking turns: once light has just been served, heavy
/// goes first again and gets the room that frees, so neither class starves.
#[test]
fn heavy_deploy_is_not_starved_by_light_deploy_turns() {
    let mut i = AllocatorInput {
        classes: live_classes(),
        ..input(
            &[
                (Class::Heavy, Scope::Deploy, 2),
                (Class::Light, Scope::Deploy, 20),
            ],
            vec![deploy_1()],
        )
    };
    // Five light jobs run: 19805 MiB left, short of one heavy (20480).
    i.leases = (0..5)
        .map(|_| {
            lease(
                "borg-deploy-1",
                Class::Light,
                Scope::Deploy,
                LeaseState::Running,
            )
        })
        .collect();
    aged(&mut i, Class::Heavy, Scope::Deploy, 7_851);
    aged(&mut i, Class::Light, Scope::Deploy, 9_000);
    i.served = vec![served(Class::Light, 30), served(Class::Heavy, 900)];
    let a = allocate(&i);
    // Heavy is first: it reserves the drone, and light does not refill it.
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 0, "{a:?}");
    assert_eq!(a.reserved_for.len(), 1, "{a:?}");
    assert_eq!(a.reserved_for[0].class, Class::Heavy);
    // One light lease ends: heavy takes the room.
    i.leases.pop();
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 1, "{a:?}");
    assert_within_budget(&i, &a);
}

/// Many passes over one deploy drone with both queues never emptying and
/// GitHub never handing a runner to either class's oldest job: both classes
/// keep getting runners, and no pass exceeds the drone's budget or its
/// per-class lease cap.
#[test]
fn deploy_classes_take_turns_when_neither_queue_empties() {
    let mut drone = deploy_1();
    drone.class_caps = [(Class::Heavy, 1), (Class::Light, 4)].into();
    let mut since: BTreeMap<Class, u64> = BTreeMap::new();
    // Each running lease with the passes it has left.
    let mut running: Vec<(Class, u32)> = Vec::new();
    let mut granted: BTreeMap<Class, u32> = BTreeMap::new();
    let mut longest_gap: BTreeMap<Class, u32> = BTreeMap::new();
    let mut gap: BTreeMap<Class, u32> = BTreeMap::new();
    for _pass in 0..60 {
        let mut i = AllocatorInput {
            classes: live_classes(),
            ..input(
                &[
                    (Class::Heavy, Scope::Deploy, 5),
                    (Class::Light, Scope::Deploy, 5),
                ],
                vec![drone.clone()],
            )
        };
        i.leases = running
            .iter()
            .map(|&(c, _)| lease("borg-deploy-1", c, Scope::Deploy, LeaseState::Running))
            .collect();
        // The oldest job of each class never clears.
        aged(&mut i, Class::Heavy, Scope::Deploy, 40_000);
        aged(&mut i, Class::Light, Scope::Deploy, 30_000);
        i.served = since.iter().map(|(&c, &s)| served(c, s)).collect();
        let a = allocate(&i);
        assert_within_budget(&i, &a);
        for c in [Class::Heavy, Class::Light] {
            let n = u32::try_from(count(&a, c, Scope::Deploy)).unwrap();
            let held = running.iter().filter(|&&(r, _)| r == c).count();
            let cap = drone.class_caps[&c];
            assert!(
                u32::try_from(held).unwrap() + n <= cap,
                "{c} over its cap of {cap}: {held} running + {n} granted"
            );
            *granted.entry(c).or_default() += n;
            let g = gap.entry(c).or_default();
            if n > 0 {
                since.insert(c, 0);
                *g = 0;
            } else {
                *g += 1;
                let l = longest_gap.entry(c).or_default();
                *l = (*l).max(*g);
            }
            // A heavy build runs four passes, a light job one.
            let passes = if c == Class::Heavy { 4 } else { 1 };
            running.extend((0..n).map(|_| (c, passes)));
        }
        for s in since.values_mut() {
            *s += 60;
        }
        for r in &mut running {
            r.1 -= 1;
        }
        running.retain(|&(_, left)| left > 0);
    }
    assert!(granted[&Class::Heavy] >= 10, "{granted:?}");
    assert!(granted[&Class::Light] >= 10, "{granted:?}");
    // Neither class goes longer than one heavy build without a runner.
    for c in [Class::Heavy, Class::Light] {
        assert!(
            longest_gap.get(&c).copied().unwrap_or(0) <= 5,
            "{longest_gap:?}"
        );
    }
}

/// A class cap lowered after a standby was minted: the standby may not be
/// started past the cap, so it covers no demand and the job is minted a
/// runner on a host with room instead. Within the cap it is still promoted.
#[test]
fn a_standby_past_its_drones_class_cap_is_not_promoted_and_covers_no_demand() {
    let capped = |cap| {
        let mut dep = deploy_only_host("dep");
        dep.class_caps = [(Class::Medium, cap)].into();
        dep
    };
    let standby = || lease("dep", Class::Medium, Scope::Deploy, LeaseState::Standby);
    let running = || lease("dep", Class::Medium, Scope::Deploy, LeaseState::Running);
    let pass = |cap, leases: Vec<ActiveLease>| {
        let mut i = input(
            &[(Class::Medium, Scope::Deploy, 1)],
            vec![capped(cap), deploy_only_host("other")],
        );
        i.leases = leases;
        allocate(&i)
    };
    // The cap is taken by a running lease: the standby stays unstarted.
    let a = pass(1, vec![running(), standby()]);
    assert!(a.promote.is_empty(), "{:?}", a.promote);
    assert_eq!(a.grants.len(), 1);
    assert_eq!(a.grants[0].drone_id, "other");
    // The class is switched off on the host.
    let a = pass(0, vec![standby()]);
    assert!(a.promote.is_empty(), "{:?}", a.promote);
    assert_eq!(a.grants[0].drone_id, "other");
    // Room under the cap: the standby is started, nothing is minted.
    let a = pass(2, vec![running(), standby()]);
    assert_eq!(
        a.promote,
        [Promotion {
            class: Class::Medium,
            count: 1
        }]
    );
    assert!(a.grants.is_empty());
}

/// borg-deploy-pve50, the only live deploy drone on 2026-11-30 once
/// borg-deploy-1 was stopped with the rest of GCP: 6 vCPU, a 21980 MiB budget
/// and `max_leases: 1`. Its one lease went to a heavy publish and twelve
/// light-deploy jobs (iac `delivery`) queued behind it for over an hour while
/// `/status` showed five free vCPUs. Resized on the same Proxmox node to
/// 8 vCPU and 32 GiB (a 30044 MiB budget) with a lease cap of 5 and a heavy
/// cap of 1, it runs light deploy jobs beside the heavy one.
fn pve50(vcpu: u32, mem_mib: u64, max_leases: u32) -> DroneState {
    DroneState {
        trust: Trust::DeployOnly,
        vcpu,
        mem_mib,
        max_leases: Some(max_leases),
        ..host("borg-deploy-pve50")
    }
}

#[test]
fn a_deploy_drone_with_room_admits_light_deploy_beside_a_running_heavy_one() {
    let pass = |drone: DroneState| {
        let mut i = AllocatorInput {
            classes: live_classes(),
            ..input(
                &[
                    (Class::Heavy, Scope::Deploy, 3),
                    (Class::Light, Scope::Deploy, 12),
                ],
                vec![drone],
            )
        };
        i.leases = vec![lease(
            "borg-deploy-pve50",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Running,
        )];
        aged(&mut i, Class::Heavy, Scope::Deploy, 5_131);
        aged(&mut i, Class::Light, Scope::Deploy, 4_460);
        let a = allocate(&i);
        assert_within_budget(&i, &a);
        a
    };

    // As provisioned: the running heavy publish is the drone's only lease.
    let a = pass(pve50(6, 21_980, 1));
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 0, "{a:?}");
    let pve50_light = a
        .decisions
        .iter()
        .find(|d| d.class == Class::Light && d.scope == Scope::Deploy)
        .and_then(|d| {
            d.candidates
                .iter()
                .find(|c| c.drone_id == "borg-deploy-pve50")
        })
        .expect("light deploy considered borg-deploy-pve50");
    assert!(
        pve50_light.rejection_reasons.contains(&Rejection::LeaseCap),
        "{pve50_light:?}"
    );

    // Resized, with heavy capped at one lease: while the heavy publish runs
    // and more heavy work waits, the spare 4 vCPU and 9564 MiB go to light
    // deploy jobs, and the drone is not held for a second heavy it can never
    // run at once.
    let mut resized = pve50(8, 30_044, 5);
    resized.class_caps = [(Class::Heavy, 1)].into();
    let a = pass(resized);
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 4, "{a:?}");
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 0, "{a:?}");
    // The eight light jobs still waiting may hold it for the next light
    // slot; nothing holds it for heavy.
    assert!(
        a.reserved_for.iter().all(|r| r.class != Class::Heavy),
        "{:?}",
        a.reserved_for
    );
}

/// The cloud deploy drone at 2027-01-01 20:19Z: five medium image builds left
/// 4 vCPU and too little memory for the platform-api build it was reserved
/// for, and 55 light release steps waited behind that reservation.
fn reserved_deploy_drone(mediums: usize, lights: usize) -> AllocatorInput {
    let mut i = AllocatorInput {
        classes: live_classes(),
        ..input(
            &[
                (Class::Heavy, Scope::Deploy, 1),
                (Class::Light, Scope::Deploy, 55),
            ],
            vec![DroneState {
                trust: Trust::DeployOnly,
                vcpu: 14,
                mem_mib: 57_344,
                ..host("gcp-deploy")
            }],
        )
    };
    let running = |class| lease("gcp-deploy", class, Scope::Deploy, LeaseState::Running);
    i.leases = vec![running(Class::Medium); mediums];
    i.leases.extend(vec![running(Class::Light); lights]);
    aged(&mut i, Class::Heavy, Scope::Deploy, 7_000);
    aged(&mut i, Class::Light, Scope::Deploy, 6_156);
    // Light had the last turn, so the heavy build goes first and reserves.
    i.served = vec![served(Class::Light, 30), served(Class::Heavy, 900)];
    i
}

#[test]
fn light_deploy_uses_reserved_room_the_larger_job_cannot_use_yet() {
    let i = reserved_deploy_drone(5, 0);
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1, "{a:?}");
    assert_eq!(a.reserved_for[0].class, Class::Heavy, "{a:?}");
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 0, "{a:?}");
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 4, "{a:?}");
    assert_within_budget(&i, &a);
}

#[test]
fn light_deploy_stops_once_the_larger_job_would_fit_without_it() {
    // One build fewer: with the running light jobs gone, the heavy one fits.
    let mut i = reserved_deploy_drone(4, 4);
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1, "{a:?}");
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 0, "{a:?}");
    // They end, and it starts.
    i.leases.retain(|l| l.class != Class::Light);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 1, "{a:?}");
    assert_within_budget(&i, &a);
}

#[test]
fn light_deploy_uses_a_drone_reserved_for_a_job_short_of_disk() {
    // borg-deploy-pve50 at 20:16Z: room for the heavy build in memory and
    // vCPU, but not on disk until the medium build there ends.
    let mut i = reserved_deploy_drone(1, 0);
    i.drones[0].vcpu = 6;
    i.drones[0].mem_mib = 30_000;
    i.drones[0].disk_floor_mib = [(Class::Heavy, 32 * 1024), (Class::Light, 1024)].into();
    i.drones[0].disk_reserve_mib = [(Class::Medium, 8 * 1024), (Class::Light, 1024)].into();
    i.drones[0].work_free_mib = Some(38 * 1024);
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1, "{a:?}");
    assert!(count(&a, Class::Light, Scope::Deploy) > 1, "{a:?}");
    assert_within_budget(&i, &a);
    // With only light work left there it drains for the heavy build.
    i.leases = vec![
        lease(
            "gcp-deploy",
            Class::Light,
            Scope::Deploy,
            LeaseState::Running
        );
        3
    ];
    i.drones[0].work_free_mib = Some(30 * 1024);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Light, Scope::Deploy), 0, "{a:?}");
}
