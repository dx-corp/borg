use super::*;

mod admitting;
mod deploy_turns;
mod disk_reserve;
mod job_memory;
mod mint_fit;
mod reservations;
mod scope_idle;
mod single_heavy_slot;

/// 28 GiB host with 16 vCPU and Docker, already net of the OS reserve.
fn host(id: &str) -> DroneState {
    DroneState {
        id: id.into(),
        vcpu: 16,
        mem_mib: 28 * 1024,
        docker: true,
        accepting: true,
        max_leases: None,
        class_caps: BTreeMap::new(),
        bids: vec![],
        profiles: vec![],
        blocked_classes: vec![],
        cpu_psi_pm: None,
        cpu_load_pm: None,
        trust: Trust::Shared,
        cost_permille: OWNED_COST_PERMILLE,
        live: LiveFacts::default(),
        work_free_mib: None,
        disk_floor_mib: BTreeMap::new(),
        disk_reserve_mib: BTreeMap::new(),
    }
}

fn input(demand: &[(Class, Scope, u32)], drones: Vec<DroneState>) -> AllocatorInput {
    AllocatorInput {
        classes: Classes::default(),
        demand: demand
            .iter()
            .map(|&(class, scope, count)| Demand {
                class,
                scope,
                count,
            })
            .collect(),
        drones,
        leases: vec![],
        warm_floors: vec![],
        queue_ages: vec![],
        served: vec![],
        starvation_after_secs: None,
        weights: ScoreWeights::default(),
        admission: None,
        pr_turn: PrTurn::default(),
        larger_hold: LargerHold::default(),
        mint_mem_mib: Default::default(),
        mint_fit: Default::default(),
    }
}

fn count(a: &Allocation, class: Class, scope: Scope) -> usize {
    a.grants
        .iter()
        .filter(|g| g.class == class && g.scope == scope)
        .count()
}

fn lease(drone: &str, class: Class, scope: Scope, state: LeaseState) -> ActiveLease {
    ActiveLease {
        drone_id: drone.into(),
        class,
        scope,
        state,
        disk_mib: None,
        mem_mib: None,
        mem_floor_mib: None,
    }
}

fn assert_within_budget(i: &AllocatorInput, a: &Allocation) {
    for d in &i.drones {
        let spec = |c| i.classes.spec(c);
        let mut mem = 0;
        let mut vcpu = 0;
        let mut n = 0u32;
        for l in i.leases.iter().filter(|l| l.drone_id == d.id) {
            mem += spec(l.class).mem_mib;
            vcpu += spec(l.class).vcpu;
            n += 1;
        }
        for g in a.grants.iter().filter(|g| g.drone_id == d.id) {
            mem += g.mem_mib;
            vcpu += g.vcpu;
            n += 1;
            assert!(d.accepting, "grant to non-accepting drone");
            assert!(
                d.docker || !spec(g.class).docker,
                "docker-less drone got docker class"
            );
        }
        if a.grants.iter().any(|g| g.drone_id == d.id) {
            assert!(
                mem <= d.mem_mib,
                "{} over-granted memory: {mem} > {}",
                d.id,
                d.mem_mib
            );
            assert!(
                vcpu <= d.vcpu,
                "{} over-granted vcpu: {vcpu} > {}",
                d.id,
                d.vcpu
            );
            if let Some(cap) = d.max_leases {
                assert!(n <= cap, "{} over lease cap", d.id);
            }
        }
    }
}

fn profile(class: Class, speed: u32) -> ProfileScore {
    ProfileScore {
        class,
        speed_permille: speed,
        speed_confidence_permille: 1000,
        reliability_permille: 1000,
    }
}

#[test]
fn main_heavy_prefers_fast_idle_drones_and_slow_or_loaded_ones_take_overflow() {
    let fast = DroneState {
        profiles: vec![profile(Class::Heavy, 1100)],
        ..host("fast")
    };
    // Ids sort before "fast", so ties would go to them.
    // As fast, but its host is under CPU pressure right now.
    let loaded = DroneState {
        cpu_psi_pm: Some(450),
        profiles: vec![profile(Class::Heavy, 1100)],
        ..host("a-loaded")
    };
    // Idle, but historically half as fast.
    let slow = DroneState {
        profiles: vec![profile(Class::Heavy, 550)],
        ..host("0-slow")
    };
    let drones = vec![loaded.clone(), slow.clone(), fast.clone()];
    let first = |n| {
        let a = allocate(&input(&[(Class::Heavy, Scope::Main, n)], drones.clone()));
        a.grants
            .iter()
            .map(|g| g.drone_id.clone())
            .collect::<Vec<_>>()
    };
    // One default heavy fits per 28 GiB host. Overflow goes to the less
    // loaded of the rest; the historically slow host comes last.
    assert_eq!(first(1), ["fast"]);
    assert_eq!(first(2), ["fast", "a-loaded"]);
    assert_eq!(first(3), ["fast", "a-loaded", "0-slow"]);

    // Same speed: the idle host wins medium/heavy, light still packs.
    let busy = host("busy");
    let idle = host("idle");
    let mut i = input(
        &[(Class::Medium, Scope::Main, 1)],
        vec![busy.clone(), idle.clone()],
    );
    i.leases = vec![lease(
        "busy",
        Class::Medium,
        Scope::Main,
        LeaseState::Running,
    )];
    assert_eq!(allocate(&i).grants[0].drone_id, "idle");
    i.demand = vec![Demand {
        class: Class::Light,
        scope: Scope::Main,
        count: 1,
    }];
    assert_eq!(allocate(&i).grants[0].drone_id, "busy");

    let w = ScoreWeights::default();
    assert_eq!(host_term(&loaded, 16, Class::Heavy, &w), -450 + 250);
    assert_eq!(host_term(&slow, 8, Class::Heavy, &w), 125);
    assert_eq!(host_term(&loaded, 16, Class::Light, &w), -450);
}

#[test]
fn load_estimate_approximates_waiting_share_and_ignores_idle_cpus() {
    assert_eq!(load_pressure_pm(None, Some(1000)), None);
    assert_eq!(load_pressure_pm(Some(800), None), Some(0));
    assert_eq!(load_pressure_pm(Some(1000), Some(1000)), Some(0));
    // Load 93 on 16 CPUs, CPUs saturated: ~83% of runnable tasks wait.
    assert_eq!(load_pressure_pm(Some(5838), Some(990)), Some(828));
    assert_eq!(load_pressure_pm(Some(2000), None), Some(500));
    // Same run queue with idle CPU time is not CPU contention.
    assert_eq!(load_pressure_pm(Some(5838), Some(550)), Some(0));
}

#[test]
fn light_only_sheds_pr_and_main_medium_heavy_but_keeps_light_main_and_deploy() {
    let t = AdmissionThresholds {
        psi_soft_pm: 300,
        psi_light_only_pm: 500,
        psi_hard_pm: 600,
        mem_psi_light_only_pm: 100,
        mem_psi_hard_pm: 250,
        hysteresis_pm: 200,
    };
    let of = |p| AdmissionState::of(Some(p), Some(t));
    assert_eq!(of(299), AdmissionState::Open);
    assert_eq!(of(300), AdmissionState::PrBlocked);
    assert_eq!(of(540), AdmissionState::LightOnly);
    assert_eq!(of(600), AdmissionState::Closed);
    let s = AdmissionState::LightOnly;
    assert!(s.admits(Class::Light, Scope::Main));
    assert!(s.admits(Class::Heavy, Scope::Deploy));
    assert!(!s.admits(Class::Medium, Scope::Main));
    assert!(!s.admits(Class::Heavy, Scope::Main));
    assert!(!s.admits(Class::Light, Scope::Pr));
    // Unset light-only tier (== hard): PR-blocked straight to closed.
    let old = AdmissionThresholds {
        psi_light_only_pm: 600,
        ..t
    };
    assert_eq!(
        AdmissionState::of(Some(540), Some(old)),
        AdmissionState::PrBlocked
    );

    // A loaded drone without PSI: its load estimate drives admission.
    let loaded = DroneState {
        cpu_load_pm: Some(828),
        ..host("loaded")
    };
    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 1),
            (Class::Medium, Scope::Main, 1),
            (Class::Light, Scope::Main, 1),
        ],
        vec![loaded.clone()],
    );
    i.admission = Some(t);
    let a = allocate(&i);
    assert_eq!(a.admission[0].state, AdmissionState::Closed);
    assert!(a.grants.is_empty());

    let busy = DroneState {
        cpu_psi_pm: Some(540),
        ..loaded
    };
    i.drones = vec![busy];
    let a = allocate(&i);
    assert_eq!(
        a.admission[0].state,
        AdmissionState::LightOnly,
        "PSI wins over the load estimate"
    );
    assert_eq!(count(&a, Class::Light, Scope::Main), 1);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 0);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    let rejected: Vec<_> = a
        .decisions
        .iter()
        .filter(|d| d.class == Class::Heavy)
        .flat_map(|d| {
            d.candidates
                .iter()
                .flat_map(|c| c.rejection_reasons.clone())
        })
        .collect();
    assert!(
        rejected.contains(&Rejection::LightOnlyPressure),
        "{rejected:?}"
    );
}

#[test]
fn free_room_and_slots_subtract_what_the_drone_already_holds() {
    let classes = Classes::default();
    let d = host("a"); // 28 GiB, 16 vCPU, docker
    let held = vec![
        lease("a", Class::Heavy, Scope::Pr, LeaseState::Running),
        lease("b", Class::Heavy, Scope::Pr, LeaseState::Running),
    ];
    let room = free_room(&d, &held, &classes);
    let heavy = classes.spec(Class::Heavy);
    assert_eq!(room.mem_mib, d.mem_mib - heavy.mem_mib);
    assert_eq!(room.vcpu, d.vcpu - heavy.vcpu);
    // Theoretical: one heavy fits an empty host; with one held, none do.
    let empty = free_room(&d, &[], &classes);
    assert_eq!(
        free_slots(&d, &empty, Class::Heavy, heavy),
        max_slots(&d, Class::Heavy, heavy)
    );
    assert_eq!(free_slots(&d, &room, Class::Heavy, heavy), 0);
    assert!(free_slots(&d, &room, Class::Light, classes.spec(Class::Light)) > 0);
    // A draining drone and a docker-less one have no free slots.
    let draining = DroneState {
        accepting: false,
        ..host("c")
    };
    assert_eq!(free_slots(&draining, &empty, Class::Heavy, heavy), 0);
    let nodocker = DroneState {
        docker: false,
        ..host("e")
    };
    assert_eq!(
        free_slots(
            &nodocker,
            &empty,
            Class::Medium,
            classes.spec(Class::Medium)
        ),
        0
    );
    assert!(free_slots(&nodocker, &empty, Class::Light, classes.spec(Class::Light)) > 0);
    // The lease cap counts too.
    let capped = DroneState {
        max_leases: Some(1),
        ..host("f")
    };
    let one = vec![lease("f", Class::Light, Scope::Pr, LeaseState::Running)];
    assert_eq!(
        free_slots(
            &capped,
            &free_room(&capped, &one, &classes),
            Class::Light,
            classes.spec(Class::Light)
        ),
        0
    );
}

#[test]
fn no_demand_no_floor_no_grants() {
    let a = allocate(&input(&[], vec![host("a")]));
    assert!(a.grants.is_empty() && a.unmet.is_empty() && a.reserved_for.is_empty());
    assert!(a.pressure.iter().all(|p| p.pressure == 0));
}

#[test]
fn warm_floor_alone_grants_exactly_the_floor() {
    let mut i = input(&[], vec![host("a")]);
    i.warm_floors = default_warm_floors();
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 1);
    assert_eq!(
        (a.grants[0].class, a.grants[0].scope),
        (Class::Medium, Scope::Main)
    );
    assert_eq!(a.grants[0].labels, ["borg-ci-medium"]);
    assert!(a.unmet.is_empty(), "an unfilled floor is not unmet demand");
}

#[test]
fn warm_floor_is_satisfied_by_an_existing_pending_lease() {
    let mut i = input(&[], vec![host("a")]);
    i.warm_floors = default_warm_floors();
    i.leases = vec![lease("a", Class::Medium, Scope::Main, LeaseState::Pending)];
    assert!(allocate(&i).grants.is_empty());
}

#[test]
fn running_lease_does_not_satisfy_the_floor() {
    let mut i = input(&[], vec![host("a")]);
    i.warm_floors = default_warm_floors();
    i.leases = vec![lease("a", Class::Medium, Scope::Main, LeaseState::Running)];
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn floor_and_queued_demand_do_not_double_count() {
    let mut i = input(&[(Class::Medium, Scope::Main, 1)], vec![host("a")]);
    i.warm_floors = default_warm_floors();
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn main_demand_is_placed_before_pr_demand_when_room_is_short() {
    // Room for exactly one heavy; main must win over pr.
    let i = input(
        &[(Class::Heavy, Scope::Pr, 1), (Class::Heavy, Scope::Main, 1)],
        vec![host("a")],
    );
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 1);
    assert_eq!(a.grants[0].scope, Scope::Main);
    assert_eq!(
        a.unmet,
        [Unmet {
            class: Class::Heavy,
            scope: Scope::Pr,
            count: 1
        }]
    );
}

#[test]
fn small_main_beats_large_pr() {
    // 24 GiB budget: main medium x2 fills it, leaving no room for pr heavy.
    let mut h = host("a");
    h.mem_mib = 24 * 1024;
    let i = input(
        &[
            (Class::Heavy, Scope::Pr, 1),
            (Class::Medium, Scope::Main, 2),
        ],
        vec![h],
    );
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 2);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 0);
}

#[test]
fn main_grants_carry_only_the_bare_label() {
    let a = allocate(&input(&[(Class::Light, Scope::Main, 1)], vec![host("a")]));
    assert_eq!(a.grants[0].labels, ["borg-ci-light"]);
}

#[test]
fn pr_grants_carry_both_labels() {
    let a = allocate(&input(&[(Class::Light, Scope::Pr, 1)], vec![host("a")]));
    assert_eq!(a.grants[0].labels, ["borg-ci-light", "borg-ci-light-pr"]);
}

#[test]
fn labels_follow_the_configured_prefix() {
    let mut i = input(&[(Class::Light, Scope::Pr, 1)], vec![host("a")]);
    i.classes.label_prefix = "example-ci-".into();
    assert_eq!(
        allocate(&i).grants[0].labels,
        ["example-ci-light", "example-ci-light-pr"]
    );
}

#[test]
fn carves_one_28gib_host_into_one_heavy() {
    let i = input(&[(Class::Heavy, Scope::Main, 3)], vec![host("a")]);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    assert_eq!(
        a.unmet,
        [Unmet {
            class: Class::Heavy,
            scope: Scope::Main,
            count: 2
        }]
    );
    assert_within_budget(&i, &a);
}

#[test]
fn carves_one_28gib_host_into_two_medium() {
    let i = input(&[(Class::Medium, Scope::Pr, 5)], vec![host("a")]);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Medium, Scope::Pr), 2);
    assert_within_budget(&i, &a);
}

#[test]
fn carves_one_28gib_host_into_eight_light() {
    // Memory alone would allow 11; the 16 vCPU budget caps it at 8.
    let i = input(&[(Class::Light, Scope::Pr, 20)], vec![host("a")]);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Light, Scope::Pr), 8);
    assert_within_budget(&i, &a);
}

#[test]
fn mixed_demand_fills_remaining_room_after_the_big_class() {
    let i = input(
        &[
            (Class::Light, Scope::Main, 4),
            (Class::Heavy, Scope::Main, 1),
        ],
        vec![host("a")],
    );
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    // 28 - 24 = 4 GiB left: one light (2.5 GiB) fits.
    assert_eq!(count(&a, Class::Light, Scope::Main), 1);
    assert_within_budget(&i, &a);
}

#[test]
fn in_flight_leases_reduce_available_room() {
    let mut i = input(&[(Class::Medium, Scope::Main, 2)], vec![host("a")]);
    i.leases = vec![lease("a", Class::Medium, Scope::Pr, LeaseState::Running)];
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 1);
    assert_within_budget(&i, &a);
}

#[test]
fn pending_leases_absorb_queued_demand_of_the_same_label() {
    let mut i = input(&[(Class::Light, Scope::Main, 2)], vec![host("a")]);
    i.leases = vec![lease("a", Class::Light, Scope::Main, LeaseState::Pending)];
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn pending_main_lease_cannot_serve_pr_demand() {
    let mut i = input(&[(Class::Light, Scope::Pr, 1)], vec![host("a")]);
    i.leases = vec![lease("a", Class::Light, Scope::Main, LeaseState::Pending)];
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn pending_pr_lease_can_serve_main_demand() {
    let mut i = input(&[(Class::Light, Scope::Main, 1)], vec![host("a")]);
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Pending)];
    assert!(allocate(&i).grants.is_empty());
}

#[test]
fn a_pending_pr_lease_is_not_counted_twice() {
    let mut i = input(
        &[(Class::Light, Scope::Main, 1), (Class::Light, Scope::Pr, 1)],
        vec![host("a")],
    );
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Pending)];
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 1);
    assert_eq!(a.grants[0].scope, Scope::Pr);
}

#[test]
fn host_lease_cap_limits_grants() {
    let mut h = host("a");
    h.max_leases = Some(3);
    let i = input(&[(Class::Light, Scope::Main, 8)], vec![h]);
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 3);
    assert_within_budget(&i, &a);
}

#[test]
fn host_lease_cap_counts_in_flight_leases() {
    let mut h = host("a");
    h.max_leases = Some(2);
    let mut i = input(&[(Class::Light, Scope::Main, 8)], vec![h]);
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Running)];
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn owner_caps_shrink_the_budget() {
    let capacity = Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Wsl,
        vcpu: 20,
        mem_mib: 64 * 1024,
        free_disk_mib: None,
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let caps = HostCaps {
        max_vcpu: Some(8),
        max_mem_mib: Some(24 * 1024),
        ..HostCaps::default()
    };
    let d = DroneState::from_capacity("pc", &capacity, &caps);
    assert_eq!((d.vcpu, d.mem_mib), (8, 24 * 1024));

    let i = input(&[(Class::Light, Scope::Main, 20)], vec![d]);
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 4); // 8 vCPU / 2
    assert_within_budget(&i, &a);
}

#[test]
fn reserve_is_subtracted_from_total_memory() {
    let capacity = Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Bare,
        vcpu: 16,
        mem_mib: 28 * 1024,
        free_disk_mib: None,
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let d = DroneState::from_capacity("a", &capacity, &HostCaps::default());
    assert_eq!(d.mem_mib, 26 * 1024);
    // Still fits one heavy.
    let a = allocate(&input(&[(Class::Heavy, Scope::Main, 1)], vec![d]));
    assert_eq!(a.grants.len(), 1);
}

#[test]
fn docker_classes_skip_hosts_without_docker() {
    let mut nodocker = host("a");
    nodocker.docker = false;
    let i = input(
        &[
            (Class::Medium, Scope::Main, 1),
            (Class::Light, Scope::Main, 1),
        ],
        vec![nodocker, host("b")],
    );
    let a = allocate(&i);
    let medium = a.grants.iter().find(|g| g.class == Class::Medium).unwrap();
    assert_eq!(medium.drone_id, "b");
    assert_within_budget(&i, &a);
}

#[test]
fn draining_drones_get_nothing() {
    let mut h = host("a");
    h.accepting = false;
    let a = allocate(&input(&[(Class::Light, Scope::Main, 2)], vec![h]));
    assert!(a.grants.is_empty());
    assert_eq!(
        a.unmet,
        [Unmet {
            class: Class::Light,
            scope: Scope::Main,
            count: 2
        }]
    );
}

#[test]
fn spreads_over_hosts_when_one_is_full_and_prefers_the_tightest_fit() {
    let mut small = host("small");
    small.mem_mib = 13 * 1024;
    let i = input(&[(Class::Medium, Scope::Main, 3)], vec![host("big"), small]);
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 3);
    // The first medium goes to the tighter 13 GiB host.
    assert_eq!(a.grants[0].drone_id, "small");
    assert_within_budget(&i, &a);
}

#[test]
fn leases_on_unknown_drones_are_ignored() {
    let mut i = input(&[(Class::Light, Scope::Main, 1)], vec![host("a")]);
    i.leases = vec![lease(
        "gone",
        Class::Heavy,
        Scope::Main,
        LeaseState::Pending,
    )];
    assert_eq!(allocate(&i).grants.len(), 1);
}

#[test]
fn duplicate_demand_entries_are_summed() {
    let i = input(
        &[
            (Class::Light, Scope::Main, 1),
            (Class::Light, Scope::Main, 2),
        ],
        vec![host("a")],
    );
    assert_eq!(allocate(&i).grants.len(), 3);
}

#[test]
fn allocation_is_deterministic() {
    let i = input(
        &[
            (Class::Light, Scope::Pr, 5),
            (Class::Medium, Scope::Main, 1),
        ],
        vec![host("b"), host("a")],
    );
    assert_eq!(allocate(&i), allocate(&i));
}

fn aged(i: &mut AllocatorInput, class: Class, scope: Scope, secs: u64) {
    i.queue_ages.push(QueueAge {
        class,
        scope,
        oldest_age_secs: secs,
    });
    i.starvation_after_secs = Some(120);
}

/// Two 28 GiB drones, each too full for a heavy lease; `a` carries more
/// leases than `b`.
fn crowded() -> AllocatorInput {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Pr, 1),
            (Class::Light, Scope::Main, 10),
        ],
        vec![host("a"), host("b")],
    );
    i.leases = vec![
        lease("a", Class::Medium, Scope::Pr, LeaseState::Running),
        lease("a", Class::Light, Scope::Pr, LeaseState::Running),
        lease("b", Class::Medium, Scope::Pr, LeaseState::Running),
    ];
    i
}

#[test]
fn starving_heavy_reserves_the_drone_with_fewest_leases() {
    let mut i = crowded();
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    let a = allocate(&i);
    assert_eq!(
        a.reserved_for,
        [Reservation {
            drone_id: "b".into(),
            class: Class::Heavy,
            scope: Scope::Pr
        }]
    );
    assert_eq!(a.grants.iter().filter(|g| g.drone_id == "b").count(), 1);
    let mut next = i.clone();
    next.leases.retain(|l| l.drone_id != "b");
    next.leases.extend(
        a.grants
            .iter()
            .map(|g| lease(&g.drone_id, g.class, g.scope, LeaseState::Running)),
    );
    next.demand.retain(|d| d.class == Class::Heavy);
    assert_eq!(count(&allocate(&next), Class::Heavy, Scope::Pr), 1);
    assert!(
        count(&a, Class::Light, Scope::Main) > 0,
        "other drone keeps working"
    );
    assert!(a.unmet.contains(&Unmet {
        class: Class::Heavy,
        scope: Scope::Pr,
        count: 1
    }));
    assert_within_budget(&i, &a);
}

/// A running heavy lease leaves 12 GiB idle on a 26 GiB host. Six
/// 2 GiB backfills can finish independently: the next 14 GiB heavy
/// still fits as soon as the original lease ends.
fn backfill_input() -> AllocatorInput {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 1),
            (Class::Light, Scope::Pr, 10),
        ],
        vec![DroneState {
            mem_mib: 26 * 1024,
            vcpu: 11,
            ..host("a")
        }],
    );
    i.classes.light = ClassSpec {
        mem_mib: 2048,
        vcpu: 1,
        docker: false,
    };
    i.classes.medium = ClassSpec {
        mem_mib: 8192,
        vcpu: 2,
        docker: true,
    };
    i.classes.heavy = ClassSpec {
        mem_mib: 14336,
        vcpu: 4,
        docker: true,
    };
    i.leases = vec![lease("a", Class::Heavy, Scope::Main, LeaseState::Running)];
    aged(&mut i, Class::Heavy, Scope::Main, 300);
    i
}

/// Main has its own occupied heavy host; the other heavy-capable host
/// must drain its existing medium lease for the waiting heavy PR.
fn cross_scope_reservation_input() -> AllocatorInput {
    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 1),
            (Class::Medium, Scope::Main, 1),
            (Class::Heavy, Scope::Pr, 1),
        ],
        vec![
            DroneState {
                mem_mib: 16 * 1024,
                vcpu: 8,
                max_leases: Some(1),
                ..host("a-main")
            },
            DroneState {
                mem_mib: 16 * 1024,
                vcpu: 6,
                ..host("b-pr")
            },
        ],
    );
    i.classes.medium = ClassSpec {
        mem_mib: 8192,
        vcpu: 2,
        docker: true,
    };
    i.classes.heavy = ClassSpec {
        mem_mib: 14336,
        vcpu: 4,
        docker: true,
    };
    i.leases = vec![
        lease("a-main", Class::Heavy, Scope::Main, LeaseState::Running),
        lease("b-pr", Class::Medium, Scope::Main, LeaseState::Running),
    ];
    for (class, scope) in [
        (Class::Heavy, Scope::Main),
        (Class::Medium, Scope::Main),
        (Class::Heavy, Scope::Pr),
    ] {
        aged(&mut i, class, scope, 1200);
    }
    i
}

#[test]
fn aged_heavy_pr_reservation_precedes_smaller_main_refill() {
    let i = cross_scope_reservation_input();
    let a = allocate(&i);
    assert_eq!(
        count(&a, Class::Medium, Scope::Main),
        0,
        "a smaller Main grant must not refill the host the heavy PR needs to drain"
    );
    assert_eq!(
        a.reserved_for,
        [
            Reservation {
                drone_id: "a-main".into(),
                class: Class::Heavy,
                scope: Scope::Main,
            },
            Reservation {
                drone_id: "b-pr".into(),
                class: Class::Heavy,
                scope: Scope::Pr,
            },
        ]
    );
    assert_within_budget(&i, &a);

    // Only the PR host's existing lease finishes. The normal heavy PR
    // turn can now start, while Main retains its occupied host.
    let mut next = i;
    next.leases.retain(|l| l.drone_id != "b-pr");
    next.pr_turn = PrTurn {
        after_secs: Some(900),
        between: 1,
        main_grants_since_pr: [(Class::Heavy, 1)].into(),
    };
    let admitted = allocate(&next);
    assert!(
        admitted
            .grants
            .iter()
            .any(|g| { g.drone_id == "b-pr" && g.class == Class::Heavy && g.scope == Scope::Pr })
    );
    assert_within_budget(&next, &admitted);
}

#[test]
fn aged_heavy_pr_reservation_precedes_a_smaller_pr_turn() {
    let mut i = cross_scope_reservation_input();
    i.demand.push(Demand {
        class: Class::Medium,
        scope: Scope::Pr,
        count: 1,
    });
    aged(&mut i, Class::Medium, Scope::Pr, 1200);
    i.pr_turn = PrTurn {
        after_secs: Some(900),
        between: 1,
        main_grants_since_pr: [(Class::Medium, 1)].into(),
    };
    let a = allocate(&i);
    assert_eq!(
        count(&a, Class::Medium, Scope::Pr),
        0,
        "a smaller PR turn must preserve the waiting heavy PR's drain"
    );
    assert!(a.reserved_for.contains(&Reservation {
        drone_id: "b-pr".into(),
        class: Class::Heavy,
        scope: Scope::Pr,
    }));
    assert_within_budget(&i, &a);
}

#[test]
fn reservation_backfills_without_delaying_the_reserved_job() {
    let mut i = backfill_input();
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1);
    assert_eq!(count(&a, Class::Light, Scope::Pr), 6);
    assert_within_budget(&i, &a);
    // The original heavy finishes while every backfill keeps running.
    i.leases = a
        .grants
        .iter()
        .map(|g| lease(&g.drone_id, g.class, g.scope, LeaseState::Running))
        .collect();
    i.demand.retain(|d| d.class == Class::Heavy);
    let next = allocate(&i);
    assert_eq!(count(&next, Class::Heavy, Scope::Main), 1);
    assert_within_budget(&i, &next);
}

#[test]
fn reservation_backfill_preserves_cpu_and_lease_limits() {
    for (vcpu, cap, expected) in [
        (11, None, 6),
        (5, None, 1),
        (11, Some(2), 1),
        (11, Some(1), 0),
    ] {
        let mut i = backfill_input();
        i.drones[0].vcpu = vcpu;
        i.drones[0].max_leases = cap;
        let a = allocate(&i);
        assert_eq!(
            count(&a, Class::Light, Scope::Pr),
            expected,
            "vcpu={vcpu} cap={cap:?}"
        );
        assert_within_budget(&i, &a);
    }
}

#[test]
fn reservation_with_multiple_existing_leases_does_not_backfill() {
    let mut i = backfill_input();
    i.leases
        .push(lease("a", Class::Light, Scope::Main, LeaseState::Running));
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1);
    assert!(a.grants.is_empty());
}

#[test]
fn reservation_ties_break_by_drone_id() {
    let mut i = crowded();
    i.leases = vec![
        lease("b", Class::Medium, Scope::Pr, LeaseState::Running),
        lease("a", Class::Medium, Scope::Pr, LeaseState::Running),
    ];
    aged(&mut i, Class::Heavy, Scope::Pr, 300);
    assert_eq!(allocate(&i).reserved_for[0].drone_id, "a");
}

#[test]
fn young_demand_is_not_starving() {
    let mut i = crowded();
    aged(&mut i, Class::Heavy, Scope::Pr, 119);
    let a = allocate(&i);
    assert!(a.reserved_for.is_empty());
    assert!(a.grants.iter().any(|g| g.drone_id == "b"));
}

#[test]
fn guard_can_be_disabled() {
    let mut i = crowded();
    aged(&mut i, Class::Heavy, Scope::Pr, 9999);
    i.starvation_after_secs = None;
    assert!(allocate(&i).reserved_for.is_empty());
}

#[test]
fn starving_demand_that_fits_is_granted_first_without_reservation() {
    let mut i = input(
        &[
            (Class::Light, Scope::Main, 20),
            (Class::Heavy, Scope::Pr, 1),
        ],
        vec![host("a")],
    );
    aged(&mut i, Class::Heavy, Scope::Pr, 500);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 1);
    assert!(a.reserved_for.is_empty());
    assert_within_budget(&i, &a);
}

#[test]
fn drones_that_could_never_fit_are_not_reserved() {
    let mut small = host("small");
    small.mem_mib = 8 * 1024;
    let mut nodocker = host("nodocker");
    nodocker.docker = false;
    let mut i = input(&[(Class::Heavy, Scope::Main, 1)], vec![small, nodocker]);
    aged(&mut i, Class::Heavy, Scope::Main, 500);
    let a = allocate(&i);
    assert!(a.reserved_for.is_empty());
    assert!(a.grants.is_empty());
}

#[test]
fn starving_medium_also_reserves() {
    let mut h = host("a");
    h.mem_mib = 14 * 1024;
    let mut i = input(
        &[
            (Class::Medium, Scope::Main, 1),
            (Class::Light, Scope::Pr, 5),
        ],
        vec![h],
    );
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Running)];
    aged(&mut i, Class::Medium, Scope::Main, 200);
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1);
    assert!(
        a.grants.is_empty(),
        "nothing else may land on the reserved drone"
    );
}

#[test]
fn never_over_grants_across_a_demand_sweep() {
    let drones = vec![
        host("a"),
        DroneState {
            vcpu: 4,
            mem_mib: 8 * 1024,
            docker: false,
            max_leases: Some(2),
            ..host("b")
        },
        DroneState {
            vcpu: 8,
            mem_mib: 14 * 1024,
            ..host("c")
        },
    ];
    for lm in 0..3 {
        for mm in 0..3 {
            for hm in 0..3 {
                for lp in [0, 4] {
                    for hp in [0, 2] {
                        let mut i = input(
                            &[
                                (Class::Light, Scope::Main, lm),
                                (Class::Medium, Scope::Main, mm),
                                (Class::Heavy, Scope::Main, hm),
                                (Class::Light, Scope::Pr, lp),
                                (Class::Heavy, Scope::Pr, hp),
                            ],
                            drones.clone(),
                        );
                        i.warm_floors = default_warm_floors();
                        i.leases = vec![lease("c", Class::Light, Scope::Pr, LeaseState::Running)];
                        assert_within_budget(&i, &allocate(&i));
                    }
                }
            }
        }
    }
}

// ---- bids -----------------------------------------------------------

use crate::bid::DroneBid;

fn bid(class: Class, scope: Scope) -> DroneBid {
    DroneBid {
        class,
        scope,
        available_slots: 8,
        estimated_start_ms: 0,
        cache_affinity: 0,
        resource_pressure: 0,
        estimated_cost: 1000,
        confidence: 1000,
        expires_at: i64::MAX,
        min_pressure: 0,
    }
}

fn bidder(id: &str, b: DroneBid) -> DroneState {
    DroneState {
        bids: vec![b],
        ..host(id)
    }
}

fn only_drone(a: &Allocation) -> &str {
    assert_eq!(a.grants.len(), 1, "{a:?}");
    &a.grants[0].drone_id
}

#[test]
fn the_warmest_bid_wins_over_the_tightest_fit() {
    let mut cold = bid(Class::Light, Scope::Pr);
    cold.cache_affinity = 100;
    let mut warm = bid(Class::Light, Scope::Pr);
    warm.cache_affinity = 900;
    // "a" is the emptier host and would lose a pure tightest-fit contest
    // only if it were fuller; give "b" a lease so tightest-fit prefers b.
    let mut i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![bidder("a", warm), bidder("b", cold)],
    );
    i.leases = vec![lease("b", Class::Medium, Scope::Pr, LeaseState::Running)];
    let a = allocate(&i);
    assert_eq!(only_drone(&a), "a");
}

#[test]
fn loaded_slow_expensive_hosts_lose_and_ties_fall_back_to_fit_then_id() {
    let mut loaded = bid(Class::Light, Scope::Pr);
    loaded.resource_pressure = 800;
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            bidder("a", loaded),
            bidder("b", bid(Class::Light, Scope::Pr)),
        ],
    );
    assert_eq!(only_drone(&allocate(&i)), "b");

    // Equal bids: tightest fit (b has a lease), then id.
    let mut i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            bidder("a", bid(Class::Light, Scope::Pr)),
            bidder("b", bid(Class::Light, Scope::Pr)),
        ],
    );
    i.leases = vec![lease("b", Class::Light, Scope::Pr, LeaseState::Running)];
    assert_eq!(only_drone(&allocate(&i)), "b");
    i.leases.clear();
    assert_eq!(only_drone(&allocate(&i)), "a");
}

#[test]
fn a_bidding_drone_declines_keys_it_did_not_bid_on_and_exhausted_bids() {
    let i = input(
        &[(Class::Medium, Scope::Pr, 1)],
        vec![bidder("a", bid(Class::Light, Scope::Pr))],
    );
    assert!(allocate(&i).grants.is_empty());

    let mut one = bid(Class::Light, Scope::Pr);
    one.available_slots = 2;
    let i = input(&[(Class::Light, Scope::Pr, 5)], vec![bidder("a", one)]);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Light, Scope::Pr), 2);
    assert_eq!(a.unmet[0].count, 3);
}

#[test]
fn legacy_drones_without_bids_stay_eligible_with_a_neutral_score() {
    let mut bad = bid(Class::Light, Scope::Pr);
    bad.resource_pressure = 900;
    // The legacy drone ("a", no bids) beats a heavily loaded bidder.
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![host("a"), bidder("b", bad)],
    );
    assert_eq!(only_drone(&allocate(&i)), "a");
}

#[test]
fn response_thresholds_gate_participation_on_demand_pressure() {
    let mut shy = bid(Class::Light, Scope::Pr);
    shy.min_pressure = 600;
    // One queued job against eight idle slots: low pressure, shy host out.
    let i = input(&[(Class::Light, Scope::Pr, 1)], vec![bidder("a", shy)]);
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert!(
        a.pressure
            .iter()
            .any(|p| p.class == Class::Light && p.pressure < 600)
    );

    // Many queued jobs against the same room: pressure crosses the
    // threshold and the shy host joins.
    let i = input(&[(Class::Light, Scope::Pr, 30)], vec![bidder("a", shy)]);
    let a = allocate(&i);
    assert!(!a.grants.is_empty());
    assert_eq!(
        a.pressure
            .iter()
            .find(|p| p.class == Class::Light)
            .map(|p| p.pressure),
        Some(1000)
    );
}

#[test]
fn starving_demand_overrides_every_threshold() {
    let mut shy = bid(Class::Light, Scope::Pr);
    shy.min_pressure = 1000;
    let mut i = input(&[(Class::Light, Scope::Pr, 1)], vec![bidder("a", shy)]);
    assert!(allocate(&i).grants.is_empty());
    aged(&mut i, Class::Light, Scope::Pr, 500);
    assert_eq!(only_drone(&allocate(&i)), "a");
}

#[test]
fn a_warm_floor_is_placed_only_on_always_willing_hosts() {
    let mut shy = bid(Class::Medium, Scope::Main);
    shy.min_pressure = 200;
    let mut i = input(&[], vec![bidder("a", shy)]);
    i.warm_floors = default_warm_floors();
    assert!(allocate(&i).grants.is_empty());
    let eager = bid(Class::Medium, Scope::Main);
    i.drones = vec![bidder("b", eager)];
    assert_eq!(only_drone(&allocate(&i)), "b");
}

#[test]
fn bid_scoring_is_deterministic_and_never_over_grants() {
    let mut drones = Vec::new();
    for (n, id) in ["a", "b", "c", "d"].into_iter().enumerate() {
        let mut b = bid(Class::Light, Scope::Pr);
        b.cache_affinity = u16::try_from(n * 250).unwrap();
        b.available_slots = 3;
        drones.push(bidder(id, b));
    }
    let i = input(&[(Class::Light, Scope::Pr, 9)], drones);
    let first = allocate(&i);
    assert_eq!(first, allocate(&i));
    assert_within_budget(&i, &first);
    assert_eq!(count(&first, Class::Light, Scope::Pr), 9);
    // The warmest host fills its three slots first.
    assert_eq!(first.grants.iter().filter(|g| g.drone_id == "d").count(), 3);
}

// ---- learned profiles -------------------------------------------------

fn profiled(id: &str, class: Class, speed: u32, conf: u32, rel: u32) -> DroneState {
    DroneState {
        profiles: vec![ProfileScore {
            class,
            speed_permille: speed,
            speed_confidence_permille: conf,
            reliability_permille: rel,
        }],
        ..host(id)
    }
}

#[test]
fn a_proven_faster_host_wins_ties_that_would_go_to_the_lower_id() {
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            profiled("a", Class::Light, 1000, 0, 1000),
            profiled("b", Class::Light, 1600, 1000, 1000),
        ],
    );
    assert_eq!(only_drone(&allocate(&i)), "b");
}

#[test]
fn unreliable_hosts_lose_and_unproven_profiles_change_nothing() {
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            profiled("a", Class::Light, 1000, 1000, 700),
            profiled("b", Class::Light, 1000, 1000, 1000),
        ],
    );
    assert_eq!(only_drone(&allocate(&i)), "b");
    // Speed with no confidence is ignored: the id tie-break decides.
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            profiled("a", Class::Light, 1000, 0, 1000),
            profiled("b", Class::Light, 2000, 0, 1000),
        ],
    );
    assert_eq!(only_drone(&allocate(&i)), "a");
}

#[test]
fn profiles_are_per_class_and_stack_with_bids() {
    // The profile for medium does not help a light placement.
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![
            profiled("a", Class::Light, 1000, 0, 1000),
            profiled("b", Class::Medium, 2000, 1000, 1000),
        ],
    );
    assert_eq!(only_drone(&allocate(&i)), "a");
    // A bidding drone's score includes its profile.
    let mut warm = bid(Class::Light, Scope::Pr);
    warm.cache_affinity = 100;
    let fast = DroneState {
        bids: vec![bid(Class::Light, Scope::Pr)],
        ..profiled("b", Class::Light, 2000, 1000, 1000)
    };
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![bidder("a", warm), fast],
    );
    // a: 3*100 = 300; b: 1000 from the profile.
    assert_eq!(only_drone(&allocate(&i)), "b");
    assert_eq!(allocate(&i), allocate(&i));
}

/// A big, fast, idle cloud drone, as the 52 vCPU burst VMs look on 11/07.
fn burst(id: &str, class: Class, cost: u32) -> DroneState {
    DroneState {
        vcpu: 52,
        mem_mib: 100 * 1024,
        cost_permille: cost,
        ..profiled(id, class, 1600, 1000, 1000)
    }
}

#[test]
fn without_a_cost_a_faster_burst_drone_takes_work_from_an_idle_owned_host() {
    // The behaviour seen live on 11/07: no drone bids, so nothing prices
    // the burst drone and its learned speed wins every grant.
    for class in Class::ALL {
        let i = input(
            &[(class, Scope::Main, 1)],
            vec![
                profiled("build-heavy-1", class, 730, 1000, 1000),
                burst("gcp-burst-a", class, OWNED_COST_PERMILLE),
            ],
        );
        assert_eq!(only_drone(&allocate(&i)), "gcp-burst-a", "{class}");
    }
}

#[test]
fn a_costed_burst_drone_gets_only_what_owned_hosts_have_no_room_for() {
    for class in Class::ALL {
        let owned = profiled("build-heavy-1", class, 500, 1000, 1000);
        let slots = max_slots(&owned, class, Classes::default().spec(class));
        let i = input(
            &[(class, Scope::Main, slots + 2)],
            vec![owned, burst("gcp-burst-a", class, 5000)],
        );
        let a = allocate(&i);
        let on = |d: &str| a.grants.iter().filter(|g| g.drone_id == d).count();
        assert_eq!(on("build-heavy-1"), slots as usize, "{class}");
        assert_eq!(on("gcp-burst-a"), 2, "{class}");
        // The owned host's grants come first.
        assert!(
            a.grants[..slots as usize]
                .iter()
                .all(|g| g.drone_id == "build-heavy-1"),
            "{class}"
        );
        let d = &a.decisions[0];
        let c = |id: &str| d.candidates.iter().find(|c| c.drone_id == id).unwrap();
        assert_eq!(c("build-heavy-1").cost_score, 0);
        assert_eq!(c("gcp-burst-a").cost_score, -4000);
    }
}

#[test]
fn cost_never_overrides_eligibility() {
    // A draining owned host, or one the trust or admission rules exclude,
    // still declines: the cost only reorders eligible drones.
    let draining = DroneState {
        accepting: false,
        ..host("owned")
    };
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![draining, burst("gcp-burst-a", Class::Light, 5000)],
    );
    assert_eq!(only_drone(&allocate(&i)), "gcp-burst-a");
    let deploy_only = DroneState {
        trust: Trust::DeployOnly,
        ..host("owned")
    };
    let i = input(
        &[(Class::Light, Scope::Pr, 1)],
        vec![deploy_only, burst("gcp-burst-a", Class::Light, 5000)],
    );
    assert_eq!(only_drone(&allocate(&i)), "gcp-burst-a");
}

#[test]
fn each_decision_names_the_term_that_separated_winner_from_runner_up() {
    let reason = |drones: Vec<DroneState>, leases: Vec<ActiveLease>| {
        let mut i = input(&[(Class::Medium, Scope::Main, 1)], drones);
        i.leases = leases;
        let a = allocate(&i);
        (a.grants[0].drone_id.clone(), a.decisions[0].reason)
    };
    let r = |id: &str, why| (id.to_owned(), Some(why));
    assert_eq!(
        reason(vec![host("a")], vec![]),
        r("a", PlacementReason::OnlyEligible)
    );
    assert_eq!(
        reason(
            vec![
                burst("a-burst", Class::Medium, 5000),
                profiled("owned", Class::Medium, 700, 1000, 1000)
            ],
            vec![]
        ),
        r("owned", PlacementReason::Cost)
    );
    assert_eq!(
        reason(
            vec![
                profiled("a", Class::Medium, 800, 1000, 1000),
                profiled("b", Class::Medium, 1400, 1000, 1000)
            ],
            vec![]
        ),
        r("b", PlacementReason::Profile)
    );
    let loaded = DroneState {
        cpu_psi_pm: Some(300),
        ..host("a")
    };
    assert_eq!(
        reason(vec![loaded, host("b")], vec![]),
        r("b", PlacementReason::Host)
    );
    let mut warm = bid(Class::Medium, Scope::Main);
    warm.cache_affinity = 900;
    assert_eq!(
        reason(
            vec![
                bidder("a", bid(Class::Medium, Scope::Main)),
                bidder("b", warm)
            ],
            vec![]
        ),
        r("b", PlacementReason::Bid)
    );
    assert_eq!(
        reason(vec![host("a"), host("b")], vec![]),
        r("a", PlacementReason::Name)
    );
    // Equal scores with a light lease on b: b fits tighter. Light work
    // has no idle term, so the lease leaves the scores equal.
    let mut i = input(
        &[(Class::Light, Scope::Main, 1)],
        vec![host("a"), host("b")],
    );
    i.leases = vec![lease("b", Class::Light, Scope::Pr, LeaseState::Running)];
    let a = allocate(&i);
    assert_eq!(
        (a.grants[0].drone_id.as_str(), a.decisions[0].reason),
        ("b", Some(PlacementReason::TightestFit))
    );
    // Nothing eligible: no winner and no reason.
    let i = input(
        &[(Class::Medium, Scope::Main, 1)],
        vec![DroneState {
            accepting: false,
            ..host("a")
        }],
    );
    let a = allocate(&i);
    assert_eq!(
        (a.decisions[0].winner.as_deref(), a.decisions[0].reason),
        (None, None)
    );
}

#[test]
fn cost_term_is_zero_for_owned_and_clamped_for_hostile_values() {
    let w = ScoreWeights::default();
    assert_eq!(cost_term(&host("a"), &w), 0);
    let priced = |cost| DroneState {
        cost_permille: cost,
        ..host("a")
    };
    assert_eq!(cost_term(&priced(5000), &w), -4000);
    assert_eq!(cost_term(&priced(u32::MAX), &w), -99_000);
    // Cheaper than owned is not offered by the config, but scores higher.
    assert_eq!(cost_term(&priced(0), &w), 1000);
}

fn deploy_host(id: &str) -> DroneState {
    DroneState {
        trust: Trust::Deploy,
        ..host(id)
    }
}

#[test]
fn deploy_demand_lands_only_on_deploy_drones_with_only_the_deploy_label() {
    let a = allocate(&input(
        &[(Class::Medium, Scope::Deploy, 2)],
        vec![host("shared"), deploy_host("dep")],
    ));
    assert_eq!(count(&a, Class::Medium, Scope::Deploy), 2);
    assert!(a.grants.iter().all(|g| g.drone_id == "dep"));
    assert!(
        a.grants
            .iter()
            .all(|g| g.labels == ["borg-ci-medium-deploy"])
    );

    let a = allocate(&input(
        &[(Class::Medium, Scope::Deploy, 1)],
        vec![host("shared")],
    ));
    assert!(a.grants.is_empty());
    assert_eq!(a.unmet.len(), 1);
    assert_eq!(a.unmet[0].scope, Scope::Deploy);
}

#[test]
fn pr_demand_never_lands_on_deploy_drones_but_main_may() {
    let a = allocate(&input(
        &[(Class::Light, Scope::Pr, 3), (Class::Light, Scope::Main, 1)],
        vec![deploy_host("dep")],
    ));
    assert_eq!(count(&a, Class::Light, Scope::Pr), 0);
    assert_eq!(count(&a, Class::Light, Scope::Main), 1);
    assert_eq!(a.unmet[0].scope, Scope::Pr);
}

#[test]
fn deploy_is_placed_before_main_and_pr_under_contention() {
    let mut d = deploy_host("dep");
    d.max_leases = Some(1);
    let a = allocate(&input(
        &[
            (Class::Light, Scope::Pr, 1),
            (Class::Light, Scope::Main, 1),
            (Class::Light, Scope::Deploy, 1),
        ],
        vec![d],
    ));
    assert_eq!(a.grants.len(), 1);
    assert_eq!(a.grants[0].scope, Scope::Deploy);
}

#[test]
fn starved_deploy_demand_reserves_only_a_deploy_drone() {
    let mut i = input(
        &[(Class::Heavy, Scope::Deploy, 1)],
        vec![host("shared"), deploy_host("dep")],
    );
    i.starvation_after_secs = Some(10);
    i.queue_ages = vec![QueueAge {
        class: Class::Heavy,
        scope: Scope::Deploy,
        oldest_age_secs: 60,
    }];
    i.leases = vec![
        lease("dep", Class::Heavy, Scope::Main, LeaseState::Running),
        lease("dep", Class::Light, Scope::Main, LeaseState::Running),
    ];
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert_eq!(a.reserved_for.len(), 1);
    assert_eq!(a.reserved_for[0].drone_id, "dep");
}

#[test]
fn pending_absorption_respects_trust_scopes() {
    // A pending PR runner (bare label) absorbs main demand, never deploy.
    let mut i = input(&[(Class::Light, Scope::Main, 1)], vec![host("a")]);
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Pending)];
    assert!(allocate(&i).grants.is_empty());

    let mut i = input(
        &[(Class::Light, Scope::Deploy, 1)],
        vec![host("a"), deploy_host("dep")],
    );
    i.leases = vec![lease("a", Class::Light, Scope::Pr, LeaseState::Pending)];
    assert_eq!(count(&allocate(&i), Class::Light, Scope::Deploy), 1);
    i.leases = vec![lease(
        "dep",
        Class::Light,
        Scope::Deploy,
        LeaseState::Pending,
    )];
    assert!(allocate(&i).grants.is_empty());

    // A pending deploy runner carries only the deploy label: main demand
    // still needs its own runner.
    let mut i = input(&[(Class::Light, Scope::Main, 1)], vec![deploy_host("dep")]);
    i.leases = vec![lease(
        "dep",
        Class::Light,
        Scope::Deploy,
        LeaseState::Pending,
    )];
    assert_eq!(count(&allocate(&i), Class::Light, Scope::Main), 1);
}

#[test]
fn warm_floors_may_name_the_deploy_scope() {
    let mut i = input(&[], vec![deploy_host("dep")]);
    i.warm_floors = vec![WarmFloor {
        class: Class::Light,
        scope: Scope::Deploy,
        count: 2,
    }];
    assert_eq!(count(&allocate(&i), Class::Light, Scope::Deploy), 2);
}

fn deploy_only_host(id: &str) -> DroneState {
    DroneState {
        trust: Trust::DeployOnly,
        ..host(id)
    }
}

#[test]
fn deploy_only_drones_take_deploy_demand_and_nothing_else() {
    let a = allocate(&input(
        &[
            (Class::Medium, Scope::Main, 1),
            (Class::Medium, Scope::Pr, 1),
        ],
        vec![deploy_only_host("only")],
    ));
    assert!(a.grants.is_empty(), "{:?}", a.grants);
    assert_eq!(a.unmet.len(), 2);
    let a = allocate(&input(
        &[(Class::Medium, Scope::Deploy, 1)],
        vec![deploy_only_host("only")],
    ));
    assert_eq!(count(&a, Class::Medium, Scope::Deploy), 1);
    assert_eq!(a.grants[0].drone_id, "only");
}

#[test]
fn a_standby_holds_capacity_and_counts_as_pending_deploy_capacity() {
    // No queued deploy demand: the standby keeps the deploy floor met and
    // nothing is promoted or minted.
    let mut i = input(&[], vec![deploy_only_host("dep")]);
    i.warm_floors = vec![WarmFloor {
        class: Class::Medium,
        scope: Scope::Deploy,
        count: 1,
    }];
    i.leases = vec![lease(
        "dep",
        Class::Medium,
        Scope::Deploy,
        LeaseState::Standby,
    )];
    let a = allocate(&i);
    assert!(a.grants.is_empty() && a.promote.is_empty());
    // It also takes room: a 1-lease cap is full.
    let mut capped = deploy_only_host("dep");
    capped.max_leases = Some(1);
    let mut i = input(&[(Class::Light, Scope::Deploy, 1)], vec![capped]);
    i.leases = vec![lease(
        "dep",
        Class::Medium,
        Scope::Deploy,
        LeaseState::Standby,
    )];
    assert!(allocate(&i).grants.is_empty());
}

#[test]
fn deploy_demand_with_a_standby_promotes_it_instead_of_minting() {
    let mut i = input(
        &[(Class::Medium, Scope::Deploy, 1)],
        vec![deploy_only_host("dep")],
    );
    i.leases = vec![lease(
        "dep",
        Class::Medium,
        Scope::Deploy,
        LeaseState::Standby,
    )];
    let a = allocate(&i);
    assert!(a.grants.is_empty(), "{:?}", a.grants);
    assert!(a.unmet.is_empty());
    assert_eq!(
        a.promote,
        vec![Promotion {
            class: Class::Medium,
            count: 1
        }]
    );
    // Two queued jobs, one standby: one promotion, one mint.
    let mut i = input(
        &[(Class::Medium, Scope::Deploy, 2)],
        vec![deploy_only_host("dep")],
    );
    i.leases = vec![lease(
        "dep",
        Class::Medium,
        Scope::Deploy,
        LeaseState::Standby,
    )];
    let a = allocate(&i);
    assert_eq!(a.promote.len(), 1);
    assert_eq!(count(&a, Class::Medium, Scope::Deploy), 1);
    // A pending deploy runner already covers the job: no promotion.
    let mut i = input(
        &[(Class::Medium, Scope::Deploy, 1)],
        vec![deploy_only_host("dep")],
    );
    i.leases = vec![
        lease("dep", Class::Medium, Scope::Deploy, LeaseState::Standby),
        lease("dep", Class::Medium, Scope::Deploy, LeaseState::Pending),
    ];
    let a = allocate(&i);
    assert!(a.grants.is_empty() && a.promote.is_empty());
}

fn pr_turn(i: &mut AllocatorInput, class: Class) {
    i.queue_ages.retain(|q| q.scope != Scope::Pr);
    i.queue_ages.push(QueueAge {
        class,
        scope: Scope::Pr,
        oldest_age_secs: 1000,
    });
    i.pr_turn = PrTurn {
        after_secs: Some(900),
        between: 1,
        main_grants_since_pr: [(class, 1)].into(),
    };
}

/// Heavy grant scopes in the order the pass placed them.
fn heavy_order(a: &Allocation) -> Vec<Scope> {
    a.grants
        .iter()
        .filter(|g| g.class == Class::Heavy)
        .map(|g| g.scope)
        .collect()
}

#[test]
fn pr_turns_alternate_grant_by_grant_when_several_slots_free_at_once() {
    let mut i = input(
        &[(Class::Heavy, Scope::Main, 9), (Class::Heavy, Scope::Pr, 9)],
        ["a", "b", "c", "d"].map(host).into(),
    );
    pr_turn(&mut i, Class::Heavy);
    // Due a turn, one main grant between: four freed slots split two and two.
    let a = allocate(&i);
    assert_eq!(
        heavy_order(&a),
        [Scope::Pr, Scope::Main, Scope::Pr, Scope::Main]
    );
    assert_within_budget(&i, &a);
    // The same when main is starving too and placed in the aged pass.
    let mut starving = i.clone();
    starving.queue_ages.push(QueueAge {
        class: Class::Heavy,
        scope: Scope::Main,
        oldest_age_secs: 1000,
    });
    starving.starvation_after_secs = Some(120);
    assert_eq!(
        heavy_order(&allocate(&starving)),
        [Scope::Pr, Scope::Main, Scope::Pr, Scope::Main]
    );
    // Not yet due: main's run counts on from the earlier passes.
    i.pr_turn.main_grants_since_pr.insert(Class::Heavy, 0);
    assert_eq!(
        heavy_order(&allocate(&i)),
        [Scope::Main, Scope::Pr, Scope::Main, Scope::Pr]
    );
    // Two main grants between, one already taken.
    i.pr_turn.between = 2;
    i.pr_turn.main_grants_since_pr.insert(Class::Heavy, 1);
    assert_eq!(
        heavy_order(&allocate(&i)),
        [Scope::Main, Scope::Pr, Scope::Main, Scope::Main]
    );
    // Pull-request demand runs out: main takes the rest.
    i.demand.retain(|d| d.scope != Scope::Pr);
    i.demand.push(Demand {
        class: Class::Heavy,
        scope: Scope::Pr,
        count: 1,
    });
    i.pr_turn.between = 1;
    assert_eq!(
        heavy_order(&allocate(&i)),
        [Scope::Pr, Scope::Main, Scope::Main, Scope::Main]
    );
}

#[test]
fn pr_turn_gives_starving_pr_demand_one_grant_ahead_of_main() {
    let mut i = input(
        &[(Class::Heavy, Scope::Main, 3), (Class::Heavy, Scope::Pr, 3)],
        vec![host("a")],
    );
    pr_turn(&mut i, Class::Heavy);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 1);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    assert_within_budget(&i, &a);
    // Room for two: the turn is one grant, main takes the rest.
    i.drones.push(host("b"));
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 1);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    assert_within_budget(&i, &a);
}

#[test]
fn pr_turn_needs_the_class_listed_and_its_demand_aged() {
    let mut i = input(
        &[(Class::Heavy, Scope::Main, 3), (Class::Heavy, Scope::Pr, 3)],
        vec![host("a")],
    );
    pr_turn(&mut i, Class::Medium);
    assert_eq!(count(&allocate(&i), Class::Heavy, Scope::Main), 1);
    pr_turn(&mut i, Class::Heavy);
    i.queue_ages
        .iter_mut()
        .for_each(|q| q.oldest_age_secs = 100);
    assert_eq!(count(&allocate(&i), Class::Heavy, Scope::Main), 1);
    i.queue_ages
        .iter_mut()
        .for_each(|q| q.oldest_age_secs = 5000);
    i.pr_turn.after_secs = None;
    assert_eq!(count(&allocate(&i), Class::Heavy, Scope::Main), 1);
}

#[test]
fn pr_turn_obeys_admission_and_the_scope_filter() {
    let mut i = input(
        &[(Class::Heavy, Scope::Main, 1), (Class::Heavy, Scope::Pr, 1)],
        vec![host("a")],
    );
    pr_turn(&mut i, Class::Heavy);
    i.drones[0].cpu_psi_pm = Some(400);
    i.admission = Some(AdmissionThresholds {
        psi_soft_pm: 300,
        psi_light_only_pm: 500,
        psi_hard_pm: 600,
        mem_psi_light_only_pm: 100,
        mem_psi_hard_pm: 250,
        hysteresis_pm: 200,
    });
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 0);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    i.admission = None;
    i.drones[0].cpu_psi_pm = None;
    let a = allocate_scope(&i, Scope::Main);
    assert_eq!(count(&a, Class::Heavy, Scope::Pr), 0);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
}

fn thresholds() -> AdmissionThresholds {
    AdmissionThresholds {
        psi_soft_pm: 300,
        psi_light_only_pm: 500,
        psi_hard_pm: 600,
        mem_psi_light_only_pm: 100,
        mem_psi_hard_pm: 250,
        hysteresis_pm: 200,
    }
}

#[test]
fn admission_tightens_at_once_and_relaxes_only_past_the_hysteresis_margin() {
    let t = Some(thresholds());
    let settle = |cpu, prev| AdmissionState::settle(Some(cpu), None, prev, t);
    // Rising pressure takes effect on the first pass.
    assert_eq!(
        settle(500, Some(AdmissionState::Open)),
        AdmissionState::LightOnly
    );
    // Just under light-only (500) but above 80% of it (400): stays light-only.
    assert_eq!(
        settle(450, Some(AdmissionState::LightOnly)),
        AdmissionState::LightOnly
    );
    // Under 400 it relaxes one step: still over 80% of soft (240).
    assert_eq!(
        settle(390, Some(AdmissionState::LightOnly)),
        AdmissionState::PrBlocked
    );
    assert_eq!(
        settle(230, Some(AdmissionState::PrBlocked)),
        AdmissionState::Open
    );
    // Without a previous state there is nothing to hold.
    assert_eq!(settle(450, None), AdmissionState::PrBlocked);
    // Admission off: always open.
    assert_eq!(
        AdmissionState::settle(Some(900), Some(900), Some(AdmissionState::Closed), None),
        AdmissionState::Open
    );
}

#[test]
fn memory_pressure_sheds_heavy_work_then_closes_the_drone() {
    let t = Some(thresholds());
    let mem = |p| AdmissionState::settle(Some(0), Some(p), None, t);
    assert_eq!(mem(99), AdmissionState::Open);
    assert_eq!(mem(100), AdmissionState::LightOnly);
    assert_eq!(mem(250), AdmissionState::Closed);
    // The stricter of CPU and memory wins.
    assert_eq!(
        AdmissionState::settle(Some(300), Some(120), None, t),
        AdmissionState::LightOnly
    );

    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 1),
            (Class::Light, Scope::Main, 1),
        ],
        vec![host("a")],
    );
    i.admission = t;
    i.drones[0].live.mem_psi_pm = Some(150);
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    assert_eq!(count(&a, Class::Light, Scope::Main), 1);
    assert_eq!(a.admission[0].mem_psi_pm, Some(150));
}

#[test]
fn memory_pressure_with_a_quarter_free_does_not_close_the_drone() {
    // gcp-burst-q1c8af7f, 2026-11-27 07:03Z: three leases, 59 GiB of 104 GiB
    // free, memory some 678 permille from jobs at their own lease limits.
    let t = Some(thresholds());
    let mut d = host("burst");
    d.mem_mib = 104 * 1024;
    d.live.mem_psi_pm = Some(678);
    d.live.mem_used_mib = Some(45 * 1024);
    assert_eq!(d.admission(t), AdmissionState::Open);
    // Under a quarter free, the pressure is the host's own.
    d.live.mem_used_mib = Some(80 * 1024);
    assert_eq!(d.admission(t), AdmissionState::Closed);
    // Unmeasured use: the pressure counts, as before.
    d.live.mem_used_mib = None;
    assert_eq!(d.admission(t), AdmissionState::Closed);
    // A shared node that is short counts even when the drone itself is not.
    let mut n = on_node("lxc", 8 * 1024);
    n.live.mem_psi_pm = Some(678);
    assert_eq!(n.admission(t), AdmissionState::Closed);
}

/// The class sizes the live queen runs (`config/borg/queen.json`): light
/// 2 GiB, medium 8 GiB, heavy 14 GiB.
fn queen_classes() -> Classes {
    let spec = |mem_mib, vcpu, docker| ClassSpec {
        mem_mib,
        vcpu,
        docker,
    };
    Classes {
        light: spec(2048, 1, false),
        medium: spec(8192, 2, true),
        heavy: spec(14336, 4, true),
        ..Classes::default()
    }
}

fn queen_input(demand: &[(Class, Scope, u32)], drones: Vec<DroneState>) -> AllocatorInput {
    AllocatorInput {
        classes: queen_classes(),
        ..input(demand, drones)
    }
}

#[test]
fn memory_in_use_beyond_commitments_shrinks_the_room() {
    // 28 GiB budget, nothing leased, but 16 GiB already in use: no heavy
    // (14 GiB) fits in the 12 GiB really free, a medium does.
    let mut busy = host("a");
    busy.live.mem_used_mib = Some(16 * 1024);
    let a = allocate(&queen_input(
        &[
            (Class::Heavy, Scope::Main, 1),
            (Class::Medium, Scope::Main, 1),
        ],
        vec![busy.clone()],
    ));
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 1);
    let heavy = a
        .decisions
        .iter()
        .find(|d| d.class == Class::Heavy)
        .expect("a heavy decision");
    assert!(
        heavy.candidates[0]
            .rejection_reasons
            .contains(&Rejection::Memory)
    );

    // A running heavy lease using less than its class is still charged its
    // class: the room is the budget less 14 GiB, as without live facts.
    let mut i = queen_input(&[(Class::Medium, Scope::Main, 2)], vec![host("a")]);
    i.drones[0].live.mem_used_mib = Some(3 * 1024);
    i.leases = vec![lease("a", Class::Heavy, Scope::Main, LeaseState::Running)];
    assert_eq!(count(&allocate(&i), Class::Medium, Scope::Main), 1);
}

fn on_node(id: &str, available_mib: u64) -> DroneState {
    let mut d = host(id);
    d.live.mem_used_mib = Some(0);
    d.live.host = Some(HostMemory {
        key: "node-1".into(),
        available_mib,
        reserve_mib: 4096,
    });
    d
}

#[test]
fn drones_on_one_node_share_its_free_memory() {
    // Two 28 GiB containers on a node with 20 GiB available and a 4 GiB
    // reserve: 16 GiB to share, so one heavy job, not two.
    let a = allocate(&queen_input(
        &[(Class::Heavy, Scope::Main, 2)],
        vec![on_node("a", 20 * 1024), on_node("b", 20 * 1024)],
    ));
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 1);
    let second = a
        .decisions
        .iter()
        .filter(|d| d.class == Class::Heavy)
        .nth(1)
        .expect("a second heavy decision");
    assert!(second.candidates.iter().all(|c| {
        c.rejection_reasons.contains(&Rejection::HostMemory) && c.room.mem_mib == 2 * 1024
    }));

    // The lowest reading of the node wins.
    let a = allocate(&queen_input(
        &[(Class::Heavy, Scope::Main, 1)],
        vec![on_node("a", 30 * 1024), on_node("b", 17 * 1024)],
    ));
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);

    // A heavy lease on "a" that uses 2 GiB so far may still grow by 12 GiB;
    // that growth is owed first: 28 - 4 reserve - 12 leaves 12 GiB, too
    // little for another heavy job on "b".
    let mut i = queen_input(
        &[(Class::Heavy, Scope::Main, 1)],
        vec![on_node("a", 28 * 1024), on_node("b", 28 * 1024)],
    );
    i.drones[0].live.mem_used_mib = Some(2 * 1024);
    i.leases = vec![lease("a", Class::Heavy, Scope::Main, LeaseState::Running)];
    assert_eq!(count(&allocate(&i), Class::Heavy, Scope::Main), 0);
    // Different nodes do not share.
    i.drones[1].live.host = Some(HostMemory {
        key: "node-2".into(),
        available_mib: 30 * 1024,
        reserve_mib: 4096,
    });
    assert_eq!(count(&allocate(&i), Class::Heavy, Scope::Main), 1);
}

#[test]
fn shared_node_memory_bounds_idle_slots() {
    let idle = idle_after(
        &[on_node("a", 20 * 1024), on_node("b", 20 * 1024)],
        &[],
        (&queen_classes(), &MintMem::new()),
        None,
    );
    let heavy = idle
        .iter()
        .find(|c| c.class == Class::Heavy)
        .expect("heavy idle");
    // Each drone alone has room for 2, but their node's 16 GiB holds 1.
    // Burst demand and the starvation alarm read this figure.
    assert_eq!(heavy.idle_slots, 1);
}

/// 2026-11-14: medium-deploy jobs queued for 8 h while platform-api publishes
/// kept heavy-deploy demand queued. Room that frees on a deploy drone goes to
/// the aged class whose oldest job waited longest, so the medium job gets it;
/// heavy keeps first claim when its job is the older one
/// (docs/formal/deploy_placement).
#[test]
fn the_longest_waiting_aged_deploy_class_takes_the_room_that_frees() {
    let deploy = |id: &str| DroneState {
        trust: Trust::Deploy,
        ..host(id)
    };
    let setup = |heavy_age: u64, medium_age: u64| {
        let mut i = input(
            &[
                (Class::Heavy, Scope::Deploy, 20),
                (Class::Medium, Scope::Deploy, 6),
            ],
            vec![deploy("deploy-1"), deploy("deploy-2")],
        );
        // deploy-1 still builds; deploy-2's heavy lease just ended.
        i.leases = vec![lease(
            "deploy-1",
            Class::Heavy,
            Scope::Deploy,
            LeaseState::Running,
        )];
        aged(&mut i, Class::Heavy, Scope::Deploy, heavy_age);
        aged(&mut i, Class::Medium, Scope::Deploy, medium_age);
        i
    };

    let starving_medium = setup(7_200, 29_820);
    let a = allocate(&starving_medium);
    assert!(count(&a, Class::Medium, Scope::Deploy) >= 1, "{a:?}");
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 0, "{a:?}");
    assert_within_budget(&starving_medium, &a);

    let older_heavy = setup(29_820, 7_200);
    let a = allocate(&older_heavy);
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 1, "{a:?}");
    assert_eq!(count(&a, Class::Medium, Scope::Deploy), 0, "{a:?}");

    // Equal ages keep larger first.
    let tie = setup(7_200, 7_200);
    assert_eq!(count(&allocate(&tie), Class::Heavy, Scope::Deploy), 1);
}

#[test]
fn an_idle_host_short_of_room_for_other_reasons_is_not_held() {
    // 2026-11-16: wsl-desktop had no leases, but memory used outside borg left
    // it 12 GiB of its 15 GiB budget. Aged heavy demand held it empty for
    // hours, so medium main work that fit never ran there.
    let mut idle = DroneState {
        mem_mib: 15 * 1024,
        vcpu: 14,
        ..host("wsl")
    };
    idle.live.mem_used_mib = Some(3 * 1024);
    let mut i = input(
        &[
            (Class::Heavy, Scope::Main, 3),
            (Class::Medium, Scope::Main, 3),
        ],
        vec![idle],
    );
    aged(&mut i, Class::Heavy, Scope::Main, 3600);
    aged(&mut i, Class::Medium, Scope::Main, 3600);
    let a = allocate(&i);
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 1, "{:?}", a.grants);

    // With a lease of its own to drain, the same host is still held.
    i.leases = vec![lease("wsl", Class::Light, Scope::Main, LeaseState::Running)];
    let a = allocate(&i);
    assert_eq!(a.reserved_for.len(), 1, "{:?}", a.reserved_for);
}

#[test]
fn pr_only_drone_takes_pull_request_demand_and_nothing_else() {
    let pr_only = DroneState {
        trust: Trust::PrOnly,
        ..host("pr-1")
    };
    // Aged main, merge-group and deploy demand never lands on it, nor holds it
    // in a starvation reservation, even with no other drone.
    let mut i = input(
        &[
            (Class::Heavy, Scope::Deploy, 3),
            (Class::Heavy, Scope::Main, 3),
            (Class::Medium, Scope::Main, 3),
        ],
        vec![pr_only.clone()],
    );
    i.starvation_after_secs = Some(60);
    i.queue_ages = [
        (Class::Heavy, Scope::Deploy),
        (Class::Heavy, Scope::Main),
        (Class::Medium, Scope::Main),
    ]
    .into_iter()
    .map(|(class, scope)| QueueAge {
        class,
        scope,
        oldest_age_secs: 3600,
    })
    .collect();
    let a = allocate(&i);
    assert!(a.grants.is_empty(), "{:?}", a.grants);
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);

    // With pull-request demand queued behind the same main backlog, the
    // pr-only drone runs the pull-request jobs; main stays unmet.
    i.demand.push(Demand {
        class: Class::Heavy,
        scope: Scope::Pr,
        count: 1,
    });
    let a = allocate(&i);
    assert_eq!(a.grants.len(), 1, "{:?}", a.grants);
    let g = &a.grants[0];
    assert_eq!(
        (g.drone_id.as_str(), g.class, g.scope),
        ("pr-1", Class::Heavy, Scope::Pr)
    );
    // Only the -pr label: GitHub cannot hand this runner a main job.
    assert_eq!(g.labels, ["borg-ci-heavy-pr"]);
}

#[test]
fn shared_pull_request_runner_keeps_both_labels() {
    let a = allocate(&input(&[(Class::Light, Scope::Pr, 1)], vec![host("a")]));
    assert_eq!(a.grants[0].labels, ["borg-ci-light", "borg-ci-light-pr"]);
}

/// The classes `config/borg/queen.json` sets.
fn live_classes() -> Classes {
    let spec = |mem_mib, vcpu, docker| ClassSpec {
        mem_mib,
        vcpu,
        docker,
    };
    Classes {
        light: spec(2048, 1, false),
        medium: spec(8192, 2, true),
        heavy: spec(20480, 4, true),
        ..Classes::default()
    }
}

fn sized(id: &str, vcpu: u32, mem_mib: u64, psi: u16) -> DroneState {
    DroneState {
        vcpu,
        mem_mib,
        cpu_psi_pm: Some(psi),
        ..host(id)
    }
}

/// The shared fleet at 2026-11-20 03:35Z: borg-main-1 is the only drone
/// with room for more than one heavy lease; the rest are small, or run their
/// own heavy lease already (gha-heavy-pve50-1), or never take heavy
/// (wsl-desktop takes light and medium only).
fn fleet_0335() -> Vec<DroneState> {
    let mut wsl = sized("wsl-desktop", 14, 48174, 49);
    wsl.blocked_classes = vec![Class::Heavy];
    vec![
        sized("borg-main-1", 32, 120_832, 0),
        sized("build-medium-1", 8, 12288, 126),
        sized("gha-heavy-pve50-1", 8, 28672, 93),
        sized("pve50-vm240", 6, 7936, 0),
        sized("pve50-vm242", 6, 7936, 0),
        sized("pve50-vm245", 6, 7936, 0),
        wsl,
    ]
}

fn ages(heavy: u64, small: u64) -> Vec<QueueAge> {
    [
        (Class::Heavy, heavy),
        (Class::Medium, small),
        (Class::Light, small),
    ]
    .into_iter()
    .map(|(class, oldest_age_secs)| QueueAge {
        class,
        scope: Scope::Main,
        oldest_age_secs,
    })
    .collect()
}

fn on(a: &Allocation, drone: &str, class: Class) -> usize {
    a.grants
        .iter()
        .filter(|g| g.drone_id == drone && g.class == class)
        .count()
}

/// borg-main-1 as it was at 03:35Z after its restart: refilled with 11
/// medium and 6 light leases, 18 GiB and 4 vCPU left, short of a heavy slot.
fn refilled_main_1() -> Vec<ActiveLease> {
    let mut leases = vec![lease(
        "gha-heavy-pve50-1",
        Class::Heavy,
        Scope::Main,
        LeaseState::Running,
    )];
    leases.extend((0..11).map(|_| {
        lease(
            "borg-main-1",
            Class::Medium,
            Scope::Main,
            LeaseState::Running,
        )
    }));
    leases.extend((0..6).map(|_| {
        lease(
            "borg-main-1",
            Class::Light,
            Scope::Main,
            LeaseState::Running,
        )
    }));
    leases
}

fn starved_0335(small_age: u64, leases: Vec<ActiveLease>) -> AllocatorInput {
    AllocatorInput {
        classes: live_classes(),
        leases,
        queue_ages: ages(839, small_age),
        starvation_after_secs: Some(120),
        ..input(
            &[
                (Class::Heavy, Scope::Main, 29),
                (Class::Medium, Scope::Main, 22),
                (Class::Light, Scope::Main, 9),
            ],
            fleet_0335(),
        )
    }
}

#[test]
fn an_empty_big_drone_goes_to_heavy_and_small_work_to_the_small_drones() {
    let mut i = starved_0335(
        300,
        vec![lease(
            "gha-heavy-pve50-1",
            Class::Heavy,
            Scope::Main,
            LeaseState::Running,
        )],
    );
    i.demand = vec![
        Demand {
            class: Class::Heavy,
            scope: Scope::Main,
            count: 29,
        },
        Demand {
            class: Class::Medium,
            scope: Scope::Main,
            count: 6,
        },
        Demand {
            class: Class::Light,
            scope: Scope::Main,
            count: 9,
        },
    ];
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert_eq!(on(&a, "borg-main-1", Class::Heavy), 5);
    assert_eq!(on(&a, "borg-main-1", Class::Medium), 0, "{:?}", a.grants);
    assert_eq!(on(&a, "borg-main-1", Class::Light), 0, "{:?}", a.grants);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 6);
    assert_eq!(count(&a, Class::Light, Scope::Main), 9);
}

#[test]
fn a_refilled_big_drone_drains_to_heavy_slots_while_small_work_waits() {
    let i = starved_0335(300, refilled_main_1());
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    // The small drones take what they can; borg-main-1 takes nothing more,
    // although 18 GiB of it would fit two medium leases.
    assert!(count(&a, Class::Medium, Scope::Main) > 0);
    assert!(count(&a, Class::Light, Scope::Main) > 0);
    assert!(
        a.grants.iter().all(|g| g.drone_id != "borg-main-1"),
        "{:?}",
        a.grants
    );
    let held = a
        .decisions
        .iter()
        .filter(|d| d.class != Class::Heavy && d.winner.is_none())
        .flat_map(|d| &d.candidates)
        .find(|c| c.drone_id == "borg-main-1")
        .expect("borg-main-1 was a candidate");
    assert!(
        held.rejection_reasons.contains(&Rejection::HeldForLarger),
        "{held:?}"
    );

    // Three medium and six light leases end there: heavy takes the room.
    let mut leases = refilled_main_1();
    leases.retain(|l| l.drone_id != "borg-main-1");
    leases.extend((0..8).map(|_| {
        lease(
            "borg-main-1",
            Class::Medium,
            Scope::Main,
            LeaseState::Running,
        )
    }));
    leases.extend(
        a.grants
            .iter()
            .map(|g| lease(&g.drone_id, g.class, g.scope, LeaseState::Running)),
    );
    let next = starved_0335(300, leases);
    let b = allocate(&next);
    assert_within_budget(&next, &b);
    assert_eq!(on(&b, "borg-main-1", Class::Heavy), 2, "{:?}", b.grants);
    assert_eq!(
        b.grants
            .iter()
            .filter(|g| g.drone_id == "borg-main-1")
            .count(),
        2
    );
}

#[test]
fn small_work_that_has_waited_out_the_hold_may_refill_the_big_drone() {
    let held = allocate(&starved_0335(LARGER_HOLD_SECS - 1, refilled_main_1()));
    assert!(held.grants.iter().all(|g| g.drone_id != "borg-main-1"));

    let i = starved_0335(LARGER_HOLD_SECS, refilled_main_1());
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert!(
        a.grants
            .iter()
            .any(|g| g.drone_id == "borg-main-1" && g.class != Class::Heavy),
        "{:?}",
        a.grants
    );
    // It still fills the small drones first.
    assert_eq!(
        on(&a, "pve50-vm242", Class::Light),
        on(&held, "pve50-vm242", Class::Light)
    );

    // Without heavy demand nothing is held, however young the small work.
    let mut idle = starved_0335(0, refilled_main_1());
    idle.demand.retain(|d| d.class != Class::Heavy);
    let c = allocate(&idle);
    assert!(c.grants.iter().any(|g| g.drone_id == "borg-main-1"));
}

#[test]
fn only_the_drones_that_cover_the_waiting_heavy_count_are_held() {
    // Two big drones running small work, each draining toward five heavy
    // slots; two heavy jobs wait, so one drone is enough to hold.
    let drones = vec![
        sized("big-a", 32, 120_832, 0),
        sized("big-b", 32, 120_832, 0),
    ];
    let mut leases = Vec::new();
    for d in ["big-a", "big-b"] {
        leases.extend((0..11).map(|_| lease(d, Class::Medium, Scope::Main, LeaseState::Running)));
        leases.extend((0..6).map(|_| lease(d, Class::Light, Scope::Main, LeaseState::Running)));
    }
    let i = AllocatorInput {
        classes: live_classes(),
        leases,
        queue_ages: ages(839, 300),
        ..input(
            &[
                (Class::Heavy, Scope::Main, 2),
                (Class::Medium, Scope::Main, 4),
            ],
            drones,
        )
    };
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert_eq!(on(&a, "big-a", Class::Medium), 0, "{:?}", a.grants);
    assert_eq!(on(&a, "big-b", Class::Medium), 2, "{:?}", a.grants);

    // Seven heavy jobs need both drones' five slots each: both are held.
    let mut more = i.clone();
    more.demand[0].count = 7;
    let b = allocate(&more);
    assert!(b.grants.is_empty(), "{:?}", b.grants);
}

#[test]
fn a_work_unit_keeps_off_the_big_drone_while_runner_heavy_work_waits() {
    // Work units are placed one at a time against their own queue; the
    // runner queue's heavy demand reaches them through the hold. Freshly
    // restarted, borg-main-1 has the lowest CPU pressure and the most idle
    // room, so a medium unit went there first.
    let unit = |hold: LargerHold| AllocatorInput {
        classes: live_classes(),
        queue_ages: ages(839, 30),
        larger_hold: hold,
        ..input(&[(Class::Medium, Scope::Main, 1)], fleet_0335())
    };
    let backlog = [Demand {
        class: Class::Medium,
        scope: Scope::Main,
        count: 10,
    }];
    let runner_heavy = vec![Demand {
        class: Class::Heavy,
        scope: Scope::Main,
        count: 29,
    }];
    let alone = allocate_reserved_with_backlog(&unit(LargerHold::default()), &[], &backlog);
    assert_eq!(alone.grants[0].drone_id, "borg-main-1");

    let a = allocate_reserved_with_backlog(
        &unit(LargerHold::with_elsewhere(runner_heavy)),
        &[],
        &backlog,
    );
    assert_eq!(a.grants[0].drone_id, "wsl-desktop");
    assert_eq!(a.decisions[0].reason, Some(PlacementReason::SparesLarger));
}

#[test]
fn larger_hold_keeps_trust_rules() {
    // A pr-only drone never takes main work and a deploy-only one never takes
    // main or pull-request work, held or not.
    let mut pr = sized("pr", 8, 12288, 0);
    pr.trust = Trust::PrOnly;
    let mut deploy = sized("deploy", 8, 12288, 0);
    deploy.trust = Trust::DeployOnly;
    let i = AllocatorInput {
        classes: live_classes(),
        queue_ages: ages(839, 300),
        ..input(
            &[
                (Class::Heavy, Scope::Main, 3),
                (Class::Light, Scope::Main, 4),
            ],
            vec![sized("big", 32, 120_832, 0), pr, deploy],
        )
    };
    let a = allocate(&i);
    assert!(
        a.grants.iter().all(|g| g.drone_id == "big"),
        "{:?}",
        a.grants
    );
    assert_eq!(on(&a, "big", Class::Heavy), 3);
    assert_eq!(on(&a, "big", Class::Light), 4);
}

#[test]
fn runner_demand_pending_runners_cover_does_not_hold_room_from_units() {
    // One pending heavy runner covers the heavy job; two medium jobs wait.
    let drone = DroneState {
        mem_mib: 48 * 1024,
        ..host("a")
    };
    let runner = AllocatorInput {
        leases: vec![lease("a", Class::Heavy, Scope::Main, LeaseState::Pending)],
        ..input(
            &[
                (Class::Heavy, Scope::Main, 1),
                (Class::Medium, Scope::Main, 2),
            ],
            vec![drone.clone()],
        )
    };
    let uncovered = uncovered_demand(&runner, &[]);
    assert_eq!(
        uncovered,
        vec![Demand {
            class: Class::Medium,
            scope: Scope::Main,
            count: 2,
        }]
    );

    // A medium unit takes its share of the 24 GiB the pending runner leaves.
    let unit = |hold: LargerHold| AllocatorInput {
        leases: vec![lease("a", Class::Heavy, Scope::Main, LeaseState::Running)],
        larger_hold: hold,
        ..input(&[(Class::Medium, Scope::Main, 1)], vec![drone.clone()])
    };
    let backlog = [Demand {
        class: Class::Medium,
        scope: Scope::Main,
        count: 1,
    }];
    let a =
        allocate_reserved_with_backlog(&unit(LargerHold::with_elsewhere(uncovered)), &[], &backlog);
    assert_eq!(a.grants.len(), 1, "{:?}", a.decisions);
    // The raw queue would have held the room for a heavy job already covered.
    let raw = allocate_reserved_with_backlog(
        &unit(LargerHold::with_elsewhere(runner.demand.clone())),
        &[],
        &backlog,
    );
    assert!(raw.grants.is_empty());
}

#[test]
fn memory_used_outside_borg_on_the_node_is_not_held_for_larger_work() {
    // 28 GiB budget, but the node has only 12 GiB free: no heavy (24 GiB)
    // can ever fit, nothing on the drone drains, so medium is not held off.
    let mut drone = host("a");
    drone.live.host = Some(HostMemory {
        key: "node".into(),
        available_mib: 12 * 1024,
        reserve_mib: 0,
    });
    let i = AllocatorInput {
        queue_ages: vec![
            QueueAge {
                class: Class::Heavy,
                scope: Scope::Main,
                oldest_age_secs: 10,
            },
            QueueAge {
                class: Class::Medium,
                scope: Scope::Main,
                oldest_age_secs: 10,
            },
        ],
        ..input(
            &[
                (Class::Heavy, Scope::Main, 1),
                (Class::Medium, Scope::Main, 1),
            ],
            vec![drone],
        )
    };
    let a = allocate(&i);
    assert_eq!(
        count(&a, Class::Medium, Scope::Main),
        1,
        "{:?}",
        a.decisions
    );
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 0);
}

#[test]
fn an_older_starving_medium_deploy_is_not_held_for_younger_heavy_deploy() {
    let mut drone = host("deploy");
    drone.trust = Trust::DeployOnly;
    let age = |class, oldest_age_secs| QueueAge {
        class,
        scope: Scope::Deploy,
        oldest_age_secs,
    };
    let at = |medium, heavy| AllocatorInput {
        starvation_after_secs: Some(120),
        queue_ages: vec![age(Class::Medium, medium), age(Class::Heavy, heavy)],
        ..input(
            &[
                (Class::Heavy, Scope::Deploy, 1),
                (Class::Medium, Scope::Deploy, 1),
            ],
            vec![drone.clone()],
        )
    };
    // Medium has waited longer: it goes first and takes the drone.
    let a = allocate(&at(300, 200));
    assert_eq!(count(&a, Class::Medium, Scope::Deploy), 1, "{:?}", a.grants);
    assert_eq!(count(&a, Class::Heavy, Scope::Deploy), 0);
    // Heavy has waited longer: heavy goes first, as before.
    let b = allocate(&at(200, 300));
    assert_eq!(count(&b, Class::Heavy, Scope::Deploy), 1, "{:?}", b.grants);
}

#[test]
fn one_drone_covers_heavy_waiting_in_main_and_pull_requests() {
    // Each drone drains toward five heavy slots; one main and one PR heavy
    // job wait. The first drone covers both, so the second takes PR light.
    let drones = vec![
        sized("big-a", 32, 120_832, 0),
        sized("big-b", 32, 120_832, 0),
    ];
    let mut leases = Vec::new();
    for d in ["big-a", "big-b"] {
        leases.extend((0..11).map(|_| lease(d, Class::Medium, Scope::Main, LeaseState::Running)));
        leases.extend((0..6).map(|_| lease(d, Class::Light, Scope::Main, LeaseState::Running)));
    }
    let i = AllocatorInput {
        classes: live_classes(),
        leases,
        ..input(
            &[
                (Class::Heavy, Scope::Main, 1),
                (Class::Heavy, Scope::Pr, 1),
                (Class::Light, Scope::Pr, 1),
            ],
            drones,
        )
    };
    let a = allocate(&i);
    assert_within_budget(&i, &a);
    assert_eq!(on(&a, "big-b", Class::Light), 1, "{:?}", a.decisions);
    assert_eq!(on(&a, "big-a", Class::Light), 0);
}

#[test]
fn aged_light_work_is_released_from_the_hold_in_main_and_pull_request_turns() {
    // The 2026-11-20 07:12Z shape: heavy waits in main and pull requests,
    // light main has waited 4958 s and light-pr 631 s, and borg-main-1 runs
    // small leases short of a heavy slot. Light work past the hold is never
    // refused for larger work, in a PR turn or after main.
    let age = |class, scope, oldest_age_secs| QueueAge {
        class,
        scope,
        oldest_age_secs,
    };
    let turns = PrTurn {
        after_secs: Some(300),
        between: 1,
        main_grants_since_pr: BTreeMap::new(),
    };
    for pr_turn in [PrTurn::default(), turns] {
        let turned = pr_turn.after_secs.is_some();
        let i = AllocatorInput {
            pr_turn,
            demand: vec![
                Demand {
                    class: Class::Heavy,
                    scope: Scope::Main,
                    count: 13,
                },
                Demand {
                    class: Class::Heavy,
                    scope: Scope::Pr,
                    count: 7,
                },
                Demand {
                    class: Class::Light,
                    scope: Scope::Main,
                    count: 27,
                },
                Demand {
                    class: Class::Light,
                    scope: Scope::Pr,
                    count: 60,
                },
            ],
            queue_ages: vec![
                age(Class::Heavy, Scope::Main, 4997),
                age(Class::Heavy, Scope::Pr, 738),
                age(Class::Light, Scope::Main, 4958),
                age(Class::Light, Scope::Pr, LARGER_HOLD_SECS + 31),
            ],
            ..starved_0335(0, refilled_main_1())
        };
        let a = allocate(&i);
        assert_within_budget(&i, &a);
        let held: Vec<_> = a
            .decisions
            .iter()
            .filter(|d| d.class == Class::Light)
            .flat_map(|d| d.candidates.iter().map(move |c| (d.scope, &c.drone_id, c)))
            .filter(|(_, _, c)| c.rejection_reasons.contains(&Rejection::HeldForLarger))
            .map(|(scope, id, _)| (scope, id.clone()))
            .collect();
        assert!(held.is_empty(), "{held:?}");
        assert!(count(&a, Class::Light, Scope::Main) > 0);
        // With turns, aged light-pr takes its turn on the room left.
        assert!(
            !turned || count(&a, Class::Light, Scope::Pr) > 0,
            "{:?}",
            a.grants
        );
    }
}

/// borg-main-1 on 2026-11-20: 32 vCPU, 120 GiB budget, 69 GiB free on its
/// work filesystem; heavy needs 32 GiB free to start, medium 10.
fn disk_bound_main_1() -> DroneState {
    DroneState {
        vcpu: 32,
        mem_mib: 120 * 1024,
        work_free_mib: Some(69 * 1024),
        disk_floor_mib: [
            (Class::Light, 10 * 1024),
            (Class::Medium, 10 * 1024),
            (Class::Heavy, 32 * 1024),
        ]
        .into_iter()
        .collect(),
        ..host("borg-main-1")
    }
}

#[test]
fn one_free_disk_reading_is_not_promised_to_more_leases_than_it_holds() {
    // Memory and vCPU fit five heavy leases; 69 GiB of disk fits two 32 GiB
    // floors, and the 5 GiB left is below medium's 10.
    let i = input(
        &[
            (Class::Heavy, Scope::Main, 5),
            (Class::Medium, Scope::Main, 3),
        ],
        vec![disk_bound_main_1()],
    );
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 2, "{:?}", a.grants);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 0);
    let refused = a
        .decisions
        .iter()
        .filter(|d| d.winner.is_none())
        .flat_map(|d| &d.candidates)
        .all(|c| c.rejection_reasons.contains(&Rejection::Disk));
    assert!(refused);
}

#[test]
fn a_granted_lease_not_yet_running_holds_its_disk_floor() {
    // A pending heavy lease will still write its 32 GiB; a running one is
    // already in the measured free space.
    // A held lease (withheld, or another queue's placement) covers no demand
    // but has not started either, so it holds its floor like a pending one.
    for (state, heavy) in [
        (LeaseState::Pending, 1),
        (LeaseState::Held, 1),
        (LeaseState::Running, 2),
    ] {
        let i = AllocatorInput {
            leases: vec![lease("borg-main-1", Class::Heavy, Scope::Main, state)],
            ..input(&[(Class::Heavy, Scope::Main, 4)], vec![disk_bound_main_1()])
        };
        let a = allocate(&i);
        assert_eq!(
            count(&a, Class::Heavy, Scope::Main),
            heavy,
            "{state:?}: {:?}",
            a.grants
        );
    }
}

#[test]
fn idle_slots_leave_out_disk_already_promised() {
    // 69 GiB less one pending heavy's 32 holds one more heavy floor, though
    // memory and vCPU have room for more. Burst demand and the starvation
    // alarm read this figure.
    let i = input(&[], vec![disk_bound_main_1()]);
    let held = [lease(
        "borg-main-1",
        Class::Heavy,
        Scope::Main,
        LeaseState::Pending,
    )];
    let idle = idle_after(&i.drones, &held, (&i.classes, &MintMem::new()), None);
    let heavy = idle
        .iter()
        .find(|c| c.class == Class::Heavy)
        .expect("heavy");
    assert_eq!(heavy.idle_slots, 1);
}

#[test]
fn a_drone_without_a_disk_reading_or_floors_places_as_before() {
    // Four heavy leases fill its 32 vCPU.
    let mut d = disk_bound_main_1();
    d.work_free_mib = None;
    let a = allocate(&input(&[(Class::Heavy, Scope::Main, 5)], vec![d]));
    assert_eq!(count(&a, Class::Heavy, Scope::Main), 4);
    let mut e = disk_bound_main_1();
    e.disk_floor_mib.clear();
    let b = allocate(&input(&[(Class::Heavy, Scope::Main, 5)], vec![e]));
    assert_eq!(count(&b, Class::Heavy, Scope::Main), 4);
}

#[test]
fn a_class_cap_holds_heavy_and_lends_the_rest_to_light() {
    // Memory and CPU alone would hold five heavy (24 GiB, 8 vCPU) leases.
    let d = DroneState {
        mem_mib: 120 * 1024,
        vcpu: 40,
        class_caps: BTreeMap::from([(Class::Heavy, 2)]),
        ..host("big")
    };
    let classes = Classes::default();
    let heavy = classes.spec(Class::Heavy);
    let light = classes.spec(Class::Light);
    assert_eq!(max_slots(&d, Class::Heavy, heavy), 2);
    assert_eq!(max_slots(&d, Class::Light, light), 20);

    // Waiting heavy work does not hold the rest of the host once the cap is
    // reached: light fills what two heavy leave (24 vCPU / 2 = 12).
    let i = input(
        &[
            (Class::Heavy, Scope::Main, 5),
            (Class::Light, Scope::Pr, 40),
        ],
        vec![d.clone()],
    );
    let a = allocate(&i);
    let count = |c: Class| a.grants.iter().filter(|g| g.class == c).count();
    assert_eq!(count(Class::Heavy), 2);
    assert_eq!(count(Class::Light), 12);
    assert_within_budget(&i, &a);

    // Two heavy running: no third, however much room is left.
    let held = vec![
        lease("big", Class::Heavy, Scope::Main, LeaseState::Running),
        lease("big", Class::Heavy, Scope::Pr, LeaseState::Running),
    ];
    let room = free_room(&d, &held, &classes);
    assert_eq!(room.class_left.get(&Class::Heavy), Some(&0));
    assert_eq!(free_slots(&d, &room, Class::Heavy, heavy), 0);
    assert!(free_slots(&d, &room, Class::Light, light) > 0);
    let mut i = input(&[(Class::Heavy, Scope::Main, 3)], vec![d.clone()]);
    i.leases = held;
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert!(
        a.decisions
            .iter()
            .flat_map(|dec| &dec.candidates)
            .any(|c| c.rejection_reasons.contains(&Rejection::ClassCap)),
        "the explanation names the class cap"
    );

    // A cap of zero means never that class.
    let none = DroneState {
        class_caps: BTreeMap::from([(Class::Heavy, 0)]),
        ..d
    };
    assert_eq!(max_slots(&none, Class::Heavy, heavy), 0);
    assert!(
        allocate(&input(&[(Class::Heavy, Scope::Main, 1)], vec![none]))
            .grants
            .is_empty()
    );
}

#[test]
fn starvation_never_reserves_a_drone_at_its_class_cap() {
    let d = DroneState {
        mem_mib: 120 * 1024,
        vcpu: 40,
        class_caps: BTreeMap::from([(Class::Heavy, 2)]),
        ..host("big")
    };
    let mut i = input(
        &[(Class::Heavy, Scope::Main, 1), (Class::Light, Scope::Pr, 4)],
        vec![d],
    );
    i.leases = vec![
        lease("big", Class::Heavy, Scope::Main, LeaseState::Running),
        lease("big", Class::Heavy, Scope::Main, LeaseState::Running),
    ];
    // The heavy job has waited past the starvation threshold.
    i.starvation_after_secs = Some(120);
    i.queue_ages = vec![QueueAge {
        class: Class::Heavy,
        scope: Scope::Main,
        oldest_age_secs: 900,
    }];
    let a = allocate(&i);
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);
    assert_eq!(
        a.grants.iter().filter(|g| g.class == Class::Light).count(),
        4
    );
}

#[test]
fn caps_reach_the_allocator_from_the_host_caps() {
    let caps = HostCaps {
        max_class_leases: BTreeMap::from([(Class::Heavy, 3)]),
        ..HostCaps::default()
    };
    let capacity = Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Wsl,
        vcpu: 32,
        mem_mib: 128 * 1024,
        free_disk_mib: None,
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let d = DroneState::from_capacity("h", &capacity, &caps);
    assert_eq!(d.class_cap(Class::Heavy), Some(3));
    assert_eq!(d.class_cap(Class::Light), None);
}

#[test]
fn class_caps_round_trip_and_stay_off_the_wire_when_unset() {
    let caps = HostCaps {
        max_class_leases: BTreeMap::from([(Class::Heavy, 3)]),
        ..HostCaps::default()
    };
    let json = serde_json::to_value(&caps).unwrap();
    assert_eq!(json["max_class_leases"]["heavy"], 3);
    assert_eq!(serde_json::from_value::<HostCaps>(json).unwrap(), caps);
    let plain = serde_json::to_value(HostCaps::default()).unwrap();
    assert!(plain.get("max_class_leases").is_none(), "{plain}");
}
