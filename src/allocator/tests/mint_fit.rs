//! Each grant sized for one queued job that fits ([`MintFit`]), from the
//! light queue of 2026-12-04 04:31Z: drones with 2.2, 3.4, 2.3 and 1.4 GiB
//! free, one family known to need 3.6 GiB queued among light jobs that need
//! 1.4 GiB, and every light runner minted at 3.6 GiB.

use super::*;

const LIGHT: u64 = 2048;
const BIG: u64 = 3648;
const SMALL: u64 = 1408;
/// 3.6 GiB under the light limit (2048 + 50%), less the slack.
const FLOOR: u64 = LIGHT * 3 / 2 - crate::jobmem::MISPAIR_SLACK_MIB;
/// The mint size that covers every queued light job: the large one's.
const COVER: u64 = 3712;
const BUDGET: u64 = 8 * 1024;

fn classes() -> Classes {
    let mut c = Classes::default();
    c.light.mem_mib = LIGHT;
    c.light.vcpu = 1;
    c
}

/// The four drones, each running work that leaves `free` MiB.
fn tonight() -> (Vec<DroneState>, Vec<ActiveLease>) {
    let free = [("a", 2253), ("b", 3482), ("c", 2355), ("d", 1434)];
    let drones = free
        .iter()
        .map(|&(id, _)| DroneState {
            mem_mib: BUDGET,
            ..host(id)
        })
        .collect();
    let leases = free
        .iter()
        .map(|&(id, room)| ActiveLease {
            mem_mib: Some(BUDGET - room),
            ..lease(id, Class::Light, Scope::Main, LeaseState::Running)
        })
        .collect();
    (drones, leases)
}

fn step(family: &str, need_mib: u64, age_secs: u64) -> FitStep {
    FitStep {
        family: family.into(),
        need_mib,
        age_secs,
    }
}

/// `scope`'s queue: the large job (waited `big_age`) first, then `small`
/// small ones, each younger.
fn ladder(big_age: u64, small: u32) -> MintFit {
    let mut steps = vec![step("propose-lower-ceilings", BIG, big_age)];
    steps.extend((0..small).map(|i| step("receipt", SMALL, 200 - u64::from(i))));
    MintFit {
        floor_mib: FLOOR,
        disk_mib: None,
        steps,
    }
}

fn light_input(big_age: u64, small: u32, fit: bool) -> AllocatorInput {
    let (drones, leases) = tonight();
    AllocatorInput {
        classes: classes(),
        leases,
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Main), COVER)]),
        mint_fit: if fit {
            MintFits::from([((Class::Light, Scope::Main), ladder(big_age, small))])
        } else {
            MintFits::new()
        },
        ..input(&[(Class::Light, Scope::Main, small + 1)], drones)
    }
}

/// Committed memory per drone after the pass: every lease and grant at what
/// it holds.
fn assert_fits(i: &AllocatorInput, a: &Allocation) {
    for d in &i.drones {
        let held: u64 = i
            .leases
            .iter()
            .filter(|l| l.drone_id == d.id)
            .map(|l| l.mem_on(&i.classes))
            .sum::<u64>()
            + a.grants
                .iter()
                .filter(|g| g.drone_id == d.id)
                .map(|g| g.mem_mib)
                .sum::<u64>();
        assert!(held <= d.mem_mib, "{} over budget: {held}", d.id);
    }
}

#[test]
fn small_jobs_place_while_a_large_one_has_no_room() {
    // Minted at the cover: only b has more than 3.6 GiB... and not quite.
    let before = light_input(300, 40, false);
    assert_eq!(allocate(&before).grants.len(), 0);

    // Sized per job: a 1, b 2, c 1, d 1, each for a 1.4 GiB job.
    let i = light_input(300, 40, true);
    let a = allocate(&i);
    assert_fits(&i, &a);
    let per_drone = |id: &str| a.grants.iter().filter(|g| g.drone_id == id).count();
    assert_eq!(
        ["a", "b", "c", "d"].map(per_drone),
        [1, 2, 1, 1],
        "{:?}",
        a.grants
    );
    assert!(a.grants.iter().all(|g| g.mem_mib == SMALL));
    // The large job waited under the bound: nothing is held for it.
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);
    // The explanation says why each grant is small.
    let first = &a.decisions[0];
    assert_eq!(first.sized_for.as_deref(), Some("receipt"));
    assert_eq!(first.requested.mem_mib, SMALL);
    assert_eq!(
        first.skipped,
        vec![FitSkip {
            family: "propose-lower-ceilings".into(),
            need_mib: BIG,
            most_room_mib: 3482,
            drone_id: Some("b".into()),
            waited_secs: 300,
            reserved: None,
        }]
    );
}

#[test]
fn a_large_job_past_the_bound_holds_a_drone_and_places_once_it_drains() {
    let mut i = light_input(SKIP_BOUND_SECS, 40, true);
    let a = allocate(&i);
    assert_fits(&i, &a);
    // b has the most room: it is held for the large job, and the small jobs
    // go everywhere else.
    assert_eq!(
        a.reserved_for,
        vec![Reservation {
            drone_id: "b".into(),
            class: Class::Light,
            scope: Scope::Main,
        }]
    );
    assert!(a.grants.iter().all(|g| g.drone_id != "b"), "{:?}", a.grants);
    assert_eq!(a.grants.len(), 3);
    assert_eq!(a.decisions[0].skipped[0].reserved.as_deref(), Some("b"));
    let text = crate::explain::render_text(&crate::explain::Explanation::new(
        "ci-light",
        vec![crate::explain::HistoryEntry {
            id: 1,
            at: 0,
            kind: crate::explain::PlacementKind::Runner,
            key: "ci-light".into(),
            outcome: crate::explain::PlacementOutcome::Granted,
            decision: a.decisions[0].clone(),
        }],
    ));
    assert!(
        text.contains("skipped propose-lower-ceilings: needs 3648 MiB, drone has 3482 MiB (b)"),
        "{text}"
    );
    assert!(
        text.contains("reserved b for propose-lower-ceilings (needs 3648 MiB, waited 600s)"),
        "{text}"
    );
    assert!(text.contains("sized for receipt: 1408 MiB"), "{text}");

    // The next pass, b's work still running: it stays held.
    let next = allocate(&i);
    assert!(next.grants.iter().all(|g| g.drone_id != "b"));
    // Its lease ends: the large job is granted there, at its size, and the
    // small ones keep going elsewhere.
    i.leases.retain(|l| l.drone_id != "b");
    let drained = allocate(&i);
    assert_fits(&i, &drained);
    let on_b: Vec<&Grant> = drained
        .grants
        .iter()
        .filter(|g| g.drone_id == "b")
        .collect();
    assert_eq!(on_b[0].mem_mib, BIG, "{:?}", drained.grants);
    assert_eq!(
        drained.decisions[0].sized_for.as_deref(),
        Some("propose-lower-ceilings")
    );
    assert!(drained.grants.iter().any(|g| g.drone_id != "b"));
}

#[test]
fn a_pending_runner_covers_a_job_it_can_hold_and_leaves_the_large_one_its_turn() {
    // Five small runners already pending: they cover five small jobs, not
    // the large one, which still holds a drone once past the bound.
    let mut i = light_input(SKIP_BOUND_SECS, 10, true);
    i.leases.extend((0..5).map(|_| ActiveLease {
        mem_mib: Some(SMALL),
        ..lease("z", Class::Light, Scope::Main, LeaseState::Pending)
    }));
    i.drones.push(DroneState {
        mem_mib: 5 * SMALL,
        ..host("z")
    });
    let a = allocate(&i);
    assert_fits(&i, &a);
    assert_eq!(a.reserved_for[0].drone_id, "b");
    assert_eq!(a.decisions[0].skipped[0].family, "propose-lower-ceilings");
}

#[test]
fn an_undersized_pending_runner_does_not_hide_a_large_job_from_idle_capacity() {
    let mut i = AllocatorInput {
        classes: classes(),
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Main), COVER)]),
        mint_fit: MintFits::from([(
            (Class::Light, Scope::Main),
            MintFit {
                floor_mib: FLOOR,
                disk_mib: None,
                steps: vec![step("propose-lower-ceilings", BIG, 300)],
            },
        )]),
        ..input(
            &[(Class::Light, Scope::Main, 1)],
            vec![
                DroneState {
                    mem_mib: 8 * 1024,
                    ..host("idle")
                },
                DroneState {
                    mem_mib: 4 * 1024,
                    ..host("pending")
                },
            ],
        )
    };
    i.leases.push(ActiveLease {
        mem_mib: Some(SMALL),
        ..lease("pending", Class::Light, Scope::Main, LeaseState::Pending)
    });

    let a = allocate(&i);

    assert_eq!(a.grants.len(), 1, "{a:?}");
    assert_eq!(a.grants[0].drone_id, "idle");
    assert_eq!(a.grants[0].mem_mib, BIG);
    assert_eq!(
        a.decisions[0].sized_for.as_deref(),
        Some("propose-lower-ceilings")
    );
    assert!(a.unmet.is_empty(), "{a:?}");
    assert_fits(&i, &a);
}

#[test]
fn pending_runners_cover_mixed_fit_jobs_without_overminting() {
    let mut i = AllocatorInput {
        classes: classes(),
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Main), COVER)]),
        mint_fit: MintFits::from([(
            (Class::Light, Scope::Main),
            MintFit {
                floor_mib: FLOOR,
                disk_mib: None,
                steps: vec![
                    step("receipt", SMALL, 300),
                    step("propose-lower-ceilings", BIG, 200),
                ],
            },
        )]),
        ..input(
            &[(Class::Light, Scope::Main, 2)],
            vec![
                DroneState {
                    mem_mib: SMALL,
                    ..host("small")
                },
                DroneState {
                    mem_mib: BIG,
                    ..host("large")
                },
            ],
        )
    };
    i.leases.extend([
        ActiveLease {
            mem_mib: Some(SMALL),
            ..lease("small", Class::Light, Scope::Main, LeaseState::Pending)
        },
        ActiveLease {
            mem_mib: Some(BIG),
            ..lease("large", Class::Light, Scope::Main, LeaseState::Pending)
        },
    ]);

    let a = allocate(&i);

    assert!(a.grants.is_empty(), "{a:?}");
    assert!(a.unmet.is_empty(), "{a:?}");
}

fn pending_pr_input(fit_aware: bool) -> AllocatorInput {
    let class = Class::Medium;
    let mut i = input(
        &[(class, Scope::Main, 1), (class, Scope::Pr, 1)],
        vec![
            host("idle"),
            DroneState {
                trust: Trust::PrOnly,
                ..host("pr")
            },
        ],
    );
    i.leases
        .push(lease("pr", class, Scope::Pr, LeaseState::Pending));
    if fit_aware {
        for scope in [Scope::Main, Scope::Pr] {
            i.mint_fit.insert(
                (class, scope),
                MintFit {
                    floor_mib: 4096,
                    disk_mib: None,
                    steps: vec![step("medium", 6144, 60)],
                },
            );
        }
    }
    i
}

#[test]
fn pending_pr_only_keeps_a_larger_runner_for_ordinary_fit_after_pinned_count() {
    let mut i = pending_pr_input(false);
    i.demand.retain(|d| d.scope == Scope::Pr);
    i.leases[0].mem_mib = Some(12 << 10);
    i.leases.push(ActiveLease {
        mem_mib: Some(6 << 10),
        ..lease("idle", Class::Medium, Scope::Pr, LeaseState::Pending)
    });
    let (pinned, credits) = allocate_pinned(&i, &[]);
    assert!(pinned.grants.is_empty());
    assert_eq!(credits, [1]);
    i.leases[credits[0]].state = LeaseState::Held;

    let key = (Class::Medium, Scope::Pr);
    i.mint_mem_mib.insert(key, 12 << 10);
    i.mint_fit.insert(
        key,
        MintFit {
            floor_mib: 10 << 10,
            disk_mib: None,
            steps: vec![step("large", 12 << 10, 60)],
        },
    );
    assert!(allocate(&i).grants.is_empty());
}

#[test]
fn pending_pr_only_still_covers_pr_after_a_large_main_arrival() {
    let mut i = pending_pr_input(true);
    i.leases[0].mem_mib = Some(6144);
    for scope in [Scope::Main, Scope::Pr] {
        let key = (Class::Medium, scope);
        i.mint_mem_mib.insert(key, 12_288);
        let fit = i.mint_fit.get_mut(&key).unwrap();
        fit.floor_mib = 10_240;
        if scope == Scope::Main {
            fit.steps[0].need_mib = 12_288;
        }
    }
    let a = allocate(&i);
    assert_eq!(count(&a, Class::Medium, Scope::Main), 1);
    assert_eq!(count(&a, Class::Medium, Scope::Pr), 0);
    i.drones[1].trust = Trust::Shared;
    assert_eq!(count(&allocate(&i), Class::Medium, Scope::Pr), 1);
}

#[test]
fn pending_pr_only_leaves_main_uncovered_by_count() {
    let a = allocate(&pending_pr_input(false));
    assert_eq!(a.grants.len(), 1, "{a:?}");
    assert_eq!(a.grants[0].scope, Scope::Main);
    assert_eq!(a.grants[0].drone_id, "idle");
}

#[test]
fn pending_pr_only_leaves_main_fit_step_uncovered() {
    let a = allocate(&pending_pr_input(true));
    assert_eq!(a.grants.len(), 1, "{a:?}");
    assert_eq!(a.grants[0].scope, Scope::Main);
    assert_eq!(a.grants[0].drone_id, "idle");
    assert_eq!(a.grants[0].mem_mib, 6144);
}

#[test]
fn pending_pr_only_cannot_fill_a_main_warm_floor() {
    for fit_aware in [false, true] {
        let class = Class::Medium;
        let mut i = pending_pr_input(fit_aware);
        // The shared runner covers main, leaving the PR-only runner for PR.
        i.leases
            .push(lease("idle", class, Scope::Pr, LeaseState::Pending));
        assert!(allocate(&i).grants.is_empty());
        i.warm_floors.push(WarmFloor {
            class,
            scope: Scope::Main,
            count: 2,
        });
        let a = allocate(&i);
        assert_eq!(a.grants.len(), 1, "{a:?}");
        assert_eq!(a.grants[0].scope, Scope::Main);
    }
}

#[test]
fn a_small_pr_runner_covers_small_pr_work_but_not_a_large_main_job() {
    let mut i = AllocatorInput {
        classes: classes(),
        mint_mem_mib: MintMem::from([
            ((Class::Light, Scope::Main), COVER),
            ((Class::Light, Scope::Pr), COVER),
        ]),
        mint_fit: MintFits::from([
            (
                (Class::Light, Scope::Main),
                MintFit {
                    floor_mib: FLOOR,
                    disk_mib: None,
                    steps: vec![step("propose-lower-ceilings", BIG, 300)],
                },
            ),
            (
                (Class::Light, Scope::Pr),
                MintFit {
                    floor_mib: FLOOR,
                    disk_mib: None,
                    steps: vec![step("receipt", SMALL, 200)],
                },
            ),
        ]),
        ..input(
            &[(Class::Light, Scope::Main, 1), (Class::Light, Scope::Pr, 1)],
            vec![
                DroneState {
                    mem_mib: 8 * 1024,
                    ..host("idle")
                },
                DroneState {
                    mem_mib: 4 * 1024,
                    ..host("pending")
                },
            ],
        )
    };
    i.leases.push(ActiveLease {
        mem_mib: Some(FLOOR),
        ..lease("pending", Class::Light, Scope::Pr, LeaseState::Pending)
    });

    let a = allocate(&i);

    assert_eq!(a.grants.len(), 1, "{a:?}");
    assert_eq!(a.grants[0].drone_id, "idle");
    assert_eq!(a.grants[0].scope, Scope::Main);
    assert_eq!(a.grants[0].mem_mib, BIG);
    assert!(a.unmet.is_empty(), "{a:?}");
    assert_fits(&i, &a);
}

#[test]
fn an_undersized_deploy_standby_does_not_hide_a_large_job_from_idle_capacity() {
    let mut i = AllocatorInput {
        classes: classes(),
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Deploy), COVER)]),
        mint_fit: MintFits::from([(
            (Class::Light, Scope::Deploy),
            MintFit {
                floor_mib: FLOOR,
                disk_mib: None,
                steps: vec![step("propose-lower-ceilings", BIG, 300)],
            },
        )]),
        ..input(
            &[(Class::Light, Scope::Deploy, 1)],
            vec![
                DroneState {
                    mem_mib: 8 * 1024,
                    trust: crate::classes::Trust::DeployOnly,
                    ..host("idle")
                },
                DroneState {
                    mem_mib: 4 * 1024,
                    trust: crate::classes::Trust::DeployOnly,
                    ..host("standby")
                },
            ],
        )
    };
    i.leases.push(ActiveLease {
        mem_mib: Some(SMALL),
        ..lease("standby", Class::Light, Scope::Deploy, LeaseState::Standby)
    });

    let a = allocate(&i);

    assert!(a.promote.is_empty(), "{a:?}");
    assert_eq!(a.grants.len(), 1, "{a:?}");
    assert_eq!(a.grants[0].drone_id, "idle");
    assert_eq!(a.grants[0].mem_mib, BIG);
    assert!(a.unmet.is_empty(), "{a:?}");
    assert_fits(&i, &a);
}

#[test]
fn deploy_standbys_cover_mixed_fit_jobs_without_overminting() {
    let mut i = AllocatorInput {
        classes: classes(),
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Deploy), COVER)]),
        mint_fit: MintFits::from([(
            (Class::Light, Scope::Deploy),
            MintFit {
                floor_mib: FLOOR,
                disk_mib: None,
                steps: vec![
                    step("receipt", SMALL, 300),
                    step("propose-lower-ceilings", BIG, 200),
                ],
            },
        )]),
        ..input(
            &[(Class::Light, Scope::Deploy, 2)],
            vec![
                DroneState {
                    mem_mib: SMALL,
                    trust: crate::classes::Trust::DeployOnly,
                    ..host("small")
                },
                DroneState {
                    mem_mib: BIG,
                    trust: crate::classes::Trust::DeployOnly,
                    ..host("large")
                },
            ],
        )
    };
    i.leases.extend([
        ActiveLease {
            mem_mib: Some(SMALL),
            ..lease("small", Class::Light, Scope::Deploy, LeaseState::Standby)
        },
        ActiveLease {
            mem_mib: Some(BIG),
            ..lease("large", Class::Light, Scope::Deploy, LeaseState::Standby)
        },
    ]);

    let a = allocate(&i);

    assert_eq!(
        a.promote,
        [Promotion {
            class: Class::Light,
            count: 2,
        }],
        "{a:?}"
    );
    assert!(a.grants.is_empty(), "{a:?}");
    assert!(a.unmet.is_empty(), "{a:?}");
}

#[test]
fn no_grant_is_sized_further_under_the_largest_job_than_the_slack() {
    // A floor over the small need: each grant holds the floor.
    let mut i = light_input(300, 4, true);
    let fit = i.mint_fit.get_mut(&(Class::Light, Scope::Main)).unwrap();
    fit.floor_mib = 2000;
    let a = allocate(&i);
    assert!(!a.grants.is_empty());
    assert!(a.grants.iter().all(|g| g.mem_mib == 2000), "{:?}", a.grants);
}

#[test]
fn pull_request_turns_are_unchanged() {
    // Aged pull-request work takes one grant after every two main grants,
    // sized per job or not.
    // Tonight's room: the large job fits nowhere, the small ones do.
    let (drones, leases) = tonight();
    let base = AllocatorInput {
        classes: classes(),
        leases,
        pr_turn: PrTurn {
            after_secs: Some(0),
            between: 2,
            main_grants_since_pr: BTreeMap::new(),
        },
        queue_ages: vec![
            QueueAge {
                class: Class::Light,
                scope: Scope::Main,
                oldest_age_secs: 300,
            },
            QueueAge {
                class: Class::Light,
                scope: Scope::Pr,
                oldest_age_secs: 300,
            },
        ],
        ..input(
            &[
                (Class::Light, Scope::Main, 41),
                (Class::Light, Scope::Pr, 41),
            ],
            drones,
        )
    };
    let order = |a: &Allocation| a.grants.iter().map(|g| g.scope).collect::<Vec<_>>();
    // Every job 1.4 GiB, by the mint alone.
    let by_mint = AllocatorInput {
        mint_mem_mib: MintMem::from([
            ((Class::Light, Scope::Main), SMALL),
            ((Class::Light, Scope::Pr), SMALL),
        ]),
        ..base.clone()
    };
    // The large job queued in both scopes, sized per job.
    let by_job = AllocatorInput {
        mint_mem_mib: MintMem::from([
            ((Class::Light, Scope::Main), COVER),
            ((Class::Light, Scope::Pr), COVER),
        ]),
        mint_fit: MintFits::from([
            ((Class::Light, Scope::Main), ladder(300, 40)),
            ((Class::Light, Scope::Pr), ladder(300, 40)),
        ]),
        ..base
    };
    let expected = order(&allocate(&by_mint));
    assert!(expected.len() >= 5, "{expected:?}");
    assert_eq!(&expected[..3], &[Scope::Main, Scope::Main, Scope::Pr]);
    assert_eq!(order(&allocate(&by_job)), expected);
}

#[test]
fn without_learned_jobs_every_grant_takes_the_mint_size() {
    // No ladder: a key is sized by its mint, as before.
    let i = AllocatorInput {
        mint_mem_mib: MintMem::from([((Class::Light, Scope::Main), SMALL)]),
        ..light_input(300, 4, false)
    };
    let a = allocate(&i);
    assert!(a.grants.iter().all(|g| g.mem_mib == SMALL));
    assert!(
        a.decisions
            .iter()
            .all(|d| d.sized_for.is_none() && d.skipped.is_empty())
    );
}

/// 2026-12-04 06:04Z, live: every job sized at the floor, so one size to
/// try, and nothing fit for want of vCPU. Nothing was passed over for a
/// smaller job, yet the head was reported skipped and held a drone.
#[test]
fn nothing_is_passed_over_when_no_smaller_job_is_left_to_try() {
    let mut i = light_input(SKIP_BOUND_SECS, 4, true);
    // A floor over every need: each job is tried at the cover alone.
    i.mint_fit
        .get_mut(&(Class::Light, Scope::Main))
        .unwrap()
        .floor_mib = COVER;
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);
    assert!(a.decisions.iter().all(|d| d.skipped.is_empty()));
    // Short of vCPU everywhere: a smaller size cannot help, so nothing is
    // skipped or held either.
    let mut i = light_input(SKIP_BOUND_SECS, 4, true);
    for d in &mut i.drones {
        d.vcpu = 1;
    }
    let a = allocate(&i);
    assert!(a.grants.is_empty());
    assert!(a.reserved_for.is_empty(), "{:?}", a.reserved_for);
    assert!(a.decisions.iter().all(|d| d.skipped.is_empty()));
}
