use super::*;

/// The build Mac: 128 GiB, 16 cores, a 100 GiB budget.
fn mac() -> Budget {
    LocalAdmissionSettings {
        enabled: true,
        mem_budget_mib: Some(102_400),
        jobs_budget: Some(16),
        ..LocalAdmissionSettings::default()
    }
    .resolve(131_072, 16)
}

fn roomy() -> Live {
    Live {
        mem_available_mib: Some(110_000),
        load_per_cpu_pm: Some(500),
        mem_pressure_pm: Some(0),
    }
}

fn grant(
    ledger: &Arc<Ledger>,
    class: Class,
    live: &Live,
    now: i64,
) -> Result<Reservation, Blocked> {
    let ticket = ledger
        .enqueue(class, Scope::Pr, "cargo clippy", now)
        .unwrap();
    ledger.try_grant(&ticket, live, now)
}

#[test]
fn heavy_builds_stop_at_the_memory_budget_and_resume_when_one_ends() {
    let ledger = Ledger::new(mac());
    // Long after each grant, so only the budget (not the ramp allowance) decides.
    let held: Vec<Reservation> = (0..3)
        .map(|i| grant(&ledger, Class::Heavy, &roomy(), i * 1000).unwrap())
        .collect();
    // Three heavy builds reserve 86,016 MiB; a fourth would pass 102,400.
    assert_eq!(
        grant(&ledger, Class::Heavy, &roomy(), 5000).unwrap_err(),
        Blocked::MemoryBudget {
            reserved_mib: 86_016,
            need_mib: 28_672,
            budget_mib: 102_400,
        }
    );
    // What is left still fits a medium build.
    let medium = grant(&ledger, Class::Medium, &roomy(), 5000).unwrap();
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 98_304);
    drop(medium);
    drop(held);
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 0);
    grant(&ledger, Class::Heavy, &roomy(), 6000).unwrap();
}

#[test]
fn job_shares_stay_near_the_budget_however_many_builds_run() {
    let ledger = Ledger::new(mac());
    let a = grant(&ledger, Class::Heavy, &roomy(), 0).unwrap();
    let b = grant(&ledger, Class::Heavy, &roomy(), 1000).unwrap();
    // 16 jobs: the first two heavy builds take the class maximum of 8 each.
    assert_eq!((a.jobs(), b.jobs()), (8, 8));
    // Nothing is left, so the third gets the class minimum, not another 8.
    let c = grant(&ledger, Class::Heavy, &roomy(), 2000).unwrap();
    assert_eq!(c.jobs(), 4);
    assert_eq!(ledger.status(roomy(), 0).jobs_in_use, 20);
    drop(a);
    // 12 in use: a medium build gets the 4 that are left, within its 2..=6.
    let d = grant(&ledger, Class::Medium, &roomy(), 3000).unwrap();
    assert_eq!(d.jobs(), 4);
}

#[test]
fn a_build_waits_for_memory_the_host_does_not_have_even_when_nothing_is_reserved() {
    let ledger = Ledger::new(mac());
    // Builds outside the gate have taken the memory: 30 GiB available, and a
    // heavy token needs its 28 GiB plus 8 GiB kept free.
    let tight = Live {
        mem_available_mib: Some(30_000),
        ..roomy()
    };
    assert_eq!(
        grant(&ledger, Class::Heavy, &tight, 0).unwrap_err(),
        Blocked::MemoryAvailable {
            available_mib: 30_000,
            need_mib: 36_864,
        }
    );
    // The earlier request is still first in line; give it up, then a light one fits.
    assert_eq!(ledger.status(tight, 0).waiting.len(), 0);
    grant(&ledger, Class::Light, &tight, 0).unwrap();
}

#[test]
fn a_holder_that_has_not_reached_its_peak_keeps_its_reservation_out_of_available_memory() {
    let ledger = Ledger::new(mac());
    let live = Live {
        mem_available_mib: Some(60_000),
        ..roomy()
    };
    let _first = grant(&ledger, Class::Heavy, &live, 100).unwrap();
    // Ten seconds later the first build has used almost nothing, so the
    // reading is unchanged; the second must not be promised the same memory.
    assert_eq!(
        grant(&ledger, Class::Heavy, &live, 110).unwrap_err(),
        Blocked::MemoryAvailable {
            available_mib: 60_000,
            need_mib: 28_672 + 8192 + 28_672,
        }
    );
    // Past the ramp the reading already includes the first build's use.
    grant(&ledger, Class::Heavy, &live, 100 + RAMP_SECS).unwrap();
}

#[test]
fn load_holds_a_second_build_back_but_never_the_only_one() {
    let ledger = Ledger::new(mac());
    let loaded = Live {
        load_per_cpu_pm: Some(5000),
        ..roomy()
    };
    // Load 80 on 16 cores that none of our holders made: one build still runs.
    let _first = grant(&ledger, Class::Medium, &loaded, 0).unwrap();
    assert_eq!(
        grant(&ledger, Class::Medium, &loaded, 1000).unwrap_err(),
        Blocked::Load {
            load_per_cpu_pm: 5000,
            max_pm: 2000,
        }
    );
    grant(&ledger, Class::Medium, &roomy(), 1000).unwrap();
}

#[test]
fn memory_pressure_admits_light_work_only_and_then_nothing() {
    let ledger = Ledger::new(mac());
    let warning = Live {
        mem_pressure_pm: Some(crate::probe::MACOS_PRESSURE_WARNING_PM),
        ..roomy()
    };
    assert_eq!(
        grant(&ledger, Class::Medium, &warning, 0).unwrap_err(),
        Blocked::MemoryPressure { pressure_pm: 150 }
    );
    grant(&ledger, Class::Light, &warning, 0).unwrap();
    let critical = Live {
        mem_pressure_pm: Some(1000),
        ..roomy()
    };
    assert_eq!(
        grant(&ledger, Class::Light, &critical, 0).unwrap_err(),
        Blocked::MemoryPressure { pressure_pm: 1000 }
    );
}

/// dev-desktop on 2026-12-08: a 48 GiB LXC with a 36 GiB budget, on a
/// 93 GiB node its other guests had nearly filled.
fn dev_desktop() -> Budget {
    LocalAdmissionSettings {
        enabled: true,
        mem_budget_mib: Some(36_864),
        min_free_mem_mib: Some(3072),
        ..LocalAdmissionSettings::default()
    }
    .resolve(49_152, 16)
}

fn node(available_mib: u64, mem_psi_pm: Option<u16>) -> HostReading {
    HostReading {
        key: "hephaestus-2-1".to_owned(),
        available_mib,
        mem_psi_pm,
    }
}

#[test]
fn a_container_with_room_waits_when_its_node_is_short() {
    let ledger = Ledger::new(dev_desktop());
    // lxcfs shows the container 40 GiB available of its own 48 GiB cap and
    // no pressure; the node has 2 GiB left and is stalling.
    let container = Live {
        mem_available_mib: Some(40_960),
        load_per_cpu_pm: Some(500),
        mem_pressure_pm: Some(0),
    };
    grant(&ledger, Class::Medium, &container, 0).unwrap();

    let ledger = Ledger::new(dev_desktop());
    let short = container.with_node(Some(&node(2048, Some(40))));
    assert_eq!(
        short,
        Live {
            mem_available_mib: Some(2048),
            load_per_cpu_pm: Some(500),
            mem_pressure_pm: Some(40),
        }
    );
    assert_eq!(
        grant(&ledger, Class::Medium, &short, 0).unwrap_err(),
        Blocked::MemoryAvailable {
            available_mib: 2048,
            need_mib: 12_288 + 3072,
        }
    );
    // A node thrashing in reclaim blocks even a light build, whatever the
    // container's own pressure says.
    let thrashing = container.with_node(Some(&node(60_000, Some(400))));
    assert_eq!(
        thrashing.mem_available_mib,
        Some(40_960),
        "the lower of the two"
    );
    assert_eq!(
        grant(&ledger, Class::Light, &thrashing, 0).unwrap_err(),
        Blocked::MemoryPressure { pressure_pm: 400 }
    );
    // What only one side measured is used as is.
    assert_eq!(
        Live::default().with_node(Some(&node(2048, None))),
        Live {
            mem_available_mib: Some(2048),
            ..Live::default()
        }
    );
}

#[test]
fn without_a_host_view_admission_reads_the_container_alone() {
    let ledger = Ledger::new(dev_desktop());
    let container = Live {
        mem_available_mib: Some(40_960),
        load_per_cpu_pm: Some(500),
        mem_pressure_pm: Some(0),
    };
    assert_eq!(container.with_node(None), container);
    assert_eq!(Live::default().with_node(None), Live::default());
    grant(&ledger, Class::Medium, &container.with_node(None), 0).unwrap();
}

#[test]
fn unmeasured_facts_block_nothing_and_the_budget_still_decides() {
    let ledger = Ledger::new(mac());
    let blind = Live::default();
    let _held: Vec<Reservation> = (0..3)
        .map(|i| grant(&ledger, Class::Heavy, &blind, i).unwrap())
        .collect();
    assert!(matches!(
        grant(&ledger, Class::Heavy, &blind, 9).unwrap_err(),
        Blocked::MemoryBudget { .. }
    ));
}

#[test]
fn main_work_is_granted_before_pull_request_work_and_nothing_passes_the_head() {
    let ledger = Ledger::new(mac());
    let _held: Vec<Reservation> = (0..3)
        .map(|i| grant(&ledger, Class::Heavy, &roomy(), i * 1000).unwrap())
        .collect();
    let pr_heavy = ledger
        .enqueue(Class::Heavy, Scope::Pr, "pr heavy", 5000)
        .unwrap();
    let pr_light = ledger
        .enqueue(Class::Light, Scope::Pr, "pr light", 5001)
        .unwrap();
    let main = ledger
        .enqueue(Class::Light, Scope::Main, "red main", 5002)
        .unwrap();
    // The light pull-request build would fit, but it is behind the heavy one
    // and the main one: letting it pass is how a heavy build starves.
    assert_eq!(
        ledger.try_grant(&pr_light, &roomy(), 5003).unwrap_err(),
        Blocked::Behind { ahead: 2 }
    );
    assert_eq!(
        ledger.try_grant(&pr_heavy, &roomy(), 5003).unwrap_err(),
        Blocked::Behind { ahead: 1 }
    );
    let status = ledger.status(roomy(), 0);
    let order: Vec<&str> = status.waiting.iter().map(|w| w.label.as_str()).collect();
    assert_eq!(order, ["red main", "pr heavy", "pr light"]);
    assert_eq!(status.waiting[1].reason, Some(Blocked::Behind { ahead: 1 }));
    // The main build arrived last and goes first.
    ledger.try_grant(&main, &roomy(), 5003).unwrap();
    // A request that leaves the queue stops holding the ones behind it.
    drop(pr_heavy);
    ledger.try_grant(&pr_light, &roomy(), 5004).unwrap();
}

/// Three heavy builds hold 86,016 of 102,400 MiB: another heavy one does not
/// fit, a light or medium one does.
fn three_heavy(ledger: &Arc<Ledger>) -> Vec<Reservation> {
    (0..3)
        .map(|i| grant(ledger, Class::Heavy, &roomy(), i * 1000).unwrap())
        .collect()
}

#[test]
fn a_small_request_passes_a_heavy_one_that_only_its_size_holds_back() {
    let ledger = Ledger::new(mac());
    let _held = three_heavy(&ledger);
    let heavy = ledger
        .enqueue(Class::Heavy, Scope::Pr, "pr heavy", 5000)
        .unwrap();
    let light = ledger
        .enqueue(Class::Light, Scope::Pr, "pr light", 5001)
        .unwrap();
    let medium = ledger
        .enqueue(Class::Medium, Scope::Pr, "pr medium", 5002)
        .unwrap();
    assert!(matches!(
        ledger.try_grant(&heavy, &roomy(), 5003).unwrap_err(),
        Blocked::MemoryBudget { .. }
    ));
    // Both smaller requests fit what the heavy one cannot use. The medium
    // one does not pass the light one, which fits and goes first.
    assert_eq!(
        ledger.try_grant(&medium, &roomy(), 5003).unwrap_err(),
        Blocked::Behind { ahead: 2 }
    );
    let _light = ledger.try_grant(&light, &roomy(), 5003).unwrap();
    let _medium = ledger.try_grant(&medium, &roomy(), 5003).unwrap();
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 102_400);
    // A request no smaller than the head does not pass it.
    let second_heavy = ledger
        .enqueue(Class::Heavy, Scope::Pr, "pr heavy 2", 5004)
        .unwrap();
    assert_eq!(
        ledger.try_grant(&second_heavy, &roomy(), 5005).unwrap_err(),
        Blocked::Behind { ahead: 1 }
    );
    // Host memory short for the heavy request (not the budget) is the same.
    let ledger = Ledger::new(mac());
    let _one = grant(&ledger, Class::Heavy, &roomy(), 0).unwrap();
    let short = Live {
        mem_available_mib: Some(30_000),
        ..roomy()
    };
    let heavy = ledger
        .enqueue(Class::Heavy, Scope::Pr, "heavy", 1000)
        .unwrap();
    let light = ledger
        .enqueue(Class::Light, Scope::Pr, "light", 1001)
        .unwrap();
    assert!(matches!(
        ledger.try_grant(&heavy, &short, 1002).unwrap_err(),
        Blocked::MemoryAvailable { .. }
    ));
    ledger.try_grant(&light, &short, 1002).unwrap();
}

#[test]
fn nothing_passes_a_request_that_has_waited_past_the_backfill_window() {
    let ledger = Ledger::new(mac());
    let _held = three_heavy(&ledger);
    let _heavy = ledger
        .enqueue(Class::Heavy, Scope::Pr, "pr heavy", 5000)
        .unwrap();
    let light = ledger
        .enqueue(Class::Light, Scope::Pr, "pr light", 5001)
        .unwrap();
    let late = 5000 + BACKFILL_WINDOW_SECS;
    assert_eq!(
        ledger.try_grant(&light, &roomy(), late).unwrap_err(),
        Blocked::Behind { ahead: 1 }
    );
    // Just inside the window it still would.
    ledger.try_grant(&light, &roomy(), late - 1).unwrap();
}

#[test]
fn load_and_pressure_hold_everyone_so_nothing_passes_a_request_they_hold() {
    for live in [
        Live {
            load_per_cpu_pm: Some(3000),
            ..roomy()
        },
        // Light work alone may start under this pressure, but the heavy
        // request is held by it too, so the light one does not jump ahead.
        Live {
            mem_pressure_pm: Some(150),
            ..roomy()
        },
    ] {
        let ledger = Ledger::new(mac());
        let _held = three_heavy(&ledger);
        let _heavy = ledger
            .enqueue(Class::Heavy, Scope::Pr, "pr heavy", 5000)
            .unwrap();
        let light = ledger
            .enqueue(Class::Light, Scope::Pr, "pr light", 5001)
            .unwrap();
        assert_eq!(
            ledger.try_grant(&light, &live, 5002).unwrap_err(),
            Blocked::Behind { ahead: 1 },
            "{live:?}"
        );
    }
}

#[test]
fn backfill_never_crosses_scopes() {
    let ledger = Ledger::new(mac());
    let _held = three_heavy(&ledger);
    let main_heavy = ledger
        .enqueue(Class::Heavy, Scope::Main, "main heavy", 5000)
        .unwrap();
    let pr_light = ledger
        .enqueue(Class::Light, Scope::Pr, "pr light", 4000)
        .unwrap();
    assert!(matches!(
        ledger.try_grant(&main_heavy, &roomy(), 5001).unwrap_err(),
        Blocked::MemoryBudget { .. }
    ));
    // Older, smaller and fitting, but pull-request work never goes before
    // main work.
    assert_eq!(
        ledger.try_grant(&pr_light, &roomy(), 5001).unwrap_err(),
        Blocked::Behind { ahead: 1 }
    );
    // A main request of its own scope may.
    let main_light = ledger
        .enqueue(Class::Light, Scope::Main, "main light", 5002)
        .unwrap();
    ledger.try_grant(&main_light, &roomy(), 5003).unwrap();
}

#[test]
fn the_containers_own_load_is_averaged_like_a_load_average() {
    assert_eq!(smooth_load(None, 28.0), 28.0);
    // After one time constant the old figure keeps e^-1 of its weight.
    let after = smooth_load(Some((0.0, OWN_LOAD_WINDOW_SECS)), 16.0);
    assert!(
        (after - 16.0 * (1.0 - (-1.0f64).exp())).abs() < 1e-9,
        "{after}"
    );
    // A reading moments later barely moves it.
    let soon = smooth_load(Some((10.0, 2.0)), 40.0);
    assert!(soon > 10.0 && soon < 12.0, "{soon}");
    // dev-desktop at 2026-12-13 03:17Z: 12 to 28 of its own threads runnable
    // on 16 CPUs, under the 2500 limit; the node's load near 72 was over.
    assert_eq!(per_cpu_pm(28.0, 16), 1750);
    assert_eq!(per_cpu_pm(72.0, 16), 4500);
    assert_eq!(per_cpu_pm(3.0, 0), 3000);
}

#[test]
fn an_idle_holder_is_reaped_only_after_a_full_window_without_cpu_progress() {
    let mut watch = IdleWatch::new(0);
    assert_eq!(watch.observe(Some(500), 60, 1800), None);
    assert_eq!(watch.observe(Some(500), 1800, 1800), None);
    // Any progress starts the count again.
    assert_eq!(watch.observe(Some(501), 1850, 1800), None);
    assert_eq!(watch.observe(Some(501), 3649, 1800), None);
    assert_eq!(watch.observe(Some(501), 3650, 1800), Some(1800));
    // A reading that could not be taken is not evidence of idling.
    let mut watch = IdleWatch::new(0);
    assert_eq!(watch.observe(Some(7), 0, 60), None);
    assert_eq!(watch.observe(None, 59, 60), None);
    assert_eq!(watch.observe(None, 200, 60), None);
    // 0 is off.
    let mut watch = IdleWatch::new(0);
    assert_eq!(watch.observe(Some(7), 0, 0), None);
    assert_eq!(watch.observe(Some(7), 1_000_000, 0), None);
}

#[test]
fn a_holders_cpu_time_is_summed_over_its_process_tree() {
    let proc_root = tempfile::tempdir().unwrap();
    let stat = |pid: u32, ppid: u32, ticks: [u64; 4]| {
        let dir = proc_root.path().join(pid.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let [ut, st, cut, cst] = ticks;
        std::fs::write(
            dir.join("stat"),
            format!("{pid} (borg cargo) S {ppid} {pid} {pid} 0 -1 0 0 0 0 0 {ut} {st} {cut} {cst} 20 0 1 0"),
        )
        .unwrap();
    };
    stat(100, 1, [5, 1, 40, 2]); // borg cargo, with a reaped child's time
    stat(101, 100, [900, 100, 0, 0]); // cargo
    stat(102, 101, [3000, 50, 0, 0]); // rustc
    stat(200, 1, [77, 0, 0, 0]); // someone else's
    assert_eq!(
        tree_cpu_ticks(proc_root.path(), 100),
        Some(48 + 1000 + 3050)
    );
    assert_eq!(tree_cpu_ticks(proc_root.path(), 102), Some(3050));
    assert_eq!(tree_cpu_ticks(proc_root.path(), 999), None);
}

#[test]
fn placed_work_reserves_in_one_step_and_a_grant_that_does_not_fit_has_to_wait() {
    let ledger = Ledger::new(mac());
    // The queen sizes heavy at 20 GiB and so fits four in 100 GiB; this
    // host reserves 28 GiB for each, so the fourth does not start here.
    let units: Vec<Reservation> = (0..3)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", i * 1000)
                .unwrap()
        })
        .collect();
    assert_eq!(
        ledger
            .reserve_placed("u-3", Class::Heavy, "unit", 4000)
            .unwrap_err(),
        Blocked::MemoryBudget {
            reserved_mib: 86_016,
            need_mib: 28_672,
            budget_mib: 102_400,
        }
    );
    assert_eq!(ledger.status(roomy(), 0).running.len(), 3);
    assert_eq!(ledger.token_reserved_mib(), 0);
    // The same unit, held by the drone meanwhile, starts once one ends.
    drop(units);
    ledger
        .reserve_placed("u-3", Class::Heavy, "unit", 5000)
        .unwrap();
}

#[test]
fn a_token_granted_since_the_last_heartbeat_keeps_a_stale_grant_from_double_booking() {
    // 30 GiB budget, 20 GiB already placed: the queen was told 10 GiB is free.
    let budget = LocalAdmissionSettings {
        mem_budget_mib: Some(30_720),
        classes: [
            (
                Class::Heavy,
                ClassReservation {
                    mem_mib: 20_480,
                    min_jobs: 4,
                    max_jobs: 8,
                },
            ),
            (
                Class::Medium,
                ClassReservation {
                    mem_mib: 10_240,
                    min_jobs: 2,
                    max_jobs: 6,
                },
            ),
        ]
        .into(),
        ..LocalAdmissionSettings::default()
    }
    .resolve(131_072, 16);
    let ledger = Ledger::new(budget);
    let _placed = ledger
        .reserve_placed("u-0", Class::Heavy, "unit", 0)
        .unwrap();
    // A local build takes the last 10 GiB before the next heartbeat says so.
    let token = grant(&ledger, Class::Medium, &roomy(), 1000).unwrap();
    assert_eq!(ledger.token_reserved_mib(), 10_240);
    // The queen, still working from the old report, places 10 GiB more.
    assert_eq!(
        ledger
            .reserve_placed("u-1", Class::Medium, "unit", 1001)
            .unwrap_err(),
        Blocked::MemoryBudget {
            reserved_mib: 30_720,
            need_mib: 10_240,
            budget_mib: 30_720,
        }
    );
    drop(token);
    ledger
        .reserve_placed("u-1", Class::Medium, "unit", 1002)
        .unwrap();
}

#[test]
fn placed_work_that_waits_for_memory_goes_before_any_local_token() {
    let ledger = Ledger::new(mac());
    let units: Vec<Reservation> = (0..3)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", i * 1000)
                .unwrap()
        })
        .collect();
    // A fourth heavy unit is acknowledged and waits; a light local build
    // that would fit must not slip in ahead of it, or a stream of them
    // would hold the unit until the queen times it out.
    assert!(
        ledger
            .reserve_placed("u-3", Class::Heavy, "unit", 4000)
            .is_err()
    );
    let waiting = ledger.placed_waiter("u-3");
    assert_eq!(
        grant(&ledger, Class::Light, &roomy(), 4001).unwrap_err(),
        Blocked::PlacedAhead { waiting: 1 }
    );
    assert_eq!(ledger.status(roomy(), 0).placed_waiting, ["u-3"]);
    assert_eq!(
        Blocked::PlacedAhead { waiting: 1 }.to_string(),
        "1 fleet job(s) placed on this host are waiting for memory"
    );
    // Room appears: the unit takes it, and tokens flow again.
    drop(units);
    let _unit = ledger
        .reserve_placed("u-3", Class::Heavy, "unit", 5000)
        .unwrap();
    drop(waiting);
    assert!(ledger.status(roomy(), 0).placed_waiting.is_empty());
    grant(&ledger, Class::Light, &roomy(), 5001).unwrap();
}

#[test]
fn the_queen_is_told_how_many_of_each_class_the_budget_holds() {
    // 100 GiB: three 28 GiB heavy builds, eight 12 GiB medium, 25 light.
    let caps = mac().class_caps();
    assert_eq!(
        (
            caps[&Class::Heavy],
            caps[&Class::Medium],
            caps[&Class::Light]
        ),
        (3, 8, 25)
    );
    // A class larger than the budget still runs alone, so its cap is 1.
    let small = LocalAdmissionSettings {
        mem_budget_mib: Some(16_384),
        classes: [(
            Class::Heavy,
            ClassReservation {
                mem_mib: 28_672,
                min_jobs: 4,
                max_jobs: 8,
            },
        )]
        .into(),
        ..LocalAdmissionSettings::default()
    }
    .resolve(32_768, 8);
    assert_eq!(small.class_caps()[&Class::Heavy], 1);
}

#[test]
fn defaults_fit_a_small_host_and_configured_sizes_that_cannot_are_named() {
    // A 16 GiB, 8-core Mac with the installer's defaults.
    let small = LocalAdmissionSettings {
        enabled: true,
        ..LocalAdmissionSettings::default()
    }
    .resolve(16_384, 8);
    assert_eq!(small.mem_budget_mib, 13_104);
    assert_eq!(small.min_free_mem_mib, 2048);
    assert_eq!(
        (
            small.class(Class::Heavy).mem_mib,
            small.class(Class::Medium).mem_mib,
            small.class(Class::Light).mem_mib
        ),
        (13_104, 6552, 3276)
    );
    assert!(small.unsatisfiable(16_384).is_empty());
    // An ordinary `cargo build` (medium) with 10 GiB available is admitted.
    let ledger = Ledger::new(small);
    let live = Live {
        mem_available_mib: Some(10_240),
        ..roomy()
    };
    let token = grant(&ledger, Class::Medium, &live, 0).unwrap();
    // Eight cores: within medium's range, never more than the host has.
    assert_eq!(token.jobs(), 6);
    assert!(ledger.budget().class(Class::Heavy).max_jobs <= 8);

    // The 128 GiB class table written into a 16 GiB host's config cannot be
    // met: medium would need 12 + 8 GiB of 16. The drone says so at start.
    let copied = LocalAdmissionSettings {
        min_free_mem_mib: Some(8192),
        classes: Class::ALL
            .into_iter()
            .map(|c| (c, ClassReservation::default_for(c)))
            .collect(),
        ..LocalAdmissionSettings::default()
    }
    .resolve(16_384, 8);
    assert_eq!(copied.unsatisfiable(16_384), [Class::Medium, Class::Heavy]);
    // The big Mac's defaults are unchanged and all satisfiable.
    assert_eq!(
        mac().class(Class::Heavy),
        ClassReservation::default_for(Class::Heavy)
    );
    assert!(mac().unsatisfiable(131_072).is_empty());
    // An unmeasured host is not judged, and is not budgeted to nothing.
    let unknown = LocalAdmissionSettings::default().resolve(0, 16);
    assert!(unknown.unsatisfiable(0).is_empty());
    assert_eq!(
        unknown.class(Class::Heavy),
        ClassReservation::default_for(Class::Heavy)
    );
}

#[test]
fn a_class_larger_than_the_budget_still_runs_alone() {
    let budget = LocalAdmissionSettings {
        mem_budget_mib: Some(16_384),
        ..LocalAdmissionSettings::default()
    }
    .resolve(32_768, 8);
    let ledger = Ledger::new(budget);
    let only = grant(&ledger, Class::Heavy, &roomy(), 0).unwrap();
    assert!(matches!(
        grant(&ledger, Class::Light, &roomy(), 1000).unwrap_err(),
        Blocked::MemoryBudget { .. }
    ));
    drop(only);
}

#[test]
fn settings_default_off_resolve_from_the_host_and_reject_nonsense() {
    let off = LocalAdmissionSettings::default();
    assert!(off.is_off());
    assert_eq!(
        serde_json::to_value(&off).unwrap(),
        serde_json::json!({"enabled": false})
    );
    let budget = off.resolve(131_072, 16);
    // 80% of the host, one job per CPU.
    assert_eq!((budget.mem_budget_mib, budget.jobs_budget), (104_856, 16));
    assert_eq!(budget.classes.len(), Class::ALL.len());

    let parse = |json: &str| serde_json::from_str::<LocalAdmissionSettings>(json).unwrap();
    assert!(
        parse(r#"{"enabled": true, "socket": "relative.sock"}"#)
            .validate()
            .is_err()
    );
    assert!(
        parse(r#"{"enabled": true, "jobs_budget": 0}"#)
            .validate()
            .is_err()
    );
    // A path the kernel would refuse to bind is a config error, not a drone
    // that quietly serves no tokens.
    let long = format!(r#"{{"socket": "/{}"}}"#, "s".repeat(MAX_SOCKET_PATH));
    assert!(parse(&long).validate().is_err());
    assert!(
        parse(r#"{"classes": {"heavy": {"mem_mib": 1, "min_jobs": 9, "max_jobs": 8}}}"#)
            .validate()
            .is_err()
    );
    let custom = parse(
        r#"{"enabled": true, "socket": "/run/a.sock",
            "classes": {"heavy": {"mem_mib": 40960, "min_jobs": 2, "max_jobs": 12}}}"#,
    );
    custom.validate().unwrap();
    assert_eq!(
        custom.resolve(131_072, 16).class(Class::Heavy).mem_mib,
        40_960
    );
    assert!(serde_json::from_str::<LocalAdmissionSettings>(r#"{"sockets": "/x"}"#).is_err());
}

struct FixedHost;

impl Host for FixedHost {
    fn read_to_string(&self, _: &Path) -> Option<String> {
        None
    }
    fn exists(&self, _: &Path) -> bool {
        false
    }
    fn run(&self, _: &str, _: &[&str]) -> Option<String> {
        None
    }
    fn os(&self) -> &'static str {
        "macos"
    }
    fn arch(&self) -> &'static str {
        "aarch64"
    }
    fn available_parallelism(&self) -> Option<u32> {
        Some(16)
    }
}

async fn served(ledger: &Arc<Ledger>, max_hold: Duration) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("admission.sock");
    serve(
        Arc::clone(ledger),
        &path,
        Arc::new(FixedHost),
        None,
        max_hold,
    )
    .await
    .unwrap();
    (dir, path)
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..500 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

#[tokio::test]
async fn a_token_is_held_by_the_connection_and_released_when_the_client_goes_away() {
    let ledger = Ledger::new(mac());
    let (_dir, path) = served(&ledger, Duration::from_secs(600)).await;
    let wait = Duration::from_secs(20);
    let first = acquire(&path, Class::Heavy, Scope::Pr, "one", wait, |_| {})
        .await
        .unwrap();
    assert_eq!(first.jobs, 8);
    let shown = status(&path).await.unwrap();
    assert_eq!(shown.running.len(), 1);
    assert_eq!(shown.running[0].label, "one");
    assert_eq!(shown.running[0].kind, HolderKind::Token);
    assert_eq!(ledger.token_reserved_mib(), 28_672);

    // A client that dies without a word (its socket just closes) frees the room.
    drop(first);
    until("the token is released", || ledger.token_reserved_mib() == 0).await;
}

#[tokio::test]
async fn a_waiting_client_hears_why_and_is_granted_when_room_appears() {
    let ledger = Ledger::new(mac());
    let (_dir, path) = served(&ledger, Duration::from_secs(600)).await;
    // Three heavy units already run here.
    let units: Vec<Reservation> = (0..3)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", 0)
                .unwrap()
        })
        .collect();
    let reasons = Arc::new(Mutex::new(Vec::<String>::new()));
    let heard = Arc::clone(&reasons);
    let waiter = tokio::spawn({
        let path = path.clone();
        async move {
            acquire(
                &path,
                Class::Heavy,
                Scope::Pr,
                "four",
                Duration::from_secs(30),
                move |why| heard.lock().unwrap().push(why.to_owned()),
            )
            .await
        }
    });
    until("the request is queued with its reason", || {
        ledger
            .status(Live::default(), 0)
            .waiting
            .first()
            .is_some_and(|w| w.reason.is_some())
    })
    .await;
    assert!(!waiter.is_finished());
    drop(units);
    let token = waiter.await.unwrap().unwrap();
    assert_eq!(token.jobs, 8);
    let reasons = reasons.lock().unwrap().clone();
    assert_eq!(
        reasons,
        ["memory budget: 86016 of 102400 MiB reserved, this needs 28672 MiB"]
    );
}

#[tokio::test]
async fn a_client_that_stops_waiting_leaves_the_queue_and_times_out_with_the_reason() {
    let ledger = Ledger::new(mac());
    let (_dir, path) = served(&ledger, Duration::from_secs(600)).await;
    // Three heavy and a medium fill the budget to 98,304 of 102,400 MiB.
    let _units: Vec<Reservation> = (0..3)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", 0)
                .unwrap()
        })
        .chain(std::iter::once(
            ledger
                .reserve_placed("u-m", Class::Medium, "unit", 0)
                .unwrap(),
        ))
        .collect();
    let err = acquire(
        &path,
        Class::Medium,
        Scope::Pr,
        "late",
        Duration::from_millis(1500),
        |_| {},
    )
    .await
    .unwrap_err();
    match err {
        AcquireError::TimedOut { reason, .. } => {
            assert!(reason.starts_with("memory budget:"), "{reason}");
        }
        other => panic!("expected a timeout, got {other}"),
    }
    until("the abandoned request leaves the queue", || {
        ledger.status(Live::default(), 0).waiting.is_empty()
    })
    .await;
}

#[tokio::test]
async fn a_token_never_closed_is_taken_back_after_the_hold_limit() {
    let ledger = Ledger::new(mac());
    let (_dir, path) = served(&ledger, Duration::from_millis(300)).await;
    let token = acquire(
        &path,
        Class::Medium,
        Scope::Pr,
        "stuck",
        Duration::from_secs(20),
        |_| {},
    )
    .await
    .unwrap();
    until("the stuck token is taken back", || {
        ledger.token_reserved_mib() == 0
    })
    .await;
    let released = ledger.status(Live::default(), 0).released;
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].label, "stuck");
    assert!(
        released[0].reason.starts_with("held longer than"),
        "{released:?}"
    );
    drop(token);
}

#[tokio::test]
async fn no_drone_and_a_garbled_request_are_told_apart_from_a_wait() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none.sock");
    let err = acquire(
        &missing,
        Class::Light,
        Scope::Pr,
        "x",
        Duration::from_secs(1),
        |_| {},
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AcquireError::Unavailable { .. }), "{err}");

    let ledger = Ledger::new(mac());
    let (_dir, path) = served(&ledger, Duration::from_secs(600)).await;
    let mut stream = UnixStream::connect(&path).await.unwrap();
    stream.write_all(b"{\"op\":\"steal\"}\n").await.unwrap();
    let mut answer = String::new();
    BufReader::new(&mut stream)
        .read_line(&mut answer)
        .await
        .unwrap();
    assert!(
        matches!(
            serde_json::from_str::<Reply>(answer.trim()).unwrap(),
            Reply::Refused { .. }
        ),
        "{answer}"
    );
    assert!(ledger.status(Live::default(), 0).running.is_empty());

    // A second server on the same socket is refused while the first answers.
    let second = serve(
        Arc::clone(&ledger),
        &path,
        Arc::new(FixedHost),
        None,
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(second.unwrap_err().kind(), std::io::ErrorKind::AddrInUse);
}

#[tokio::test]
async fn the_socket_reports_the_node_view_when_the_drone_has_one() {
    let exposition = "node_memory_MemAvailable_bytes 2147483648\n\
        node_boot_time_seconds 1793925029\n\
        node_pressure_memory_waiting_seconds_total 10\n\
        node_uname_info{nodename=\"hephaestus-2\"} 1\n";
    let app = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || async move { exposition }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let view = Arc::new(HostView::new(&format!("http://{addr}/metrics")).unwrap());

    let ledger = Ledger::new(dev_desktop());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("admission.sock");
    let server = serve(
        Arc::clone(&ledger),
        &path,
        Arc::new(FixedHost),
        Some(view),
        Duration::from_secs(600),
    )
    .await
    .unwrap();
    // The container measured nothing (FixedHost); the node's 2 GiB is what
    // tokens wait on.
    assert_eq!(
        status(&path).await.unwrap().live.mem_available_mib,
        Some(2048)
    );
    server.abort();
}

#[tokio::test]
async fn a_stale_socket_is_replaced_and_any_other_file_at_the_path_is_kept() {
    let ledger = Ledger::new(mac());
    let dir = tempfile::tempdir().unwrap();
    // A socket file nobody listens on, as a drone that was killed leaves.
    let path = dir.path().join("admission.sock");
    drop(UnixListener::bind(&path).unwrap());
    assert!(path.exists());
    let hold = Duration::from_secs(600);
    let server = serve(Arc::clone(&ledger), &path, Arc::new(FixedHost), None, hold)
        .await
        .unwrap();
    assert!(status(&path).await.unwrap().running.is_empty());
    server.abort();

    // A misconfigured path naming a real file: refused, and the file stays.
    let file = dir.path().join("drone.json");
    std::fs::write(&file, "{}").unwrap();
    let refused = serve(Arc::clone(&ledger), &file, Arc::new(FixedHost), None, hold).await;
    assert_eq!(
        refused.unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "{}");
}

#[test]
fn a_drone_is_fleet_ready_only_while_the_queen_keeps_answering_it() {
    let ledger = Ledger::new(mac());
    // Never heard from the queen: a unit submitted now would only wait.
    assert!(!ledger.status(roomy(), 1000).fleet_ready());
    ledger.note_heartbeat(true, 1000);
    let fresh = ledger.status(roomy(), 1030);
    assert_eq!(fresh.fleet_ready_age_secs, Some(30));
    assert!(fresh.fleet_ready());
    // The queen went quiet.
    assert!(
        !ledger
            .status(roomy(), 1000 + 1 + FLEET_READY_MAX_AGE_SECS as i64)
            .fleet_ready()
    );
    // It answers, but this drone is not taking work (draining, disk floor,
    // a failed host invariant).
    ledger.note_heartbeat(false, 2000);
    assert!(!ledger.status(roomy(), 2001).fleet_ready());
    // An older drone's status line has no such field: not ready.
    let old: LedgerStatus = serde_json::from_value({
        let mut v = serde_json::to_value(ledger.status(roomy(), 0)).unwrap();
        v.as_object_mut().unwrap().remove("fleet_ready_age_secs");
        v
    })
    .unwrap();
    assert!(!old.fleet_ready());
}

/// A lease grant as the queen sends it, sized by its job or not.
fn lease_grant(id: &str, reserve_mem_mib: Option<u64>) -> crate::api::LeaseGrant {
    let mut grant = serde_json::json!({
        "lease_id": id, "class": "heavy", "scope": "main", "labels": [],
        "runner_name": format!("borg-host-{id}"), "jit_config": "jit", "expires_at": 0,
    });
    if let Some(mib) = reserve_mem_mib {
        grant["reserve_mem_mib"] = mib.into();
    }
    // Through the wire both ways: what the queen serializes, the drone reads.
    let parsed: crate::api::LeaseGrant = serde_json::from_value(grant).unwrap();
    serde_json::from_str(&serde_json::to_string(&parsed).unwrap()).unwrap()
}

fn reserve_lease(
    ledger: &Arc<Ledger>,
    grant: &crate::api::LeaseGrant,
) -> Result<Reservation, Blocked> {
    ledger.reserve_placed_sized(
        &grant.lease_id,
        grant.class,
        grant.reserve_mem_mib,
        "runner lease",
        0,
    )
}

#[test]
fn a_lease_the_queen_sized_by_its_job_reserves_the_same_number_here() {
    let ledger = Ledger::new(mac());
    // The queen holds 4 GiB for this heavy lease; so does the ledger, not
    // the 28 GiB this host reserves for the class.
    let sized = lease_grant("l-1", Some(4096));
    assert_eq!(sized.reserve_mem_mib, Some(4096));
    let _one = reserve_lease(&ledger, &sized).unwrap();
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 4096);
    // A grant without a size (an older queen, or `job_memory` off) reserves
    // the class's memory by this host's table, as before.
    let by_class = lease_grant("l-2", None);
    assert_eq!(by_class.reserve_mem_mib, None);
    let _two = reserve_lease(&ledger, &by_class).unwrap();
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 4096 + 28_672);
    // Sized leases fit where class-sized ones would not: 100 GiB holds the
    // two above and seventeen more at 4 GiB, and then the budget still binds.
    let more: Vec<Reservation> = (0..17)
        .map(|i| reserve_lease(&ledger, &lease_grant(&format!("m-{i}"), Some(4096))).unwrap())
        .collect();
    assert_eq!(
        reserve_lease(&ledger, &lease_grant("l-3", Some(4096))).unwrap_err(),
        Blocked::MemoryBudget {
            reserved_mib: 102_400,
            need_mib: 4096,
            budget_mib: 102_400,
        }
    );
    drop(more);
}

#[test]
fn a_running_lease_follows_the_queens_sizing_of_its_job() {
    let ledger = Ledger::new(mac());
    let _lease = reserve_lease(&ledger, &lease_grant("l-1", Some(4096))).unwrap();
    let reserved = || ledger.status(roomy(), 0).reserved_mem_mib;
    // Its runner took a job the queen knows needs 30 GiB.
    assert!(ledger.resize_placed("l-1", Some(30_000)));
    assert_eq!(reserved(), 30_000);
    assert!(!ledger.resize_placed("l-1", Some(30_000)), "no change");
    // A job nothing is known about: the class's memory by this host's table.
    assert!(ledger.resize_placed("l-1", None));
    assert_eq!(reserved(), 28_672);
    // Not a lease this ledger holds.
    assert!(!ledger.resize_placed("l-9", Some(1)));
    // A local token is the caller's own build: the queen never sizes it.
    let _token = grant(&ledger, Class::Light, &roomy(), 0).unwrap();
    let token_id = ledger
        .status(roomy(), 0)
        .running
        .iter()
        .find(|h| h.kind == HolderKind::Token)
        .map(|h| h.id.clone())
        .unwrap();
    assert!(!ledger.resize_placed(&token_id, Some(1)));
    // A lease that grows past the budget keeps it: later work waits.
    assert!(ledger.resize_placed("l-1", Some(120_000)));
    assert!(matches!(
        ledger.reserve_placed("u-1", Class::Light, "unit", 0),
        Err(Blocked::MemoryBudget { .. })
    ));
}
