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

#[test]
fn units_are_recorded_not_refused_and_only_tokens_lower_the_advertised_cap() {
    let ledger = Ledger::new(mac());
    let units: Vec<Reservation> = (0..4)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", i * 1000)
                .unwrap()
        })
        .collect();
    // The queen placed four; the ledger shows the overcommit instead of hiding it.
    assert_eq!(ledger.status(roomy(), 0).reserved_mem_mib, 114_688);
    assert_eq!(ledger.token_reserved_mib(), 0);
    drop(units);
    let _token = grant(&ledger, Class::Medium, &roomy(), 9000).unwrap();
    assert_eq!(ledger.token_reserved_mib(), 12_288);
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
    serve(Arc::clone(ledger), &path, Arc::new(FixedHost), max_hold)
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
    let _units: Vec<Reservation> = (0..4)
        .map(|i| {
            ledger
                .reserve_placed(&format!("u-{i}"), Class::Heavy, "unit", 0)
                .unwrap()
        })
        .collect();
    let err = acquire(
        &path,
        Class::Light,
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
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(second.unwrap_err().kind(), std::io::ErrorKind::AddrInUse);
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
