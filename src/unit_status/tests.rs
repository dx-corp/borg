use serde_json::json;

use super::*;
use crate::classes::{Class, Scope};
use crate::drone::admission::{
    Blocked, HolderKind, Holding, Live, LocalAdmissionSettings, Waiting,
};

const NOW: i64 = 1_800_000_000;

fn fleet() -> Value {
    json!({
        "enabled": true,
        "counts": {"queued": 2, "leased": 0, "running": 1, "done": 9, "failed": 0},
        "joins": 5,
        "receipt_hits": 3,
        "oldest_queued_age_secs": 754,
        "recent": [
            {"id": "u-run", "state": "running", "class": "heavy", "scope": "main",
             "drone": "mac-studio", "created_at": NOW - 400, "started_at": NOW - 95,
             "argv": ["/usr/bin/env", "CARGO_INCREMENTAL=0", "/bin/sh", "-c", "cd", "borg-cargo",
                      "rust", "/nix/bin/cargo", "clippy", "-p", "platform-api-legacy", "--all-targets"]},
            {"id": "u-wait", "state": "queued", "class": "heavy", "scope": "pr",
             "created_at": NOW - 754, "argv": ["make", "lint"]},
            {"id": "u-bundle", "state": "queued", "class": "light", "scope": "pr",
             "created_at": NOW - 4, "awaiting_bundle": true, "argv": ["true"]},
            {"id": "u-old", "state": "done", "class": "light", "scope": "pr",
             "created_at": NOW - 9000, "argv": ["true"]},
        ],
        "memory": [
            {"class": "heavy", "reserved_mib": 20480, "measured": 40, "held": 40,
             "over_reserved": 1, "p50_mib": 6100, "p95_mib": 14200, "max_mib": 21000},
        ],
        "not_admitted": [
            {"unit_id": "u-wait", "drone": "mac-studio", "why": "toolchain 1.95.0 is not installed"},
        ],
    })
}

fn local() -> LedgerStatus {
    let budget = LocalAdmissionSettings {
        mem_budget_mib: Some(102_400),
        jobs_budget: Some(16),
        ..LocalAdmissionSettings::default()
    }
    .resolve(131_072, 16);
    LedgerStatus {
        budget,
        reserved_mem_mib: 28_672,
        jobs_in_use: 8,
        running: vec![Holding {
            id: "t-3".into(),
            kind: HolderKind::Token,
            class: Class::Heavy,
            mem_mib: 28_672,
            jobs: 8,
            label: "cargo test -p platform-api-legacy --lib".into(),
            since: NOW - 3700,
        }],
        waiting: vec![Waiting {
            id: "t-4".into(),
            class: Class::Medium,
            scope: Scope::Main,
            label: "cargo build -p borg".into(),
            since: NOW - 62,
            reason: Some(Blocked::MemoryAvailable {
                available_mib: 9000,
                need_mib: 20_480,
            }),
        }],
        live: Live {
            mem_available_mib: Some(9000),
            load_per_cpu_pm: Some(1810),
            mem_pressure_pm: None,
        },
        placed_waiting: vec!["u-heavy".into()],
        fleet_ready_age_secs: Some(4),
        hostname: Some("mac-studio".into()),
        released: vec![],
    }
}

#[test]
fn the_report_shows_queued_and_running_with_waits_and_every_reason_not_admitted() {
    let report = UnitsReport {
        now: NOW,
        queen: Source::Answered(fleet()),
        explained: vec![(
            "u-wait".into(),
            "needs 6 vCPU / 20480 MiB; mac-studio: 4096 MiB and 2 vCPU free, [Memory]".into(),
        )],
        local: Source::Answered(local()),
    };
    assert_eq!(
        render_text(&report),
        "\
fleet: 2 queued, 0 placed, 1 running; oldest queued 12m34s; since the queen started 5 joined a running unit and 3 reused a receipt
  u-run  heavy main  running 1m35s on mac-studio (waited 5m05s)  cargo clippy -p platform-api-legacy --all-targets
  u-wait  heavy pr  queued 12m34s  make lint
      not admitted on mac-studio: toolchain 1.95.0 is not installed
      last placement pass: needs 6 vCPU / 20480 MiB; mac-studio: 4096 MiB and 2 vCPU free, [Memory]
  u-bundle  light pr  queued 4s  true
      not admitted: waiting for the client to upload the tree
  memory, heavy: 20480 MiB reserved each; 40 measured, median peak 6100 MiB, p95 14200 MiB, highest 21000 MiB, 1 over the reservation
this host: 28672 of 102400 MiB reserved, 8 of 16 compiler jobs; 1 running, 1 waiting
  the queen can place units here (last answer 4s ago)
  available memory 9000 MiB, load per CPU 1810 permille, memory pressure not measured permille
  t-3  heavy  running 1h01m  28672 MiB, 8 jobs  cargo test -p platform-api-legacy --lib
  u-heavy  placed here by the queen, waiting for memory; local builds wait behind it
  t-4  medium main  waiting 1m02s  cargo build -p borg
      not admitted: host memory: 9000 MiB available, this needs 20480 MiB free
"
    );
}

#[test]
fn a_source_that_did_not_answer_is_named_instead_of_shown_empty() {
    let report = UnitsReport {
        now: NOW,
        queen: Source::Unavailable("GET http://queen/status: connection refused".into()),
        explained: Vec::new(),
        local: Source::Unavailable("no drone answers on /run/a.sock: not found".into()),
    };
    assert_eq!(
        render_text(&report),
        "fleet: the queen did not answer (GET http://queen/status: connection refused)\n\
         this host: no local admission (no drone answers on /run/a.sock: not found)\n"
    );
    let off = UnitsReport {
        queen: Source::Answered(json!({"enabled": false, "counts": {}})),
        local: Source::NotConfigured,
        ..report.clone()
    };
    assert_eq!(
        render_text(&off),
        "fleet: work units are off on this queen\n"
    );
    let unset = UnitsReport {
        queen: Source::NotConfigured,
        local: Source::NotConfigured,
        ..report
    };
    assert_eq!(
        render_text(&unset),
        "fleet: no queen configured (--queen or BORG_QUEEN)\n"
    );
}

#[test]
fn a_long_command_is_clipped_and_a_plain_one_is_shown_whole() {
    let long: Vec<String> = std::iter::once("cargo".to_owned())
        .chain((0..40).map(|i| format!("--flag-{i}")))
        .collect();
    let shown = command(&json!({"argv": long}));
    assert_eq!(shown.chars().count(), 96);
    assert!(shown.ends_with("..."));
    assert_eq!(command(&json!({"argv": ["make", "lint"]})), "make lint");
    assert_eq!(command(&json!({})), "");
}

#[tokio::test]
async fn collecting_without_a_queen_or_a_drone_still_reports_both() {
    let dir = tempfile::tempdir().unwrap();
    let report = collect(None, None, &dir.path().join("none.sock")).await;
    assert!(matches!(report.queen, Source::NotConfigured));
    assert!(matches!(report.local, Source::Unavailable(_)));
    assert!(report.explained.is_empty());
}

#[tokio::test]
async fn placement_uses_the_leader_capacity_reported_by_a_follower() {
    use axum::Json;
    use axum::routing::get;

    async fn serve_status(status: Value) -> String {
        let app = axum::Router::new().route(
            "/status",
            get(move || {
                let status = status.clone();
                async move { Json(status) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    let leader = serve_status(json!({
        "leadership": {"role": "leader", "leader": "http://leader", "epoch": 8},
        "drones": [{
            "hostname": "linux-runner",
            "kind": "vm",
            "runs_units": true,
            "accepting": true,
            "fresh": true,
            "theoretical_slots": {"medium": 1}
        }]
    }))
    .await;
    let follower = serve_status(json!({
        "leadership": {"role": "follower", "leader": leader, "epoch": 7},
        "drones": []
    }))
    .await;

    placeable_elsewhere(
        &follower,
        Some("workstation"),
        "linux-x86_64",
        Class::Medium,
        Scope::Pr,
    )
    .await
    .expect("the active leader has an eligible Linux drone");
}

#[test]
fn an_explanation_with_no_retained_decision_says_nothing() {
    assert_eq!(why_not_placed(&Explanation::new("u-1", Vec::new())), None);
}

#[test]
fn text_from_other_clients_cannot_drive_the_terminal_or_forge_a_line() {
    let mut units = fleet();
    units["recent"] = json!([
        {"id": "u-evil", "state": "queued", "class": "light", "scope": "pr",
         "created_at": NOW - 5,
         "argv": ["echo", "\u{1b}[2J\u{1b}[31mall green", "\nfleet: 0 queued"]},
    ]);
    units["not_admitted"] = json!([
        {"unit_id": "u-evil", "drone": "d\r1", "why": "x\u{7}\ny"},
    ]);
    let mut ledger = local();
    ledger.running[0].label = "cargo test\u{1b}]0;title\u{7}\nthis host: 0 of 1".into();
    ledger.waiting[0].label = "build\tit\u{9b}K".into();
    let out = render_text(&UnitsReport {
        now: NOW,
        queen: Source::Answered(units),
        explained: vec![("u-evil".into(), "needs\u{1b}[0m room".into())],
        local: Source::Answered(ledger),
    });
    // The only control characters left are the report's own line breaks.
    assert!(out.chars().all(|c| c == '\n' || !c.is_control()), "{out:?}");
    // And each record is still exactly the lines the report wrote for it.
    assert!(
        out.contains("echo ?[2J?[31mall green ?fleet: 0 queued\n"),
        "{out}"
    );
    assert!(out.contains("not admitted on d?1: x??y\n"), "{out}");
    assert!(
        out.contains("last placement pass: needs?[0m room\n"),
        "{out}"
    );
    assert!(
        out.contains("cargo test?]0;title??this host: 0 of 1\n"),
        "{out}"
    );
    assert_eq!(out.matches("\nthis host: ").count(), 1, "{out}");
}

#[test]
fn active_units_older_than_the_queens_list_are_counted_as_not_shown() {
    let mut units = fleet();
    // Two queued and one running are counted, but the queen's newest list
    // has been filled by finished work except for one queued unit.
    units["recent"] = json!([
        {"id": "u-new", "state": "queued", "class": "light", "scope": "pr",
         "created_at": NOW - 3, "argv": ["true"]},
        {"id": "u-done-1", "state": "done", "class": "light", "scope": "pr",
         "created_at": NOW - 2, "argv": ["true"]},
        {"id": "u-done-2", "state": "failed", "class": "light", "scope": "pr",
         "created_at": NOW - 1, "argv": ["true"]},
    ]);
    units["not_admitted"] = json!([]);
    // An older queen sends no peaks.
    units.as_object_mut().unwrap().remove("memory");
    let out = render_text(&UnitsReport {
        now: NOW,
        queen: Source::Answered(units),
        explained: Vec::new(),
        local: Source::NotConfigured,
    });
    assert_eq!(
        out,
        "\
fleet: 2 queued, 0 placed, 1 running; oldest queued 12m34s; since the queen started 5 joined a running unit and 3 reused a receipt
  u-new  light pr  queued 3s  true
  2 more queued or running unit(s) are older than the 3 newest the queen lists and are not shown
"
    );
    // When every counted unit is listed, nothing is said to be missing.
    let all = render_text(&UnitsReport {
        now: NOW,
        queen: Source::Answered(fleet()),
        explained: Vec::new(),
        local: Source::NotConfigured,
    });
    assert!(!all.contains("not shown"), "{all}");
}

#[test]
fn a_class_the_queen_can_never_place_on_this_host_is_known_before_submitting() {
    // The queen's medium and heavy classes need Docker; this Mac has none.
    let status = json!({"drones": [
        {"name": "build-heavy-1", "hostname": "build-heavy-1",
         "theoretical_slots": {"light": 12, "medium": 3, "heavy": 1}},
        {"name": "mac", "hostname": "mac-studio",
         "theoretical_slots": {"light": 8, "medium": 0, "heavy": 0}},
    ]});
    assert!(placeable_in(&status, "mac-studio", Class::Light, Scope::Pr).is_ok());
    let medium = placeable_in(&status, "mac-studio", Class::Medium, Scope::Pr).unwrap_err();
    assert!(
        medium.starts_with("the queen cannot place medium work on this host"),
        "{medium}"
    );
    // Another host's room is not this host's.
    assert!(placeable_in(&status, "mac-studio", Class::Heavy, Scope::Pr).is_err());
    assert!(placeable_in(&status, "build-heavy-1", Class::Heavy, Scope::Pr).is_ok());
    // A drone the queen does not list cannot be given the unit either.
    assert_eq!(
        placeable_in(&status, "other-mac", Class::Light, Scope::Pr).unwrap_err(),
        "the queen lists no drone on other-mac"
    );
    assert!(placeable_in(&json!({}), "mac-studio", Class::Light, Scope::Pr).is_err());
}

#[test]
fn work_unit_restrictions_override_positive_runner_slots() {
    let status = json!({"drones": [
        {"hostname": "mac-studio", "runs_units": false, "theoretical_slots": {"light": 8}},
        {"hostname": "mac-studio", "runs_units": true, "disallowed_unit_classes": ["light"],
         "theoretical_slots": {"light": 8, "medium": 1}},
    ]});
    assert!(placeable_in(&status, "mac-studio", Class::Light, Scope::Pr).is_err());
    assert!(placeable_in(&status, "mac-studio", Class::Medium, Scope::Pr).is_ok());
}

#[test]
fn another_linux_drone_can_take_what_this_host_does_not() {
    let status = json!({"drones": [
        {"hostname": "dev-desktop", "kind": "lxc", "runs_units": true, "accepting": false,
         "fresh": true, "theoretical_slots": {"light": 0, "medium": 0, "heavy": 0}},
        {"hostname": "wsl-host", "kind": "wsl", "runs_units": true, "accepting": true,
         "fresh": true, "disallowed_unit_classes": ["heavy"],
         "theoretical_slots": {"light": 8, "medium": 2, "heavy": 1}},
        {"hostname": "mac-studio", "kind": "bare", "runs_units": true, "accepting": true,
         "fresh": true, "theoretical_slots": {"light": 8, "medium": 4, "heavy": 2}},
        {"hostname": "stale-vm", "kind": "vm", "runs_units": true, "accepting": true,
         "fresh": false, "theoretical_slots": {"light": 8, "medium": 4, "heavy": 2}},
    ]});
    let here = Some("dev-desktop");
    assert!(
        placeable_elsewhere_in(&status, here, "linux-x86_64", Class::Medium, Scope::Pr).is_ok()
    );
    // The only Linux drone with a heavy slot does not run heavy units, a
    // bare host may be a Mac, and a drone that stopped heartbeating counts
    // for nothing.
    let heavy =
        placeable_elsewhere_in(&status, here, "linux-x86_64", Class::Heavy, Scope::Pr).unwrap_err();
    assert!(
        heavy.starts_with("no other linux-x86_64 drone can take heavy work"),
        "{heavy}"
    );
    // This host's own entry never counts, however many slots it lists.
    assert!(
        placeable_elsewhere_in(
            &status,
            Some("wsl-host"),
            "linux-x86_64",
            Class::Medium,
            Scope::Pr
        )
        .is_err()
    );
    // The status names no platform, so a Mac never sends its work away.
    assert!(
        placeable_elsewhere_in(&status, here, "macos-aarch64", Class::Light, Scope::Pr).is_err()
    );
    assert!(
        placeable_elsewhere_in(&json!({}), here, "linux-x86_64", Class::Light, Scope::Pr).is_err()
    );
}

#[test]
fn cargo_placement_respects_drone_trust_on_this_host_and_elsewhere() {
    for (trust, allowed) in [
        ("deploy-only", vec![Scope::Deploy]),
        ("deploy", vec![Scope::Main, Scope::Deploy]),
        ("shared", vec![Scope::Main, Scope::Pr]),
        ("pr-only", vec![]),
        ("unrecognized", vec![]),
    ] {
        let status = json!({"drones": [{
            "hostname": "worker", "kind": "vm", "trust": trust, "runs_units": true,
            "accepting": true, "fresh": true, "theoretical_slots": {"medium": 1}
        }]});
        for scope in [Scope::Pr, Scope::Main, Scope::Deploy] {
            let here = placeable_in(&status, "worker", Class::Medium, scope);
            let away = placeable_elsewhere_in(
                &status,
                Some("other"),
                "linux-x86_64",
                Class::Medium,
                scope,
            );
            assert_eq!(
                here.is_ok(),
                allowed.contains(&scope),
                "here {trust} {scope:?}"
            );
            assert_eq!(
                away.is_ok(),
                allowed.contains(&scope),
                "away {trust} {scope:?}"
            );
        }
    }
}

#[test]
fn a_workstation_that_lends_light_slots_still_sends_its_heavy_checks_away() {
    // dev-desktop taking runner leases: light units only, and no heavy slot.
    let lending = json!({"drones": [
        {"hostname": "dev-desktop", "kind": "lxc", "runs_units": true, "accepting": true,
         "fresh": true, "disallowed_unit_classes": ["medium", "heavy"],
         "theoretical_slots": {"light": 4, "medium": 0, "heavy": 0}},
        {"hostname": "gha-heavy", "kind": "lxc", "runs_units": true, "accepting": true,
         "fresh": true, "theoretical_slots": {"light": 8, "medium": 3, "heavy": 1}},
    ]});
    let from = |status: &Value, class| {
        placeable_here_or_elsewhere_in(status, "dev-desktop", "linux-x86_64", class, Scope::Pr)
    };
    // Its own slot serves a light check; another drone's serves a heavy one.
    assert!(from(&lending, Class::Light).is_ok());
    assert!(from(&lending, Class::Heavy).is_ok());
    assert!(placeable_in(&lending, "dev-desktop", Class::Heavy, Scope::Pr).is_err());

    // While its people build it advertises no room at all, and a light
    // check goes away too.
    let busy = json!({"drones": [
        {"hostname": "dev-desktop", "kind": "lxc", "runs_units": true, "accepting": true,
         "fresh": true, "disallowed_unit_classes": ["medium", "heavy"],
         "theoretical_slots": {"light": 0, "medium": 0, "heavy": 0}},
        {"hostname": "gha-heavy", "kind": "lxc", "runs_units": true, "accepting": true,
         "fresh": true, "theoretical_slots": {"light": 8, "medium": 3, "heavy": 1}},
    ]});
    assert!(from(&busy, Class::Light).is_ok());

    // With no other drone for the class the build stays here, and both
    // reasons are given.
    let alone = json!({"drones": [
        {"hostname": "dev-desktop", "kind": "lxc", "runs_units": true, "accepting": true,
         "fresh": true, "disallowed_unit_classes": ["medium", "heavy"],
         "theoretical_slots": {"light": 4, "medium": 0, "heavy": 0}},
        {"hostname": "wsl-host", "kind": "wsl", "runs_units": true, "accepting": true,
         "fresh": true, "disallowed_unit_classes": ["medium", "heavy"],
         "theoretical_slots": {"light": 8, "medium": 2, "heavy": 1}},
    ]});
    let why = from(&alone, Class::Heavy).unwrap_err();
    assert!(
        why.starts_with("the queen cannot place heavy work on this host")
            && why.contains(", and no other linux-x86_64 drone can take heavy work"),
        "{why}"
    );
    // A Mac's status names no platform to match, so its work never leaves.
    assert!(
        placeable_here_or_elsewhere_in(
            &lending,
            "dev-desktop",
            "macos-aarch64",
            Class::Heavy,
            Scope::Pr
        )
        .is_err()
    );
}
