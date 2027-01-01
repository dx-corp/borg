use super::*;

#[test]
fn static_job_start_cursor_records_one_stable_identity_at_a_time() {
    let make_job = |id| {
        serde_json::from_value::<WorkflowJob>(serde_json::json!({
            "id": id,
            "run_id": 700,
            "status": "in_progress",
            "created_at": "2026-12-27T00:00:00Z",
            "started_at": "2026-12-27T00:01:00Z"
        }))
        .unwrap()
    };
    let observed = [
        ("example-org/app", make_job(81)),
        ("example-org/app", make_job(82)),
    ];
    let first = next_started_job_fit(&observed, None).unwrap();
    assert_eq!(first.cursor.job_id, 81);
    let second = next_started_job_fit(&observed, Some(&first.cursor)).unwrap();
    assert_eq!(second.cursor.job_id, 82);
}

#[tokio::test]
async fn stale_tick_cannot_delete_a_successor_epoch_runner() {
    use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
    use aws_lc_rs::rsa::{KeyPair, KeySize};
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::{delete, get, post};
    use axum::{Json, Router};
    use base64::Engine as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn issue_token() -> Json<serde_json::Value> {
        Json(serde_json::json!({
            "token": "installation-token",
            "expires_at": "2099-01-01T00:00:00Z"
        }))
    }

    async fn delete_runner(State(deletes): State<Arc<AtomicUsize>>) -> StatusCode {
        deletes.fetch_add(1, Ordering::Relaxed);
        StatusCode::NO_CONTENT
    }

    let key_pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let der = AsDer::<Pkcs8V1Der>::as_der(&key_pair).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        encoded
            .as_bytes()
            .chunks(64)
            .map(std::str::from_utf8)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join("\n")
    );
    let deletes = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/orgs/example-org/installation",
            get(|| async { Json(serde_json::json!({"id": 1})) }),
        )
        .route("/app/installations/1/access_tokens", post(issue_token))
        .route(
            "/orgs/example-org/actions/runners/{id}",
            delete(delete_runner),
        )
        .with_state(Arc::clone(&deletes));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });

    let cfg = crate::config::QueenConfig::from_json(
        &serde_json::json!({
            "github": {
                "org": "example-org",
                "app_id": "1",
                "api_base": api_base,
            },
            "repos": ["example-org/app"],
            "db_path": "unused.db"
        })
        .to_string(),
    )
    .unwrap();
    let github = crate::github::GithubClient::new(
        &cfg.github.api_base,
        &cfg.github.org,
        &cfg.github.app_id,
        pem.as_bytes(),
    )
    .unwrap();
    let queen = Queen::new(
        cfg,
        crate::store::Store::open_in_memory().await.unwrap(),
        github,
    )
    .with_shared_leadership("https://old-queen.example.test".into());
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    queen.set_shared_role_with_expiry(&crate::lead::Role::Leader { epoch: 7 }, Some(now + 60));
    let tick_epoch = queen.leadership_epoch();
    assert!(queen.is_leader_epoch(tick_epoch));

    queen.set_shared_role(&crate::lead::Role::Follower {
        leader: Some("successor".into()),
        leader_url: Some("https://successor.example.test".into()),
        epoch: 8,
    });
    let runner = crate::github::Runner {
        id: 42,
        name: crate::lead::runner_name(&queen.runner_prefix(), "successor", 8, "lease"),
        status: "offline".into(),
        busy: false,
        labels: Vec::new(),
    };
    let ours = HashMap::from([(runner.name.as_str(), &runner)]);

    queen.reap(&ours, &[], tick_epoch).await;

    assert_eq!(deletes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn stale_tick_cannot_expire_a_drone_after_demotion() {
    use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
    use aws_lc_rs::rsa::{KeyPair, KeySize};
    use base64::Engine as _;

    let key_pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let der = AsDer::<Pkcs8V1Der>::as_der(&key_pair).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        encoded
            .as_bytes()
            .chunks(64)
            .map(std::str::from_utf8)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join("\n")
    );
    let cfg = crate::config::QueenConfig::from_json(
        &serde_json::json!({
            "github": {
                "org": "example-org",
                "app_id": "1",
                "api_base": "http://127.0.0.1:1",
            },
            "repos": ["example-org/app"],
            "db_path": "unused.db",
            "drone_expiry": {"after_secs": 30}
        })
        .to_string(),
    )
    .unwrap();
    let store = crate::store::Store::open_in_memory().await.unwrap();
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    store
        .enroll("stale-drone", "token-hash", now - 3600)
        .await
        .unwrap();
    store
        .record_heartbeat(
            "stale-drone",
            &crate::probe::Capacity {
                hostname: "host-a".into(),
                os: "linux".into(),
                arch: "x86_64".into(),
                kind: crate::probe::HostKind::Vm,
                vcpu: 4,
                mem_mib: 8192,
                free_disk_mib: None,
                docker_usable: true,
                mise_version: None,
                git_version: None,
            },
            &crate::allocator::HostCaps::default(),
            true,
            &[],
            now - 3600,
        )
        .await
        .unwrap();
    let github = crate::github::GithubClient::new(
        &cfg.github.api_base,
        &cfg.github.org,
        &cfg.github.app_id,
        pem.as_bytes(),
    )
    .unwrap();
    let queen = Queen::new(cfg, store, github)
        .with_shared_leadership("https://old-queen.example.test".into());
    queen.set_shared_role_with_expiry(&crate::lead::Role::Leader { epoch: 7 }, Some(now + 60));
    let tick_epoch = queen.leadership_epoch();
    queen.set_shared_role(&crate::lead::Role::Follower {
        leader: Some("successor".into()),
        leader_url: Some("https://successor.example.test".into()),
        epoch: 8,
    });

    queen.expire_drones(now, tick_epoch).await.unwrap();

    assert_eq!(
        queen
            .store()
            .drone_for_token_hash("token-hash")
            .await
            .unwrap()
            .as_deref(),
        Some("stale-drone")
    );
}

#[test]
fn admission_pressure_is_the_mean_of_the_fresh_window() {
    assert_eq!(pressure_window_mean(&[], 1000, 180), None);
    // One burst among quiet samples does not cross a threshold.
    let samples = [
        (900, 50),
        (910, 60),
        (920, 559),
        (930, 40),
        (940, 50),
        (950, 41),
    ];
    assert_eq!(pressure_window_mean(&samples, 1000, 180), Some(133));
    // Sustained pressure does.
    let busy = [(900, 540), (910, 560), (920, 559), (930, 530)];
    assert_eq!(pressure_window_mean(&busy, 1000, 180), Some(547));
    // Only samples within the window count; future ones never do.
    let aged = [(700, 1000), (900, 100), (1200, 1000)];
    assert_eq!(pressure_window_mean(&aged, 1000, 180), Some(100));
    assert_eq!(pressure_window_mean(&aged, 1000, 300), Some(550));
    // Readings are clamped to permille.
    assert_eq!(pressure_window_mean(&[(1000, 5000)], 1000, 180), Some(1000));
}

/// Classes due a pull-request turn.
fn pr_turn_classes(counts: &BTreeMap<Class, u32>, between: u32) -> Vec<Class> {
    Class::ALL
        .into_iter()
        .filter(|c| counts.get(c).copied().unwrap_or(0) >= between)
        .collect()
}

#[test]
fn pr_turns_come_after_consecutive_main_grants() {
    let grant = |class, scope| crate::allocator::Grant {
        drone_id: "a".into(),
        class,
        scope,
        labels: vec![],
        mem_mib: 0,
        vcpu: 0,
    };
    let mut counts = BTreeMap::new();
    assert!(pr_turn_classes(&counts, 2).is_empty());
    advance_pr_turns(&mut counts, &[grant(Class::Heavy, Scope::Main)], 2);
    assert!(pr_turn_classes(&counts, 2).is_empty());
    advance_pr_turns(
        &mut counts,
        &[
            grant(Class::Heavy, Scope::Main),
            grant(Class::Heavy, Scope::Deploy),
        ],
        2,
    );
    assert_eq!(pr_turn_classes(&counts, 2), [Class::Heavy]);
    // Due until a pull-request grant of the class, which resets it.
    advance_pr_turns(&mut counts, &[grant(Class::Heavy, Scope::Main)], 2);
    assert_eq!(pr_turn_classes(&counts, 2), [Class::Heavy]);
    advance_pr_turns(
        &mut counts,
        &[
            grant(Class::Heavy, Scope::Pr),
            grant(Class::Heavy, Scope::Main),
        ],
        2,
    );
    // The main grant after the pull request starts the next run.
    assert_eq!(counts[&Class::Heavy], 1);
    assert_eq!(pr_turn_classes(&counts, 0), Class::ALL);
    // Grants count in the order placed: one pass that frees several slots
    // leaves main's run since its last pull-request grant, not zero.
    advance_pr_turns(
        &mut counts,
        &[
            grant(Class::Heavy, Scope::Pr),
            grant(Class::Heavy, Scope::Main),
            grant(Class::Heavy, Scope::Main),
        ],
        2,
    );
    assert_eq!(pr_turn_classes(&counts, 2), [Class::Heavy]);
}

/// `main_grants_between: 1` (`config/borg/queen.json` until 2026-12-08):
/// while pull requests starve, grants of a class alternate between main and
/// them.
#[test]
fn one_main_grant_between_alternates_main_and_pull_request_grants() {
    let grant = |scope| crate::allocator::Grant {
        drone_id: "a".into(),
        class: Class::Heavy,
        scope,
        labels: vec![],
        mem_mib: 0,
        vcpu: 0,
    };
    let mut counts = BTreeMap::new();
    let mut order = Vec::new();
    for _ in 0..6 {
        // One heavy slot frees per pass; the turn decides who takes it.
        let scope = if pr_turn_classes(&counts, 1).contains(&Class::Heavy) {
            Scope::Pr
        } else {
            Scope::Main
        };
        advance_pr_turns(&mut counts, &[grant(scope)], 1);
        order.push(scope);
    }
    assert_eq!(
        order,
        [
            Scope::Main,
            Scope::Pr,
            Scope::Main,
            Scope::Pr,
            Scope::Main,
            Scope::Pr
        ]
    );
    // Deploy grants neither earn nor spend a turn, and other classes keep their own count.
    let mut counts = BTreeMap::new();
    advance_pr_turns(&mut counts, &[grant(Scope::Deploy)], 1);
    assert!(pr_turn_classes(&counts, 1).is_empty());
    advance_pr_turns(&mut counts, &[grant(Scope::Main)], 1);
    assert_eq!(pr_turn_classes(&counts, 1), [Class::Heavy]);
}

/// `config/borg/queen.json` sets `main_grants_between: 3`: while pull
/// requests starve, main keeps three of every four grants of a class.
#[test]
fn three_main_grants_between_keep_three_of_four_grants_for_main() {
    let grant = |scope| crate::allocator::Grant {
        drone_id: "a".into(),
        class: Class::Heavy,
        scope,
        labels: vec![],
        mem_mib: 0,
        vcpu: 0,
    };
    let mut counts = BTreeMap::new();
    let mut order = Vec::new();
    for _ in 0..8 {
        let scope = if pr_turn_classes(&counts, 3).contains(&Class::Heavy) {
            Scope::Pr
        } else {
            Scope::Main
        };
        advance_pr_turns(&mut counts, &[grant(scope)], 3);
        order.push(scope);
    }
    assert_eq!(
        order,
        [
            Scope::Main,
            Scope::Main,
            Scope::Main,
            Scope::Pr,
            Scope::Main,
            Scope::Main,
            Scope::Main,
            Scope::Pr
        ]
    );
}

#[test]
fn jit_labels_list_platform_labels_first_then_class_labels() {
    let class = vec!["borg-ci-medium".to_owned(), "borg-ci-medium-pr".to_owned()];
    assert_eq!(
        jit_labels("linux", "x86_64", &[], &class),
        [
            "self-hosted",
            "Linux",
            "X64",
            "borg-ci-medium",
            "borg-ci-medium-pr"
        ]
    );
    assert_eq!(
        jit_labels("macos", "aarch64", &[], &class[..1]),
        ["self-hosted", "macOS", "ARM64", "borg-ci-medium"]
    );
    assert_eq!(jit_labels("plan9", "mips", &[], &[]), ["self-hosted"]);
    assert_eq!(
        jit_labels("linux", "x86_64", &["on-prem".to_owned()], &class[..1]),
        ["self-hosted", "Linux", "X64", "on-prem", "borg-ci-medium"],
        "extra labels sit between the platform and class labels"
    );
}

fn lease_row(id: &str, runner: &str) -> LeaseRow {
    LeaseRow {
        id: id.to_owned(),
        drone: "host-a".to_owned(),
        class: Class::Medium,
        scope: Scope::Pr,
        labels: Vec::new(),
        runner_name: runner.to_owned(),
        runner_id: 1,
        jit_config: None,
        state: LeaseStatus::Running,
        created_at: 0,
        expires_at: 0,
        reserve_mib: None,
        work_disk_mib: None,
        job_disk_mib: None,
    }
}

fn job(id: u64, status: &str, runner: &str) -> WorkflowJob {
    serde_json::from_value(serde_json::json!({
        "id": id, "run_id": 77, "status": status, "created_at": "2026-01-01T00:00:00Z",
        "started_at": "2026-01-01T00:10:00Z", "runner_name": runner,
    }))
    .unwrap()
}

fn runner(name: &str, status: &str, labels: &[&str]) -> Runner {
    serde_json::from_value(serde_json::json!({
        "id": 1, "name": name, "status": status, "busy": false,
        "labels": labels.iter().map(|l| serde_json::json!({"name": l})).collect::<Vec<_>>(),
    }))
    .unwrap()
}

#[test]
fn offline_static_runners_are_tracked_until_they_return() {
    let mut seen = BTreeMap::new();
    let mut fleet = vec![
        runner(
            "gha-heavy-pve60-1",
            "offline",
            &["self-hosted", "Linux", "ci-heavy"],
        ),
        runner("gha-heavy-pve60-2", "online", &["ci-heavy"]),
        runner("borg-host-a-l1", "offline", &["ci-heavy"]),
    ];
    let first = offline_static_runners(&fleet, "borg-", 100, &mut seen);
    assert_eq!(
        first,
        [OfflineRunner {
            name: "gha-heavy-pve60-1".to_owned(),
            labels: vec!["ci-heavy".to_owned()],
            offline_since: 100,
        }]
    );
    fleet.push(runner("wsl-a", "offline", &[]));
    let second = offline_static_runners(&fleet, "borg-", 160, &mut seen);
    let since: Vec<_> = second
        .iter()
        .map(|o| (o.name.as_str(), o.offline_since))
        .collect();
    assert_eq!(since, [("gha-heavy-pve60-1", 100), ("wsl-a", 160)]);
    fleet.remove(0);
    fleet.push(runner("gha-heavy-pve60-1", "online", &[]));
    let third = offline_static_runners(&fleet, "borg-", 200, &mut seen);
    assert_eq!(third.len(), 1);
    fleet[3] = runner("gha-heavy-pve60-1", "offline", &[]);
    let again = offline_static_runners(&fleet, "borg-", 300, &mut seen);
    let back = again
        .iter()
        .find(|o| o.name == "gha-heavy-pve60-1")
        .unwrap();
    assert_eq!(
        back.offline_since, 300,
        "a runner that came back starts over"
    );
}

#[test]
fn only_leases_with_an_in_progress_job_on_their_runner_are_preemptible() {
    let active = [
        lease_row("l1", "borg-host-a-l1"),
        lease_row("l2", "borg-host-a-l2"),
        lease_row("l3", "borg-host-a-l3"),
    ];
    let observed = [
        ("example-org/app", job(5, "in_progress", "borg-host-a-l1")),
        ("example-org/app", job(6, "queued", "borg-host-a-l2")),
    ];
    let preempted = HashSet::from(["l1"]);
    let (running, others, jobs) = split_running(&active, &[], &observed, &preempted);
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].lease_id, "l1");
    assert_eq!(running[0].started_at, 1_767_226_200);
    assert!(running[0].preempted);
    assert_eq!(others.len(), 2);
    assert_eq!(jobs["l1"], ("example-org/app", 77, 5));
}

#[test]
fn the_queued_family_picks_the_owned_host_that_runs_it_fastest() {
    use crate::allocator::{Demand, PrTurn, allocate};
    use crate::bid::ScoreWeights;
    use crate::profile::FamilyStat;

    // Live 11/07 medians (secs) against the fleet median.
    let profile = |drone: &str, speed: u32, families: &[(&str, u64, u64)]| ClassProfile {
        drone: drone.into(),
        class: Class::Medium,
        jobs: 500,
        speed_permille: speed,
        speed_confidence_permille: 1000,
        reliability_permille: 1000,
        families: families
            .iter()
            .map(|&(family, median_secs, fleet_median_secs)| FamilyStat {
                family: family.into(),
                jobs: 20,
                median_secs,
                fleet_median_secs,
            })
            .collect(),
    };
    let profiles = vec![
        profile(
            "build-medium-1",
            633,
            &[("platform-ui-quality", 1779, 1288), ("live-gate", 368, 402)],
        ),
        profile(
            "wsl-desktop",
            748,
            &[("platform-ui-quality", 1121, 1288), ("live-gate", 500, 402)],
        ),
    ];
    let host = |id: &str| DroneState {
        id: id.into(),
        vcpu: 8,
        mem_mib: 16 * 1024,
        docker: true,
        accepting: true,
        max_leases: None,
        class_caps: BTreeMap::new(),
        profiles: vec![],
        blocked_classes: vec![],
        trust: crate::classes::Trust::Shared,
        cpu_psi_pm: None,
        cpu_load_pm: None,
        cost_permille: crate::allocator::OWNED_COST_PERMILLE,
        live: crate::allocator::LiveFacts::default(),
        work_free_mib: None,
        disk_floor_mib: std::collections::BTreeMap::new(),
        disk_reserve_mib: std::collections::BTreeMap::new(),
    };
    let winner = |queued: &[(&str, u32)]| {
        let mut by_key = BTreeMap::new();
        by_key.insert(
            (Class::Medium, Scope::Pr),
            queued
                .iter()
                .map(|&(f, n)| (f.to_owned(), n))
                .collect::<QueuedFamilies>(),
        );
        let families = families_by_class(&by_key);
        let drones = ["build-medium-1", "wsl-desktop"]
            .into_iter()
            .map(|id| DroneState {
                profiles: placement_profiles(&profiles, id, &families),
                ..host(id)
            })
            .collect();
        let a = allocate(&AllocatorInput {
            classes: crate::classes::Classes::default(),
            demand: vec![Demand {
                class: Class::Medium,
                scope: Scope::Pr,
                count: 1,
            }],
            drones,
            leases: vec![],
            warm_floors: vec![],
            queue_ages: vec![],
            served: vec![],
            starvation_after_secs: None,
            weights: ScoreWeights::default(),
            admission: None,
            pr_turn: PrTurn::default(),
            larger_hold: crate::allocator::LargerHold::default(),
            mint_mem_mib: Default::default(),
            mint_fit: Default::default(),
        });
        a.grants[0].drone_id.clone()
    };
    // live-gate runs faster on build-medium-1 (1092) than on wsl (804).
    assert_eq!(winner(&[("live-gate", 2)]), "build-medium-1");
    // platform-ui-quality runs faster on wsl (1148 against 724).
    assert_eq!(winner(&[("platform-ui-quality", 2)]), "wsl-desktop");
    // An unseen family falls back to the class profiles, where wsl-desktop is
    // faster (748 > 633).
    assert_eq!(winner(&[("brand-new", 2)]), "wsl-desktop");
}

fn queued_unit(class: Class, scope: Scope, state: UnitState, awaiting_bundle: bool) -> Unit {
    Unit {
        id: "u-test".to_owned(),
        key: "k".to_owned(),
        repo: "dx-corp/mono".to_owned(),
        tree_sha: "0".repeat(40),
        argv: vec!["cargo".to_owned(), "clippy".to_owned()],
        platform: "linux-x86_64".to_owned(),
        toolchain: "stable".to_owned(),
        rust_toolchain: None,
        class,
        timeout_secs: 3600,
        client: "mac-agents".to_owned(),
        state,
        drone: None,
        attempt: 0,
        created_at: 0,
        leased_at: None,
        started_at: None,
        finished_at: None,
        exit_code: None,
        duration_secs: None,
        cancel_requested: false,
        failure: None,
        log_bytes: 0,
        awaiting_bundle,
        bundle_bytes: 0,
        scope,
        supersede_key: None,
        record: false,
        background: false,
        watched_at: None,
        peak_rss_mib: None,
        peak_held_mib: None,
    }
}

#[test]
fn queued_units_are_grouped_as_burst_demand() {
    let units = vec![
        queued_unit(Class::Heavy, Scope::Main, UnitState::Queued, false),
        queued_unit(Class::Heavy, Scope::Pr, UnitState::Queued, false),
        queued_unit(Class::Heavy, Scope::Pr, UnitState::Queued, false),
        // Not placeable yet, or already placed: no demand.
        queued_unit(Class::Heavy, Scope::Pr, UnitState::Queued, true),
        queued_unit(Class::Medium, Scope::Pr, UnitState::Leased, false),
    ];
    assert_eq!(
        queued_unit_demand(&units),
        vec![
            Unmet {
                class: Class::Heavy,
                scope: Scope::Main,
                count: 1
            },
            Unmet {
                class: Class::Heavy,
                scope: Scope::Pr,
                count: 2
            },
        ]
    );
}

#[test]
fn no_queued_units_produce_no_unit_burst_demand() {
    assert!(queued_unit_demand(&[]).is_empty());
}

/// Two medium work units wait. Runners are minted at a learned 2 GiB, so the
/// pass counts two idle medium slots in 4 GiB; a unit needs its class size
/// and fits neither. Burst must not deduct the units from its demand.
#[test]
fn burst_counts_class_sized_room_for_a_class_with_queued_units() {
    let idle = |medium, light| {
        vec![
            crate::allocator::ClassIdle {
                class: Class::Light,
                idle_slots: light,
            },
            crate::allocator::ClassIdle {
                class: Class::Medium,
                idle_slots: medium,
            },
        ]
    };
    let units = vec![
        queued_unit(Class::Medium, Scope::Pr, UnitState::Queued, false),
        queued_unit(Class::Medium, Scope::Pr, UnitState::Queued, false),
        // Not placeable yet: no demand, so light keeps its runner-sized count.
        queued_unit(Class::Light, Scope::Pr, UnitState::Queued, true),
    ];
    let learned = idle(2, 6);
    assert_eq!(
        job_memory::burst_idle(&learned, || idle(0, 1), &units),
        idle(0, 6)
    );
    // With no unit waiting the runner-sized count stands and the
    // class-sized one is never worked out.
    assert_eq!(
        job_memory::burst_idle(&learned, || unreachable!("no unit waits"), &[]),
        learned
    );
}

#[test]
fn burst_scope_idle_uses_class_sized_room_for_queued_unit_classes() {
    let current = [
        crate::allocator::ScopeIdle {
            class: Class::Medium,
            scope: Scope::Pr,
            idle_slots: 2,
        },
        crate::allocator::ScopeIdle {
            class: Class::Light,
            scope: Scope::Pr,
            idle_slots: 6,
        },
    ];
    let class_sized = [
        crate::allocator::ScopeIdle {
            class: Class::Medium,
            scope: Scope::Pr,
            idle_slots: 1,
        },
        crate::allocator::ScopeIdle {
            class: Class::Light,
            scope: Scope::Pr,
            idle_slots: 3,
        },
    ];
    let units = [queued_unit(
        Class::Medium,
        Scope::Pr,
        UnitState::Queued,
        false,
    )];
    assert_eq!(
        job_memory::burst_scope_idle(&current, || class_sized.to_vec(), &units),
        [
            crate::allocator::ScopeIdle {
                class: Class::Medium,
                scope: Scope::Pr,
                idle_slots: 1,
            },
            crate::allocator::ScopeIdle {
                class: Class::Light,
                scope: Scope::Pr,
                idle_slots: 6,
            },
        ]
    );
}
