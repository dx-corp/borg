use super::*;
use sqlx::sqlite::SqliteJournalMode;

fn lease(id: &str, drone: &str) -> LeaseRow {
    LeaseRow {
        id: id.into(),
        drone: drone.into(),
        class: Class::Medium,
        scope: Scope::Pr,
        labels: vec!["a".into(), "b".into()],
        runner_name: format!("borg-{drone}-{id}"),
        runner_id: 7,
        jit_config: Some(Secret::new("jit")),
        state: LeaseStatus::Pending,
        created_at: 100,
        expires_at: 400,
        reserve_mib: None,
        work_disk_mib: None,
        job_disk_mib: None,
    }
}

async fn store_with(drone: &str) -> Store {
    let s = Store::open_in_memory().await.unwrap();
    s.enroll(drone, &format!("hash-{drone}"), 1).await.unwrap();
    s
}

#[tokio::test]
async fn latest_job_fit_pass_preserves_timestamp_and_truncation() {
    let store = Store::open_in_memory().await.unwrap();
    store
        .record_job_fit_history(&[], 200, true, 30 * 24 * 60 * 60)
        .await
        .unwrap();

    let pass = store.latest_job_fit_pass().await.unwrap().unwrap();
    assert_eq!(pass.at, 200);
    assert!(pass.truncated);
}

#[tokio::test]
async fn concurrent_open_enables_wal_for_a_new_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("borg.db");
    let (first, second) = tokio::try_join!(Store::open(&path), Store::open(&path)).unwrap();

    assert!(
        first
            .authority_data()
            .await
            .unwrap()
            .drone_tokens
            .is_empty()
    );
    assert!(
        second
            .authority_data()
            .await
            .unwrap()
            .drone_tokens
            .is_empty()
    );
}

impl Store {
    /// What a finished lease teaches job memory: its peak, whether it
    /// was OOM-killed, and when it ended.
    async fn job_memory_rows(&self, id: &str) -> (Option<u64>, bool, i64) {
        let r =
            // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
            sqlx::query("SELECT peak_rss_mib, oom_killed, finished_at FROM leases WHERE id = ?")
                .bind(id)
                .fetch_one(&self.pool)
                .await
                .unwrap();
        (
            r.get::<Option<i64>, _>("peak_rss_mib")
                .and_then(|v| u64::try_from(v).ok()),
            r.get("oom_killed"),
            r.get("finished_at"),
        )
    }
}

#[tokio::test]
async fn bootstrap_source_requires_an_existing_read_only_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("borg.db");
    assert!(Store::open_bootstrap_source(&path).await.is_err());
    assert!(!path.exists());
    let leader = Store::open(&path).await.unwrap();
    leader.enroll("first", "hash1", 1).await.unwrap();
    let source = Store::open_bootstrap_source(&path).await.unwrap();
    assert_eq!(source.authority_data().await.unwrap().drone_tokens.len(), 1);
    assert!(source.enroll("second", "hash2", 2).await.is_err());
    assert_eq!(leader.authority_data().await.unwrap().drone_tokens.len(), 1);
}

/// A database created before the newest columns existed must open, migrate
/// and read back without sqlx tripping over a stale column-name map.
#[tokio::test]
async fn opens_a_pre_migration_database_and_migrates_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("borg.db");
    let opts = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal);
    let mut conn = opts.connect().await.unwrap();
    sqlx::raw_sql(
        "
CREATE TABLE drones (
    name           TEXT PRIMARY KEY,
    token_hash     TEXT NOT NULL UNIQUE,
    enrolled_at    INTEGER NOT NULL,
    last_heartbeat INTEGER,
    capacity       TEXT,
    caps           TEXT,
    accepting      INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE leases (
    id           TEXT PRIMARY KEY,
    drone        TEXT NOT NULL REFERENCES drones(name),
    class        TEXT NOT NULL,
    scope        TEXT NOT NULL,
    labels       TEXT NOT NULL,
    runner_name  TEXT NOT NULL,
    runner_id    INTEGER NOT NULL,
    jit_config   TEXT,
    state        TEXT NOT NULL,
    created_at   INTEGER NOT NULL,
    expires_at   INTEGER NOT NULL,
    finished_at  INTEGER,
    exit_code    INTEGER,
    duration_secs INTEGER,
    peak_rss_mib INTEGER
);
INSERT INTO drones (name, token_hash, enrolled_at) VALUES ('d1', 'hash-d1', 1);
INSERT INTO leases (id, drone, class, scope, labels, runner_name, runner_id, jit_config, state, created_at, expires_at)
VALUES ('l1', 'd1', 'medium', 'pr', '[\"a\"]', 'borg-d1-l1', 7, 'jit', 'pending', 100, 400);
CREATE TABLE burst_breaker (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    failures INTEGER NOT NULL,
    tripped_at INTEGER,
    reason TEXT,
    updated_at INTEGER NOT NULL,
    version INTEGER NOT NULL
);
INSERT INTO burst_breaker VALUES (1, 2, 200, 'legacy failure', 200, 7);
",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let (leader, standby) = tokio::try_join!(Store::open(&path), Store::open(&path)).unwrap();
    for s in [leader, standby, Store::open(&path).await.unwrap()] {
        assert_eq!(s.authority_data().await.unwrap().drone_tokens.len(), 1);
        // Concurrent reads warm several pooled connections.
        let (a, b, c, d) = tokio::join!(
            s.active_leases(),
            s.active_leases(),
            s.active_leases(),
            s.drones()
        );
        assert_eq!(a.unwrap().len(), 1);
        assert_eq!(b.unwrap().len(), 1);
        assert_eq!(c.unwrap().len(), 1);
        let drones = d.unwrap();
        assert_eq!(drones.len(), 1);
        assert_eq!(drones[0].name, "d1");
        assert_eq!(
            s.drone_for_token_hash("hash-d1").await.unwrap().as_deref(),
            Some("d1")
        );
        assert_eq!(s.lease("l1").await.unwrap().unwrap().runner_id, 7);
        let cfg: crate::burst::BurstSettings = serde_json::from_value(serde_json::json!({
            "max_drones": 1,
            "budget": {"drone_hours_per_day": 10, "drone_hours_per_month": 100},
            "scale_up": {"classes": ["heavy"], "weights": {"main": 3, "pr": 1},
                         "min_weighted_unmet": 6, "sustained_secs": 600},
            "scale_down": {"idle_secs": 900, "provision_grace_secs": 1500},
            "gce": {"project": "p", "network": "n", "subnet": "s", "machine_type": "m",
                    "zones": ["us-central1-a"]}
        }))
        .unwrap();
        let (breakers, version) = s.burst_breaker(&cfg.pools()).await.unwrap();
        assert_eq!(version, 7);
        assert_eq!(breakers["default"].tripped_at, Some(200));
    }
}

#[tokio::test]
async fn launch_checkpoint_leaves_prior_enrollment_for_the_breaker_pass() {
    let store = Store::open_in_memory().await.unwrap();
    let vm = |name: &str| {
        crate::burst::new_vm(
            name.into(),
            format!("borg-{name}"),
            "us-central1-a".into(),
            1,
        )
    };
    let mut first = vm("gcp-light-first");
    store
        .save_burst_pass(std::slice::from_ref(&first), None)
        .await
        .unwrap();
    first.enrolled_at = Some(2);
    let second = vm("gcp-light-second");
    store.record_burst_launch(&second).await.unwrap();

    let persisted = store.burst_vms().await.unwrap();
    assert_eq!(persisted.len(), 2);
    assert_eq!(persisted[0].drone, first.drone);
    assert_eq!(persisted[0].enrolled_at, None);
    assert_eq!(persisted[1].drone, second.drone);

    store.save_burst_pass(&[first, second], None).await.unwrap();
    assert_eq!(store.burst_vms().await.unwrap()[0].enrolled_at, Some(2));
}

#[tokio::test]
async fn breaker_reset_keeps_scoped_version_and_fences_in_flight_pass() {
    let s = Store::open_in_memory().await.unwrap();
    let (_, version) = s.burst_breaker(&[]).await.unwrap();
    let tripped = crate::burst::Breakers::from([(
        "light".into(),
        crate::burst::Breaker {
            failures: 2,
            tripped_at: Some(100),
            reason: Some("missed heartbeat".into()),
            ..crate::burst::Breaker::default()
        },
    )]);
    assert!(
        s.save_burst_pass(&[], Some((&tripped, version, 100)))
            .await
            .unwrap()
    );
    s.reset_burst_breaker(&[], "ops", "fixed bootstrap", 200)
        .await
        .unwrap();

    let vm = crate::burst::BurstVm {
        drone: "gcp-light-test".into(),
        vm: "borg-gce-light-test".into(),
        zone: "us-central1-a".into(),
        created_at: 101,
        draining_at: None,
        ended_at: Some(201),
        scrubbed_at: None,
        enrolled_at: None,
        bootstrap_stage: Some("toolchain failed after 100s".into()),
    };
    assert!(
        !s.save_burst_pass(&[vm], Some((&tripped, version + 1, 201)))
            .await
            .unwrap()
    );
    // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
    let row = sqlx::query_as::<_, (i64, String, i64)>(
        "SELECT version, pools, pools_version FROM burst_breaker WHERE id = 1",
    )
    .fetch_one(&s.pool)
    .await
    .unwrap();
    assert_eq!(row, (version + 2, "{}".into(), version + 2));
    let vms = s.burst_vms().await.unwrap();
    assert_eq!(vms.len(), 1);
    assert_eq!(
        vms[0].bootstrap_stage.as_deref(),
        Some("toolchain failed after 100s")
    );
}

#[tokio::test]
async fn enrollment_is_unique_and_lookup_is_by_hash() {
    let s = store_with("d1").await;
    assert_eq!(
        s.drone_for_token_hash("hash-d1").await.unwrap().as_deref(),
        Some("d1")
    );
    assert_eq!(s.drone_for_token_hash("nope").await.unwrap(), None);
    assert!(matches!(
        s.enroll("d1", "other", 2).await,
        Err(StoreError::AlreadyEnrolled(_))
    ));
    assert!(matches!(
        s.enroll("d2", "hash-d1", 2).await,
        Err(StoreError::AlreadyEnrolled(_))
    ));
}

#[tokio::test]
async fn jit_config_is_delivered_until_acknowledged() {
    let s = store_with("d1").await;
    s.insert_lease(&lease("l1", "d1")).await.unwrap();
    assert_eq!(s.undelivered("d1").await.unwrap().len(), 1);
    s.acknowledge("d1", &["l1".to_owned()]).await.unwrap();
    assert!(s.undelivered("d1").await.unwrap().is_empty());
    assert_eq!(
        s.active_leases().await.unwrap().len(),
        1,
        "ack does not end the lease"
    );
}

#[tokio::test]
async fn only_the_owning_drone_can_finish_and_finishing_is_idempotent() {
    let s = store_with("d1").await;
    s.enroll("d2", "hash-d2", 1).await.unwrap();
    s.insert_lease(&lease("l1", "d1")).await.unwrap();
    let r = LeaseResult {
        exit_code: 0,
        duration_secs: 5,
        peak_rss_mib: Some(100),
        peak_held_mib: None,
        peak_work_disk_mib: None,
        peak_cache_slot_disk_mib: None,
        outcome: JobOutcome::Success,
        oom_killed: false,
        oom_killed_reported: true,
    };
    assert_eq!(
        s.finish_lease("l1", "d2", &r, 500).await.unwrap(),
        Finish::NotOwned
    );
    assert_eq!(
        s.finish_lease("l1", "d1", &r, 500).await.unwrap(),
        Finish::Ended
    );
    // A retried result is accepted and changes nothing.
    let retried = LeaseResult {
        peak_rss_mib: Some(999),
        oom_killed: true,
        ..r.clone()
    };
    assert_eq!(
        s.finish_lease("l1", "d1", &retried, 600).await.unwrap(),
        Finish::AlreadyEnded
    );
    let kept = s.job_memory_rows("l1").await;
    assert_eq!(kept, (Some(100), false, 500));
    let l = s.lease("l1").await.unwrap().unwrap();
    assert_eq!(l.state, LeaseStatus::Done);
    assert!(l.jit_config.is_none(), "secret dropped when the lease ends");
    assert!(s.active_leases().await.unwrap().is_empty());
}

/// The queen ends a lease whose runner deregistered before its drone has
/// reported. The result that follows is the lease's first: its peak
/// memory and OOM kill are kept, at the end time the queen recorded.
#[tokio::test]
async fn the_first_result_of_a_lease_the_queen_already_ended_is_kept() {
    let s = store_with("d1").await;
    s.insert_lease(&lease("l1", "d1")).await.unwrap();
    s.set_state("l1", LeaseStatus::Running, 100).await.unwrap();
    s.set_state("l1", LeaseStatus::Done, 400).await.unwrap();
    assert_eq!(s.job_memory_rows("l1").await, (None, false, 400));
    let killed = LeaseResult {
        exit_code: 137,
        duration_secs: 5,
        peak_rss_mib: Some(7000),
        peak_held_mib: None,
        peak_work_disk_mib: Some(9000),
        peak_cache_slot_disk_mib: Some(12000),
        outcome: JobOutcome::Killed,
        oom_killed: true,
        oom_killed_reported: true,
    };
    assert_eq!(
        s.finish_lease("l1", "d1", &killed, 500).await.unwrap(),
        Finish::Ended
    );
    assert_eq!(s.job_memory_rows("l1").await, (Some(7000), true, 400));
    // Only the first: a retry changes nothing.
    let retried = LeaseResult {
        peak_rss_mib: Some(1),
        oom_killed: false,
        ..killed
    };
    assert_eq!(
        s.finish_lease("l1", "d1", &retried, 600).await.unwrap(),
        Finish::AlreadyEnded
    );
    assert_eq!(s.job_memory_rows("l1").await, (Some(7000), true, 400));
}

#[tokio::test]
async fn preemption_is_recorded_once_and_listed_until_the_lease_ends() {
    let s = store_with("host-a").await;
    s.insert_lease(&lease("l1", "host-a")).await.unwrap();
    let row = PreemptionRow {
        lease_id: "l1".into(),
        drone: "host-a".into(),
        class: Class::Medium,
        scope: Scope::Pr,
        for_scope: Scope::Main,
        repo: "example-org/app".into(),
        run_id: 5,
        job_id: 6,
        at: 0,
        requeued_at: None,
    };
    assert!(s.record_preemption(&row, 500).await.unwrap());
    assert!(!s.record_preemption(&row, 501).await.unwrap());
    assert_eq!(
        s.preempted_active().await.unwrap(),
        [("l1".to_owned(), "host-a".to_owned())]
    );
    assert_eq!(
        s.preemptions(20).await.unwrap(),
        [PreemptionRow { at: 500, ..row }]
    );
    assert_eq!(
        s.preemption_counts().await.unwrap(),
        [(Scope::Pr, Scope::Main, 1)]
    );
    s.set_state("l1", LeaseStatus::Done, 600).await.unwrap();
    assert!(s.preempted_active().await.unwrap().is_empty());
}

#[tokio::test]
async fn unrequeued_preemptions_list_oldest_first_until_marked() {
    let s = store_with("host-a").await;
    for (id, at) in [("l1", 300), ("l2", 100), ("l3", 200)] {
        s.insert_lease(&lease(id, "host-a")).await.unwrap();
        let row = PreemptionRow {
            lease_id: id.into(),
            drone: "host-a".into(),
            class: Class::Medium,
            scope: Scope::Pr,
            for_scope: Scope::Main,
            repo: "example-org/app".into(),
            run_id: 5,
            job_id: 6,
            at: 0,
            requeued_at: None,
        };
        assert!(s.record_preemption(&row, at).await.unwrap());
    }
    let ids = |rows: Vec<PreemptionRow>| -> Vec<String> {
        rows.into_iter().map(|r| r.lease_id).collect()
    };
    assert_eq!(
        ids(s.unrequeued_preemptions(10).await.unwrap()),
        ["l2", "l3", "l1"]
    );
    assert_eq!(
        ids(s.unrequeued_preemptions(2).await.unwrap()),
        ["l2", "l3"]
    );
    s.mark_requeued("l2", 900).await.unwrap();
    s.mark_requeued("l2", 950).await.unwrap();
    assert_eq!(
        ids(s.unrequeued_preemptions(10).await.unwrap()),
        ["l3", "l1"]
    );
    let all = s.preemptions(10).await.unwrap();
    let l2 = all.iter().find(|r| r.lease_id == "l2").unwrap();
    assert_eq!(l2.requeued_at, Some(900), "the first mark sticks");
}

#[tokio::test]
async fn standby_leases_round_trip_stay_active_and_promote() {
    let s = store_with("d1").await;
    let mut l = lease("sb1", "d1");
    l.state = LeaseStatus::Standby;
    l.expires_at = i64::MAX;
    s.insert_lease(&l).await.unwrap();
    s.insert_lease(&lease("p1", "d1")).await.unwrap();
    let got = s.lease("sb1").await.unwrap().unwrap();
    assert_eq!(got.state, LeaseStatus::Standby);
    assert_eq!(got.expires_at, i64::MAX);
    assert_eq!(s.active_leases().await.unwrap().len(), 2);
    let standby = s.standby_leases("d1").await.unwrap();
    assert_eq!(standby.len(), 1);
    assert!(standby[0].jit_config.is_some());
    // A standby is not delivered as an ordinary pending lease.
    let undelivered = s.undelivered("d1").await.unwrap();
    assert!(undelivered.iter().all(|u| u.id != "sb1"));
    assert_eq!(
        s.promote_standby("d1", &["sb1".into()], 1000, 60)
            .await
            .unwrap(),
        1
    );
    let got = s.lease("sb1").await.unwrap().unwrap();
    assert_eq!((got.state, got.expires_at), (LeaseStatus::Pending, 1060));
    assert!(got.jit_config.is_none());
    assert_eq!(
        s.promote_standby("d1", &["sb1".into()], 1000, 60)
            .await
            .unwrap(),
        0
    );
    // A standby can end without ever starting.
    let mut l2 = lease("sb2", "d1");
    l2.state = LeaseStatus::Standby;
    s.insert_lease(&l2).await.unwrap();
    s.set_state("sb2", LeaseStatus::Done, 1100).await.unwrap();
    assert_eq!(
        s.lease("sb2").await.unwrap().unwrap().state,
        LeaseStatus::Done
    );
    assert!(s.standby_leases("d1").await.unwrap().is_empty());
}

#[tokio::test]
async fn set_state_never_revives_a_finished_lease() {
    let s = store_with("d1").await;
    s.insert_lease(&lease("l1", "d1")).await.unwrap();
    s.set_state("l1", LeaseStatus::Running, 200).await.unwrap();
    assert_eq!(
        s.lease("l1").await.unwrap().unwrap().state,
        LeaseStatus::Running
    );
    s.set_state("l1", LeaseStatus::Expired, 300).await.unwrap();
    s.set_state("l1", LeaseStatus::Running, 400).await.unwrap();
    assert_eq!(
        s.lease("l1").await.unwrap().unwrap().state,
        LeaseStatus::Expired
    );
}

#[tokio::test]
async fn expire_standby_leaves_a_started_standby_alone() {
    let s = store_with("d1").await;
    for id in ["held", "started"] {
        let mut l = lease(id, "d1");
        l.state = LeaseStatus::Standby;
        s.insert_lease(&l).await.unwrap();
    }
    s.set_state("started", LeaseStatus::Pending, 150)
        .await
        .unwrap();
    assert!(s.expire_standby("held", 200).await.unwrap());
    assert!(!s.expire_standby("started", 200).await.unwrap());
    assert_eq!(
        s.lease("held").await.unwrap().unwrap().state,
        LeaseStatus::Expired
    );
    assert_eq!(
        s.lease("started").await.unwrap().unwrap().state,
        LeaseStatus::Pending
    );
}

#[tokio::test]
async fn quarantine_and_version_round_trip_and_survive_heartbeats() {
    let s = store_with("d1").await;
    assert!(!s.set_quarantine("nope", Some("x")).await.unwrap());
    assert!(s.set_quarantine("d1", Some("bad disk")).await.unwrap());
    s.set_version("d1", Some("1.2.3"), 50).await.unwrap();
    s.set_version("d1", Some("1.2.3"), 99).await.unwrap();
    assert_eq!(s.drones().await.unwrap()[0].version_since, Some(50));
    s.set_version("d1", Some("1.2.4"), 120).await.unwrap();
    assert_eq!(s.drones().await.unwrap()[0].version_since, Some(120));
    s.set_version("d1", Some("1.2.3"), 130).await.unwrap();
    let d = &s.drones().await.unwrap()[0];
    assert!(d.accepting && d.quarantined && !d.schedulable());
    assert_eq!(d.quarantine_reason.as_deref(), Some("bad disk"));
    assert_eq!(d.version.as_deref(), Some("1.2.3"));
    assert!(s.set_quarantine("d1", None).await.unwrap());
    let d = &s.drones().await.unwrap()[0];
    assert!(!d.quarantined && d.schedulable());
    assert_eq!(d.quarantine_reason, None);
}

#[tokio::test]
async fn probation_caps_a_drone_at_one_lease_and_a_hold_makes_it_unschedulable() {
    use crate::health::{Action, Hold};
    let s = store_with("d1").await;
    let cap = crate::probe::Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Vm,
        vcpu: 8,
        mem_mib: 16384,
        free_disk_mib: None,
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let row = || async { s.drones().await.unwrap().remove(0) };
    assert!(row().await.schedulable());
    assert_eq!(row().await.hold(), Hold::None);

    let hold = Action::Quarantine {
        drone: "d1".into(),
        reason: "auto: test".into(),
        evidence: vec![],
        strikes: 2,
    };
    s.apply_health_action(&hold, 100).await.unwrap();
    let r = row().await;
    assert!(!r.schedulable() && r.held());
    assert_eq!(
        r.hold(),
        Hold::Auto {
            since: 100,
            strikes: 2
        }
    );

    s.apply_health_action(&Action::BeginProbation { drone: "d1".into() }, 200)
        .await
        .unwrap();
    let r = row().await;
    assert!(r.schedulable() && r.on_probation());
    assert_eq!(
        r.hold(),
        Hold::Probation {
            since: 200,
            strikes: 2
        }
    );
    assert_eq!(r.allocator_state(&cap, 0).max_leases, Some(1));

    s.apply_health_action(&Action::Release { drone: "d1".into() }, 300)
        .await
        .unwrap();
    let r = row().await;
    assert_eq!(
        (r.hold(), r.health_cleared_at, r.quarantine_strikes),
        (Hold::None, Some(300), 0)
    );
    assert_eq!(r.allocator_state(&cap, 0).max_leases, None);
    let log = s.health_log(10).await.unwrap();
    let events: Vec<&str> = log.iter().map(|e| e.event.as_str()).collect();
    assert_eq!(events, ["release", "probation_start", "auto_quarantine"]);
}

#[tokio::test]
async fn work_disk_is_recorded_for_the_leases_their_own_drone_runs() {
    let s = store_with("d1").await;
    s.enroll("d2", "hash-d2", 1).await.unwrap();
    for (id, drone) in [("a", "d1"), ("b", "d1"), ("c", "d2")] {
        s.insert_lease(&lease(id, drone)).await.unwrap();
    }
    let written = BTreeMap::from([("a".to_owned(), 5000), ("c".to_owned(), 9000)]);
    s.record_work_disk("d1", &["a".into(), "b".into(), "c".into()], &written)
        .await
        .unwrap();
    let rows = s.active_leases().await.unwrap();
    let recorded: Vec<_> = rows
        .iter()
        .map(|l| (l.id.as_str(), l.work_disk_mib))
        .collect();
    // "b" started and has not been sampled; "c" belongs to another drone.
    assert_eq!(recorded, [("a", Some(5000)), ("b", Some(0)), ("c", None)]);
}

#[tokio::test]
async fn the_disk_a_lease_job_asked_for_is_kept_once_its_job_is_known() {
    let s = store_with("d1").await;
    for id in ["a", "b", "c"] {
        s.insert_lease(&lease(id, "d1")).await.unwrap();
    }
    s.set_lease_job_disk("a", 48 * 1024).await.unwrap();
    // A job that asked for none is known too, and differs from one not seen.
    s.set_lease_job_disk("b", 0).await.unwrap();
    s.set_lease_job_disk("b", 0).await.unwrap();
    let rows = s.active_leases().await.unwrap();
    let asked: Vec<_> = rows
        .iter()
        .map(|l| (l.id.as_str(), l.job_disk_mib))
        .collect();
    assert_eq!(asked, [("a", Some(49_152)), ("b", Some(0)), ("c", None)]);
    let one = s.lease("a").await.unwrap().expect("lease a");
    assert_eq!(one.job_disk_mib, Some(49_152));
}

#[tokio::test]
async fn heartbeat_round_trips_capacity() {
    let s = store_with("d1").await;
    let cap = Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Vm,
        vcpu: 4,
        mem_mib: 8192,
        free_disk_mib: Some(10),
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let stat = CacheStat {
        name: "cargo".into(),
        size_bytes: 5,
        max_bytes: Some(10),
        evicted_bytes: 1,
        last_gc_at: Some(100),
        hits: None,
        misses: None,
        size_status: crate::api::SizeStatus::Measured,
        counters: crate::api::Counters::NotTracked,
    };
    s.record_heartbeat(
        "d1",
        &cap,
        &HostCaps::default(),
        false,
        std::slice::from_ref(&stat),
        123,
    )
    .await
    .unwrap();
    s.set_extra_labels("d1", &["on-prem".to_owned()])
        .await
        .unwrap();
    assert_eq!(s.drones().await.unwrap()[0].trust, Trust::Shared);
    s.set_trust("d1", Trust::Deploy).await.unwrap();
    let d = &s.drones().await.unwrap()[0];
    assert_eq!(d.trust, Trust::Deploy);
    assert_eq!(d.allocator_state(&cap, 0).trust, Trust::Deploy);
    assert_eq!((d.last_heartbeat, d.accepting), (Some(123), false));
    assert_eq!(d.cache_stats, [stat]);
    assert_eq!(d.extra_labels, ["on-prem"]);
    assert_eq!(d.capacity.as_ref(), Some(&cap));
}

#[tokio::test]
async fn update_outcome_older_receipt_cannot_replace_the_latest() {
    use crate::api::{UpdateOutcomeSource, UpdateOutcomeState};
    let s = store_with("d1").await;
    let cap = Capacity {
        hostname: "h".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        kind: crate::probe::HostKind::Vm,
        vcpu: 4,
        mem_mib: 8192,
        free_disk_mib: Some(100_000),
        docker_usable: true,
        mise_version: None,
        git_version: None,
    };
    let latest = UpdateOutcome {
        source: UpdateOutcomeSource::DroneHeartbeat,
        target: "2.0.0".into(),
        state: UpdateOutcomeState::Installed,
        running_version: Some("2.0.0".into()),
        received_at_unix_ms: 200_001,
    };
    let older = UpdateOutcome {
        target: "1.0.0".into(),
        state: UpdateOutcomeState::Failed,
        received_at_unix_ms: 200_000,
        ..latest.clone()
    };
    let tied = UpdateOutcome {
        received_at_unix_ms: latest.received_at_unix_ms,
        ..older.clone()
    };
    for report in [&latest, &older, &tied] {
        s.record_heartbeat_with_update(
            "d1",
            &cap,
            &HostCaps::default(),
            true,
            &[],
            (200, Some(report)),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        s.drones().await.unwrap()[0].last_update_outcome,
        Some(latest)
    );
}
