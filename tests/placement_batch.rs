use crate::support;

use borg::allocator::{
    AllocatorInput, Demand, DroneState, HostCaps, JobFitObservation, JobFitStatus,
    JobFitUnknownReason, LargerHold, PlacementDecision, PrTurn, Rejection, allocate,
};
use borg::bid::ScoreWeights;
use borg::classes::{Class, Classes, Scope};
use borg::explain::{
    MAX_DECISION_BYTES, MAX_HISTORY, MAX_QUERY_ROWS, PlacementKind, PlacementOutcome,
    PlacementRecord,
};
use borg::store::Store;
use serde_json::json;

fn decision() -> PlacementDecision {
    allocate(&AllocatorInput {
        classes: Classes::default(),
        demand: vec![Demand {
            class: Class::Light,
            scope: Scope::Main,
            count: 1,
        }],
        drones: vec![DroneState::from_capacity(
            "host",
            &support::capacity(),
            &HostCaps::default(),
        )],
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
    })
    .decisions
    .remove(0)
}

fn runner<'a>(key: &'a str, at: i64, decision: &'a PlacementDecision) -> PlacementRecord<'a> {
    PlacementRecord {
        at,
        kind: PlacementKind::Runner,
        key,
        client: None,
        outcome: PlacementOutcome::Granted,
        decision,
    }
}

#[tokio::test]
async fn batch_rejects_wrong_authoritative_unit_owner_without_partial_inserts() {
    let store = Store::open_in_memory().await.unwrap();
    let decision = decision();
    let unit = serde_json::from_value(json!({
        "repo":"example-org/app", "tree_sha":"0123456789abcdef0123456789abcdef01234567",
        "argv":["cargo","check"], "platform":"linux-x86_64", "toolchain":"rust-1.95",
        "class":"light"
    }))
    .unwrap();
    store
        .submit_unit(&unit, "alice", "unit", 3600, 3600, 0)
        .await
        .unwrap();
    store
        .record_placement(runner("sentinel", 0, &decision))
        .await
        .unwrap();
    let bad = PlacementRecord {
        at: 1,
        kind: PlacementKind::Unit,
        key: "unit",
        client: Some("bob"),
        outcome: PlacementOutcome::Unplaced,
        decision: &decision,
    };
    assert!(
        store
            .record_placements(&[runner("partial", 1, &decision), bad])
            .await
            .is_err()
    );
    assert!(
        store
            .placement_history(PlacementKind::Runner, "partial", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .placement_history(PlacementKind::Unit, "unit", Some("alice"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .placement_history(PlacementKind::Runner, "sentinel", None)
            .await
            .unwrap()
            .len(),
        1
    );
    store
        .record_placements(&[
            runner("accepted", 2, &decision),
            PlacementRecord {
                at: 2,
                kind: PlacementKind::Unit,
                key: "unit",
                client: Some("alice"),
                outcome: PlacementOutcome::Unplaced,
                decision: &decision,
            },
        ])
        .await
        .unwrap();
    let unit_history = store
        .placement_history(PlacementKind::Unit, "unit", Some("alice"))
        .await
        .unwrap();
    assert_eq!(unit_history.len(), 1);
    assert_eq!(unit_history[0].outcome, PlacementOutcome::Unplaced);
    assert_eq!(
        store
            .placement_history(PlacementKind::Runner, "accepted", None)
            .await
            .unwrap()
            .len(),
        1
    );
}

fn fit_observation(job_id: u64, mem_mib: u64, status: JobFitStatus, at: i64) -> JobFitObservation {
    JobFitObservation {
        at,
        repo: "example-org/app".into(),
        run_id: 700,
        job_id,
        class: Class::Light,
        scope: Scope::Pr,
        requested: borg::classes::ClassSpec {
            mem_mib,
            vcpu: 2,
            docker: true,
        },
        requested_disk_mib: Some(mem_mib),
        status,
        unknown_reason: (status == JobFitStatus::Unknown)
            .then_some(JobFitUnknownReason::ProbeLimitExceeded),
        candidate_search_complete: status != JobFitStatus::Unknown,
        total_candidates: 1,
        retained_candidates: 1,
        rejection_reasons: (status == JobFitStatus::Incompatible)
            .then_some(Rejection::Memory)
            .into_iter()
            .collect(),
    }
}

#[tokio::test]
async fn job_fit_history_keeps_simultaneous_job_ids_and_sizes_separate() {
    let store = Store::open_in_memory().await.unwrap();
    store
        .record_job_fit_history(
            &[fit_observation(
                81,
                32 * 1024,
                JobFitStatus::Compatible,
                100,
            )],
            100,
            true,
            30 * 24 * 60 * 60,
        )
        .await
        .unwrap();
    store
        .record_job_fit_history(
            &[fit_observation(
                82,
                48 * 1024,
                JobFitStatus::Incompatible,
                101,
            )],
            101,
            true,
            30 * 24 * 60 * 60,
        )
        .await
        .unwrap();

    let (rows, truncated) = store.job_fit_history_for_run(700, 10).await.unwrap();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    assert_eq!((rows[0].job_id, rows[0].requested.mem_mib), (81, 32 * 1024));
    assert_eq!(rows[0].status, JobFitStatus::Compatible);
    assert_eq!((rows[1].job_id, rows[1].requested.mem_mib), (82, 48 * 1024));
    assert_eq!(rows[1].status, JobFitStatus::Incompatible);

    store
        .record_job_fit_history(
            &[fit_observation(81, 32 * 1024, JobFitStatus::Unknown, 102)],
            102,
            true,
            30 * 24 * 60 * 60,
        )
        .await
        .unwrap();
    let (latest, _) = store.job_fit_history_for_run(700, 10).await.unwrap();
    assert_eq!(latest[0].at, 102);
    assert_eq!(latest[0].status, JobFitStatus::Unknown);
    assert_eq!(latest[1].at, 101);
    assert_eq!(latest[1].status, JobFitStatus::Incompatible);
}

#[tokio::test]
async fn job_fit_pass_write_count_stays_bounded_for_oversized_queue() {
    let store = Store::open_in_memory().await.unwrap();
    store
        .record_job_fit_history(
            &[fit_observation(
                90,
                32 * 1024,
                JobFitStatus::Compatible,
                200,
            )],
            200,
            true,
            30 * 24 * 60 * 60,
        )
        .await
        .unwrap();

    let (rows, history_truncated) = store.job_fit_history_for_run(700, 10).await.unwrap();
    assert!(!history_truncated);
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn invalid_batch_bounds_preserve_existing_history_and_insert_nothing() {
    let store = Store::open_in_memory().await.unwrap();
    let decision = decision();
    store
        .record_placement(runner("sentinel", 0, &decision))
        .await
        .unwrap();
    let mut oversized = decision.clone();
    oversized.winner = Some("x".repeat(MAX_DECISION_BYTES));
    assert!(
        store
            .record_placements(&[
                runner("partial", 1, &decision),
                runner("oversized", 1, &oversized),
            ])
            .await
            .is_err()
    );
    let mut too_many_candidates = decision.clone();
    too_many_candidates.candidates =
        vec![decision.candidates[0].clone(); borg::allocator::MAX_CANDIDATES + 1];
    assert!(
        store
            .record_placements(&[
                runner("partial", 1, &decision),
                runner("candidates", 1, &too_many_candidates),
            ])
            .await
            .is_err()
    );
    for bad_key in [String::new(), "k".repeat(257)] {
        assert!(
            store
                .record_placements(&[
                    runner("partial", 1, &decision),
                    runner(&bad_key, 1, &decision),
                ])
                .await
                .is_err()
        );
    }
    let too_many_rows: Vec<_> = (0..=MAX_HISTORY)
        .map(|at| runner("partial", at, &decision))
        .collect();
    assert!(store.record_placements(&too_many_rows).await.is_err());
    assert!(
        store
            .placement_history(PlacementKind::Runner, "partial", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .placement_history(PlacementKind::Runner, "sentinel", None)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn batch_retains_newest_records_at_the_global_cap_across_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queen.db");
    let store = Store::open(&path).await.unwrap();
    let decision = decision();
    store
        .record_placement(runner("old", 0, &decision))
        .await
        .unwrap();
    let records: Vec<_> = (1..=MAX_HISTORY)
        .map(|at| runner("batch", at, &decision))
        .collect();
    store.record_placements(&records).await.unwrap();
    drop(store);
    let store = Store::open(&path).await.unwrap();
    assert!(
        store
            .placement_history(PlacementKind::Runner, "old", None)
            .await
            .unwrap()
            .is_empty()
    );
    let latest = store
        .placement_history(PlacementKind::Runner, "batch", None)
        .await
        .unwrap();
    assert_eq!(latest.len(), borg::explain::MAX_QUERY_ROWS as usize);
    assert_eq!(latest[0].at, MAX_HISTORY);
    assert_eq!(latest[0].decision, decision);
    assert!(latest.windows(2).all(|pair| pair[0].at == pair[1].at + 1));
    // Check total retention through the same SQLite file, independently of the
    // public read limit, rather than adding test-only store accessors.
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    let (count, oldest): (i64, i64) =
        // sqlx-runtime-query: integration assertion on bounded SQLite diagnostics
        sqlx::query_as("SELECT COUNT(*), MIN(at) FROM placement_history")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((count, oldest), (MAX_HISTORY, 1));
}

#[tokio::test]
async fn concurrent_placements_prune_by_insert_order_across_id_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queen.db");
    let store = Store::open(&path).await.unwrap();
    let decision = decision();
    let records: Vec<_> = (1..=MAX_HISTORY)
        .map(|at| runner("initial", at, &decision))
        .collect();
    store.record_placements(&records).await.unwrap();
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    // A missing interior ID leaves room for one more record, regardless of its timestamp.
    // sqlx-runtime-query: simulate a gap in the retained SQLite rows
    sqlx::query("DELETE FROM placement_history WHERE id = ?")
        .bind(MAX_HISTORY / 2)
        .execute(&pool)
        .await
        .unwrap();
    tokio::try_join!(
        store.record_placement(runner("left", 0, &decision)),
        store.record_placement(runner("right", 0, &decision)),
    )
    .unwrap();
    // sqlx-runtime-query: verify the exact retained IDs independent of writer order
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM placement_history ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let expected: Vec<_> = (2..=MAX_HISTORY + 2)
        .filter(|id| *id != MAX_HISTORY / 2)
        .collect();
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn placement_window_read_reports_truncation_without_exceeding_its_cap() {
    let store = Store::open_in_memory().await.unwrap();
    let decision = decision();
    for at in 0..=MAX_QUERY_ROWS {
        store
            .record_placement(runner("label", at, &decision))
            .await
            .unwrap();
    }

    let (rows, truncated) = store
        .placement_history_between(PlacementKind::Runner, "label", None, 0, 100, MAX_QUERY_ROWS)
        .await
        .unwrap();
    assert_eq!(rows.len(), MAX_QUERY_ROWS as usize);
    assert!(truncated);

    let (narrow, truncated) = store
        .placement_history_between(PlacementKind::Runner, "label", None, 19, 20, MAX_QUERY_ROWS)
        .await
        .unwrap();
    assert_eq!(narrow.len(), 2);
    assert!(!truncated);
}

#[tokio::test]
async fn placement_window_read_handles_more_than_one_bounded_window_batch() {
    let store = Store::open_in_memory().await.unwrap();
    let decision = decision();
    for at in [0, 4_000] {
        store
            .record_placement(runner("label", at, &decision))
            .await
            .unwrap();
    }
    let windows: Vec<_> = (0_i64..=400)
        .map(|index| {
            let start_at = index * 10;
            (start_at, start_at + 1)
        })
        .collect();

    let (rows, truncated) = store
        .placement_history_in_windows(
            PlacementKind::Runner,
            "label",
            None,
            &windows,
            MAX_QUERY_ROWS,
        )
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|row| row.at).collect::<Vec<_>>(),
        vec![4_000, 0]
    );
    assert!(!truncated);
}
