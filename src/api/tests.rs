use super::run_history::{run_job_fit_evidence, run_placement_evidence};
use super::*;
use crate::allocator::{
    JobFitObservation, JobFitStatus, JobFitUnknownReason, PlacementDecision, Rejection,
};
use crate::classes::{Class, Classes, Scope};
use crate::explain::{PlacementKind, PlacementOutcome};
use crate::github::QueuedJob;
use crate::store::Store;
use crate::telemetry::RunQueueJob;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn heartbeat_fence_runs_after_the_preempted_active_read() {
    let epoch_is_current = Arc::new(AtomicBool::new(true));
    let read_started = Arc::new(tokio::sync::Notify::new());
    let release_read = Arc::new(tokio::sync::Notify::new());
    let current = Arc::clone(&epoch_is_current);
    let started = Arc::clone(&read_started);
    let release = Arc::clone(&release_read);
    let read = async move {
        started.notify_one();
        release.notified().await;
        Ok::<_, StoreError>(vec![("lease".into(), "drone".into())])
    };
    let check = tokio::spawn(async move {
        heartbeat_fence::preempted_active_for_epoch(read, move || current.load(Ordering::SeqCst))
            .await
    });

    read_started.notified().await;
    epoch_is_current.store(false, Ordering::SeqCst);
    release_read.notify_one();

    assert!(matches!(check.await.unwrap(), Err(ApiError::Unavailable)));
}

fn test_run_placement_decision(total_candidates: usize, winner: Option<&str>) -> PlacementDecision {
    PlacementDecision {
        class: Class::Light,
        scope: Scope::Pr,
        grant_order: 0,
        requested: crate::classes::ClassSpec {
            mem_mib: 4096,
            vcpu: 2,
            docker: true,
        },
        pressure: 0,
        candidates: Vec::new(),
        total_candidates,
        reservation: None,
        winner: winner.map(str::to_owned),
        reason: None,
        sized_for: None,
        skipped: Vec::new(),
    }
}

fn test_run_queue_job() -> RunQueueJob {
    RunQueueJob {
        job_id: Some(81),
        repo: "example-org/app".into(),
        job_name: "compile".into(),
        class: Class::Light,
        scope: Scope::Pr,
        queue_timing: Some(crate::telemetry::QueueTiming {
            class: Some(Class::Light),
            scope: Some(Scope::Pr),
            queued_at: 90,
            first_seen_at: Some(100),
            runner_minted_at: Some(110),
            started_at: Some(120),
            burst_enrollment_secs: None,
        }),
        phases: None,
    }
}

#[tokio::test]
async fn run_placement_evidence_is_class_scope_window_only_and_uses_tristate_candidates() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    for (at, decision, outcome) in [
        (
            89,
            test_run_placement_decision(0, None),
            PlacementOutcome::Unplaced,
        ),
        (
            105,
            test_run_placement_decision(1, Some("runner-1")),
            PlacementOutcome::Granted,
        ),
        (
            106,
            test_run_placement_decision(0, None),
            PlacementOutcome::Unplaced,
        ),
        (
            107,
            test_run_placement_decision(1, None),
            PlacementOutcome::Unplaced,
        ),
        (
            111,
            test_run_placement_decision(0, None),
            PlacementOutcome::Unplaced,
        ),
    ] {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &classes.job_label(Class::Light, Scope::Pr),
                client: None,
                outcome,
                decision: &decision,
            })
            .await
            .unwrap();
    }

    let evidence = run_placement_evidence(&store, &classes, &[test_run_queue_job()])
        .await
        .unwrap();
    assert_eq!(evidence.len(), 1);
    let group = &evidence[0];
    assert_eq!(
        group.association,
        RunPlacementAssociation::ClassScopeWindowOnly
    );
    assert_eq!(group.history_status, RunPlacementEvidenceStatus::Retained);
    assert_eq!(
        group.job_specific_attribution,
        RunPlacementJobAttribution::UnavailableAtDecision
    );
    assert_eq!(group.decisions.len(), 3);
    assert_eq!(group.decisions[0].at, 107);
    assert_eq!(
        group.decisions[0].compatible_runner,
        RunPlacementCompatibility::Unknown,
        "a candidate list shorter than total_candidates is not a negative"
    );
    assert_eq!(group.decisions[1].at, 106);
    assert_eq!(
        group.decisions[1].compatible_runner,
        RunPlacementCompatibility::NoEligibleCandidateInCompleteSet
    );
    assert_eq!(group.decisions[2].at, 105);
    assert_eq!(
        group.decisions[2].compatible_runner,
        RunPlacementCompatibility::WinnerSelected,
        "the retained winner proves an eligible candidate even if candidate rows were capped"
    );
    assert_eq!(group.decisions[2].requested.mem_mib, 4096);
    assert!(group.decisions.iter().all(|d| d.at != 89 && d.at != 111));
}

#[tokio::test]
async fn gaps_between_queue_windows_do_not_consume_the_decision_cap() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let key = classes.job_label(Class::Light, Scope::Pr);
    let first = test_run_placement_decision(1, Some("first-window-runner"));
    let second = test_run_placement_decision(1, Some("second-window-runner"));
    let gap = test_run_placement_decision(1, Some("gap-runner"));
    for (at, decision) in [(100, &first), (200, &second)] {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &key,
                client: None,
                outcome: PlacementOutcome::Granted,
                decision,
            })
            .await
            .unwrap();
    }
    for at in 120..145 {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &key,
                client: None,
                outcome: PlacementOutcome::Granted,
                decision: &gap,
            })
            .await
            .unwrap();
    }

    let mut later_job = test_run_queue_job();
    later_job.job_id = Some(82);
    let later_timing = later_job.queue_timing.as_mut().unwrap();
    later_timing.queued_at = 190;
    later_timing.runner_minted_at = Some(210);

    let evidence = run_placement_evidence(&store, &classes, &[test_run_queue_job(), later_job])
        .await
        .unwrap();
    assert_eq!(evidence.len(), 1);
    let group = &evidence[0];
    assert_eq!(group.history_status, RunPlacementEvidenceStatus::Retained);
    assert_eq!(group.history_unknown_reason, None);
    assert!(!group.decisions_truncated);
    assert_eq!(
        group
            .decisions
            .iter()
            .map(|decision| decision.at)
            .collect::<Vec<_>>(),
        vec![200, 100]
    );
}

#[tokio::test]
async fn run_placement_uses_queue_scope_when_lease_scope_differs() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let mut job = test_run_queue_job();
    job.queue_timing.as_mut().unwrap().scope = Some(Scope::Main);
    assert_eq!(job.scope, Scope::Pr);

    let mut main_decision = test_run_placement_decision(1, Some("main-scope-runner"));
    main_decision.scope = Scope::Main;
    let pr_decision = test_run_placement_decision(1, Some("pr-scope-runner"));
    for (at, scope, decision) in [
        (105, Scope::Main, &main_decision),
        (106, Scope::Pr, &pr_decision),
    ] {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &classes.job_label(Class::Light, scope),
                client: None,
                outcome: PlacementOutcome::Granted,
                decision,
            })
            .await
            .unwrap();
    }

    let evidence = run_placement_evidence(&store, &classes, &[job])
        .await
        .unwrap();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].class, Class::Light);
    assert_eq!(evidence[0].scope, Scope::Main);
    assert_eq!(
        evidence[0].history_status,
        RunPlacementEvidenceStatus::Retained
    );
    assert_eq!(evidence[0].decisions.len(), 1);
    assert_eq!(evidence[0].decisions[0].at, 105);
}

#[tokio::test]
async fn simultaneous_small_and_large_jobs_share_no_decision_attribution() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let key = classes.job_label(Class::Light, Scope::Pr);
    let small = test_run_placement_decision(1, Some("small-runner"));
    let mut large = test_run_placement_decision(1, Some("large-runner"));
    large.requested.mem_mib = 16_384;
    for (at, decision) in [(105, &small), (106, &large)] {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &key,
                client: None,
                outcome: PlacementOutcome::Granted,
                decision,
            })
            .await
            .unwrap();
    }

    let small_job = test_run_queue_job();
    let mut large_job = small_job.clone();
    large_job.job_id = Some(82);
    let evidence = run_placement_evidence(&store, &classes, &[small_job, large_job])
        .await
        .unwrap();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].decisions.len(), 2);
    assert_eq!(
        evidence[0].job_specific_attribution,
        RunPlacementJobAttribution::UnavailableAtDecision
    );
    assert_eq!(evidence[0].decisions[0].requested.mem_mib, 16_384);
    assert_eq!(evidence[0].decisions[1].requested.mem_mib, 4096);
    let json = serde_json::to_value(&evidence[0]).unwrap();
    assert!(json.get("job_ids").is_none());
    assert!(json["decisions"][0].get("associated_job_ids").is_none());
    assert!(json["decisions"][1].get("associated_job_ids").is_none());
}

#[tokio::test]
async fn run_placement_evidence_reports_missing_rows_and_windows_as_unknown() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let job = test_run_queue_job();
    let missing = run_placement_evidence(&store, &classes, std::slice::from_ref(&job))
        .await
        .unwrap();
    assert_eq!(
        missing[0].history_status,
        RunPlacementEvidenceStatus::Unknown
    );
    assert_eq!(
        missing[0].history_unknown_reason,
        Some(RunPlacementUnknownReason::NoRetainedDecision)
    );
    assert!(missing[0].decisions.is_empty());

    let mut no_window = job;
    no_window.queue_timing.as_mut().unwrap().runner_minted_at = None;
    let missing_window = run_placement_evidence(&store, &classes, &[no_window])
        .await
        .unwrap();
    assert_eq!(
        missing_window[0].history_status,
        RunPlacementEvidenceStatus::Unknown
    );
    assert_eq!(
        missing_window[0].history_unknown_reason,
        Some(RunPlacementUnknownReason::QueueWindowUnavailable)
    );
}

#[tokio::test]
async fn run_job_fit_evidence_matches_direct_job_identity_not_time_windows() {
    let store = Store::open_in_memory().await.unwrap();
    let base = |job_id, mem_mib, status, reason, blockers| JobFitObservation {
        at: 105,
        repo: "example-org/app".into(),
        run_id: 900,
        job_id,
        class: Class::Light,
        scope: Scope::Pr,
        requested: crate::classes::ClassSpec {
            mem_mib,
            vcpu: 2,
            docker: true,
        },
        requested_disk_mib: Some(mem_mib),
        status,
        unknown_reason: reason,
        candidate_search_complete: status != JobFitStatus::Unknown,
        total_candidates: 1,
        retained_candidates: 1,
        rejection_reasons: blockers,
    };
    let retention = 30 * 24 * 60 * 60;
    store
        .record_job_fit_history(
            &[base(
                81,
                32 * 1024,
                JobFitStatus::Compatible,
                None,
                Vec::new(),
            )],
            105,
            false,
            retention,
        )
        .await
        .unwrap();
    store
        .record_job_fit_history(
            &[base(
                82,
                48 * 1024,
                JobFitStatus::Incompatible,
                None,
                vec![Rejection::Memory],
            )],
            105,
            false,
            retention,
        )
        .await
        .unwrap();

    let small = test_run_queue_job();
    let mut large = small.clone();
    large.job_id = Some(82);
    let mut missing = small.clone();
    missing.job_id = Some(83);
    let (fits, truncated, pass) = run_job_fit_evidence(&store, 900, &[small, large, missing])
        .await
        .unwrap();
    assert!(!truncated);
    assert_eq!(pass.unwrap().at, 105);
    assert_eq!(fits.len(), 3);
    let small = fits.iter().find(|fit| fit.job_id == Some(81)).unwrap();
    let large = fits.iter().find(|fit| fit.job_id == Some(82)).unwrap();
    let missing = fits.iter().find(|fit| fit.job_id == Some(83)).unwrap();
    assert_eq!(small.status, JobFitStatus::Compatible);
    assert_eq!(small.requested.unwrap().mem_mib, 32 * 1024);
    assert_eq!(small.requested_disk_mib, Some(32 * 1024));
    assert_eq!(large.status, JobFitStatus::Incompatible);
    assert_eq!(large.requested.unwrap().mem_mib, 48 * 1024);
    assert_eq!(large.requested_disk_mib, Some(48 * 1024));
    assert_eq!(large.rejection_reasons, [Rejection::Memory]);
    assert_eq!(
        missing.status,
        JobFitStatus::Unknown,
        "an overlapping class/scope window cannot fill in a missing direct job row"
    );
    assert_eq!(
        missing.unknown_reason,
        Some(JobFitUnknownReason::NoDirectObservationRetained)
    );
}

#[tokio::test]
async fn run_job_fit_stale_snapshot_is_unknown_for_a_job_still_waiting() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let label = classes.job_label(Class::Light, Scope::Pr);
    let queued = QueuedJob {
        listed_at: None,
        id: 81,
        repo: "example-org/app".into(),
        run_id: 900,
        name: "small job".into(),
        workflow_id: Some(12),
        labels: vec![label],
        created_at: time::OffsetDateTime::from_unix_timestamp(100).unwrap(),
    };
    store.observe_job_queue(&[queued], &classes).await.unwrap();
    let observation = JobFitObservation {
        at: 105,
        repo: "example-org/app".into(),
        run_id: 900,
        job_id: 81,
        class: Class::Light,
        scope: Scope::Pr,
        requested: crate::classes::ClassSpec {
            mem_mib: 32 * 1024,
            vcpu: 2,
            docker: true,
        },
        requested_disk_mib: None,
        status: JobFitStatus::Compatible,
        unknown_reason: None,
        candidate_search_complete: true,
        total_candidates: 1,
        retained_candidates: 1,
        rejection_reasons: Vec::new(),
    };
    let retention = 30 * 24 * 60 * 60;
    store
        .record_job_fit_history(&[observation], 105, true, retention)
        .await
        .unwrap();
    store
        .record_job_fit_history(&[], 200, false, retention)
        .await
        .unwrap();

    let (fits, truncated, pass) = run_job_fit_evidence(&store, 900, &[]).await.unwrap();
    assert!(!truncated);
    assert_eq!(pass.unwrap().at, 200);
    assert_eq!(fits.len(), 1);
    assert_eq!(fits[0].observed_at, Some(105));
    assert_eq!(fits[0].status, JobFitStatus::Unknown);
    assert_eq!(
        fits[0].unknown_reason,
        Some(JobFitUnknownReason::StaleSnapshot)
    );
}

#[tokio::test]
async fn static_runner_start_keeps_the_prior_job_fit_snapshot() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let label = classes.job_label(Class::Light, Scope::Pr);
    let queued = QueuedJob {
        listed_at: None,
        id: 81,
        repo: "example-org/app".into(),
        run_id: 900,
        name: "small job".into(),
        workflow_id: Some(12),
        labels: vec![label],
        created_at: time::OffsetDateTime::from_unix_timestamp(100).unwrap(),
    };
    store.observe_job_queue(&[queued], &classes).await.unwrap();
    let observation = JobFitObservation {
        at: 105,
        repo: "example-org/app".into(),
        run_id: 900,
        job_id: 81,
        class: Class::Light,
        scope: Scope::Pr,
        requested: crate::classes::ClassSpec {
            mem_mib: 32 * 1024,
            vcpu: 2,
            docker: true,
        },
        requested_disk_mib: None,
        status: JobFitStatus::Compatible,
        unknown_reason: None,
        candidate_search_complete: true,
        total_candidates: 1,
        retained_candidates: 1,
        rejection_reasons: Vec::new(),
    };
    let retention = 30 * 24 * 60 * 60;
    store
        .record_job_fit_history(&[observation], 105, false, retention)
        .await
        .unwrap();
    store
        .record_job_fit_history_with_start(
            &[],
            Some(("example-org/app", 900, 81, 150)),
            200,
            false,
            retention,
        )
        .await
        .unwrap();

    let (fits, truncated, pass) = run_job_fit_evidence(&store, 900, &[]).await.unwrap();
    assert!(!truncated);
    assert_eq!(pass.unwrap().at, 200);
    assert_eq!(fits.len(), 1);
    assert_eq!(fits[0].observed_at, Some(105));
    assert_eq!(fits[0].status, JobFitStatus::Compatible);
    assert_eq!(fits[0].unknown_reason, None);
}

#[tokio::test]
async fn run_job_fit_reports_unknown_when_queue_labels_have_no_coordinates() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let queued = QueuedJob {
        listed_at: None,
        id: 84,
        repo: "example-org/app".into(),
        run_id: 900,
        name: "unclassified job".into(),
        workflow_id: Some(12),
        labels: vec!["custom-label".into()],
        created_at: time::OffsetDateTime::from_unix_timestamp(100).unwrap(),
    };
    store.observe_job_queue(&[queued], &classes).await.unwrap();

    let (fits, truncated, pass) = run_job_fit_evidence(&store, 900, &[]).await.unwrap();
    assert!(!truncated);
    assert!(pass.is_none());
    assert_eq!(fits.len(), 1);
    assert_eq!(fits[0].job_id, Some(84));
    assert_eq!(fits[0].class, None);
    assert_eq!(fits[0].scope, None);
    assert_eq!(fits[0].status, JobFitStatus::Unknown);
    assert_eq!(
        fits[0].unknown_reason,
        Some(JobFitUnknownReason::JobCoordinatesUnavailable)
    );
}

#[tokio::test]
async fn truncated_run_placement_history_is_unknown_even_with_retained_rows() {
    let store = Store::open_in_memory().await.unwrap();
    let classes = Classes::default();
    let decision = test_run_placement_decision(0, None);
    let key = classes.job_label(Class::Light, Scope::Pr);
    for at in 90..=110 {
        store
            .record_placement(crate::explain::PlacementRecord {
                at,
                kind: PlacementKind::Runner,
                key: &key,
                client: None,
                outcome: PlacementOutcome::Unplaced,
                decision: &decision,
            })
            .await
            .unwrap();
    }

    let evidence = run_placement_evidence(&store, &classes, &[test_run_queue_job()])
        .await
        .unwrap();
    assert_eq!(
        evidence[0].history_status,
        RunPlacementEvidenceStatus::Unknown
    );
    assert_eq!(
        evidence[0].history_unknown_reason,
        Some(RunPlacementUnknownReason::DecisionHistoryTruncated)
    );
    assert!(evidence[0].decisions_truncated);
    assert!(!evidence[0].decisions.is_empty());
    assert!(evidence[0].decisions.len() <= crate::explain::MAX_QUERY_ROWS as usize);
}
