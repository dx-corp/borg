use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};

use crate::allocator::PlacementDecision;
use crate::classes::{Class, ClassSpec, Classes, Scope};
use crate::explain::{PlacementKind, PlacementOutcome};
use crate::hostdiag::JobHostView;
use crate::store::{Store, StoreError};
use crate::telemetry::{MAX_RUN_QUEUE_ROWS, RunQueueJob};

use super::{ApiError, Queen, slow_cpu_psi_pct};

const MAX_RUN_PLACEMENT_DECISIONS: i64 = crate::explain::MAX_QUERY_ROWS;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPlacementAssociation {
    ClassScopeWindowOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPlacementEvidenceStatus {
    Retained,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPlacementUnknownReason {
    QueueWindowUnavailable,
    NoRetainedDecision,
    DecisionHistoryTruncated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPlacementJobAttribution {
    /// The stored allocator decision has no GitHub run or job identity.
    UnavailableAtDecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPlacementCompatibility {
    WinnerSelected,
    NoEligibleCandidateInCompleteSet,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPlacementDecision {
    /// Identity of this retained row in the queen's local history table.
    pub history_id: i64,
    /// Direct timestamp and outcome written with the allocator decision.
    pub at: i64,
    pub outcome: PlacementOutcome,
    /// A selected winner proves an eligible candidate was found at this
    /// class/scope pass. A negative is emitted only for a complete search.
    pub compatible_runner: RunPlacementCompatibility,
    /// Direct scheduler request; it does not identify the queued GitHub job.
    pub requested: ClassSpec,
    pub candidate_search_complete: bool,
    pub total_candidates: usize,
    pub retained_candidates: usize,
    pub winner: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPlacementEvidence {
    /// Class/scope captured from queued job labels when available; it may
    /// differ from the lease coordinates. Without labels, only unknown evidence
    /// is reported under the lease coordinates.
    pub class: Class,
    pub scope: Scope,
    pub association: RunPlacementAssociation,
    /// This describes retained history only, not per-job candidate availability.
    pub history_status: RunPlacementEvidenceStatus,
    pub history_unknown_reason: Option<RunPlacementUnknownReason>,
    pub job_specific_attribution: RunPlacementJobAttribution,
    /// Outer bounds of the observed queue windows. Decisions are selected only
    /// within those windows and are not mapped to individual jobs.
    pub window_start_at: Option<i64>,
    pub window_end_at: Option<i64>,
    pub decisions: Vec<RunPlacementDecision>,
    /// True when additional retained rows in the selected windows were omitted.
    pub decisions_truncated: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunHosts {
    pub run_id: u64,
    pub queue_phases: Vec<RunQueueJob>,
    pub queue_phases_truncated: bool,
    /// Class/scope decision history for the queue labels and windows; those
    /// labels may differ from a job's eventual lease scope. No individual
    /// job-to-decision attribution is available.
    #[serde(default)]
    pub placement_evidence: Vec<RunPlacementEvidence>,
    pub jobs: Vec<JobHostView>,
    pub resource_rows_truncated: bool,
    pub queue_retention_days: u32,
    pub resource_retention_secs: u64,
    pub limitations: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
struct RunPlacementWindow {
    start_at: i64,
    end_at: i64,
}

fn run_placement_window(job: &RunQueueJob) -> Option<RunPlacementWindow> {
    let timing = job.queue_timing.as_ref()?;
    timing.class.zip(timing.scope)?;
    let (start_at, end_at) = Some(timing.queued_at).zip(timing.runner_minted_at)?;
    (start_at <= end_at).then_some(RunPlacementWindow { start_at, end_at })
}

fn run_placement_class_scope(job: &RunQueueJob) -> (Class, Scope) {
    job.queue_timing
        .as_ref()
        .and_then(|timing| timing.class.zip(timing.scope))
        .unwrap_or((job.class, job.scope))
}

fn run_placement_compatibility(decision: &PlacementDecision) -> (bool, RunPlacementCompatibility) {
    let candidate_search_complete = decision.total_candidates == decision.candidates.len();
    let compatibility = if decision.winner.is_some() {
        RunPlacementCompatibility::WinnerSelected
    } else if candidate_search_complete && decision.candidates.iter().all(|c| c.score.is_none()) {
        RunPlacementCompatibility::NoEligibleCandidateInCompleteSet
    } else {
        RunPlacementCompatibility::Unknown
    };
    (candidate_search_complete, compatibility)
}

pub(super) async fn run_placement_evidence(
    store: &Store,
    classes: &Classes,
    jobs: &[RunQueueJob],
) -> Result<Vec<RunPlacementEvidence>, StoreError> {
    let mut groups: BTreeMap<(Class, Scope), Vec<&RunQueueJob>> = BTreeMap::new();
    for job in jobs {
        groups
            .entry(run_placement_class_scope(job))
            .or_default()
            .push(job);
    }

    let mut result = Vec::with_capacity(groups.len());
    for ((class, scope), jobs) in groups {
        let windows: Vec<_> = jobs
            .iter()
            .filter_map(|job| run_placement_window(job))
            .collect();
        let start_at = windows.iter().map(|w| w.start_at).min();
        let end_at = windows.iter().map(|w| w.end_at).max();
        let mut decisions = Vec::new();
        let mut decisions_truncated = false;

        if !windows.is_empty() {
            let key = classes.job_label(class, scope);
            let window_ranges: Vec<_> = windows
                .iter()
                .map(|window| (window.start_at, window.end_at))
                .collect();
            let (history, truncated) = store
                .placement_history_in_windows(
                    PlacementKind::Runner,
                    &key,
                    None,
                    &window_ranges,
                    MAX_RUN_PLACEMENT_DECISIONS,
                )
                .await?;
            decisions_truncated = truncated;
            for entry in history {
                if entry.decision.class != class || entry.decision.scope != scope {
                    continue;
                }
                let (candidate_search_complete, compatible_runner) =
                    run_placement_compatibility(&entry.decision);
                decisions.push(RunPlacementDecision {
                    history_id: entry.id,
                    at: entry.at,
                    outcome: entry.outcome,
                    compatible_runner,
                    requested: entry.decision.requested,
                    candidate_search_complete,
                    total_candidates: entry.decision.total_candidates,
                    retained_candidates: entry.decision.candidates.len(),
                    winner: entry.decision.winner,
                });
            }
        }

        let history_status = if decisions.is_empty() || decisions_truncated {
            RunPlacementEvidenceStatus::Unknown
        } else {
            RunPlacementEvidenceStatus::Retained
        };
        let history_unknown_reason = match (history_status, decisions_truncated, windows.is_empty())
        {
            (RunPlacementEvidenceStatus::Unknown, true, _) => {
                Some(RunPlacementUnknownReason::DecisionHistoryTruncated)
            }
            (RunPlacementEvidenceStatus::Unknown, false, true) => {
                Some(RunPlacementUnknownReason::QueueWindowUnavailable)
            }
            (RunPlacementEvidenceStatus::Unknown, false, false) => {
                Some(RunPlacementUnknownReason::NoRetainedDecision)
            }
            (RunPlacementEvidenceStatus::Retained, _, _) => None,
        };
        result.push(RunPlacementEvidence {
            class,
            scope,
            association: RunPlacementAssociation::ClassScopeWindowOnly,
            history_status,
            history_unknown_reason,
            job_specific_attribution: RunPlacementJobAttribution::UnavailableAtDecision,
            window_start_at: start_at,
            window_end_at: end_at,
            decisions,
            decisions_truncated,
        });
    }
    Ok(result)
}

/// `GET /runs/{run_id}`: every job of a workflow run that ran on a borg
/// runner, oldest lease first, plus retained queue phases. Empty lists mean
/// no matching retained rows, not proof that the run had no wait or resources.
pub(super) async fn run_hosts(
    State(queen): State<Arc<Queen>>,
    Path(run_id): Path<u64>,
) -> Result<Json<RunHosts>, ApiError> {
    let (queue_phases, queue_phases_truncated) = queen
        .store()
        .queue_timing_for_run(run_id, MAX_RUN_QUEUE_ROWS)
        .await?;
    let placement_evidence =
        run_placement_evidence(queen.store(), &queen.config().classes, &queue_phases).await?;
    let (jobs, resource_rows_truncated) = queen
        .store()
        .run_hosts(run_id, slow_cpu_psi_pct(&queen))
        .await?;
    Ok(Json(RunHosts {
        run_id,
        queue_phases,
        queue_phases_truncated,
        placement_evidence,
        jobs,
        resource_rows_truncated,
        queue_retention_days: queen.config().telemetry_retention_days,
        resource_retention_secs: u64::try_from(crate::hostdiag::KEEP_SECS).unwrap_or_default(),
        limitations: vec![
            "per_run_queue_time_capacity_not_recorded".to_owned(),
            "class_default_reservation_amount_not_retained_per_lease".to_owned(),
            "peak_sample_completeness_not_retained".to_owned(),
            "oom_source_combines_job_and_drone_container".to_owned(),
            "host_pressure_is_drone_wide_not_attributed_per_job".to_owned(),
            "placement_decisions_are_class_scope_window_only_not_job_bound".to_owned(),
            "placement_decisions_do_not_capture_github_run_or_job_ids".to_owned(),
            "placement_decisions_do_not_capture_per_job_resource_requests".to_owned(),
            "placement_records_do_not_retain_lease_ids_for_job_join".to_owned(),
            "missing_or_truncated_placement_evidence_is_unknown".to_owned(),
            "placement_history_is_bounded_and_older_rows_may_be_pruned".to_owned(),
            "run_history_has_no_rows_for_waiting_or_unassigned_jobs".to_owned(),
        ],
    }))
}
