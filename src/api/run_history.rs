use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};

use crate::allocator::{
    JobFitObservation, JobFitStatus, JobFitUnknownReason, PlacementDecision, Rejection,
};
use crate::classes::{Class, ClassSpec, Classes, Scope};
use crate::explain::{PlacementKind, PlacementOutcome};
use crate::hostdiag::JobHostView;
use crate::store::{JobFitPassState, Store, StoreError};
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
    /// Direct fit snapshots keyed by repository, run and job identity. These
    /// are independent of the class/scope placement windows above.
    #[serde(default)]
    pub job_fit_evidence: Vec<RunJobFitEvidence>,
    #[serde(default)]
    pub job_fit_evidence_truncated: bool,
    #[serde(default)]
    pub job_fit_pass_at: Option<i64>,
    #[serde(default)]
    pub job_fit_pass_truncated: bool,
    pub jobs: Vec<JobHostView>,
    pub resource_rows_truncated: bool,
    pub queue_retention_days: u32,
    pub resource_retention_secs: u64,
    pub limitations: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunJobFitEvidence {
    pub repo: String,
    pub job_id: Option<u64>,
    pub class: Option<Class>,
    pub scope: Option<Scope>,
    pub observed_at: Option<i64>,
    pub requested: Option<ClassSpec>,
    pub requested_disk_mib: Option<u64>,
    pub status: JobFitStatus,
    pub unknown_reason: Option<JobFitUnknownReason>,
    pub candidate_search_complete: Option<bool>,
    pub total_candidates: Option<usize>,
    pub retained_candidates: Option<usize>,
    pub rejection_reasons: Vec<Rejection>,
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

/// Directly matches persisted job fit snapshots by repo and job id. A missing
/// row stays unknown; this function never associates decisions by time.
pub(super) async fn run_job_fit_evidence(
    store: &Store,
    run_id: u64,
    jobs: &[RunQueueJob],
) -> Result<(Vec<RunJobFitEvidence>, bool, Option<JobFitPassState>), StoreError> {
    let (queue_entries, queue_truncated) = store
        .job_fit_queue_for_run(run_id, MAX_RUN_QUEUE_ROWS)
        .await?;
    let (observations, truncated) = store
        .job_fit_history_for_run(run_id, MAX_RUN_QUEUE_ROWS)
        .await?;
    let pass = store.latest_job_fit_pass().await?;
    let mut jobs_by_key = BTreeMap::new();
    for entry in queue_entries {
        jobs_by_key.insert(
            (entry.repo, entry.job_id),
            (entry.class, entry.scope, entry.started_at),
        );
    }
    let mut identity_unavailable = Vec::new();
    for job in jobs {
        let Some(job_id) = job.job_id else {
            identity_unavailable.push(job);
            continue;
        };
        let timing = job.queue_timing.as_ref();
        let entry = jobs_by_key.entry((job.repo.clone(), job_id)).or_insert((
            timing.and_then(|timing| timing.class),
            timing.and_then(|timing| timing.scope),
            timing.and_then(|timing| timing.started_at),
        ));
        if entry.0.is_none() {
            entry.0 = timing.and_then(|timing| timing.class);
        }
        if entry.1.is_none() {
            entry.1 = timing.and_then(|timing| timing.scope);
        }
        if entry.2.is_none() {
            entry.2 = timing.and_then(|timing| timing.started_at);
        }
    }
    let mut by_job: BTreeMap<(String, u64), JobFitObservation> = observations
        .into_iter()
        .map(|observation| ((observation.repo.clone(), observation.job_id), observation))
        .collect();
    let mut result = Vec::with_capacity(jobs_by_key.len() + identity_unavailable.len());
    for ((repo, job_id), (class, scope, started_at)) in jobs_by_key {
        if let Some(observation) = by_job.remove(&(repo.clone(), job_id)) {
            result.push(job_fit_evidence(observation, started_at, pass));
        } else {
            let unknown_reason = if class.is_none() || scope.is_none() {
                JobFitUnknownReason::JobCoordinatesUnavailable
            } else {
                JobFitUnknownReason::NoDirectObservationRetained
            };
            result.push(RunJobFitEvidence {
                repo,
                job_id: Some(job_id),
                class,
                scope,
                observed_at: None,
                requested: None,
                requested_disk_mib: None,
                status: JobFitStatus::Unknown,
                unknown_reason: Some(unknown_reason),
                candidate_search_complete: None,
                total_candidates: None,
                retained_candidates: None,
                rejection_reasons: Vec::new(),
            });
        }
    }
    result.extend(
        identity_unavailable
            .into_iter()
            .map(|job| RunJobFitEvidence {
                repo: job.repo.clone(),
                job_id: None,
                class: Some(job.class),
                scope: Some(job.scope),
                observed_at: None,
                requested: None,
                requested_disk_mib: None,
                status: JobFitStatus::Unknown,
                unknown_reason: Some(JobFitUnknownReason::JobIdentityUnavailable),
                candidate_search_complete: None,
                total_candidates: None,
                retained_candidates: None,
                rejection_reasons: Vec::new(),
            }),
    );
    result.extend(
        by_job
            .into_values()
            .map(|observation| job_fit_evidence(observation, None, pass)),
    );
    result.sort_by(|a, b| a.repo.cmp(&b.repo).then_with(|| a.job_id.cmp(&b.job_id)));
    let max_rows = usize::try_from(MAX_RUN_QUEUE_ROWS).unwrap_or(usize::MAX);
    let evidence_truncated = queue_truncated || truncated || result.len() > max_rows;
    result.truncate(max_rows);
    Ok((result, evidence_truncated, pass))
}

fn job_fit_evidence(
    observation: JobFitObservation,
    started_at: Option<i64>,
    pass: Option<JobFitPassState>,
) -> RunJobFitEvidence {
    let stale = started_at.is_some_and(|started_at| started_at < observation.at)
        || (started_at.is_none() && pass.is_some_and(|pass| pass.at > observation.at));
    let mut evidence = RunJobFitEvidence::from(observation);
    if stale {
        evidence.status = JobFitStatus::Unknown;
        evidence.unknown_reason = Some(JobFitUnknownReason::StaleSnapshot);
    }
    evidence
}

impl From<JobFitObservation> for RunJobFitEvidence {
    fn from(observation: JobFitObservation) -> Self {
        Self {
            repo: observation.repo,
            job_id: Some(observation.job_id),
            class: Some(observation.class),
            scope: Some(observation.scope),
            observed_at: Some(observation.at),
            requested: Some(observation.requested),
            requested_disk_mib: observation.requested_disk_mib,
            status: observation.status,
            unknown_reason: observation.unknown_reason,
            candidate_search_complete: Some(observation.candidate_search_complete),
            total_candidates: Some(observation.total_candidates),
            retained_candidates: Some(observation.retained_candidates),
            rejection_reasons: observation.rejection_reasons,
        }
    }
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
    let (job_fit_evidence, job_fit_evidence_truncated, job_fit_pass) =
        run_job_fit_evidence(queen.store(), run_id, &queue_phases).await?;
    let (jobs, resource_rows_truncated) = queen
        .store()
        .run_hosts(run_id, slow_cpu_psi_pct(&queen))
        .await?;
    Ok(Json(RunHosts {
        run_id,
        queue_phases,
        queue_phases_truncated,
        placement_evidence,
        job_fit_evidence,
        job_fit_evidence_truncated,
        job_fit_pass_at: job_fit_pass.map(|pass| pass.at),
        job_fit_pass_truncated: job_fit_pass.is_some_and(|pass| pass.truncated),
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
            "job_fit_evidence_is_direct_repo_run_job_snapshot_after_real_placement".to_owned(),
            "job_fit_evidence_does_not_infer_assignment_from_time_overlap".to_owned(),
            "missing_job_fit_rows_are_unknown_not_proof_of_no_capacity".to_owned(),
            "unstarted_job_fit_snapshots_are_unknown_after_a_newer_allocator_pass".to_owned(),
        ],
    }))
}
