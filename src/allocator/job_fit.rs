use super::*;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobFitRequest {
    pub repo: String,
    pub run_id: u64,
    pub job_id: u64,
    pub class: Class,
    pub scope: Scope,
    pub requested: ClassSpec,
    pub requested_disk_mib: Option<u64>,
    pub age_secs: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobFitStatus {
    Compatible,
    Incompatible,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobFitUnknownReason {
    ProbeLimitExceeded,
    CoveredByExistingRunner,
    NoAllocatorDecision,
    CandidateListTruncated,
    NoDirectObservationRetained,
    JobIdentityUnavailable,
    JobCoordinatesUnavailable,
    StaleSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobFitObservation {
    pub at: i64,
    pub repo: String,
    pub run_id: u64,
    pub job_id: u64,
    pub class: Class,
    pub scope: Scope,
    pub requested: ClassSpec,
    pub requested_disk_mib: Option<u64>,
    pub status: JobFitStatus,
    pub unknown_reason: Option<JobFitUnknownReason>,
    pub candidate_search_complete: bool,
    pub total_candidates: usize,
    pub retained_candidates: usize,
    pub rejection_reasons: Vec<Rejection>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobFitReport {
    pub observations: Vec<JobFitObservation>,
    pub allocator_probes: usize,
    pub omitted_requests: usize,
}

/// At most one complete shadow allocator run is allowed per queen tick.
pub const MAX_JOB_FIT_PROBES_PER_PASS: usize = 1;

/// Replay only the bounded prefix before the first turn for this key.
/// Class grants do not identify which individual job GitHub will assign.
#[derive(Default)]
pub(crate) struct JobFitTurn {
    grants: Vec<Grant>,
    reservations: Vec<Reservation>,
    truncated: bool,
}

impl JobFitTurn {
    pub(crate) fn before(placed: &Allocation, request: &JobFitRequest) -> Self {
        let mut reservations = Vec::new();
        for decision in &placed.decisions {
            if (decision.class, decision.scope) == (request.class, request.scope) {
                return Self {
                    grants: placed.grants[..decision.grant_order].to_vec(),
                    reservations,
                    truncated: false,
                };
            }
            if let Some(id) = &decision.reservation {
                reservations.push(Reservation {
                    drone_id: id.clone(),
                    class: decision.class,
                    scope: decision.scope,
                });
            }
        }
        Self {
            truncated: placed.omitted_decisions > 0,
            ..Self::default()
        }
    }
}

/// Probe one rotating queued job against its retained scheduling input.
/// Call after real placement so diagnostics cannot delay the selected grants.
pub fn diagnose_job_fits(
    input: AllocatorInput,
    inherited: &[Reservation],
    request: Option<&JobFitRequest>,
    at: i64,
    request_count: usize,
) -> JobFitReport {
    diagnose_job_fits_at_turn(
        input,
        inherited,
        request,
        at,
        request_count,
        None,
        JobFitTurn::default(),
    )
}

pub(crate) fn diagnose_job_fits_at_turn(
    input: AllocatorInput,
    inherited: &[Reservation],
    request: Option<&JobFitRequest>,
    at: i64,
    request_count: usize,
    candidate_drone_ids: Option<&BTreeSet<String>>,
    mut turn: JobFitTurn,
) -> JobFitReport {
    let Some(request) = request else {
        return JobFitReport {
            observations: Vec::new(),
            allocator_probes: 0,
            omitted_requests: request_count,
        };
    };

    let base = *input.classes.spec(request.class);
    let requested = ClassSpec {
        mem_mib: request.requested.mem_mib.max(base.mem_mib),
        ..base
    };
    let key = (request.class, request.scope);
    let mut queue_demand = input.demand.clone();
    if queue_demand.is_empty() {
        queue_demand.push(Demand {
            class: request.class,
            scope: request.scope,
            count: 1,
        });
    }
    let mut probe = input;
    probe.demand = vec![Demand {
        class: request.class,
        scope: request.scope,
        count: 1,
    }];
    probe.queue_ages.retain(|age| (age.class, age.scope) != key);
    probe.queue_ages.push(QueueAge {
        class: request.class,
        scope: request.scope,
        oldest_age_secs: request.age_secs,
    });
    probe.mint_mem_mib.insert(key, requested.mem_mib);
    probe.mint_fit.insert(
        key,
        MintFit {
            floor_mib: requested.mem_mib,
            disk_mib: request.requested_disk_mib,
            steps: vec![FitStep {
                family: "job-fit-probe".into(),
                need_mib: requested.mem_mib,
                age_secs: request.age_secs,
            }],
        },
    );

    turn.reservations.extend_from_slice(inherited);
    let allocation = allocate_job_fit_probe(
        &probe,
        &turn.reservations,
        &queue_demand,
        candidate_drone_ids,
        &turn.grants,
    );
    let decision = allocation
        .decisions
        .iter()
        .find(|decision| decision.class == request.class && decision.scope == request.scope);
    let (
        status,
        unknown_reason,
        candidate_search_complete,
        total_candidates,
        retained_candidates,
        rejection_reasons,
    ) = match decision {
        _ if turn.truncated => (
            JobFitStatus::Unknown,
            Some(JobFitUnknownReason::NoAllocatorDecision),
            false,
            0,
            0,
            Vec::new(),
        ),
        Some(decision) => {
            let candidate_search_complete = decision.total_candidates == decision.candidates.len();
            let has_compatible_candidate = decision.candidates.iter().any(|candidate| {
                candidate.rejection_reasons.is_empty()
                    && candidate.budget.mem_mib >= requested.mem_mib
                    && candidate.room.mem_mib >= requested.mem_mib
            });
            let status = if has_compatible_candidate {
                JobFitStatus::Compatible
            } else if candidate_search_complete {
                JobFitStatus::Incompatible
            } else {
                JobFitStatus::Unknown
            };
            (
                status,
                (status == JobFitStatus::Unknown)
                    .then_some(JobFitUnknownReason::CandidateListTruncated),
                candidate_search_complete,
                decision.total_candidates,
                decision.candidates.len(),
                if status == JobFitStatus::Compatible {
                    Vec::new()
                } else {
                    rejection_reasons(&decision.candidates, requested.mem_mib)
                },
            )
        }
        None if allocation.unmet.is_empty() => (
            JobFitStatus::Unknown,
            Some(JobFitUnknownReason::CoveredByExistingRunner),
            false,
            0,
            0,
            Vec::new(),
        ),
        None => (
            JobFitStatus::Unknown,
            Some(JobFitUnknownReason::NoAllocatorDecision),
            false,
            0,
            0,
            Vec::new(),
        ),
    };

    JobFitReport {
        observations: vec![JobFitObservation {
            at,
            repo: request.repo.clone(),
            run_id: request.run_id,
            job_id: request.job_id,
            class: request.class,
            scope: request.scope,
            requested,
            requested_disk_mib: request.requested_disk_mib,
            status,
            unknown_reason,
            candidate_search_complete,
            total_candidates,
            retained_candidates,
            rejection_reasons,
        }],
        allocator_probes: 1,
        omitted_requests: request_count.saturating_sub(1),
    }
}

fn rejection_reasons(candidates: &[Candidate], requested_mem_mib: u64) -> Vec<Rejection> {
    let mut reasons = Vec::new();
    for candidate in candidates {
        let memory_reason = if requested_mem_mib > candidate.budget.mem_mib {
            Some(Rejection::Memory)
        } else if requested_mem_mib > candidate.room.mem_mib {
            Some(Rejection::HostMemory)
        } else {
            None
        };
        for reason in memory_reason
            .into_iter()
            .chain(candidate.rejection_reasons.iter().copied())
        {
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
        }
    }
    reasons
}
