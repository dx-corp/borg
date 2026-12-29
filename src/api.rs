//! HTTP surface of the queen.
//!
//! * `GET /status`, `GET /metrics`, `GET /report`, `GET /jobs/{job_id}` and
//!   `GET /runs/{run_id}` are read-only and unauthenticated; bind them to a
//!   private interface. A client bearer token on `/status` adds placement
//!   history for that client only.
//! * `POST /v1/heartbeat` and `POST /v1/leases/{id}/result` are the drone API,
//!   authenticated with `Authorization: Bearer <enrollment token>`.
//! * `GET|POST /v1/control/burst` and `GET /v1/control/audit` are the operator
//!   control API ([`crate::control`]), authenticated with the bearer token in
//!   `control.token_path`; 404 when `control` is not configured.
//!
//! The queen speaks plain HTTP; terminate TLS in front of it.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

mod authority;
mod burst;
mod capacity;
use capacity::{DroneLimits, usable_free_slots};
mod handoff;
mod heartbeat_fence;
mod job_memory;
mod router;
mod run_history;
mod sanitize;
mod serve;
mod stuck_metric;
mod wire;
pub use router::router;
use run_history::run_hosts;
pub use run_history::{
    RunHosts, RunPlacementAssociation, RunPlacementCompatibility, RunPlacementDecision,
    RunPlacementEvidence, RunPlacementEvidenceStatus, RunPlacementJobAttribution,
    RunPlacementUnknownReason,
};
pub use serve::{RUNTIME_SHUTDOWN, SHUTDOWN_GRACE, block_on_bounded, serve, serve_with_grace};
pub use wire::{LeaseGrant, LeaseReserve, ResultRequest};

use crate::allocator::{
    ActiveLease, AdmissionState, DroneState, HostCaps, Reservation, Unmet, admissible_slots,
    free_room, max_slots,
};
use crate::bid::ClassPressure;
use crate::classes::{Class, Scope, Trust};
use crate::enroll::hash_token;
use crate::envcontract::{
    CheckState, EnvFacts, Need, Verdict, blocked_classes, evaluate, fresh_disk_admissions,
    merge_blocked_classes,
};
use crate::health::{DroneHealth, HealthState};
use crate::hostdiag::JobHostView;
use crate::probe::Capacity;
use crate::queen::RolloutView;
use crate::queen::{Queen, QueenError, QueueEntry};
use crate::reclaim::ReclaimStats;
use crate::rollout::Phase as RolloutPhase;
use crate::secret::Secret;
use crate::store::{Finish, LeaseResult, LeaseStatus, StoreError};
use crate::telemetry::{JobOutcome, MAX_REPORT_ROWS, Report, build_report};
use crate::units::UnitGrant;

#[derive(Debug, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    pub capacity: Capacity,
    #[serde(default)]
    pub caps: HostCaps,
    /// False while the drone drains or yields to its owner.
    #[serde(default = "yes")]
    pub accepting: bool,
    /// Whether the drone is set up to take leases at all; false only for a
    /// reclaim-only host. `accepting` also goes false while the drone is
    /// under the disk floor, fails a host invariant, drains or updates, and
    /// none of those changes which classes its hardware hosts, so the reclaim
    /// floor is decided by this. Older drones omit it and the queen reads
    /// `accepting` for them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takes_leases: Option<bool>,
    /// Lease ids the drone currently holds; acknowledges their JIT configs.
    #[serde(default)]
    pub active_leases: Vec<String>,
    /// Work disk each running lease has written so far, MiB; one not listed
    /// has not been sampled yet. Absent from older drones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_disk_mib: Option<BTreeMap<String, u64>>,
    /// Size and garbage-collection state of the drone's host caches.
    #[serde(default)]
    pub cache_stats: Vec<CacheStat>,
    /// Labels the drone asks to have added to its runners.
    #[serde(default)]
    pub extra_labels: Vec<String>,
    /// `shared` (default), `deploy`, `deploy-only` or `pr-only`; see [`Trust`].
    #[serde(default)]
    pub trust: Trust,
    /// Standby lease ids the drone holds unstarted; acknowledges their JIT
    /// configs. Leases the drone started are in `active_leases` instead.
    #[serde(default)]
    pub held_standby: Vec<String>,
    /// Outcome of an update this drone just ran. Retained for diagnostics,
    /// never used as rollout proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_report: Option<UpdateReport>,
    /// The borg version the drone runs (reported for rollout tracking).
    #[serde(default)]
    pub version: Option<String>,
    /// Build-box reclaim stats and new audit entries; see [`crate::reclaim`].
    #[serde(default)]
    pub reclaim: Option<ReclaimStats>,
    /// Work units the drone currently holds; acknowledges new ones.
    #[serde(default)]
    pub active_units: Vec<String>,
    /// The drone runs work units (it has the drone half of
    /// [`crate::units`]). The queen places units only on drones that say so,
    /// so during a rollout older drones are never given a unit they would
    /// leave unstarted.
    #[serde(default)]
    pub runs_units: bool,
    /// Facts about the drone's build environment; see [`crate::envcontract`].
    #[serde(default)]
    pub env_facts: Option<EnvFacts>,
}

/// One host cache as measured by its drone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheStat {
    pub name: String,
    pub size_bytes: u64,
    /// The cap garbage collection enforces (sccache: its own cache size).
    pub max_bytes: Option<u64>,
    pub evicted_bytes: u64,
    pub last_gc_at: Option<i64>,
    /// Git: leases that were handed a mirror / ran without one. sccache:
    /// the host server's totals (`caches.sccache.server`). See `counters`.
    pub hits: Option<u64>,
    pub misses: Option<u64>,
    /// Whether `size_bytes` covers the whole cache.
    #[serde(default)]
    pub(crate) size_status: SizeStatus,
    /// Whether `hits` and `misses` are real counts.
    #[serde(default)]
    pub(crate) counters: Counters,
}

/// How complete a cache's `size_bytes` is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SizeStatus {
    /// Every directory was listed.
    Measured,
    /// Some directories could not be listed by the drone's user (for
    /// example the job user's 0750 sccache directories): a lower bound.
    Partial,
    /// The drone did not say (a drone older than this field).
    #[default]
    Unknown,
}

/// What a cache's `hits` and `misses` mean.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Counters {
    /// Real counts.
    Reported,
    /// Counts exist but the drone cannot read them: sccache without a host
    /// server keeps its counters in each job's own server, which exits with
    /// the job. Read the job's `sccache --show-stats` output instead.
    #[default]
    Unknown,
    /// The cache kind has no hit counters.
    NotTracked,
}

/// A running unit the drone stops listing is considered lost after this.
const LOST_UNIT_GRACE_SECS: i64 = 60;

fn yes() -> bool {
    true
}

/// A drone's report of an update it ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateReport {
    /// The version the update aimed for.
    pub target: String,
    /// `installed`, `runner_updated`, `up_to_date`, `rolled_back` or `failed`.
    pub state: String,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UpdateOutcomeState {
    Installed,
    RunnerUpdated,
    UpToDate,
    RolledBack,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UpdateOutcomeSource {
    DroneHeartbeat,
}

/// The latest validated update outcome received from a drone. The free-text
/// updater detail is deliberately not retained or exposed (it can contain
/// command output). This observation is not a rollout success receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateOutcome {
    pub(crate) source: UpdateOutcomeSource,
    pub(crate) target: String,
    pub(crate) state: UpdateOutcomeState,
    pub(crate) running_version: Option<String>,
    pub(crate) received_at_unix_ms: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    /// Leader epoch that fenced the grants in this response.
    #[serde(default)]
    pub epoch: u64,
    /// Existing Queen disk floor; older Queens omit it and drones use 10 GiB.
    #[serde(default = "crate::envcontract::default_min_disk_free_bytes")]
    pub min_free_disk_bytes: u64,
    /// The free space this drone's reclaim keeps: the largest disk floor of
    /// the classes its hardware can host (`reclaim_floor_bytes` in
    /// `envcontract`). Sent to a drone that is set up to take leases even while
    /// it is not accepting them: a heavy host under the disk floor needs the
    /// heavy floor most then. Absent for a reclaim-only drone and from older
    /// queens; the drone then reclaims to `min_free_disk_bytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaim_floor_bytes: Option<u64>,
    pub leases: Vec<LeaseGrant>,
    /// Work units to run (resent until acknowledged in `active_units`).
    #[serde(default)]
    pub units: Vec<UnitGrant>,
    /// Units the client cancelled; stop them.
    #[serde(default)]
    pub cancel_units: Vec<String>,
    /// The borg version this drone should run, from the rollout gate (or the
    /// configured target when the rollout is not gated). Absent: no
    /// instruction, keep the current version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desired_version: Option<String>,
    /// Leases the queen preempted for higher-priority demand; stop their jobs
    /// (resent until the lease ends).
    #[serde(default)]
    pub cancel_leases: Vec<String>,
    /// Standby deploy runners to hold unstarted (resent until the drone lists
    /// them in `held_standby`).
    #[serde(default)]
    pub standby: Vec<LeaseGrant>,
    /// Held standby leases to start now: deploy jobs are queued for them.
    #[serde(default)]
    pub start_standby: Vec<String>,
    /// Held standby leases that ended on the queen's side; forget them.
    #[serde(default)]
    pub drop_standby: Vec<String>,
    /// A short-lived read-only token for the git mirrors, present on every
    /// heartbeat while the queen has `mirror_auth` configured. Keep it in
    /// memory only and never log it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror_credential: Option<crate::mirror_auth::MirrorCredential>,
    /// What each lease this drone runs reserves now: the drone's local
    /// admission ledger follows it. A lease with no size holds its class's
    /// memory, which is every lease with `job_memory` off. Absent from older
    /// queens.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lease_reserve: Vec<wire::LeaseReserve>,
}

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    TooMany,
    TooLarge,
    Unauthorized,
    NotFound,
    Forbidden,
    /// 403 with a message the client can show.
    ForbiddenWith(String),
    Conflict,
    Unprocessable,
    Unavailable,
    Internal(String),
}

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        Self::Internal(e.to_string())
    }
}

impl From<QueenError> for ApiError {
    fn from(e: QueenError) -> Self {
        Self::Internal(e.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg).into_response(),
            Self::TooMany => StatusCode::TOO_MANY_REQUESTS.into_response(),
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            Self::Unauthorized => StatusCode::UNAUTHORIZED.into_response(),
            Self::NotFound => StatusCode::NOT_FOUND.into_response(),
            Self::Forbidden => StatusCode::FORBIDDEN.into_response(),
            Self::ForbiddenWith(msg) => (StatusCode::FORBIDDEN, msg).into_response(),
            Self::Conflict => StatusCode::CONFLICT.into_response(),
            Self::Unprocessable => StatusCode::UNPROCESSABLE_ENTITY.into_response(),
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            Self::Internal(msg) => {
                tracing::error!("api error: {msg}");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }
}

/// The toolchain installer a non-dry-run burst config serves to new drones.
fn bootstrap_toolchain_path(queen: &Queen) -> Option<std::path::PathBuf> {
    queen
        .config()
        .burst
        .as_ref()
        .filter(|b| b.provisions())
        .and_then(|b| b.gce().toolchain_script_path.clone())
}

/// `GET /bootstrap/borg`: this queen's own executable, which a burst VM's
/// startup script installs as its drone. Served only when burst is not dry-run.
/// The binary is already on every drone, so this is not a secret; it is
/// reachable only by tailnet nodes the policy lets reach the queen.
async fn bootstrap_borg(State(queen): State<Arc<Queen>>) -> Result<Response, ApiError> {
    if bootstrap_toolchain_path(&queen).is_none() {
        return Err(ApiError::NotFound);
    }
    let exe = std::env::current_exe().map_err(|e| ApiError::Internal(e.to_string()))?;
    let bytes = tokio::fs::read(&exe)
        .await
        .map_err(|e| ApiError::Internal(format!("read {}: {e}", exe.display())))?;
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        bytes,
    )
        .into_response())
}

/// `GET /bootstrap/toolchain.sh`: the toolchain installer from
/// `burst.gce.toolchain_script_path`. Served only when burst is not dry-run.
async fn bootstrap_toolchain(State(queen): State<Arc<Queen>>) -> Result<Response, ApiError> {
    let path = bootstrap_toolchain_path(&queen).ok_or(ApiError::NotFound)?;
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|e| ApiError::Internal(format!("read {}: {e}", path.display())))?;
    Ok((
        [(axum::http::header::CONTENT_TYPE, "text/x-shellscript")],
        bytes,
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
struct ExplainQuery {
    key: String,
}

/// Public label queries contain runner decisions only. Unit diagnostics require
/// the existing client token and a row owned by that client; another client's
/// unit is indistinguishable from an unknown key.
async fn explain(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Query(query): Query<ExplainQuery>,
) -> Result<Json<crate::explain::Explanation>, ApiError> {
    use crate::explain::{Explanation, PlacementKind};
    if query.key.is_empty() || query.key.len() > 256 {
        return Err(ApiError::BadRequest(
            "explain key must be 1-256 bytes".into(),
        ));
    }
    let (kind, key, client) =
        if let Some((class, scope)) = queen.config().classes.parse_label(&query.key) {
            (
                PlacementKind::Runner,
                queen.config().classes.job_label(class, scope),
                None,
            )
        } else {
            if !queen.config().units.enabled {
                return Err(ApiError::NotFound);
            }
            let owner = crate::units_api::authenticate_client(&queen, &headers).await?;
            (PlacementKind::Unit, query.key.clone(), Some(owner))
        };
    let history = queen
        .store()
        .placement_history(kind, &key, client.as_deref())
        .await?;
    let mut report = Explanation::new(query.key, history);
    if kind == PlacementKind::Runner {
        report.burst_breaker = crate::control::breaker_view(&queen)
            .await?
            .and_then(|b| b.tripped_line());
    }
    Ok(Json(report))
}

/// Check the control API bearer token. 404 when the API is not configured.
fn authenticate_control(queen: &Queen, headers: &HeaderMap) -> Result<(), ApiError> {
    authority::require_authority_ready(queen)?;
    let expected = queen.control_token_hash().ok_or(ApiError::NotFound)?;
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized)?;
    // Both sides are SHA-256 digests, so comparing them leaks nothing useful
    // about the token through timing.
    if hash_token(presented) == expected {
        Ok(())
    } else {
        Err(ApiError::Unauthorized)
    }
}

/// `GET /v1/control/burst`: capacity per class, the burst rule's last pass
/// (state, spend against budget) and the effective settings with sources.
#[derive(Debug, Serialize)]
pub struct ControlBurstView {
    now: i64,
    capacity: BTreeMap<Class, CapacityStatus>,
    burst: Option<crate::burst::BurstView>,
    burst_control: Option<crate::control::ControlView>,
    burst_breaker: Option<crate::control::BreakerView>,
    recent_audit: Vec<crate::control::AuditRow>,
}

async fn control_burst_view(queen: &Queen, now: i64) -> Result<ControlBurstView, ApiError> {
    let s = build_status(queen, now).await?;
    Ok(ControlBurstView {
        now,
        capacity: s.capacity,
        burst: s.burst,
        burst_control: s.burst_control,
        burst_breaker: s.burst_breaker,
        recent_audit: queen.store().control_audit(10).await?,
    })
}

async fn control_burst_read(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
) -> Result<Json<ControlBurstView>, ApiError> {
    authenticate_control(&queen, &headers)?;
    Ok(Json(
        control_burst_view(&queen, OffsetDateTime::now_utc().unix_timestamp()).await?,
    ))
}

/// `POST /v1/control/burst`: change burst settings within the configured
/// ceilings. 400 with the reason when refused; the response is the view after
/// the write. The burst rule applies it at its next pass.
async fn control_burst_write(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<ControlBurstView>, ApiError> {
    authenticate_control(&queen, &headers)?;
    let w: crate::control::BurstWrite = serde_json::from_slice(&body)
        .map_err(|e| ApiError::BadRequest(format!("bad request body: {e}")))?;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    queen
        .write_burst_control(&w, now)
        .await?
        .map_err(ApiError::BadRequest)?;
    Ok(Json(control_burst_view(&queen, now).await?))
}

/// `POST /v1/control/burst/reset-breaker`: close the enrollment circuit
/// breaker and zero its count, audited as `burst.breaker`. 404 unless burst
/// is configured and not dry-run.
async fn control_reset_breaker(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<ControlBurstView>, ApiError> {
    authenticate_control(&queen, &headers)?;
    let r: crate::control::BreakerReset = serde_json::from_slice(&body)
        .map_err(|e| ApiError::BadRequest(format!("bad request body: {e}")))?;
    let Some(cfg) = queen.config().burst.as_ref().filter(|b| b.provisions()) else {
        return Err(ApiError::NotFound);
    };
    let (actor, reason) =
        crate::control::check_actor_reason(&r.actor, &r.reason).map_err(ApiError::BadRequest)?;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let old = queen
        .store()
        .reset_burst_breaker(&cfg.pools(), actor, reason, now)
        .await?;
    tracing::info!(
        "control: burst.breaker reset by {actor} ({reason}); was tripped={} failures={}",
        old.tripped(),
        old.failures
    );
    Ok(Json(control_burst_view(&queen, now).await?))
}

#[derive(Debug, Deserialize)]
struct AuditQuery {
    #[serde(default)]
    limit: Option<i64>,
}

/// `GET /v1/control/audit?limit=N`: control writes, newest first (default 50,
/// at most 500).
async fn control_audit(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Result<Json<Vec<crate::control::AuditRow>>, ApiError> {
    authenticate_control(&queen, &headers)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    Ok(Json(queen.store().control_audit(limit).await?))
}

/// The drone name behind the request's bearer token.
pub(crate) async fn authenticate(queen: &Queen, headers: &HeaderMap) -> Result<String, ApiError> {
    authority::require_authority_ready(queen)?;
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized)?;
    queen
        .store()
        .drone_for_token_hash(&hash_token(presented))
        .await?
        .ok_or(ApiError::Unauthorized)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EnrollResponse {
    pub name: String,
    /// The drone token. Shown once; the queen stores only its hash.
    pub token: Secret,
}

async fn heartbeat(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<HeartbeatRequest>,
) -> Result<Json<HeartbeatResponse>, ApiError> {
    let epoch = queen.leadership_epoch();
    if !queen.is_leader_epoch(epoch) {
        return Err(ApiError::Unavailable);
    }
    let drone = authenticate(&queen, &headers).await?;
    let received_at = OffsetDateTime::now_utc();
    let now = received_at.unix_timestamp();
    let update_outcome = req.update_report.as_ref().and_then(|report| {
        sanitize::update_outcome(
            report,
            req.version.as_deref(),
            i64::try_from(received_at.unix_timestamp_nanos() / 1_000_000)
                .unwrap_or(now.saturating_mul(1000)),
        )
    });
    let store = queen.store();
    let stored_facts = if req.env_facts.is_none() {
        store.env_facts(&drone).await?
    } else {
        None
    };
    let disk = fresh_disk_admissions(
        &queen.config().env_contract,
        req.capacity.free_disk_mib,
        req.env_facts.as_ref().or(stored_facts.as_ref()),
        now,
    );
    let accepting = req.accepting && !disk.global.blocked();
    store
        .note_silence(
            &drone,
            now,
            queen.started_at(),
            queen.config().drone_stale_secs,
        )
        .await?;
    store
        .record_heartbeat_with_update(
            &drone,
            &req.capacity,
            &req.caps,
            accepting,
            &req.cache_stats,
            (now, update_outcome.as_ref()),
        )
        .await?;
    store
        .set_version(&drone, sanitize::version(req.version.as_deref()), now)
        .await?;
    store.set_extra_labels(&drone, &req.extra_labels).await?;
    store.set_trust(&drone, req.trust).await?;
    store.set_runs_units(&drone, req.runs_units).await?;
    if let Some(facts) = &req.env_facts {
        let facts = sanitize::facts(facts, now);
        if !facts.host_invariant_failures.is_empty() {
            let prev = store.env_facts(&drone).await?;
            let changed = prev
                .as_ref()
                .is_none_or(|p| p.host_invariant_failures != facts.host_invariant_failures);
            if changed {
                let summary: String = facts
                    .host_invariant_failures
                    .iter()
                    .map(|f| format!("{}: {}", f.check, f.detail))
                    .collect::<Vec<_>>()
                    .join("; ");
                tracing::warn!(
                    drone = %drone,
                    failures = %summary,
                    "drone reported host invariant failures"
                );
            }
        }
        queen.note_cpu_pressure(&drone, facts.observed_at, facts.cpu_psi_some_avg10_pm);
        store.set_env_facts(&drone, &facts).await?;
    }
    if let Some(stats) = &req.reclaim {
        store.record_reclaim(&drone, stats).await?;
    }
    // A drone the rollout cordoned starts nothing new (leases, standbys or
    // units) until it drains; what it runs finishes. Its own `accepting` is
    // still what the store records.
    let accepting = accepting && !queen.rollout_cordoned().contains(&drone);
    store.acknowledge(&drone, &req.active_leases).await?;
    if let Some(written) = &req.work_disk_mib {
        store
            .record_work_disk(&drone, &req.active_leases, written)
            .await?;
    }
    store
        .promote_standby(
            &drone,
            &req.active_leases,
            now,
            queen.config().lease_ttl_secs,
        )
        .await?;
    let standby_rows = store.standby_leases(&drone).await?;
    let start = queen.snapshot().start_standby;
    // No job reaches a drone inside its host-lost cool-down: not a new
    // lease, not a standby, not a lease minted before it went quiet.
    let grants = accepting && !store.drone_suspect(&drone, now).await?;
    // Everything this heartbeat lets the drone start is charged to one disk
    // ledger: standby starts, then units, then undelivered leases.
    let host = handoff::Host::read(&queen, &drone, &req).await?;
    let mut handoff = host.handoff();
    let start_standby: Vec<String> = standby_rows
        .iter()
        .filter(|l| grants && start.contains(&l.id) && !disk.classes[&l.class].blocked())
        .filter(|l| handoff.standby(l))
        .map(|l| l.id.clone())
        .collect();
    let drop_standby: Vec<String> = req
        .held_standby
        .iter()
        .filter(|id| !standby_rows.iter().any(|l| &l.id == *id))
        .cloned()
        .collect();
    let standby: Vec<LeaseGrant> = standby_rows
        .into_iter()
        .filter(|l| !req.held_standby.contains(&l.id))
        .filter(|l| !disk.classes[&l.class].blocked())
        .filter_map(|l| {
            Some(LeaseGrant {
                lease_id: l.id,
                class: l.class,
                scope: l.scope,
                labels: l.labels,
                runner_name: l.runner_name,
                jit_config: l.jit_config?,
                expires_at: l.expires_at,
                memory: job_memory::lease_memory(&queen, l.class, None),
                reserve_mem_mib: None,
                min_free_disk_bytes: Some(
                    queen
                        .config()
                        .env_contract
                        .min_cache_dir_free_bytes_for(l.class),
                ),
            })
        })
        .collect();
    let (units, cancel_units) = if queen.config().units.enabled {
        store.ack_units(&drone, &req.active_units, now).await?;
        store
            .requeue_lost_units(
                &drone,
                &req.active_units,
                now - LOST_UNIT_GRACE_SECS,
                queen.config().units.max_attempts,
                now,
            )
            .await?;
        let grants = store
            .unacked_units(&drone)
            .await?
            .into_iter()
            .filter(|u| accepting && !disk.classes[&u.class].blocked())
            .filter(|u| handoff.unit(u.class))
            .map(|u| UnitGrant {
                unit_id: u.id,
                repo: u.repo,
                tree_sha: u.tree_sha,
                argv: u.argv,
                class: u.class,
                toolchain: u.toolchain,
                timeout_secs: u.timeout_secs,
                attempt: u.attempt,
                bundle_bytes: u.bundle_bytes,
            })
            .collect();
        (grants, store.cancel_requests(&drone).await?)
    } else {
        (Vec::new(), Vec::new())
    };
    let leases = store
        .undelivered(&drone)
        .await?
        .into_iter()
        .filter(|l| grants && !disk.classes[&l.class].blocked())
        .filter(|l| handoff.lease(l))
        .filter_map(|l| {
            Some(LeaseGrant {
                lease_id: l.id,
                class: l.class,
                scope: l.scope,
                labels: l.labels,
                runner_name: l.runner_name,
                jit_config: l.jit_config?,
                expires_at: l.expires_at,
                min_free_disk_bytes: None,
                memory: job_memory::lease_memory(&queen, l.class, l.reserve_mib),
                reserve_mem_mib: job_memory::applied_reserve(&queen, l.reserve_mib),
            })
        })
        .collect();
    let lease_reserve = job_memory::lease_reserves(&queen, &drone, &req.active_leases).await?;
    let mirror_credential = match queen.mirror_auth() {
        Some(mirror) => match mirror.credential().await {
            Ok(credential) => Some(credential),
            Err(e) => {
                tracing::warn!("mint mirror token: {e}");
                None
            }
        },
        None => None,
    };
    let cancel_leases =
        heartbeat_fence::preempted_active_for_epoch(store.preempted_active(), || {
            queen.is_leader_epoch(epoch)
        })
        .await?
        .into_iter()
        .filter_map(|(id, d)| (d == drone).then_some(id))
        .collect();
    if !queen.is_leader_epoch(epoch) {
        return Err(ApiError::Unavailable);
    }
    Ok(Json(HeartbeatResponse {
        epoch,
        min_free_disk_bytes: queen.config().env_contract.min_cache_dir_free_bytes,
        reclaim_floor_bytes: req.takes_leases.unwrap_or(req.accepting).then(|| {
            let cfg = queen.config();
            let mut state = DroneState::from_capacity(drone.clone(), &req.capacity, &req.caps);
            // An installed Docker whose daemon is down is an outage, not a host
            // without Docker: the host still hosts its Docker classes for reclaim.
            state.docker |= req.env_facts.as_ref().is_some_and(|facts| {
                facts
                    .host_invariant_failures
                    .iter()
                    .any(|failure| failure.check == "docker_daemon")
            });
            cfg.env_contract
                .reclaim_floor_bytes(|class| max_slots(&state, class, cfg.classes.spec(class)) > 0)
        }),
        leases,
        units,
        cancel_units,
        desired_version: queen.desired_version(&drone),
        cancel_leases,
        standby,
        start_standby,
        drop_standby,
        mirror_credential,
        lease_reserve,
    }))
}

async fn lease_result(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ResultRequest>,
) -> Result<StatusCode, ApiError> {
    let drone = authenticate(&queen, &headers).await?;
    let result = LeaseResult {
        exit_code: req.exit_code,
        duration_secs: req.duration_secs,
        peak_rss_mib: req.peak_rss_mib,
        peak_held_mib: req.peak_held_mib,
        peak_work_disk_mib: req.peak_work_disk_mib,
        peak_cache_slot_disk_mib: req.peak_cache_slot_disk_mib,
        outcome: JobOutcome::from_result(req.exit_code, req.preempted),
        // A kill in the drone's container while the lease ran counts for
        // the job as well: it was part of what the host had no memory for.
        oom_killed: req.oom_killed.unwrap_or(false) || req.host_oom,
        oom_killed_reported: req.oom_killed.is_some() || req.host_oom,
    };
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let finish = queen
        .store()
        .finish_lease(&id, &drone, &result, now)
        .await?;
    if finish.owned() {
        if req.cleanup_complete && finish == Finish::Ended {
            queen.record_cleanup(&id);
        }
        // Only the result that ended the lease records the kill: a drone
        // retries a result whose response it lost.
        if result.oom_killed && finish == Finish::Ended {
            // The job outgrew its memory limit and was killed alone: its own
            // outcome, recorded for the fleet, never a host failure.
            let reason = job_memory::kill_reason(&id, req.oom_killed.unwrap_or(false));
            queen
                .store()
                .record_health_event(now, &drone, "oom_killed", &reason)
                .await?;
            // The job's next run is sized by this kill, not by what was
            // learned before it.
            queen.forget_job_memory();
        }
        // A drone that reports its lease's result was not lost, whether or
        // not the rerunner already decided the record.
        if queen.store().withdraw_host_lost(&id, now).await? {
            let cooldown =
                i64::try_from(queen.config().host_lost.suspect_cooldown_secs).unwrap_or(i64::MAX);
            queen
                .store()
                .clear_suspect(&drone, &id, now.saturating_sub(cooldown))
                .await?;
        }
        if let Some(lease) = queen.store().lease(&id).await?
            && let Err(e) = queen
                .store()
                .record_lease_host(&lease, &result, req.host.as_ref(), now)
                .await
        {
            // Diagnostics never fail a result.
            tracing::warn!("lease {id}: host diagnostics not stored: {e}");
        }
        if let Some(t) = req.telemetry {
            match t.sanitized() {
                Some(t) => {
                    if let Some(lease) = queen.store().lease(&id).await? {
                        queen
                            .store()
                            .record_telemetry(&lease, &t, req.duration_secs, now)
                            .await?;
                    }
                }
                None => tracing::warn!("lease {id}: dropped unusable telemetry"),
            }
        }
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound)
    }
}

#[derive(Debug, Serialize)]
pub struct ClassStatus {
    pub queued_deploy: u32,
    pub queued_main: u32,
    pub queued_pr: u32,
    pub oldest_age_secs_deploy: u64,
    pub oldest_age_secs_main: u64,
    pub oldest_age_secs_pr: u64,
    /// Leases of this class the fleet could hold if it were empty (theoretical
    /// capacity, not what is free).
    pub slots: u32,
    /// Leases of this class that fit right now: capacity minus every active
    /// lease, on drones that are fresh and take new leases. Whatever the
    /// scope: it counts deploy-only drones and drones CPU pressure has closed
    /// to pull requests, so queued main or pull-request jobs can wait while
    /// this is above zero. `free_slots_by_scope` is what a job can use.
    pub free_slots: u32,
    /// `free_slots` a job of each scope could be placed on: only drones whose
    /// trust admits the scope and whose admission state at the last pass
    /// takes this class and scope.
    pub free_slots_by_scope: BTreeMap<Scope, u32>,
    pub demand_deploy: ScopeDemand,
    pub demand_main: ScopeDemand,
    pub demand_pr: ScopeDemand,
    pub leases_pending: u32,
    pub leases_running: u32,
}

impl ClassStatus {
    fn queued(&self, scope: Scope) -> u32 {
        match scope {
            Scope::Deploy => self.queued_deploy,
            Scope::Main => self.queued_main,
            Scope::Pr => self.queued_pr,
        }
    }

    fn oldest_age_secs(&self, scope: Scope) -> u64 {
        match scope {
            Scope::Deploy => self.oldest_age_secs_deploy,
            Scope::Main => self.oldest_age_secs_main,
            Scope::Pr => self.oldest_age_secs_pr,
        }
    }

    fn demand(&self, scope: Scope) -> &ScopeDemand {
        match scope {
            Scope::Deploy => &self.demand_deploy,
            Scope::Main => &self.demand_main,
            Scope::Pr => &self.demand_pr,
        }
    }
}

/// Queued demand for one label, split by who can serve it. The split is an
/// estimate: GitHub, not borg, picks which runner takes a job, and a queued job
/// carries no runner yet, so borg counts the idle online runners it did not mint
/// that carry the job's label.
#[derive(Debug, Default, Serialize)]
pub struct ScopeDemand {
    pub queued: u32,
    /// Online runners not minted by borg with this label.
    pub static_online: u32,
    /// Of those, the ones not running a job.
    pub static_idle: u32,
    /// `min(queued, static_idle)`: likely taken by those runners.
    pub claimable_by_static_estimate: u32,
    /// `queued - claimable_by_static_estimate`: what borg has to place.
    pub borg_placeable: u32,
}

#[derive(Debug, Serialize)]
pub struct DroneStatus {
    pub name: String,
    pub heartbeat_age_secs: Option<i64>,
    pub fresh: bool,
    /// `alive` (heartbeat within `drone_stale_secs`) or `stale`. A stale
    /// drone holds no schedulable capacity whatever its `health` says;
    /// `health` is the historical failure evidence only.
    availability: Availability,
    /// Seconds since the last heartbeat; `None` if it never sent one.
    last_seen_age_secs: Option<i64>,
    /// Seconds until a stale drone is removed (`drone_expiry`); `None` while
    /// alive or when it is never removed.
    expires_in_secs: Option<i64>,
    pub accepting: bool,
    /// Enforced independently of the optional environment contract.
    pub disk_admission: crate::envcontract::DiskAdmission,
    /// Per-class disk admission, independent of the optional environment contract.
    pub class_disk_admission: BTreeMap<Class, crate::envcontract::DiskAdmission>,
    /// `shared` or `deploy`: which scopes the drone may run.
    pub trust: Trust,
    /// The drone runs work units; only such drones are given one.
    pub runs_units: bool,
    /// Classes excluded from work-unit placement by the queen configuration.
    pub disallowed_unit_classes: Vec<Class>,
    pub hostname: Option<String>,
    pub kind: Option<crate::probe::HostKind>,
    pub vcpu: Option<u32>,
    /// Raw host memory and vCPU as probed.
    pub mem_mib: Option<u64>,
    /// Memory and vCPU borg may hand out (host less the OS reserve, under the
    /// owner's caps): the theoretical budget.
    pub budget_mem_mib: Option<u64>,
    pub budget_vcpu: Option<u32>,
    /// Budget minus the leases the drone holds right now.
    pub free_mem_mib: Option<u64>,
    pub free_vcpu: Option<u32>,
    /// Leases per class that could be placed now, after live memory, the
    /// node memory pool and closed admission / that would fit if it were empty.
    pub free_slots: BTreeMap<Class, u32>,
    pub theoretical_slots: BTreeMap<Class, u32>,
    /// `limited_by` and `disk_held_mib`: what holds `free_slots` down.
    #[serde(flatten)]
    pub(crate) limits: DroneLimits,
    pub active_leases: u32,
    /// Work units placed on the drone (leased or running). They hold capacity
    /// like leases but are not counted in `active_leases`.
    pub(crate) active_units: u32,
    pub caches: Vec<CacheStat>,
    pub quarantined: bool,
    pub quarantine_reason: Option<String>,
    pub version: Option<String>,
    /// Latest validated updater response, not rollout evidence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_update_outcome: Option<UpdateOutcome>,
    /// Evidence-based host health; absent until the first assessment.
    pub health: Option<DroneHealth>,
    /// Build-box reclaim stats, when the drone reports them.
    pub reclaim: Option<ReclaimStats>,
    /// Host invariants the drone reports broken (it takes no leases while
    /// any but `disk` is); empty when all hold or not reported.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    host_invariant_failures: Vec<crate::envcontract::InvariantFailure>,
    /// Memory pressure (`some avg10`, permille) the drone last reported: the
    /// node's when it has a host view, else its own; absent when unknown.
    /// A node's memory stall is what resets it (a homelab node, 2026-11-06
    /// and 2026-11-08), so this is alerted on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mem_psi_pm: Option<u16>,
    /// The build environment contract as it stands for this drone; absent when
    /// the contract is off.
    pub contract: Option<ContractStatus>,
    /// CPU-pressure admission from the last pass; absent for drones the last
    /// pass did not consider.
    pub admission: Option<DroneAdmissionView>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Alive,
    Stale,
}

/// One class's schedulable capacity next to its unmet demand.
#[derive(Debug, Serialize)]
pub struct CapacityStatus {
    /// Slots the alive, accepting drones could hold if empty.
    schedulable_slots: u32,
    /// Slots free right now on alive, accepting drones.
    free_slots: u32,
    /// Jobs borg could not place at the last pass (`unmet_placeable`).
    unmet_main: u32,
    unmet_pr: u32,
    unmet_deploy: u32,
    /// Since when main demand has been unmet with schedulable slots at or
    /// under `capacity_alarm.max_slots`.
    starved_since: Option<i64>,
    /// The `capacity_starved` health event is raised and not yet restored.
    alarm: bool,
    /// Free slots on drones that admit every scope of the class, after the
    /// last pass's grants: the room `capacity_starved` judges.
    admitting_free_slots: u32,
    /// Per scope, jobs of the class's mint size that fit now
    /// ([`usable_free_slots`]); `free_slots` also counts unusable room.
    placeable: BTreeMap<Scope, u32>,
}

/// What CPU pressure currently lets this drone take.
#[derive(Debug, Serialize)]
pub struct DroneAdmissionView {
    pub state: AdmissionState,
    /// The mean of the drone's `some avg10` readings over
    /// `admission.facts_max_age_secs`, in permille.
    pub cpu_psi_pm: Option<u16>,
    /// Pressure estimated from the load average; `state` uses it only when
    /// `cpu_psi_pm` is null.
    cpu_load_pm: Option<u16>,
}

/// One drone's build environment contract.
#[derive(Debug, Serialize)]
pub struct ContractStatus {
    pub reported: bool,
    pub age_secs: Option<i64>,
    /// The checks as evaluated for the lightest class (the least demanding
    /// resources need); the admission per class is below.
    pub checks: Vec<crate::envcontract::CheckOutcome>,
    /// Whether the drone is admitted for each class, and why not.
    pub admission: BTreeMap<Class, ClassAdmission>,
}

#[derive(Debug, Serialize)]
pub struct ClassAdmission {
    pub admit: bool,
    pub why: Option<String>,
}

/// How many enrolled drones run the configured target version.
#[derive(Debug, Default, Serialize)]
pub struct RolloutStatus {
    pub target_version: Option<String>,
    /// Drones reporting exactly the target.
    pub current: u32,
    /// Drones reporting another version.
    pub outdated: u32,
    /// Drones that report no version.
    pub unknown: u32,
    /// The quorum rollout gate, when `rollout.previous_version` is set.
    pub gate: Option<RolloutView>,
    /// Recent rollout transitions, newest first.
    pub log: Vec<(i64, String)>,
}

#[derive(Debug, Serialize)]
pub struct Status {
    github_rate_limit: crate::github::RateLimitView,
    pub now: i64,
    pub authority_ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leadership: Option<crate::queen::LeadershipStatus>,
    pub last_tick_at: Option<i64>,
    pub last_error: Option<String>,
    pub classes: BTreeMap<Class, ClassStatus>,
    pub queue: Vec<QueueEntry>,
    pub drones: Vec<DroneStatus>,
    /// Per class: schedulable slots on alive drones next to unmet demand.
    capacity: BTreeMap<Class, CapacityStatus>,
    /// The fresh accepting drones that admit deploy jobs, since when there
    /// have been none, and whether `deploy_uncovered` is raised.
    deploy_coverage: crate::queen::DeployCoverage,
    /// Names of drones whose heartbeat is older than `drone_stale_secs`.
    stale_drones: Vec<String>,
    /// Demand the allocator could not place. Counts jobs that non-borg runners
    /// may serve; see `unmet_placeable`.
    pub unmet: Vec<Unmet>,
    /// `unmet` less the idle non-borg runners carrying each label (an estimate).
    pub unmet_placeable: Vec<Unmet>,
    /// Drones held back for starving demand.
    pub reserved_for: Vec<Reservation>,
    /// Main and deploy jobs queued past their `capacity_alarm` wait bound,
    /// longest first, pinned or not (`job_stuck`).
    pub stuck_jobs: Vec<crate::queen::StuckJob>,
    /// Static (non-borg) runners GitHub reports offline: they stopped
    /// heartbeating and take no jobs.
    static_runners_offline: Vec<crate::queen::OfflineRunner>,
    /// The burst rule after the last pass (simulated in dry-run); absent when
    /// burst is off.
    burst: Option<crate::burst::BurstView>,
    /// The effective burst `enabled`, `max_drones` and budgets, each with its
    /// source (`config` or a control `override`); absent without a burst
    /// block. Read at request time, so a control write shows at once.
    burst_control: Option<crate::control::ControlView>,
    /// The burst enrollment circuit breaker; absent unless burst is
    /// configured and not dry-run. Read at request time.
    burst_breaker: Option<crate::control::BreakerView>,
    /// What this queen runs: version (binary digest), build commit and start
    /// time. Absent for a queen built without [`crate::queen::QueenBuild`].
    queen: Option<crate::queen::QueenBuild>,
    /// Cost-aware placement (owned hosts before burst): where grants went.
    placement: crate::placement::PlacementView,
    pub rollout: RolloutStatus,
    pub warm_floors: Vec<crate::allocator::WarmFloor>,
    pub pressure: Vec<ClassPressure>,
    /// Host failures look fleet-wide; automatic quarantine is paused.
    pub health_systemic: bool,
    pub profiles: Vec<crate::profile::ClassProfile>,
    /// Learned per-job memory reservations: what a new runner reserves, what
    /// the active leases hold against their class sizes, reserved against
    /// used memory over the last day, and the jobs furthest from their class.
    pub job_memory: crate::jobmem::JobMemoryView,
    /// Build-box reclaim: bytes ever really deleted and the newest audit
    /// entries.
    pub reclaim: ReclaimSummary,
    pub units: UnitsStatus,
    /// Present when the supersede janitor is enabled.
    pub janitor: Option<crate::janitor::JanitorView>,
    /// Whether drones are handed git mirror tokens, and when the current one
    /// expires. Never the token.
    pub mirror_auth: crate::mirror_auth::MirrorAuthView,
    /// Present when preempted jobs are re-run (preemption and the janitor
    /// are both configured).
    pub requeue: Option<crate::requeue::RequeueView>,
    /// Automatic reruns of jobs whose runner host was lost.
    pub host_lost: Option<crate::hostlost::HostLostView>,
    /// The newest quarantine and health audit entries.
    pub health_events: Vec<crate::store::HealthLogRow>,
    /// The newest leases cancelled for higher-priority demand.
    pub preemptions: Vec<crate::store::PreemptionRow>,
    /// All-time preemption counts by victim scope and starving scope.
    pub preemption_counts: Vec<(Scope, Scope, u64)>,
}

#[derive(Debug, Serialize)]
pub struct ReclaimSummary {
    pub reclaimed_bytes_logged: u64,
    pub events: Vec<crate::store::ReclaimLogRow>,
}

#[derive(Debug, Serialize)]
pub struct UnitsStatus {
    pub enabled: bool,
    pub counts: std::collections::BTreeMap<&'static str, u32>,
    /// Submissions that joined a running unit since the queen started.
    pub joins: u64,
    /// Submissions answered with a stored receipt since the queen started.
    pub receipt_hits: u64,
    /// Units cancelled by a newer submission with the same `supersede_key`
    /// since the queen started.
    pub superseded: u64,
    pub oldest_queued_age_secs: u64,
    pub recent: Vec<crate::units::Unit>,
    /// Latest allocator decision for the oldest queued units, bounded so
    /// `/status` stays small even when many clients are waiting.
    pub placement_reasons: Vec<UnitPlacementReason>,
    /// Why queued units are not admitted on drones that otherwise match them
    /// (platform, fresh): the build environment contract's verdict.
    pub not_admitted: Vec<UnitBlock>,
}

#[derive(Debug, Serialize)]
pub struct UnitPlacementReason {
    pub unit_id: String,
    pub at: i64,
    pub outcome: crate::explain::PlacementOutcome,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct UnitBlock {
    pub unit_id: String,
    pub drone: String,
    pub why: String,
}

fn scope_demand(
    snap: &crate::queen::Snapshot,
    cfg: &crate::config::QueenConfig,
    class: Class,
    scope: Scope,
) -> ScopeDemand {
    let queued = snap
        .queue
        .iter()
        .find(|q| q.class == class && q.scope == scope)
        .map_or(0, |q| q.queued);
    let statics = snap
        .static_runners
        .get(&cfg.classes.job_label(class, scope))
        .copied()
        .unwrap_or_default();
    let claimable = queued.min(statics.idle);
    ScopeDemand {
        queued,
        static_online: statics.online,
        static_idle: statics.idle,
        claimable_by_static_estimate: claimable,
        borg_placeable: queued - claimable,
    }
}

/// For each queued unit, the drones of its platform that the contract does not
/// admit for it, and why (at most 50 entries).
fn unit_blocks(
    cfg: &crate::config::QueenConfig,
    rows: &[crate::store::DroneRow],
    queued: &[crate::units::Unit],
    now: i64,
) -> Vec<UnitBlock> {
    if !cfg.env_contract.enabled {
        return Vec::new();
    }
    let mut out = Vec::new();
    for u in queued.iter().filter(|u| !u.awaiting_bundle) {
        for d in rows {
            let Some(cap) = &d.capacity else {
                continue;
            };
            let fresh = d
                .last_heartbeat
                .is_some_and(|t| now - t <= cfg.drone_stale_secs);
            if !fresh || crate::queen::platform_of(cap) != u.platform {
                continue;
            }
            let need = Need::for_class(
                &cfg.env_contract,
                u.class,
                cfg.classes.spec(u.class),
                u.rust_toolchain.as_deref(),
            );
            let v = evaluate(&cfg.env_contract, d.env_facts.as_ref(), &need, now);
            if let (false, Some(why)) = (v.admit, v.why) {
                out.push(UnitBlock {
                    unit_id: u.id.clone(),
                    drone: d.name.clone(),
                    why,
                });
            }
        }
    }
    out.truncate(50);
    out
}

pub async fn build_status(queen: &Queen, now: i64) -> Result<Status, StoreError> {
    build_status_with_unit_client(queen, now, None).await
}

async fn build_status_with_unit_client(
    queen: &Queen,
    now: i64,
    unit_client: Option<&str>,
) -> Result<Status, StoreError> {
    let snap = queen.snapshot();
    let cfg = queen.config();
    let rows = queen.store().drones().await?;
    let active = queen.store().active_leases().await?;
    let mut held: Vec<ActiveLease> = active.iter().map(crate::queen::as_active).collect();
    // What a runner minted at the last pass reserved, so free slots are
    // counted by the size the next grant takes.
    let mint = if cfg.job_memory.applies() {
        snap.job_memory.mint_mem()
    } else {
        crate::allocator::MintMem::new()
    };
    // Placed work units hold capacity like running leases.
    if cfg.units.enabled {
        use crate::units::UnitState;
        for u in queen
            .store()
            .units_in(&[UnitState::Leased, UnitState::Running])
            .await?
        {
            if let Some(drone_id) = u.drone {
                held.push(ActiveLease::running(drone_id, u.class, Scope::Pr));
            }
        }
    }
    let mut states = Vec::new();
    let mut drones = Vec::new();
    let mut free_by_class: BTreeMap<Class, u32> = BTreeMap::new();
    for d in &rows {
        let age = d.last_heartbeat.map(|t| now - t);
        let fresh = age.is_some_and(|a| a <= cfg.drone_stale_secs);
        let disk = fresh_disk_admissions(
            &cfg.env_contract,
            d.capacity
                .as_ref()
                .filter(|_| fresh)
                .and_then(|cap| cap.free_disk_mib),
            d.env_facts.as_ref(),
            now,
        );
        let mut budget = None;
        let mut free_slots_here = BTreeMap::new();
        let mut theoretical_here = BTreeMap::new();
        let mut limits = DroneLimits::default();
        if let (true, Some(cap)) = (fresh, &d.capacity) {
            let mut state = d.allocator_state(cap, now);
            state.set_disk_rule(&cfg.env_contract);
            state.accepting &= !disk.global.blocked();
            let mut blocked = blocked_classes(
                &cfg.env_contract,
                d.env_facts.as_ref(),
                &cfg.classes,
                None,
                now,
            );
            merge_blocked_classes(&mut blocked, disk.blocked_classes.iter().copied());
            state.blocked_classes = blocked;
            // The readings the allocation pass loads: without them the
            // allocator rule below sees no live memory, node pool or CPU
            // pressure, and counts slots no pass would place in.
            queen.load_live_admission(&mut state, d, cap, now);
            let room = free_room(&state, &held, &cfg.classes);
            for class in Class::ALL {
                let spec = cfg.classes.spec(class);
                let free = if state.blocked_classes.contains(&class) {
                    0
                } else {
                    // The room the allocator would place in: memory, vCPU
                    // and caps, and no more than the disk admits.
                    admissible_slots(&state, &held, class, (&cfg.classes, &mint))
                };
                free_slots_here.insert(class, free);
                theoretical_here.insert(
                    class,
                    if state.accepting && !state.blocked_classes.contains(&class) {
                        max_slots(&state, class, spec)
                    } else {
                        0
                    },
                );
                *free_by_class.entry(class).or_default() += free;
            }
            let seen = (&disk, &snap.reserved_for[..], &free_slots_here);
            limits = DroneLimits::of(&state, &held, (&cfg.classes, &mint), seen);
            budget = Some((state.mem_mib, state.vcpu, room));
            states.push(state);
        }
        let active_leases = active.iter().filter(|l| l.drone == d.name).count();
        // `held` is the leases above plus the placed work units.
        let active_units = held
            .iter()
            .filter(|l| l.drone_id == d.name)
            .count()
            .saturating_sub(active_leases);
        drones.push(DroneStatus {
            name: d.name.clone(),
            heartbeat_age_secs: age,
            fresh,
            availability: if fresh {
                Availability::Alive
            } else {
                Availability::Stale
            },
            last_seen_age_secs: age,
            expires_in_secs: match (fresh, age, cfg.drone_expiry.expiry_for(&d.name)) {
                (false, Some(age), Some(after)) => {
                    Some((after.max(cfg.drone_stale_secs) - age).max(0))
                }
                _ => None,
            },
            accepting: d.accepting && !disk.global.blocked(),
            disk_admission: disk.global,
            class_disk_admission: disk.classes,
            trust: d.trust,
            runs_units: d.runs_units,
            disallowed_unit_classes: cfg.units.disallowed_classes(&d.name),
            hostname: d.capacity.as_ref().map(|c| c.hostname.clone()),
            kind: d.capacity.as_ref().map(|c| c.kind),
            vcpu: d.capacity.as_ref().map(|c| c.vcpu),
            mem_mib: d.capacity.as_ref().map(|c| c.mem_mib),
            budget_mem_mib: budget.as_ref().map(|b| b.0),
            budget_vcpu: budget.as_ref().map(|b| b.1),
            free_mem_mib: budget.as_ref().map(|b| b.2.mem_mib),
            free_vcpu: budget.as_ref().map(|b| b.2.vcpu),
            free_slots: free_slots_here,
            theoretical_slots: theoretical_here,
            limits,
            active_leases: u32::try_from(active_leases).unwrap_or(u32::MAX),
            active_units: u32::try_from(active_units).unwrap_or(u32::MAX),
            caches: d.cache_stats.clone(),
            quarantined: d.quarantined,
            quarantine_reason: d.quarantine_reason.clone(),
            version: d.version.clone(),
            last_update_outcome: d.last_update_outcome.clone(),
            health: snap.health.get(&d.name).cloned(),
            reclaim: d.reclaim.clone(),
            host_invariant_failures: d
                .env_facts
                .as_ref()
                .map(|f| f.host_invariant_failures.clone())
                .unwrap_or_default(),
            mem_psi_pm: d.env_facts.as_ref().and_then(|f| f.mem_psi_some_avg10_pm),
            admission: snap
                .admission
                .iter()
                .find(|a| a.drone_id == d.name)
                .map(|a| DroneAdmissionView {
                    state: a.state,
                    cpu_psi_pm: a.cpu_psi_pm,
                    cpu_load_pm: a.cpu_load_pm,
                }),
            contract: cfg.env_contract.enabled.then(|| {
                let verdict = |class| {
                    let need =
                        Need::for_class(&cfg.env_contract, class, cfg.classes.spec(class), None);
                    evaluate(&cfg.env_contract, d.env_facts.as_ref(), &need, now)
                };
                let light: Verdict = verdict(Class::Light);
                ContractStatus {
                    reported: light.reported,
                    age_secs: light.age_secs,
                    checks: light.checks.clone(),
                    admission: Class::ALL
                        .into_iter()
                        .map(|c| {
                            let v = verdict(c);
                            (
                                c,
                                ClassAdmission {
                                    admit: v.admit,
                                    why: v.why,
                                },
                            )
                        })
                        .collect(),
                }
            }),
        });
    }

    // Free slots by the allocator's own rule: live memory and the node pool,
    // not only the class sizes of held leases. On 2026-11-27 the status
    // counted 25 free light slots while about 2 light leases could start:
    // pve50-vm240/242/245 have 2360 MiB budgets with about 1.5 GiB live free,
    // and a light job needs 2048 MiB.
    let admitting = crate::allocator::admitting_by_drone(
        &states,
        &held,
        (&cfg.classes, &mint),
        cfg.admission.as_ref().map(|a| a.thresholds()),
    );
    free_by_class.clear();
    for d in &mut drones {
        let Some(live) = admitting.get(&d.name) else {
            continue;
        };
        for (class, free) in &mut d.free_slots {
            *free = d
                .limits
                .admit(*class, *free, live.get(class).copied().unwrap_or(0));
            *free_by_class.entry(*class).or_default() += *free;
        }
    }
    let slots = queen.class_slots(&states);
    let unmet_of = |class: Class, scope: Scope| -> u32 {
        snap.unmet_placeable
            .iter()
            .filter(|u| u.class == class && u.scope == scope)
            .map(|u| u.count)
            .sum()
    };
    let capacity: BTreeMap<Class, CapacityStatus> = Class::ALL
        .into_iter()
        .map(|class| {
            (
                class,
                CapacityStatus {
                    schedulable_slots: slots.get(&class).copied().unwrap_or(0),
                    free_slots: free_by_class.get(&class).copied().unwrap_or(0),
                    unmet_main: unmet_of(class, Scope::Main),
                    unmet_pr: unmet_of(class, Scope::Pr),
                    unmet_deploy: unmet_of(class, Scope::Deploy),
                    starved_since: snap.starved_since.get(&class).copied(),
                    alarm: snap.starved.contains(&class),
                    admitting_free_slots: snap
                        .idle
                        .iter()
                        .find(|i| i.class == class)
                        .map_or(0, |i| i.idle_slots),
                    placeable: Scope::ALL
                        .into_iter()
                        .map(|scope| (scope, usable_free_slots(&drones, class, scope)))
                        .collect(),
                },
            )
        })
        .collect();
    let stale_drones: Vec<String> = drones
        .iter()
        .filter(|d| d.availability == Availability::Stale)
        .map(|d| d.name.clone())
        .collect();
    let mut classes = BTreeMap::new();
    for class in Class::ALL {
        let entry = |scope| {
            snap.queue
                .iter()
                .find(|q| q.class == class && q.scope == scope)
        };
        let count = |state| {
            u32::try_from(
                active
                    .iter()
                    .filter(|l| l.class == class && l.state == state)
                    .count(),
            )
            .unwrap_or(u32::MAX)
        };
        classes.insert(
            class,
            ClassStatus {
                queued_deploy: entry(Scope::Deploy).map_or(0, |q| q.queued),
                queued_main: entry(Scope::Main).map_or(0, |q| q.queued),
                queued_pr: entry(Scope::Pr).map_or(0, |q| q.queued),
                oldest_age_secs_deploy: entry(Scope::Deploy).map_or(0, |q| q.oldest_age_secs),
                oldest_age_secs_main: entry(Scope::Main).map_or(0, |q| q.oldest_age_secs),
                oldest_age_secs_pr: entry(Scope::Pr).map_or(0, |q| q.oldest_age_secs),
                slots: slots.get(&class).copied().unwrap_or(0),
                free_slots: free_by_class.get(&class).copied().unwrap_or(0),
                free_slots_by_scope: Scope::ALL
                    .into_iter()
                    .map(|scope| (scope, usable_free_slots(&drones, class, scope)))
                    .collect(),
                demand_deploy: scope_demand(&snap, cfg, class, Scope::Deploy),
                demand_main: scope_demand(&snap, cfg, class, Scope::Main),
                demand_pr: scope_demand(&snap, cfg, class, Scope::Pr),
                leases_pending: count(LeaseStatus::Pending),
                leases_running: count(LeaseStatus::Running),
            },
        );
    }
    let burst_control = match &cfg.burst {
        Some(b) => Some(crate::control::view(
            &b.at(now),
            &queen.control_overrides().await?,
        )),
        None => None,
    };
    let burst_breaker = crate::control::breaker_view(queen).await?;
    let mut rollout = RolloutStatus {
        target_version: queen.rollout_target(),
        gate: snap.rollout.clone(),
        log: queen.store().rollout_log(20).await?,
        ..RolloutStatus::default()
    };
    for d in &drones {
        match (&d.version, &rollout.target_version) {
            (None, _) => rollout.unknown += 1,
            (Some(v), Some(t)) if crate::rollout::same_release(v, t) => rollout.current += 1,
            (Some(_), _) => rollout.outdated += 1,
        }
    }
    Ok(Status {
        now,
        authority_ready: queen.store().authority_ready(),
        leadership: queen.leadership_status(),
        last_tick_at: snap.last_tick_at,
        last_error: snap.last_error,
        github_rate_limit: queen.github_rate_limit(),
        classes,
        queue: snap.queue,
        drones,
        capacity,
        deploy_coverage: snap.deploy_coverage,
        stale_drones,
        unmet: snap.unmet,
        unmet_placeable: snap.unmet_placeable,
        reserved_for: snap.reserved_for,
        stuck_jobs: snap.stuck_jobs,
        static_runners_offline: snap.static_offline,
        burst: snap.burst,
        burst_control,
        burst_breaker,
        queen: queen.build().cloned(),
        placement: snap.placement,
        rollout,
        warm_floors: snap.warm_floors,
        pressure: snap.pressure,
        health_systemic: snap.health_systemic,
        profiles: snap.profiles,
        job_memory: snap.job_memory,
        // Disabled units show only `enabled: false`: old records are not
        // live state, and no unit is placed or served.
        units: if !cfg.units.enabled {
            UnitsStatus {
                enabled: false,
                counts: BTreeMap::new(),
                joins: 0,
                receipt_hits: 0,
                superseded: 0,
                oldest_queued_age_secs: 0,
                recent: Vec::new(),
                placement_reasons: Vec::new(),
                not_admitted: Vec::new(),
            }
        } else {
            let (joins, receipt_hits) = queen.unit_reuse_counts();
            let store = queen.store();
            let queued = store.units_in(&[crate::units::UnitState::Queued]).await?;
            let mut placement_reasons = Vec::new();
            if let Some(client) = unit_client {
                for unit in queued.iter().filter(|unit| unit.client == client).take(8) {
                    if let Some(entry) = store.latest_unit_placement(&unit.id, client).await? {
                        placement_reasons.push(UnitPlacementReason {
                            unit_id: unit.id.clone(),
                            at: entry.at,
                            outcome: entry.outcome,
                            reason: crate::explain::placement_summary(&entry),
                        });
                    }
                }
            }
            UnitsStatus {
                enabled: cfg.units.enabled,
                counts: store.unit_counts().await?,
                joins,
                receipt_hits,
                superseded: queen.units_superseded(),
                oldest_queued_age_secs: queued
                    .first()
                    .map_or(0, |u| u64::try_from(now - u.created_at).unwrap_or(0)),
                recent: store.recent_units(20).await?,
                placement_reasons,
                not_admitted: unit_blocks(cfg, &rows, &queued, now),
            }
        },
        janitor: queen.janitor().map(crate::janitor::Janitor::view),
        mirror_auth: queen.mirror_auth().map_or(
            crate::mirror_auth::MirrorAuthView {
                configured: false,
                expires_at: None,
            },
            crate::mirror_auth::MirrorAuth::view,
        ),
        requeue: queen.requeuer().map(crate::requeue::Requeuer::view),
        host_lost: queen
            .host_lost()
            .map(crate::hostlost::HostLostRerunner::view),
        reclaim: ReclaimSummary {
            reclaimed_bytes_logged: queen.store().reclaim_bytes_logged().await?,
            events: queen.store().reclaim_log(20).await?,
        },
        health_events: queen.store().health_log(20).await?,
        preemptions: queen.store().preemptions(20).await?,
        preemption_counts: queen.store().preemption_counts().await?,
    })
}

#[derive(Debug, Deserialize)]
struct ReportQuery {
    since_secs: Option<i64>,
    limit: Option<usize>,
}

/// `GET /report?since_secs=86400&limit=20`: job time, queue wait, cancellation
/// share and host failures from stored telemetry. Unauthenticated like
/// `/status`.
async fn report(
    State(queen): State<Arc<Queen>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<Report>, ApiError> {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let max = i64::from(queen.config().telemetry_retention_days) * 86_400;
    let window = q.since_secs.unwrap_or(86_400).clamp(1, max);
    let rows = queen
        .store()
        .telemetry_since(now - window, MAX_REPORT_ROWS)
        .await?;
    let lost = queen
        .store()
        .host_lost_since(now - window, MAX_REPORT_ROWS)
        .await?;
    Ok(Json(build_report(
        &rows,
        &lost,
        now,
        window,
        q.limit.unwrap_or(20).min(500),
    )))
}

/// The CPU pressure (percent) above which a job's host counts as slow: the
/// admission soft threshold when admission is on.
fn slow_cpu_psi_pct(queen: &Queen) -> f64 {
    queen
        .config()
        .admission
        .as_ref()
        .map_or(crate::hostdiag::SLOW_CPU_PSI_PCT, |a| {
            f64::from(a.psi_soft_pm) / 10.0
        })
}

/// `GET /jobs/{job_id}`: the drone that ran GitHub job `job_id` and its host
/// load at start and end. 404 when the queen never saw that job on a runner it
/// minted, or the row aged out. Unauthenticated like `/status`.
async fn job_host(
    State(queen): State<Arc<Queen>>,
    Path(job_id): Path<u64>,
) -> Result<Json<JobHostView>, ApiError> {
    queen
        .store()
        .job_host(job_id, slow_cpu_psi_pct(&queen))
        .await?
        .map(Json)
        .ok_or(ApiError::NotFound)
}

async fn status(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
) -> Result<Json<Status>, ApiError> {
    // A standby cannot validate client credentials; preserve public status
    // and withhold per-client placement history instead of hiding its leader.
    let unit_client = if headers.contains_key("authorization") && queen.store().authority_ready() {
        Some(crate::units_api::authenticate_client(&queen, &headers).await?)
    } else {
        None
    };
    Ok(Json(
        build_status_with_unit_client(
            &queen,
            OffsetDateTime::now_utc().unix_timestamp(),
            unit_client.as_deref(),
        )
        .await?,
    ))
}

/// Prometheus text exposition.
pub fn render_metrics(status: &Status) -> String {
    let mut out = String::new();
    let mut gauge = |name: &str, help: &str, rows: Vec<(String, f64)>| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for (labels, v) in rows {
            let _ = if labels.is_empty() {
                writeln!(out, "{name} {v}")
            } else {
                writeln!(out, "{name}{{{labels}}} {v}")
            };
        }
    };
    let both = |f: &dyn Fn(&ClassStatus, Scope) -> f64| -> Vec<(String, f64)> {
        status
            .classes
            .iter()
            .flat_map(|(c, s)| {
                Scope::ALL.map(|sc| {
                    (
                        format!("class=\"{c}\",scope=\"{}\"", scope_name(sc)),
                        f(s, sc),
                    )
                })
            })
            .collect()
    };
    gauge(
        "borg_queued_jobs",
        "Queued jobs per class and scope.",
        both(&|s, sc| f64::from(s.queued(sc))),
    );
    gauge(
        "borg_oldest_queued_age_seconds",
        "Age of the oldest queued job per class and scope.",
        both(&|s, sc| {
            #[allow(
                clippy::cast_precision_loss,
                reason = "ages are far below 2^52 seconds"
            )]
            let v = s.oldest_age_secs(sc) as f64;
            v
        }),
    );
    gauge(
        "borg_class_slots",
        "Leases of a class the fleet could hold if empty.",
        status
            .classes
            .iter()
            .map(|(c, s)| (format!("class=\"{c}\""), f64::from(s.slots)))
            .collect(),
    );
    let mut lease_rows = Vec::new();
    for (c, s) in &status.classes {
        lease_rows.push((
            format!("class=\"{c}\",state=\"pending\""),
            f64::from(s.leases_pending),
        ));
        lease_rows.push((
            format!("class=\"{c}\",state=\"running\""),
            f64::from(s.leases_running),
        ));
    }
    gauge(
        "borg_env_contract_check",
        "Build environment contract checks per drone (evaluated for the lightest class): 1 for the current state.",
        status
            .drones
            .iter()
            .filter_map(|d| d.contract.as_ref().map(|c| (d, c)))
            .flat_map(|(d, c)| {
                c.checks.iter().flat_map(move |o| {
                    CheckState::ALL.into_iter().map(move |st| {
                        (
                            format!(
                                "drone=\"{}\",check=\"{}\",state=\"{}\"",
                                label_value(&d.name),
                                o.kind.as_str(),
                                st.as_str()
                            ),
                            f64::from(u8::from(o.state == st)),
                        )
                    })
                })
            })
            .collect(),
    );
    gauge(
        "borg_env_contract_admitted",
        "1 if the build environment contract admits the class on the drone.",
        status
            .drones
            .iter()
            .filter_map(|d| d.contract.as_ref().map(|c| (d, c)))
            .flat_map(|(d, c)| {
                c.admission.iter().map(move |(class, a)| {
                    (
                        format!("drone=\"{}\",class=\"{class}\"", label_value(&d.name)),
                        f64::from(u8::from(a.admit)),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_class_free_slots",
        "Leases of a class that fit right now (capacity minus active leases).",
        status
            .classes
            .iter()
            .map(|(c, s)| (format!("class=\"{c}\""), f64::from(s.free_slots)))
            .collect(),
    );
    gauge(
        "borg_class_free_slots_usable",
        "Free slots of a class on drones that take the scope (trust and CPU-pressure admission).",
        status
            .classes
            .iter()
            .flat_map(|(c, s)| {
                s.free_slots_by_scope.iter().map(move |(scope, n)| {
                    (
                        format!("class=\"{c}\",scope=\"{}\"", scope.as_str()),
                        f64::from(*n),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_unmet_jobs",
        "Jobs borg could not place at the last pass, less what idle non-borg runners can take.",
        status
            .capacity
            .iter()
            .flat_map(|(c, v)| {
                [
                    ("main", v.unmet_main),
                    ("pr", v.unmet_pr),
                    ("deploy", v.unmet_deploy),
                ]
                .map(|(scope, n)| (format!("class=\"{c}\",scope=\"{scope}\""), f64::from(n)))
            })
            .collect(),
    );
    gauge(
        "borg_capacity_starved",
        "1 while the capacity_starved health event is raised for a class.",
        status
            .capacity
            .iter()
            .map(|(c, v)| (format!("class=\"{c}\""), f64::from(u8::from(v.alarm))))
            .collect(),
    );
    gauge(
        "borg_stuck_jobs",
        "Main and deploy jobs queued past their capacity_alarm wait bound (job_stuck), pinned or not.",
        [Scope::Main, Scope::Deploy]
            .into_iter()
            .map(|sc| {
                let n = status.stuck_jobs.iter().filter(|j| j.scope == sc).count();
                (
                    format!("scope=\"{}\"", sc.as_str()),
                    f64::from(u32::try_from(n).unwrap_or(u32::MAX)),
                )
            })
            .collect(),
    );
    gauge(
        "borg_stuck_job_waited_seconds",
        "Seconds each stuck main or deploy job has waited, labeled by its current runner diagnosis.",
        stuck_metric::rows(&status.stuck_jobs),
    );
    gauge(
        "borg_deploy_live_drones",
        "Fresh accepting drones that admit deploy jobs; deploy jobs queue forever at 0.",
        vec![(
            String::new(),
            f64::from(u32::try_from(status.deploy_coverage.live_drones.len()).unwrap_or(u32::MAX)),
        )],
    );
    gauge(
        "borg_deploy_uncovered",
        "1 while the deploy_uncovered health event is raised: no live deploy drone for capacity_alarm.after_secs.",
        vec![(
            String::new(),
            f64::from(u8::from(status.deploy_coverage.alarm)),
        )],
    );
    gauge(
        "borg_static_runners_offline",
        "Non-borg runners GitHub reports offline, by name.",
        status
            .static_runners_offline
            .iter()
            .map(|r| (format!("runner=\"{}\"", label_value(&r.name)), 1.0))
            .collect(),
    );
    #[allow(
        clippy::cast_precision_loss,
        reason = "ages, byte counts and timestamps are far below 2^52"
    )]
    let num = |v: i64| v as f64;
    gauge(
        "borg_capacity_starved_seconds",
        "Seconds main demand of a class has been unmet with little free admitting room (capacity_alarm); absent when not starved.",
        status
            .capacity
            .iter()
            .filter_map(|(c, v)| {
                v.starved_since
                    .map(|since| (format!("class=\"{c}\""), num((status.now - since).max(0))))
            })
            .collect(),
    );
    gauge(
        "borg_capacity_admitting_free_slots",
        "Free slots of a class on drones admitting every scope of it, after the last pass's grants.",
        status
            .capacity
            .iter()
            .map(|(c, v)| (format!("class=\"{c}\""), f64::from(v.admitting_free_slots)))
            .collect(),
    );
    gauge(
        "borg_drone_stale",
        "1 for each enrolled drone whose heartbeat is older than drone_stale_secs.",
        status
            .stale_drones
            .iter()
            .map(|d| (format!("drone=\"{}\"", label_value(d)), 1.0))
            .collect(),
    );
    gauge(
        "borg_static_runner_offline_seconds",
        "Seconds since this queen first saw a non-borg runner offline (resets on a queen restart).",
        status
            .static_runners_offline
            .iter()
            .map(|r| {
                (
                    format!("runner=\"{}\"", label_value(&r.name)),
                    num((status.now - r.offline_since).max(0)),
                )
            })
            .collect(),
    );
    if let Some(br) = &status.burst_breaker {
        burst::breaker_metrics(br, &mut gauge, num);
    }
    if let Some(b) = &status.burst {
        gauge(
            "borg_burst_never_enrolled_timestamp_seconds",
            "End time of each burst VM that ended in the last 24h without its drone ever heartbeating (live mode).",
            b.never_enrolled
                .iter()
                .map(|n| {
                    (
                        format!(
                            "drone=\"{}\",vm=\"{}\",zone=\"{}\",bootstrap_stage=\"{}\"",
                            label_value(&n.drone),
                            label_value(&n.vm),
                            label_value(&n.zone),
                            label_value(n.bootstrap_stage.as_deref().unwrap_or("unavailable"))
                        ),
                        num(n.ended_at),
                    )
                })
                .collect(),
        );
        gauge(
            "borg_burst_enabled",
            "1 while burst may create drones (effective: config or control override).",
            vec![(String::new(), f64::from(u8::from(b.enabled)))],
        );
        gauge(
            "borg_burst_dry_run",
            "1 while burst decisions are only simulated.",
            vec![(String::new(), f64::from(u8::from(b.dry_run)))],
        );
        gauge(
            "borg_burst_drones",
            "Burst drones by kind: managed (created by this queen; simulated in dry-run), provisioning, unmanaged (made by hand).",
            [
                ("managed", b.drones.managed),
                ("provisioning", b.drones.provisioning),
                ("unmanaged", b.drones.unmanaged),
            ]
            .map(|(k, n)| (format!("kind=\"{k}\""), f64::from(n)))
            .to_vec(),
        );
        gauge(
            "borg_burst_drone_hours",
            "Burst drone-hours spent this UTC day and month (simulated in dry-run).",
            vec![
                ("window=\"day\"".to_owned(), b.spend.day_hours),
                ("window=\"month\"".to_owned(), b.spend.month_hours),
            ],
        );
        gauge(
            "borg_burst_budget_drone_hours",
            "Burst drone-hour budget per UTC day and month.",
            vec![
                ("window=\"day\"".to_owned(), b.budget.drone_hours_per_day),
                (
                    "window=\"month\"".to_owned(),
                    b.budget.drone_hours_per_month,
                ),
            ],
        );
        let usd_budgets: Vec<(String, f64)> = [
            ("day", b.budget.max_estimated_usd_per_day),
            ("month", b.budget.max_estimated_usd_per_month),
        ]
        .into_iter()
        .filter_map(|(window, amount)| {
            amount.map(|amount| (format!("window=\"{window}\""), amount))
        })
        .collect();
        if !usd_budgets.is_empty() {
            gauge(
                "borg_burst_budget_estimated_usd",
                "Optional estimated burst spend ceilings in USD; not cloud billing quotas.",
                usd_budgets,
            );
        }
        for (name, help, rows) in crate::burst::demand_and_pool_gauges(b) {
            gauge(name, help, rows);
        }
        gauge(
            "borg_burst_passes",
            "Burst passes by outcome since the queen started.",
            b.outcomes
                .iter()
                .map(|(o, n)| {
                    #[allow(clippy::cast_precision_loss, reason = "pass counts far below 2^52")]
                    let v = *n as f64;
                    (format!("outcome=\"{o}\""), v)
                })
                .collect(),
        );
    }
    job_memory::metrics(&status.job_memory, &mut gauge);
    gauge(
        "borg_drone_free_mem_mib",
        "Memory budget left on a drone after its active leases.",
        status
            .drones
            .iter()
            .filter_map(|d| {
                d.free_mem_mib.map(|m| {
                    #[allow(clippy::cast_precision_loss, reason = "MiB far below 2^52")]
                    let v = m as f64;
                    (format!("drone=\"{}\"", label_value(&d.name)), v)
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_class_slots",
        "Leases of a class a drone could hold if empty; 0 means the class never fits there.",
        status
            .drones
            .iter()
            .flat_map(|d| {
                d.theoretical_slots.iter().map(move |(c, n)| {
                    (
                        format!("drone=\"{}\",class=\"{c}\"", label_value(&d.name)),
                        f64::from(*n),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_free_slots",
        "Leases of a class that fit on a drone right now.",
        status
            .drones
            .iter()
            .flat_map(|d| {
                d.free_slots.iter().map(move |(c, n)| {
                    (
                        format!("drone=\"{}\",class=\"{c}\"", label_value(&d.name)),
                        f64::from(*n),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_queued_borg_placeable",
        "Queued jobs borg has to place: queued minus idle non-borg runners with the label (estimate).",
        both(&|s, sc| f64::from(s.demand(sc).borg_placeable)),
    );
    gauge(
        "borg_queued_claimable_by_static",
        "Queued jobs idle non-borg runners with the label can take (estimate).",
        both(&|s, sc| f64::from(s.demand(sc).claimable_by_static_estimate)),
    );
    gauge(
        "borg_active_leases",
        "Active leases per class and state.",
        lease_rows,
    );
    let count = |f: &dyn Fn(&DroneStatus) -> bool| {
        f64::from(u32::try_from(status.drones.iter().filter(|d| f(d)).count()).unwrap_or(0))
    };
    gauge(
        "borg_drones",
        "Enrolled drones by state. fresh and stale split by heartbeat age; quarantined \
         counts operator-quarantined drones regardless of heartbeat.",
        vec![
            ("state=\"fresh\"".to_owned(), count(&|d| d.fresh)),
            ("state=\"stale\"".to_owned(), count(&|d| !d.fresh)),
            (
                "state=\"quarantined\"".to_owned(),
                count(&|d| d.quarantined),
            ),
        ],
    );
    gauge(
        "borg_drone_disk_admission",
        "1 for the drone's current disk admission state (pass, fail, unknown); fail blocks new leases.",
        status
            .drones
            .iter()
            .flat_map(|d| {
                CheckState::ALL.into_iter().map(move |st| {
                    (
                        format!(
                            "drone=\"{}\",state=\"{}\"",
                            label_value(&d.name),
                            st.as_str()
                        ),
                        f64::from(u8::from(d.disk_admission.state == st)),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_disk_free_bytes",
        "Free bytes the drone reported on its work and cache filesystems; absent when unreported.",
        status
            .drones
            .iter()
            .flat_map(|d| {
                [
                    ("work", d.disk_admission.work_free_bytes),
                    ("cache", d.disk_admission.cache_free_bytes),
                ]
                .into_iter()
                .filter_map(move |(mount, free)| {
                    #[allow(clippy::cast_precision_loss, reason = "byte counts far below 2^52")]
                    free.map(|f| {
                        (
                            format!("drone=\"{}\",mount=\"{mount}\"", label_value(&d.name)),
                            f as f64,
                        )
                    })
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_disk_min_free_bytes",
        "Free bytes each disk must keep for the drone to take new leases.",
        status
            .drones
            .iter()
            .map(|d| {
                #[allow(clippy::cast_precision_loss, reason = "byte counts far below 2^52")]
                let v = d.disk_admission.minimum_free_bytes as f64;
                (format!("drone=\"{}\"", label_value(&d.name)), v)
            })
            .collect(),
    );
    gauge(
        "borg_drone_quarantined",
        "1 while the drone is quarantined and gets no new leases.",
        status
            .drones
            .iter()
            .map(|d| {
                (
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(u8::from(d.quarantined)),
                )
            })
            .collect(),
    );
    gauge(
        "borg_drone_health_state",
        "1 for the drone's current evidence-based health state (healthy, recommended, quarantined, probation).",
        status
            .drones
            .iter()
            .filter_map(|d| d.health.as_ref().map(|h| (d, h)))
            .flat_map(|(d, h)| {
                HealthState::ALL.into_iter().map(move |st| {
                    (
                        format!(
                            "drone=\"{}\",state=\"{}\"",
                            label_value(&d.name),
                            st.as_str()
                        ),
                        f64::from(u8::from(h.state == st)),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_cpu_psi_pm",
        "CPU pressure the drone is admitted on: the mean of its `some avg10` readings (permille) over `admission.facts_max_age_secs`; absent when unknown or admission is off.",
        status
            .drones
            .iter()
            .filter_map(|d| {
                let psi = d.admission.as_ref()?.cpu_psi_pm?;
                Some((
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(psi),
                ))
            })
            .collect(),
    );
    gauge(
        "borg_drone_cpu_load_pm",
        "CPU pressure (permille) estimated from the drone's load average; admission uses it when PSI is absent.",
        status
            .drones
            .iter()
            .filter_map(|d| {
                let load = d.admission.as_ref()?.cpu_load_pm?;
                Some((
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(load),
                ))
            })
            .collect(),
    );
    gauge(
        "borg_drone_admission",
        "1 for the drone's CPU-pressure admission state (open, pr_blocked, light_only, closed).",
        status
            .drones
            .iter()
            .filter_map(|d| d.admission.as_ref().map(|a| (d, a)))
            .flat_map(|(d, a)| {
                AdmissionState::ALL.into_iter().map(move |st| {
                    (
                        format!(
                            "drone=\"{}\",state=\"{}\"",
                            label_value(&d.name),
                            st.as_str()
                        ),
                        f64::from(u8::from(a.state == st)),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_host_failure_score",
        "Decayed host-caused failure evidence per drone (1 = one fresh failure).",
        status
            .drones
            .iter()
            .filter_map(|d| {
                d.health.as_ref().map(|h| {
                    (
                        format!("drone=\"{}\"", label_value(&d.name)),
                        f64::from(h.score_permille) / 1000.0,
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_health_systemic",
        "1 while host failures look fleet-wide and automatic quarantine is paused.",
        vec![(String::new(), f64::from(u8::from(status.health_systemic)))],
    );
    gauge(
        "borg_drone_info",
        "The borg version each drone reported (always 1). Drones report \
         <package>+<first 12 hex of the binary's sha256>, so builds differ.",
        status
            .drones
            .iter()
            .filter_map(|d| {
                d.version.as_ref().map(|v| {
                    (
                        format!(
                            "drone=\"{}\",version=\"{}\",trust=\"{}\"",
                            label_value(&d.name),
                            label_value(v),
                            d.trust.as_str()
                        ),
                        1.0,
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_host_invariant_failing",
        "1 for each host invariant a drone reports broken (ip_forward, docker_daemon, \
         container_network, disk, slots); it takes no leases while one other than disk fails. \
         slots: every slot directory holds files the drone cannot remove.",
        status
            .drones
            .iter()
            .filter(|d| d.fresh)
            .flat_map(|d| {
                d.host_invariant_failures.iter().map(move |f| {
                    (
                        format!(
                            "drone=\"{}\",check=\"{}\"",
                            label_value(&d.name),
                            label_value(&f.check)
                        ),
                        1.0,
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_drone_mem_psi_pm",
        "Memory pressure the drone last reported (`some avg10`, permille): its node's when it has a host view, else its own; absent when unknown.",
        status
            .drones
            .iter()
            .filter(|d| d.fresh)
            .filter_map(|d| {
                Some((
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(d.mem_psi_pm?),
                ))
            })
            .collect(),
    );
    gauge(
        "borg_drone_active_leases",
        "Leases and work units each drone holds.",
        status
            .drones
            .iter()
            .map(|d| {
                (
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(d.active_leases.saturating_add(d.active_units)),
                )
            })
            .collect(),
    );
    gauge(
        "borg_drone_accepting",
        "1 when the drone's last heartbeat said it takes new leases.",
        status
            .drones
            .iter()
            .map(|d| {
                (
                    format!("drone=\"{}\"", label_value(&d.name)),
                    f64::from(u8::from(d.accepting)),
                )
            })
            .collect(),
    );
    gauge(
        "borg_rollout_target_info",
        "The configured target borg version (always 1; absent when unset).",
        status
            .rollout
            .target_version
            .iter()
            .map(|v| (format!("version=\"{}\"", label_value(v)), 1.0))
            .collect(),
    );
    gauge(
        "borg_rollout_phase",
        "1 for the quorum rollout's current phase (canary, wave, complete, halted); absent without a gated rollout.",
        status
            .rollout
            .gate
            .iter()
            .flat_map(|g| {
                RolloutPhase::ALL.into_iter().map(move |p| {
                    (
                        format!("phase=\"{}\"", p.as_str()),
                        f64::from(u8::from(g.state.phase == p)),
                    )
                })
            })
            .collect(),
    );
    gauge(
        "borg_rollout_members",
        "Drones currently told to run the target version (gated rollout).",
        status
            .rollout
            .gate
            .iter()
            .map(|g| {
                (
                    String::new(),
                    f64::from(u32::try_from(g.state.members.len()).unwrap_or(0)),
                )
            })
            .collect(),
    );
    let gate = status.rollout.gate.iter();
    gauge(
        "borg_rollout_canary_replacements",
        "Canaries the current rollout replaced, by reason (stuck: still holding work long after it was told the target).",
        gate.flat_map(|g| g.state.canary_replacement_series())
            .collect(),
    );
    gauge(
        "borg_rollout_jobs_observed",
        "Jobs observed since the drones got the target version, by group (gated rollout).",
        status
            .rollout
            .gate
            .iter()
            .flat_map(|g| {
                [("new", g.new_group.jobs), ("control", g.control_group.jobs)]
                    .map(|(group, n)| (format!("group=\"{group}\""), f64::from(n)))
            })
            .collect(),
    );
    gauge(
        "borg_rollout_drones",
        "Drones by rollout state against the target version (absent when no target is set).",
        if status.rollout.target_version.is_some() {
            [
                ("current", status.rollout.current),
                ("outdated", status.rollout.outdated),
                ("unknown", status.rollout.unknown),
            ]
            .map(|(state, n)| (format!("state=\"{state}\""), f64::from(n)))
            .to_vec()
        } else {
            Vec::new()
        },
    );
    gauge(
        "borg_warm_floor",
        "Idle runners the queen keeps warm per class and scope right now.",
        status
            .warm_floors
            .iter()
            .map(|f| {
                (
                    format!("class=\"{}\",scope=\"{}\"", f.class, scope_name(f.scope)),
                    f64::from(f.count),
                )
            })
            .collect(),
    );
    gauge(
        "borg_demand_pressure",
        "Demand pressure per class (0-1000).",
        status
            .pressure
            .iter()
            .map(|p| (format!("class=\"{}\"", p.class), f64::from(p.pressure)))
            .collect(),
    );
    gauge(
        "borg_drone_profile_speed",
        "Learned speed of a drone for a class against the fleet median (1 = fleet speed).",
        status
            .profiles
            .iter()
            .map(|p| {
                (
                    format!("drone=\"{}\",class=\"{}\"", label_value(&p.drone), p.class),
                    f64::from(p.speed_permille) / 1000.0,
                )
            })
            .collect(),
    );
    gauge(
        "borg_drone_profile_reliability",
        "Learned reliability of a drone for a class (1 = no host-caused failures).",
        status
            .profiles
            .iter()
            .map(|p| {
                (
                    format!("drone=\"{}\",class=\"{}\"", label_value(&p.drone), p.class),
                    f64::from(p.reliability_permille) / 1000.0,
                )
            })
            .collect(),
    );
    let reclaim_rows = |f: &dyn Fn(&ReclaimStats) -> Option<f64>| -> Vec<(String, f64)> {
        status
            .drones
            .iter()
            .filter_map(|d| {
                d.reclaim
                    .as_ref()
                    .and_then(f)
                    .map(|v| (format!("drone=\"{}\"", label_value(&d.name)), v))
            })
            .collect()
    };
    #[allow(clippy::cast_precision_loss, reason = "byte counts far below 2^52")]
    {
        gauge(
            "borg_reclaim_bytes_total",
            "Bytes the drone's build-box reclaim really deleted since it started.",
            reclaim_rows(&|r| Some(r.reclaimed_bytes_total as f64)),
        );
        gauge(
            "borg_reclaim_would_reclaim_bytes",
            "Bytes the last dry-run reclaim cycle would have deleted.",
            reclaim_rows(&|r| Some(r.last_run_would_reclaim_bytes as f64)),
        );
    }
    gauge(
        "borg_reclaim_disk_usage_percent",
        "Disk usage the drone's last reclaim cycle saw.",
        reclaim_rows(&|r| r.usage_pct.map(f64::from)),
    );
    #[allow(clippy::cast_precision_loss, reason = "byte counts far below 2^52")]
    {
        gauge(
            "borg_reclaim_free_bytes",
            "Free bytes on the tightest filesystem the drone's last reclaim cycle saw.",
            reclaim_rows(&|r| r.free_bytes.map(|b| b as f64)),
        );
        gauge(
            "borg_reclaim_floor_bytes",
            "The drone's effective free-space floor (the larger of its own and the queen's admission floor); reclaim keeps free space at or above twice this.",
            reclaim_rows(&|r| r.floor_bytes.map(|b| b as f64)),
        );
    }
    gauge(
        "borg_reclaim_errors",
        "Deletions that failed in the drone's last reclaim cycle.",
        reclaim_rows(&|r| Some(f64::from(r.last_run_errors))),
    );
    #[allow(
        clippy::cast_precision_loss,
        reason = "unix timestamps fit f64 exactly"
    )]
    gauge(
        "borg_reclaim_last_run_timestamp_seconds",
        "Unix time of the drone's last reclaim cycle.",
        reclaim_rows(&|r| r.last_run_at.map(|t| t as f64)),
    );
    gauge(
        "borg_units",
        "Work units by state.",
        status
            .units
            .counts
            .iter()
            .map(|(s, n)| (format!("state=\"{s}\""), f64::from(*n)))
            .collect(),
    );
    #[allow(clippy::cast_precision_loss, reason = "counts and ages far below 2^52")]
    {
        gauge(
            "borg_unit_joins_total",
            "Unit submissions that joined an identical running unit since the queen started.",
            vec![(String::new(), status.units.joins as f64)],
        );
        gauge(
            "borg_unit_receipt_hits_total",
            "Unit submissions answered with a stored receipt since the queen started.",
            vec![(String::new(), status.units.receipt_hits as f64)],
        );
        gauge(
            "borg_units_superseded_total",
            "Work units cancelled by a newer submission with the same supersede key since the queen started.",
            vec![(String::new(), status.units.superseded as f64)],
        );
        gauge(
            "borg_unit_oldest_queued_age_seconds",
            "Age of the oldest queued work unit.",
            vec![(String::new(), status.units.oldest_queued_age_secs as f64)],
        );
    }
    if let Some(j) = &status.janitor {
        let t = &j.total;
        for (field, help, v) in [
            (
                "considered",
                "Pull-request runs the janitor examined",
                t.considered,
            ),
            (
                "superseded",
                "Runs whose head was no longer the pull request's head",
                t.superseded,
            ),
            (
                "closed_pr",
                "Runs of listed workflows whose pull request was closed or merged",
                t.closed_pr,
            ),
            (
                "superseded_push",
                "Queued push runs with a newer run of the same workflow on the branch",
                t.superseded_push,
            ),
            (
                "cancelled",
                "Queued superseded, closed-PR or superseded-push runs the janitor cancelled",
                t.cancelled,
            ),
            (
                "cancelled_running",
                "Running superseded or closed-PR runs the janitor cancelled",
                t.cancelled_running,
            ),
            (
                "duplicates",
                "Same-workflow same-commit runs beyond the one kept",
                t.duplicates,
            ),
            (
                "dedup_cancelled",
                "Queued duplicate runs the janitor cancelled",
                t.dedup_cancelled,
            ),
            (
                "would_cancel",
                "Runs a dry-run janitor would have cancelled",
                t.would_cancel,
            ),
            (
                "deferred",
                "Runs left for a later pass by the per-pass cap",
                t.deferred,
            ),
            (
                "started_push",
                "Superseded push runs kept because a job was running",
                t.started_push,
            ),
            (
                "raced",
                "Runs that changed state before the janitor cancelled them",
                t.raced,
            ),
            (
                "uncancellable",
                "Runs whose cancel GitHub answered with 409",
                t.uncancellable,
            ),
            (
                "errors",
                "Janitor per-run or per-pull-request failures",
                t.errors,
            ),
            (
                "promotion_considered",
                "Promotion workflow runs the janitor examined",
                t.promotion_considered,
            ),
            (
                "promotion_superseded",
                "Pending promotion runs a newer started or successful run supersedes",
                t.promotion_superseded,
            ),
            (
                "promotion_stale",
                "Old promotion runs a newer successful run supersedes",
                t.promotion_stale,
            ),
            (
                "promotion_ghost",
                "Queued promotion runs with no jobs past the ghost age",
                t.promotion_ghost,
            ),
            (
                "promotion_cancelled",
                "Superseded, stale or ghost promotion runs the janitor cancelled",
                t.promotion_cancelled,
            ),
            (
                "promotion_unprovable",
                "Superseded promotion runs kept because no source repository proves ancestry",
                t.promotion_unprovable,
            ),
            (
                "force_cancelled",
                "Janitor-cancelled runs still unfinished that were force-cancelled",
                t.force_cancelled,
            ),
        ] {
            gauge(
                &format!("borg_janitor_{field}_total"),
                &format!("{help}, summed over passes since the queen started."),
                vec![(String::new(), f64::from(v))],
            );
        }
    }
    if let Some(r) = &status.requeue {
        let t = &r.total;
        for (field, help, v) in [
            ("checked", "Preempted jobs the requeuer examined", t.checked),
            ("rerun", "Preempted jobs re-run", t.rerun),
            (
                "waiting",
                "Preempted jobs whose run had not completed",
                t.waiting,
            ),
            (
                "stale",
                "Preempted jobs older than 24 hours, skipped",
                t.stale,
            ),
            (
                "terminal",
                "Preempted jobs GitHub refused to re-run (403, 404 or 409)",
                t.terminal,
            ),
            (
                "errors",
                "Requeue failures retried on a later pass",
                t.errors,
            ),
        ] {
            gauge(
                &format!("borg_requeue_{field}_total"),
                &format!("{help}, summed over passes since the queen started."),
                vec![(String::new(), f64::from(v))],
            );
        }
    }
    for (name, help, v) in status.host_lost.iter().flat_map(|h| h.metrics()) {
        gauge(&name, &help, vec![(String::new(), f64::from(v))]);
    }
    gauge(
        "borg_reservations",
        "Drones held back for starving demand.",
        vec![(
            String::new(),
            f64::from(u32::try_from(status.reserved_for.len()).unwrap_or(0)),
        )],
    );
    #[allow(
        clippy::cast_precision_loss,
        reason = "unix timestamps fit f64 exactly"
    )]
    gauge(
        "borg_last_tick_timestamp_seconds",
        "Unix time of the last reconciliation pass.",
        vec![(String::new(), status.last_tick_at.unwrap_or(0) as f64)],
    );
    let cache_rows = |f: &dyn Fn(&CacheStat) -> Option<f64>| -> Vec<(String, f64)> {
        status
            .drones
            .iter()
            .flat_map(|d| {
                d.caches.iter().filter_map(move |c| {
                    f(c).map(|v| {
                        (
                            format!(
                                "drone=\"{}\",cache=\"{}\"",
                                label_value(&d.name),
                                label_value(&c.name)
                            ),
                            v,
                        )
                    })
                })
            })
            .collect()
    };
    #[allow(clippy::cast_precision_loss, reason = "byte counts far below 2^52")]
    {
        gauge(
            "borg_cache_size_bytes",
            "Size of a drone host cache.",
            cache_rows(&|c| Some(c.size_bytes as f64)),
        );
        gauge(
            "borg_cache_max_bytes",
            "Size cap of a drone host cache.",
            cache_rows(&|c| c.max_bytes.map(|v| v as f64)),
        );
        gauge(
            "borg_cache_evicted_bytes",
            "Bytes evicted from a drone host cache by garbage collection.",
            cache_rows(&|c| Some(c.evicted_bytes as f64)),
        );
        gauge(
            "borg_cache_hits",
            "Leases that were handed a git mirror.",
            cache_rows(&|c| c.hits.map(|v| v as f64)),
        );
        gauge(
            "borg_cache_misses",
            "Leases that ran without a git mirror.",
            cache_rows(&|c| c.misses.map(|v| v as f64)),
        );
    }
    for (name, help, value) in [
        (
            "borg_github_rate_limit_remaining",
            "Last observed GitHub primary quota remaining.",
            status.github_rate_limit.remaining.map(|v| v as f64),
        ),
        (
            "borg_github_rate_limit_reset_at",
            "Last observed GitHub primary quota reset UTC epoch seconds.",
            status.github_rate_limit.reset_at.map(|v| v as f64),
        ),
        (
            "borg_github_rate_limit_retry_at",
            "GitHub API cooldown deadline UTC epoch seconds.",
            status.github_rate_limit.retry_at.map(|v| v as f64),
        ),
    ] {
        if let Some(value) = value {
            gauge(name, help, vec![(String::new(), value)]);
        }
    }
    {
        let q = &status.github_rate_limit;
        #[allow(clippy::cast_precision_loss, reason = "request counts far below 2^52")]
        let rows = vec![
            ("result=\"fetched\"".to_owned(), q.gets_fetched as f64),
            (
                "result=\"not_modified\"".to_owned(),
                q.gets_not_modified as f64,
            ),
        ];
        gauge(
            "borg_github_gets_total",
            "Queen App GETs since start: fetched (charged against the quota) or not_modified (a free 304 to a conditional GET).",
            rows,
        );
        #[allow(clippy::cast_precision_loss, reason = "counts far below 2^52")]
        let reused = q.jobs_views_reused as f64;
        gauge(
            "borg_github_jobs_views_reused_total",
            "Repository jobs views reused instead of refreshed because GitHub quota was low.",
            vec![(String::new(), reused)],
        );
    }
    gauge(
        "borg_last_tick_ok",
        "1 if the last reconciliation pass had no error.",
        vec![(
            String::new(),
            if status.last_error.is_none() {
                1.0
            } else {
                0.0
            },
        )],
    );
    let _ = writeln!(
        out,
        "# HELP borg_preemptions_total Leases cancelled for higher-priority demand.\n# TYPE borg_preemptions_total counter"
    );
    for (from, to, n) in &status.preemption_counts {
        let _ = writeln!(
            out,
            "borg_preemptions_total{{from_scope=\"{}\",to_scope=\"{}\"}} {n}",
            from.as_str(),
            to.as_str()
        );
    }
    out
}

/// Escape a Prometheus label value.
fn label_value(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn scope_name(s: Scope) -> &'static str {
    s.as_str()
}

async fn metrics(State(queen): State<Arc<Queen>>) -> Result<Response, ApiError> {
    let status = build_status(&queen, OffsetDateTime::now_utc().unix_timestamp()).await?;
    Ok((
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        render_metrics(&status),
    )
        .into_response())
}

#[cfg(test)]
#[path = "api/tests.rs"]
mod tests;
