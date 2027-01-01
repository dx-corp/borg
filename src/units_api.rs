//! HTTP endpoints for work units; see [`crate::units`].
//!
//! Clients (bearer: client token): `POST /v1/units`, `POST /v1/units/reuse`,
//! `GET /v1/units/{id}`,
//! `GET /v1/units/{id}/log?from=N&wait=S`, `POST /v1/units/{id}/cancel`.
//! Drones (bearer: drone token): `POST /v1/units/{id}/log?offset=N`,
//! `GET /v1/units/{id}/bundle` and `POST /v1/units/{id}/result`; units reach
//! a drone in its heartbeat response. The drone side is
//! [`crate::drone::units`].

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::api::{ApiError, authenticate};
use crate::enroll::hash_token;
use crate::queen::Queen;
use crate::units::{BundleStored, Receipt, SubmitUnit, Submitted, Unit};

/// Longest a log long-poll waits.
const MAX_WAIT_SECS: u64 = 30;
/// Most log bytes returned by one read.
const READ_CHUNK: usize = 256 * 1024;

pub fn routes() -> Router<Arc<Queen>> {
    Router::new()
        .route("/v1/units", post(submit))
        .route("/v1/units/reuse", post(reuse))
        .route("/v1/units/{id}", get(show))
        .route("/v1/units/{id}/log", get(read_log).post(append_log))
        .route("/v1/units/{id}/bundle", put(put_bundle).get(get_bundle))
        .route("/v1/units/{id}/cancel", post(cancel))
        .route("/v1/units/{id}/result", post(result))
}

pub(crate) fn now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

fn enabled(queen: &Queen) -> Result<(), ApiError> {
    if queen.config().units.enabled {
        Ok(())
    } else {
        Err(ApiError::NotFound)
    }
}

pub(crate) async fn authenticate_client(
    queen: &Queen,
    headers: &HeaderMap,
) -> Result<String, ApiError> {
    if !queen.store().authority_ready() {
        return Err(ApiError::Unavailable);
    }
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized)?;
    queen
        .store()
        .client_for_token_hash(&hash_token(presented))
        .await?
        .ok_or(ApiError::Unauthorized)
}

pub(crate) async fn authorize_unit(
    queen: &Queen,
    client: &str,
    unit: &Unit,
) -> Result<(), ApiError> {
    if unit.client != client
        && crate::client_registration::is_temporary(queen.store(), client).await?
    {
        return Err(ApiError::Forbidden);
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SubmitResponse {
    /// `new`, `joined` or `receipt`.
    pub outcome: String,
    pub unit_id: String,
    pub state: String,
    pub receipt: Option<Receipt>,
    /// Older units of the same client and `supersede_key` this submission
    /// cancelled.
    #[serde(default)]
    pub superseded: Vec<String>,
}

async fn submit(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<SubmitUnit>,
) -> Result<(StatusCode, Json<SubmitResponse>), ApiError> {
    submit_or_reuse(&queen, &headers, req, false).await
}

async fn reuse(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<SubmitUnit>,
) -> Result<(StatusCode, Json<SubmitResponse>), ApiError> {
    submit_or_reuse(&queen, &headers, req, true).await
}

async fn submit_or_reuse(
    queen: &Queen,
    headers: &HeaderMap,
    req: SubmitUnit,
    reuse_only: bool,
) -> Result<(StatusCode, Json<SubmitResponse>), ApiError> {
    enabled(queen)?;
    let client = authenticate_client(queen, headers).await?;
    req.validate().map_err(ApiError::BadRequest)?;
    let max_scope = queen.store().client_max_scope(&client).await?;
    if req.scope < max_scope {
        return Err(ApiError::ForbiddenWith(format!(
            "this client may submit units up to scope {} but asked for {}",
            max_scope.as_str(),
            req.scope.as_str()
        )));
    }
    let cfg = &queen.config().units;
    let store = queen.store();
    let t = now();
    let submitted = if reuse_only {
        store
            .find_reusable_unit(&req, cfg.receipt_ttl_secs, t)
            .await?
            .ok_or(ApiError::NotFound)?
    } else if store.client_active_units(&client).await? >= cfg.max_queued_per_client {
        // A join or receipt does not add work to this client's queue.
        store
            .find_reusable_unit(&req, cfg.receipt_ttl_secs, t)
            .await?
            .ok_or(ApiError::TooMany)?
    } else {
        let timeout = req
            .timeout_secs
            .unwrap_or(cfg.default_timeout_secs)
            .clamp(1, cfg.max_timeout_secs);
        let id = crate::queen::new_unit_id();
        store
            .submit_unit(&req, &client, &id, timeout, cfg.receipt_ttl_secs, t)
            .await?
    };
    let mut superseded = Vec::new();
    let (outcome, unit, status) = match submitted {
        Submitted::New(u) => {
            if let Some(key) = &req.supersede_key {
                superseded = store.supersede_units(&client, key, &u.id, t).await?;
                queen.count_units_superseded(superseded.len());
            }
            ("new", u, StatusCode::CREATED)
        }
        Submitted::Joined(u) => {
            queen.count_unit_join();
            ("joined", u, StatusCode::OK)
        }
        Submitted::Receipt(u) => {
            queen.count_unit_receipt();
            ("receipt", u, StatusCode::OK)
        }
    };
    // Shared de-duplication may return another client's unit. Temporary
    // approvals must not gain that owner's receipt, logs or cancellation power.
    authorize_unit(queen, &client, &unit).await?;
    tracing::info!(
        "unit {} {outcome} for {} {} by {client}",
        unit.id,
        unit.repo,
        &unit.tree_sha[..unit.tree_sha.len().min(12)]
    );
    Ok((
        status,
        Json(SubmitResponse {
            outcome: outcome.to_owned(),
            unit_id: unit.id.clone(),
            state: unit.state.as_str().to_owned(),
            receipt: unit.receipt(),
            superseded,
        }),
    ))
}

#[derive(Debug, Serialize)]
pub struct UnitView {
    #[serde(flatten)]
    pub unit: Unit,
    pub receipt: Option<Receipt>,
}

async fn show(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<UnitView>, ApiError> {
    enabled(&queen)?;
    let client = authenticate_client(&queen, &headers).await?;
    let unit = queen.store().unit(&id).await?.ok_or(ApiError::NotFound)?;
    authorize_unit(&queen, &client, &unit).await?;
    let receipt = unit.receipt();
    Ok(Json(UnitView { unit, receipt }))
}

async fn cancel(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    enabled(&queen)?;
    let client = authenticate_client(&queen, &headers).await?;
    let unit = queen.store().unit(&id).await?.ok_or(ApiError::NotFound)?;
    authorize_unit(&queen, &client, &unit).await?;
    if queen.store().cancel_unit(&id, now()).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound)
    }
}

#[derive(Debug, Deserialize)]
struct LogQuery {
    from: Option<u64>,
    wait: Option<u64>,
}

/// Log bytes from `from`. Waits up to `wait` seconds (at most 30) for new
/// bytes while the unit is still active. Headers: `x-borg-next` (offset to
/// ask for next), `x-borg-state`, and `x-borg-exit` once finished.
async fn read_log(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LogQuery>,
) -> Result<Response, ApiError> {
    enabled(&queen)?;
    let client = authenticate_client(&queen, &headers).await?;
    let from = q.from.unwrap_or(0);
    let deadline =
        tokio::time::Instant::now() + Duration::from_secs(q.wait.unwrap_or(0).min(MAX_WAIT_SECS));
    loop {
        let unit = queen.store().unit(&id).await?.ok_or(ApiError::NotFound)?;
        authorize_unit(&queen, &client, &unit).await?;
        queen.store().unit_checked_in(&unit, now()).await?;
        let data = queen.store().read_unit_log(&id, from, READ_CHUNK).await?;
        let finished = !unit.state.is_active();
        // Fully drained and finished, or data to hand over, or out of time.
        if !data.is_empty() || finished || tokio::time::Instant::now() >= deadline {
            let next = from + u64::try_from(data.len()).unwrap_or(0);
            let mut resp = (StatusCode::OK, data).into_response();
            let h = resp.headers_mut();
            let mut put = |k: &'static str, v: String| {
                if let Ok(v) = v.parse() {
                    h.insert(k, v);
                }
            };
            put("x-borg-next", next.to_string());
            put("x-borg-state", unit.state.as_str().to_owned());
            // Only report the end once every byte has been handed out.
            if finished && next >= unit.log_bytes {
                if let Some(code) = unit.exit_code {
                    put("x-borg-exit", code.to_string());
                }
                if let Some(why) = &unit.failure {
                    put("x-borg-failure", why.clone());
                }
            }
            return Ok(resp);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[derive(Debug, Deserialize)]
struct AppendQuery {
    offset: u64,
}

async fn drone_owns(queen: &Queen, drone: &str, id: &str) -> Result<Unit, ApiError> {
    let unit = queen.store().unit(id).await?.ok_or(ApiError::NotFound)?;
    if unit.drone.as_deref() == Some(drone) {
        Ok(unit)
    } else {
        Err(ApiError::NotFound)
    }
}

async fn append_log(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<AppendQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    enabled(&queen)?;
    let drone = authenticate(&queen, &headers).await?;
    drone_owns(&queen, &drone, &id).await?;
    let max = queen.config().units.max_log_bytes;
    match queen
        .store()
        .append_unit_log(&id, q.offset, &body, max)
        .await?
    {
        Some(len) => Ok((StatusCode::OK, len.to_string()).into_response()),
        // The drone is ahead of what the queen has: it must resend from the
        // length the queen holds.
        None => Ok(StatusCode::CONFLICT.into_response()),
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UnitResult {
    pub exit_code: i32,
    pub duration_secs: u64,
    /// Set when the drone did not run the command to completion (it could
    /// not get the tree, the unit timed out or was cancelled): the unit fails
    /// with this reason instead of finishing, so no exit code of the drone's
    /// making is ever taken for the command's verdict and the client falls
    /// back. Absent from older drones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    /// The command's highest sampled memory, measured as a lease's is (see
    /// [`crate::jobmem`]). Absent when the command never ran, and from older
    /// drones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_rss_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_held_mib: Option<u64>,
}

/// Longest failure reason kept from a drone.
const MAX_FAILURE_CHARS: usize = 300;

async fn result(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<UnitResult>,
) -> Result<StatusCode, ApiError> {
    enabled(&queen)?;
    let drone = authenticate(&queen, &headers).await?;
    let unit = drone_owns(&queen, &drone, &id).await?;
    // A measurement only: the result stands whether or not it is stored.
    if let Err(e) = queen
        .store()
        .record_unit_peaks(&id, &drone, req.peak_rss_mib, req.peak_held_mib)
        .await
    {
        tracing::warn!("unit {id}: recording its peak memory: {e}");
    }
    if let Some(reported) = &req.failure {
        // A background unit stopped for runner demand goes back to the queue.
        if unit.cancel_requested
            && unit.failure.as_deref() == Some(crate::units::YIELDED)
            && queen.store().requeue_yielded(&id).await?
        {
            return Ok(StatusCode::NO_CONTENT);
        }
        let reported: String = reported
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_FAILURE_CHARS)
            .collect();
        // A cancelled unit keeps the reason its canceller gave
        // (`superseded by ...`).
        let why = unit
            .failure
            .filter(|_| unit.cancel_requested)
            .unwrap_or(reported);
        queen.store().fail_unit(&id, &why, now()).await?;
        return Ok(StatusCode::NO_CONTENT);
    }
    if queen
        .store()
        .finish_unit(&id, &drone, req.exit_code, req.duration_secs, now())
        .await?
    {
        // Advice for other clients; the result stands whatever it says.
        if let Err(e) = queen
            .store()
            .board_observe(&unit, req.exit_code, now())
            .await
        {
            tracing::warn!("board: reading unit {id}: {e}");
        }
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound)
    }
}

/// `PUT /v1/units/{id}/bundle`: the client uploads a git bundle holding the
/// objects of a tree that is not on any remote (a unit submitted with
/// `bundle: true`). Authenticated as the unit's client and capped at
/// `units.max_bundle_bytes`; deleted with the unit when its receipt expires (or
/// at once if the unit fails or is cancelled).
async fn put_bundle(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Body,
) -> Result<StatusCode, ApiError> {
    enabled(&queen)?;
    let client = authenticate_client(&queen, &headers).await?;
    let cap = queen.config().units.max_bundle_bytes;
    let declared = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > cap) {
        return Err(ApiError::TooLarge);
    }
    let data = axum::body::to_bytes(body, usize::try_from(cap).unwrap_or(usize::MAX))
        .await
        .map_err(|_| ApiError::TooLarge)?;
    if data.is_empty() {
        return Err(ApiError::BadRequest("empty bundle".into()));
    }
    match queen
        .store()
        .put_unit_bundle(&id, &client, &data, now())
        .await?
    {
        BundleStored::Stored => Ok(StatusCode::NO_CONTENT),
        BundleStored::NotFound => Err(ApiError::NotFound),
        BundleStored::TooLate => Err(ApiError::Conflict),
    }
}

/// `GET /v1/units/{id}/bundle`: the drone running the unit fetches the bundle
/// when the tree is not in its git mirror.
async fn get_bundle(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    enabled(&queen)?;
    let drone = authenticate(&queen, &headers).await?;
    drone_owns(&queen, &drone, &id).await?;
    let data = queen
        .store()
        .unit_bundle(&id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(([("content-type", "application/octet-stream")], data).into_response())
}
