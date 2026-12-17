use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use super::{
    Queen, bootstrap_borg, bootstrap_toolchain, control_audit, control_burst_read,
    control_burst_write, control_reset_breaker, explain, heartbeat, job_host, lease_result,
    metrics, report, run_hosts, status, tailnet_enroll,
};

pub fn router(queen: Arc<Queen>) -> Router {
    Router::new()
        .route("/status", get(status))
        .route("/metrics", get(metrics))
        .route("/bootstrap/borg", get(bootstrap_borg))
        .route("/bootstrap/toolchain.sh", get(bootstrap_toolchain))
        .route("/report", get(report))
        .route("/explain", get(explain))
        .route("/jobs/{job_id}", get(job_host))
        .route("/runs/{run_id}", get(run_hosts))
        .route("/v1/enroll", post(tailnet_enroll))
        .route("/v1/heartbeat", post(heartbeat))
        .route("/v1/leases/{id}/result", post(lease_result))
        .route(
            "/v1/control/burst",
            get(control_burst_read).post(control_burst_write),
        )
        .route(
            "/v1/control/burst/reset-breaker",
            post(control_reset_breaker),
        )
        .route("/v1/control/audit", get(control_audit))
        .merge(crate::units_api::routes())
        .merge(crate::board::api::routes())
        .with_state(Arc::clone(&queen))
        .layer(middleware::from_fn_with_state(
            queen,
            redirect_follower_requests,
        ))
}

async fn redirect_follower_requests(
    State(queen): State<Arc<Queen>>,
    request: Request,
    next: Next,
) -> Response {
    if queen.shared_leadership_enabled()
        && request.uri().path().starts_with("/v1/")
        && !queen.is_leader()
    {
        if let Some(leader) = queen.follower_leader_url() {
            let path = request
                .uri()
                .path_and_query()
                .map_or(request.uri().path(), |path| path.as_str());
            let location = format!("{}{}", leader.trim_end_matches('/'), path);
            if let Ok(response) = Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header(header::LOCATION, location)
                .body(axum::body::Body::empty())
            {
                return response;
            }
        }
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(request).await
}
