//! `POST /v1/board/about` reads, `POST /v1/board/posts` writes,
//! `DELETE /v1/board/posts/{id}` ends a post early and `POST /v1/board/runs`
//! says which lane asked for a unit. Bearer: the client token of
//! [`crate::units_api`]. The author of a post is that token's client.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{delete, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use super::store::Closed;
use super::{About, Answer, NewPost, Post, valid_lane, valid_sha};
use crate::api::ApiError;
use crate::queen::Queen;
use crate::units_api::{authenticate_client, authorize_unit, now};

/// Most paths, crates or tests one question may name.
const MAX_ASKED: usize = 400;

pub fn routes() -> Router<Arc<Queen>> {
    Router::new()
        .route("/v1/board/about", post(about))
        .route("/v1/board/posts", post(add))
        .route("/v1/board/posts/{id}", delete(close))
        .route("/v1/board/runs", post(sender))
        .layer(DefaultBodyLimit::max(128 * 1024))
}

/// The client whose units a temporary client may see: only its own.
async fn viewer(queen: &Queen, client: &str) -> Result<Option<String>, ApiError> {
    Ok(
        crate::client_registration::is_temporary(queen.store(), client)
            .await?
            .then(|| client.to_owned()),
    )
}

async fn about(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<About>,
) -> Result<Json<Answer>, ApiError> {
    let client = authenticate_client(&queen, &headers).await?;
    if req.paths.len() > MAX_ASKED || req.crates.len() > MAX_ASKED || req.tests.len() > MAX_ASKED {
        return Err(ApiError::BadRequest("ask about fewer paths".into()));
    }
    if req.sha.as_deref().is_some_and(|sha| !valid_sha(sha)) {
        return Err(ApiError::BadRequest(
            "a commit is 7 to 40 hex digits".into(),
        ));
    }
    if let Some(id) = &req.unit {
        let unit = queen.store().unit(id).await?.ok_or(ApiError::NotFound)?;
        authorize_unit(&queen, &client, &unit).await?;
    }
    let viewer = viewer(&queen, &client).await?;
    Ok(Json(
        queen
            .store()
            .board_about(&req, viewer.as_deref(), now())
            .await?,
    ))
}

async fn add(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<NewPost>,
) -> Result<(StatusCode, Json<Post>), ApiError> {
    let client = authenticate_client(&queen, &headers).await?;
    let body = req.checked().map_err(ApiError::BadRequest)?;
    let post = queen
        .store()
        .board_add(&client, body, now())
        .await?
        .ok_or(ApiError::TooMany)?;
    Ok((StatusCode::CREATED, Json(post)))
}

async fn close(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let client = authenticate_client(&queen, &headers).await?;
    match queen.store().board_close(&id, &client, now()).await? {
        Closed::Yes => Ok(StatusCode::NO_CONTENT),
        Closed::NotFound => Err(ApiError::NotFound),
        Closed::NotYours => Err(ApiError::ForbiddenWith(
            "only the client that wrote a post may end it; it ends by itself at its expiry".into(),
        )),
    }
}

/// Which lane asked for a unit, and the default-branch commit it runs, if it
/// runs one.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SentRun {
    pub unit_id: String,
    pub lane: String,
    #[serde(default)]
    pub commit: Option<String>,
    /// The commit's own time, which orders evidence about the default branch.
    #[serde(default)]
    pub committed_at: Option<i64>,
}

/// Record the sender and answer with what else the fleet runs or ran for the
/// same tree.
async fn sender(
    State(queen): State<Arc<Queen>>,
    headers: HeaderMap,
    Json(req): Json<SentRun>,
) -> Result<Json<Answer>, ApiError> {
    let client = authenticate_client(&queen, &headers).await?;
    if !valid_lane(&req.lane) || req.commit.as_deref().is_some_and(|sha| !valid_sha(sha)) {
        return Err(ApiError::BadRequest("bad lane or commit".into()));
    }
    let store = queen.store();
    let unit = store.unit(&req.unit_id).await?.ok_or(ApiError::NotFound)?;
    authorize_unit(&queen, &client, &unit).await?;
    let t = now();
    store
        .board_sender(
            &unit.id,
            &client,
            &req.lane,
            req.commit.as_deref().zip(req.committed_at),
            t,
        )
        .await?;
    let viewer = viewer(&queen, &client).await?;
    let about = About {
        tree: Some(unit.tree_sha.clone()),
        sha: req.commit,
        ..About::default()
    };
    let mut answer = store.board_about(&about, viewer.as_deref(), t).await?;
    answer.runs.retain(|run| {
        run.unit_id != unit.id && !run.lanes.contains(&req.lane) && !run.lanes.is_empty()
    });
    answer.posts.retain(|post| {
        !post.body.names_nothing() && post.body.lane.as_deref() != Some(req.lane.as_str())
    });
    answer.more = 0;
    Ok(Json(answer))
}
