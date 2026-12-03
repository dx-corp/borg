//! Re-runs jobs the queen preempted.
//!
//! Preemption cancels a running job so a higher-priority one can have its
//! slot. The queen records `(repo, run, job)` in the `preemptions` table with
//! `requeued_at` unset. This pass re-runs each recorded job through the jobs
//! rerun API once its run has completed (GitHub refuses to re-run a job of a
//! run that is still in progress). It uses the supersede janitor's token
//! source (the queen's App token by default), which has `actions: write`, and
//! the janitor's `dry_run` and `max_cancels_per_pass` settings.
//!
//! * a run that is not `completed` is left for a later pass;
//! * a push run the janitor's `superseded_push_branches` and
//!   `superseded_push_workflows` cover is marked stale without a rerun once a
//!   newer run of its workflow and branch, on another commit, exists: a rerun
//!   reopens it and it would wait in the branch's concurrency group to test
//!   an old commit (2026-12-03: a preempted job of a cancelled six-hour-old
//!   main platform-ci run reopened it behind the newest main run);
//! * a rerun answered a permission 403, 404 or 409 (job gone, retention expired, or already
//!   re-run) is terminal: the row is marked and a warning is logged;
//! * any other error is logged and retried on the next pass;
//! * a row older than 24 hours is marked without a call, so a backlog never
//!   re-runs ancient jobs;
//! * in dry-run nothing is called and nothing is marked.

use std::sync::Mutex;
use std::time::Duration;

use reqwest::{Method, RequestBuilder};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::config::JanitorSettings;
use crate::github::{GithubError, RateLimit, TokenSource};
use crate::janitor::{self, status_error};
use crate::secret::Secret;
use crate::store::{Store, StoreError};

/// Rows older than this are marked stale instead of re-run.
const MAX_AGE_SECS: i64 = 24 * 3600;
/// Most unrequeued rows read per pass.
const BATCH: i64 = 200;

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PassReport {
    /// Preemption rows examined.
    pub checked: u32,
    /// Jobs re-run.
    pub rerun: u32,
    /// Rows whose run has not completed yet.
    pub waiting: u32,
    /// Rows older than 24 hours, or of a superseded push run, marked
    /// without a rerun.
    pub stale: u32,
    /// Rows whose rerun answered a permission 403, 404 or 409.
    pub terminal: u32,
    /// Failures that will be retried next pass.
    pub errors: u32,
}

impl PassReport {
    fn add(&mut self, o: &PassReport) {
        self.checked += o.checked;
        self.rerun += o.rerun;
        self.waiting += o.waiting;
        self.stale += o.stale;
        self.terminal += o.terminal;
        self.errors += o.errors;
    }
}

/// The requeuer as `/status` and `/metrics` show it.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct RequeueView {
    pub passes: u64,
    pub last: PassReport,
    /// Sums over every pass since the queen started.
    pub total: PassReport,
}

/// The Actions API calls every automatic rerun shares: preempted jobs here,
/// and host-lost jobs in [`crate::hostlost`].
pub(crate) struct Actions {
    rate_limit: RateLimit,
    http: reqwest::Client,
    api_base: String,
    token: TokenSource,
}

impl Actions {
    pub(crate) fn new(
        api_base: &str,
        token: TokenSource,
        user_agent: &str,
    ) -> Result<Self, GithubError> {
        let http = reqwest::Client::builder()
            .user_agent(user_agent)
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            rate_limit: token.rate_limit(),
            http,
            api_base: api_base.trim_end_matches('/').to_owned(),
            token,
        })
    }

    pub(crate) fn set_rate_limit(&mut self, rate_limit: RateLimit) {
        self.rate_limit = rate_limit;
    }

    async fn request(&self, method: Method, path: &str) -> Result<RequestBuilder, GithubError> {
        let token = self.token.bearer().await?;
        Ok(self
            .http
            .request(method, format!("{}{path}", self.api_base))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .bearer_auth(token.expose()))
    }

    /// `GET path` with `query`, decoded as `T`.
    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, GithubError> {
        let resp = self
            .rate_limit
            .send(self.request(Method::GET, path).await?.query(query))
            .await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(status_error(&self.rate_limit, "GET", path, status.as_u16(), resp).await);
        }
        let bytes = resp.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| GithubError::Decode(format!("{path}: {e}")))
    }

    /// Re-run a job. `Ok(Some(code))` is a terminal refusal (permission 403, 404, 409).
    pub(crate) async fn rerun_job(&self, repo: &str, job: u64) -> Result<Option<u16>, GithubError> {
        let path = format!("/repos/{repo}/actions/jobs/{job}/rerun");
        let resp = self
            .rate_limit
            .send(self.request(Method::POST, &path).await?)
            .await?;
        match resp.status().as_u16() {
            200..=299 => Ok(None),
            403 => {
                let error = status_error(&self.rate_limit, "POST", &path, 403, resp).await;
                if matches!(error, GithubError::RateLimited { .. }) {
                    Err(error)
                } else {
                    Ok(Some(403))
                }
            }
            code @ (404 | 409) => Ok(Some(code)),
            code => Err(status_error(&self.rate_limit, "POST", &path, code, resp).await),
        }
    }
}

pub struct Requeuer {
    api: Actions,
    dry_run: bool,
    max_per_pass: u32,
    superseded_push_branches: Vec<String>,
    superseded_push_workflows: Vec<String>,
    view: Mutex<RequeueView>,
}

impl Requeuer {
    pub fn with_rate_limit(mut self, rate_limit: RateLimit) -> Self {
        self.api.set_rate_limit(rate_limit);
        self
    }

    /// Built from the janitor's token and settings.
    pub fn new(
        api_base: &str,
        token: Secret,
        settings: &JanitorSettings,
    ) -> Result<Self, GithubError> {
        Self::with_token_source(api_base, TokenSource::Static(token), settings)
    }

    pub fn with_token_source(
        api_base: &str,
        token: TokenSource,
        settings: &JanitorSettings,
    ) -> Result<Self, GithubError> {
        Ok(Self {
            api: Actions::new(api_base, token, "borg-queen-requeue")?,
            dry_run: settings.dry_run,
            max_per_pass: settings.max_cancels_per_pass,
            superseded_push_branches: settings.superseded_push_branches.clone(),
            superseded_push_workflows: settings.superseded_push_workflows.clone(),
            view: Mutex::default(),
        })
    }

    pub fn view(&self) -> RequeueView {
        self.view.lock().expect("requeue view lock").clone()
    }

    async fn run(&self, repo: &str, run: u64) -> Result<janitor::Run, GithubError> {
        self.api
            .get(&format!("/repos/{repo}/actions/runs/{run}"), &[])
            .await
    }

    /// The id of a newer run of `run`'s workflow and branch, on another
    /// commit, when a janitor push rule covers `run`.
    async fn superseded_by(
        &self,
        repo: &str,
        run: &janitor::Run,
    ) -> Result<Option<u64>, GithubError> {
        #[derive(Deserialize)]
        struct Runs {
            workflow_runs: Vec<janitor::Run>,
        }
        let Some((path, branch)) = janitor::supersedable_push_listing(
            repo,
            run,
            &self.superseded_push_branches,
            &self.superseded_push_workflows,
        ) else {
            return Ok(None);
        };
        let listed: Runs = self
            .api
            .get(
                &path,
                &[
                    ("branch", branch.as_str()),
                    ("event", "push"),
                    ("per_page", "10"),
                ],
            )
            .await?;
        Ok(janitor::superseding_run(run, &listed.workflow_runs))
    }

    /// One pass over the preemptions not yet re-run.
    pub async fn pass(&self, store: &Store, now: i64) -> Result<PassReport, StoreError> {
        let mut report = PassReport::default();
        let mut budget = self.max_per_pass;
        for row in store.unrequeued_preemptions(BATCH).await? {
            report.checked += 1;
            let (repo, run, job) = (row.repo.as_str(), row.run_id, row.job_id);
            if now - row.at > MAX_AGE_SECS {
                tracing::info!("requeue: {repo} job {job} (run {run}) is stale, not re-running");
                store.mark_requeued(&row.lease_id, now).await?;
                report.stale += 1;
                continue;
            }
            if budget == 0 {
                break;
            }
            if self.dry_run {
                tracing::info!(
                    "requeue (dry-run): would rerun {repo} job {job} once run {run} completes"
                );
                budget -= 1;
                continue;
            }
            let found = match self.run(repo, run).await {
                Ok(found) if found.status() == "completed" => found,
                Ok(_) => {
                    report.waiting += 1;
                    continue;
                }
                Err(e) => {
                    tracing::warn!("requeue: {repo} run {run}: {e}");
                    report.errors += 1;
                    continue;
                }
            };
            match self.superseded_by(repo, &found).await {
                Ok(None) => {}
                Ok(Some(newer)) => {
                    tracing::info!(
                        "requeue: {repo} job {job} (run {run}) is superseded by run {newer}, not re-running"
                    );
                    store.mark_requeued(&row.lease_id, now).await?;
                    report.stale += 1;
                    continue;
                }
                Err(e) => {
                    tracing::warn!("requeue: {repo} run {run} newer runs: {e}");
                    report.errors += 1;
                    continue;
                }
            }
            budget -= 1;
            match self.api.rerun_job(repo, job).await {
                Ok(None) => {
                    tracing::info!("requeue: re-ran {repo} job {job} (run {run})");
                    store.mark_requeued(&row.lease_id, now).await?;
                    report.rerun += 1;
                }
                Ok(Some(code)) => {
                    tracing::warn!(
                        "requeue: {repo} job {job} (run {run}) rerun answered {code}, giving up"
                    );
                    store.mark_requeued(&row.lease_id, now).await?;
                    report.terminal += 1;
                }
                Err(e) => {
                    tracing::warn!("requeue: {repo} job {job} (run {run}): {e}");
                    report.errors += 1;
                }
            }
        }
        let mut view = self.view.lock().expect("requeue view lock");
        view.passes += 1;
        view.total.add(&report);
        view.last = report.clone();
        drop(view);
        Ok(report)
    }
}
