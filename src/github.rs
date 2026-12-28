//! GitHub App authentication and the handful of REST calls the queen needs.
//!
//! The App private key never leaves this module: it signs a short-lived JWT,
//! which is exchanged for an installation token, which authorizes everything
//! else. Drones only ever receive single-use JIT runner configs.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::future::{join_all, try_join_all};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::secret::Secret;
use crate::telemetry::{Conclusion, FailureClass, JobTelemetry, StepTiming};

/// GitHub-owned job metadata; never contains logs, outputs or environment values.
#[derive(Debug, Clone, Deserialize)]
pub struct WorkflowJob {
    pub id: u64,
    #[serde(skip)]
    listed_at: Option<i64>,
    #[serde(default)]
    pub run_id: u64,
    #[serde(default)]
    pub name: String,
    /// The display name of the workflow the job belongs to (`name:` in its
    /// file). Shown in `/status`; a rename changes it.
    #[serde(default)]
    pub workflow_name: Option<String>,
    /// The id of that workflow, which a rename does not change. Job names
    /// repeat across workflows, so job memory tells jobs apart by it
    /// ([`crate::jobmem`]). GitHub reports it on the run, not the job: the
    /// listings here fill it in from the enclosing run, and a job read on
    /// its own has none.
    #[serde(default)]
    pub workflow_id: Option<u64>,
    /// Which attempt of its run the job belongs to; above 1 the run was
    /// re-run, and the latest-attempt listing no longer shows what ran
    /// before.
    #[serde(default)]
    pub run_attempt: Option<u64>,
    pub status: String,
    pub conclusion: Option<Conclusion>,
    pub labels: Option<Vec<String>>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub runner_id: Option<u64>,
    pub runner_name: Option<String>,
    #[serde(default)]
    pub steps: Vec<JobStep>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct JobStep {
    pub name: String,
    pub number: u64,
    pub conclusion: Option<Conclusion>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
}

fn timestamp(value: &str) -> Option<i64> {
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()
        .map(|t| t.unix_timestamp())
}

fn elapsed(start: Option<&str>, end: Option<&str>) -> Option<u64> {
    u64::try_from(timestamp(end?)?.checked_sub(timestamp(start?)?)?).ok()
}

/// A workflow run as the runs listing returns it.
#[derive(Debug, Clone, Deserialize)]
struct RunRef {
    id: u64,
    #[serde(default)]
    status: Option<String>,
    /// The workflow the run belongs to; see [`WorkflowJob::workflow_id`].
    #[serde(default)]
    workflow_id: Option<u64>,
}

/// Run statuses whose jobs can still be queued or running.
const ACTIVE_RUN_STATUSES: [&str; 5] = ["queued", "in_progress", "waiting", "pending", "requested"];

/// Active runs in `recent` (the unfiltered newest page) that the status-filtered
/// listings did not return, in id order.
fn recent_active_missing(listed: &BTreeSet<u64>, recent: &[RunRef]) -> Vec<u64> {
    let missing: BTreeSet<u64> = recent
        .iter()
        .filter(|r| {
            r.status
                .as_deref()
                .is_some_and(|s| ACTIVE_RUN_STATUSES.contains(&s))
        })
        .map(|r| r.id)
        .filter(|id| !listed.contains(id))
        .collect();
    missing.into_iter().collect()
}

/// The runs of `jobs` that still have a job not completed: the runs the next
/// poll reads again whether or not GitHub's run listings return them.
fn runs_with_open_jobs(jobs: &[WorkflowJob]) -> BTreeSet<u64> {
    jobs.iter()
        .filter(|j| j.status != "completed")
        .map(|j| j.run_id)
        .collect()
}

impl WorkflowJob {
    pub(crate) fn queue_timestamps(&self) -> Option<(i64, i64)> {
        let created = timestamp(&self.created_at)?;
        let started = timestamp(self.started_at.as_deref()?)?;
        (created <= started).then_some((created, started))
    }

    pub fn queued(&self, repo: &str) -> Result<Option<QueuedJob>, GithubError> {
        if self.status != "queued" {
            return Ok(None);
        }
        let created_at = OffsetDateTime::parse(&self.created_at, &Rfc3339)
            .map_err(|e| GithubError::Decode(format!("job {} created_at: {e}", self.id)))?;
        Ok(Some(QueuedJob {
            id: self.id,
            repo: repo.to_owned(),
            run_id: self.run_id,
            name: self.name.clone(),
            workflow_id: self.workflow_id,
            labels: self.labels.clone().ok_or_else(|| {
                GithubError::Decode(format!("job {} missing queued labels", self.id))
            })?,
            created_at,
            listed_at: self.listed_at,
        }))
    }

    /// A completed job's own execution time, excluding runner startup and idle time.
    /// Missing or invalid timing is unavailable evidence, never a zero-duration sample.
    pub fn telemetry(&self, repo: &str) -> Option<(JobTelemetry, u64, i64)> {
        if self.status != "completed" {
            return None;
        }
        let duration = elapsed(self.started_at.as_deref(), self.completed_at.as_deref())?;
        let finished = timestamp(self.completed_at.as_deref()?)?;
        let mut steps: Vec<_> = self.steps.iter().collect();
        steps.sort_by_key(|step| step.number);
        let telemetry = JobTelemetry {
            job_name: self.name.clone(),
            repo: repo.to_owned(),
            run_id: self.run_id,
            conclusion: self.conclusion.unwrap_or_default(),
            failure_class: FailureClass::Unknown,
            queue_wait_secs: elapsed(Some(&self.created_at), self.started_at.as_deref()),
            steps: steps
                .into_iter()
                .filter_map(|step| {
                    Some(StepTiming {
                        name: step.name.clone(),
                        conclusion: step.conclusion.unwrap_or_default(),
                        duration_secs: elapsed(
                            step.started_at.as_deref(),
                            step.completed_at.as_deref(),
                        )?,
                    })
                })
                .collect(),
        }
        .sanitized()?;
        Some((telemetry, duration, finished))
    }
}

/// Upper bound on pages fetched per list call (100 items per page).
const MAX_PAGES: u32 = 20;
const JOB_SCAN_PAGE_SIZE: usize = 100;
/// Job listings read at once. A pass places work only after the whole read, and
/// on 2026-12-27 about 450 active runs took 30 to 40 s at 8, while light jobs
/// that finish in 20 to 40 s left their slots empty until the next pass.
const JOB_SCAN_REQUEST_CONCURRENCY: usize = 16;
const RUN_LISTS_PER_REPO: u64 = 3;
const NEW_RUN_HEADROOM_PER_REPO: u64 = JOB_SCAN_PAGE_SIZE as u64 * RUN_LISTS_PER_REPO;
/// Refresh the installation token this long before it expires.
const TOKEN_SLACK_SECS: i64 = 60;

#[derive(Debug, thiserror::Error)]
pub enum GithubError {
    #[error("GitHub API quota cooldown until {retry_at} (UTC epoch seconds)")]
    RateLimited { retry_at: i64 },
    #[error("request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("{method} {path} returned {status}: {body}")]
    Status {
        method: &'static str,
        path: String,
        status: u16,
        body: String,
    },
    #[error("sign app jwt: {0}")]
    Jwt(#[from] jsonwebtoken::errors::Error),
    #[error("bad private key: {0}")]
    Key(String),
    #[error("unexpected response: {0}")]
    Decode(String),
}

impl GithubError {
    /// A failure of this one request that the next poll may not repeat: a
    /// GitHub 5xx, or a timeout or broken connection. Auth, permission, quota,
    /// and decode failures are not transient; they say the whole view is off.
    fn is_transient(&self) -> bool {
        match self {
            Self::Status { status, .. } => (500..600).contains(status),
            Self::Http(e) => e.is_timeout() || e.is_connect() || e.is_request() || e.is_body(),
            Self::RateLimited { .. } | Self::Jwt(_) | Self::Key(_) | Self::Decode(_) => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedJob {
    pub(crate) listed_at: Option<i64>,
    pub id: u64,
    pub repo: String,
    /// The run the job belongs to.
    pub run_id: u64,
    /// The job's display name; its family steers placement (see
    /// [`crate::profile::family_of`]).
    pub(crate) name: String,
    /// The job's workflow, when known; see [`WorkflowJob::workflow_id`].
    pub(crate) workflow_id: Option<u64>,
    pub labels: Vec<String>,
    pub created_at: OffsetDateTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Runner {
    pub id: u64,
    pub name: String,
    pub status: String,
    pub busy: bool,
    /// Labels GitHub reports for the runner (`self-hosted`, `Linux`, ...).
    #[serde(default)]
    pub labels: Vec<RunnerLabel>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RunnerLabel {
    pub name: String,
}

#[derive(Debug)]
pub struct Minted {
    pub runner_id: u64,
    pub jit_config: Secret,
}

struct CachedToken {
    value: Secret,
    expires_at: i64,
}

#[derive(Default)]
struct AuthState {
    installation_id: Option<u64>,
    token: Option<CachedToken>,
}

mod rate_limit;
pub use rate_limit::{RateLimit, RateLimitView};

pub struct GithubClient {
    rate_limit: RateLimit,
    http: reqwest::Client,
    api_base: String,
    org: String,
    app_id: String,
    key: EncodingKey,
    auth: tokio::sync::Mutex<AuthState>,
    /// The last body and ETag of every GET path, so a repeat read sends
    /// `If-None-Match`; GitHub does not charge a 304 against the quota.
    etags: std::sync::Mutex<HashMap<String, CachedGet>>,
    job_scan_request_limit: tokio::sync::Semaphore,
    /// Each repository's last complete jobs view, reused while quota is low.
    last_jobs: std::sync::Mutex<HashMap<String, (i64, Vec<WorkflowJob>)>>,
    next_poll: std::sync::Mutex<HashMap<String, PollRuns>>,
}

// One full retry batch costs at most 80 jobs pages per repository.
const FIRST_READ_RETRIES: usize = 4;

#[derive(Clone, Default)]
struct PollRuns {
    // Only run listings carry the workflow needed for learned memory.
    open: BTreeMap<u64, Option<u64>>,
    // No jobs observed yet. Consume on the next completed scan.
    retry: BTreeMap<u64, Option<u64>>,
}

struct CachedGet {
    etag: String,
    body: Vec<u8>,
    used_at: i64,
}

/// Bound on remembered GET bodies; past it, entries unused for an hour go.
const ETAG_CACHE_MAX: usize = 4096;
const ETAG_IDLE_SECS: i64 = 3600;

/// Below this share of the hourly quota (1/10), a repository's jobs view is
/// refreshed at most every [`LOW_QUOTA_REFRESH_SECS`]; ticks in between reuse
/// the last view so runner listing and JIT registration keep their budget.
const LOW_QUOTA_DIVISOR: u64 = 10;
const LOW_QUOTA_REFRESH_SECS: i64 = 180;

/// Whether to reuse a jobs view of age `age` seconds instead of refreshing it.
fn reuse_jobs_view(view: &RateLimitView, now: i64, age: i64) -> bool {
    let (Some(limit), Some(remaining), Some(reset_at)) =
        (view.limit, view.remaining, view.reset_at)
    else {
        return false;
    };
    reset_at > now && remaining < limit / LOW_QUOTA_DIVISOR && age < LOW_QUOTA_REFRESH_SECS
}

#[derive(serde::Serialize)]
struct Claims<'a> {
    iat: i64,
    exp: i64,
    iss: &'a str,
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

/// Where a GitHub API caller gets its bearer token: a fixed secret, or the
/// queen's own App installation token, minted and refreshed on demand.
#[derive(Clone)]
pub enum TokenSource {
    Static(Secret),
    App(std::sync::Arc<GithubClient>),
}

impl TokenSource {
    pub fn rate_limit(&self) -> RateLimit {
        match self {
            Self::Static(_) => RateLimit::default(),
            Self::App(client) => client.rate_limit(),
        }
    }

    pub async fn bearer(&self) -> Result<Secret, GithubError> {
        match self {
            TokenSource::Static(s) => Ok(s.clone()),
            TokenSource::App(c) => c.installation_token().await,
        }
    }
}

impl GithubClient {
    pub fn rate_limit(&self) -> RateLimit {
        self.rate_limit.clone()
    }

    pub fn with_rate_limit(mut self, rate_limit: RateLimit) -> Self {
        self.rate_limit = rate_limit;
        self
    }

    pub fn new(
        api_base: &str,
        org: &str,
        app_id: &str,
        private_key_pem: &[u8],
    ) -> Result<Self, GithubError> {
        let key = EncodingKey::from_rsa_pem(private_key_pem)
            .map_err(|e| GithubError::Key(e.to_string()))?;
        let http = reqwest::Client::builder()
            .user_agent("borg-queen")
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            rate_limit: RateLimit::default(),
            http,
            api_base: api_base.trim_end_matches('/').to_owned(),
            org: org.to_owned(),
            app_id: app_id.to_owned(),
            key,
            auth: tokio::sync::Mutex::new(AuthState::default()),
            etags: std::sync::Mutex::new(HashMap::new()),
            job_scan_request_limit: tokio::sync::Semaphore::new(JOB_SCAN_REQUEST_CONCURRENCY),
            last_jobs: std::sync::Mutex::new(HashMap::new()),
            next_poll: std::sync::Mutex::new(HashMap::new()),
        })
    }

    fn app_jwt(&self) -> Result<String, GithubError> {
        let now = unix_now();
        // GitHub allows at most 10 minutes; backdate iat for clock skew.
        let claims = Claims {
            iat: now - 60,
            exp: now + 9 * 60,
            iss: &self.app_id,
        };
        Ok(jsonwebtoken::encode(
            &Header::new(Algorithm::RS256),
            &claims,
            &self.key,
        )?)
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.api_base))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
    }

    async fn send<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        rb: RequestBuilder,
    ) -> Result<T, GithubError> {
        let resp = self.rate_limit.send(rb).await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(self.rate_limit.error(
                static_method(&method),
                path,
                status.as_u16(),
                &body,
            ));
        }
        let bytes = resp.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| GithubError::Decode(format!("{path}: {e}")))
    }

    /// The App's installation id in the configured org, looked up once.
    async fn installation_id(&self, auth: &mut AuthState, jwt: &str) -> Result<u64, GithubError> {
        #[derive(Deserialize)]
        struct Installation {
            id: u64,
        }
        if let Some(id) = auth.installation_id {
            return Ok(id);
        }
        let path = format!("/orgs/{}/installation", self.org);
        let rb = self.request(Method::GET, &path).bearer_auth(jwt);
        let found: Installation = self.send(Method::GET, &path, rb).await?;
        auth.installation_id = Some(found.id);
        Ok(found.id)
    }

    /// POST `/app/installations/{id}/access_tokens`; a `body` down-scopes the token.
    async fn mint(
        &self,
        auth: &mut AuthState,
        body: Option<&serde_json::Value>,
    ) -> Result<(Secret, i64), GithubError> {
        #[derive(Deserialize)]
        struct Issued {
            token: String,
            expires_at: String,
        }
        let jwt = self.app_jwt()?;
        let installation_id = self.installation_id(auth, &jwt).await?;
        let path = format!("/app/installations/{installation_id}/access_tokens");
        let mut rb = self.request(Method::POST, &path).bearer_auth(&jwt);
        if let Some(body) = body {
            rb = rb.json(body);
        }
        let issued: Issued = self.send(Method::POST, &path, rb).await?;
        let expires_at = OffsetDateTime::parse(&issued.expires_at, &Rfc3339)
            .map_err(|e| GithubError::Decode(format!("expires_at: {e}")))?
            .unix_timestamp();
        Ok((Secret::new(issued.token), expires_at))
    }

    /// Mint a fresh installation token limited to `permissions` (for example
    /// `{"contents": "read"}`) on the named `repositories` (bare names in the
    /// org), returning it with its expiry (unix seconds). Not cached here: the
    /// caller decides how long to keep it.
    pub async fn installation_token_scoped(
        &self,
        permissions: &serde_json::Value,
        repositories: &[String],
    ) -> Result<(Secret, i64), GithubError> {
        let body = serde_json::json!({
            "permissions": permissions,
            "repositories": repositories,
        });
        let mut auth = self.auth.lock().await;
        self.mint(&mut auth, Some(&body)).await
    }

    /// A valid installation token, refreshed when near expiry.
    pub(crate) async fn installation_token(&self) -> Result<Secret, GithubError> {
        let mut auth = self.auth.lock().await;
        let now = unix_now();
        if let Some(t) = &auth.token
            && t.expires_at - TOKEN_SLACK_SECS > now
        {
            return Ok(t.value.clone());
        }
        let (value, expires_at) = self.mint(&mut auth, None).await?;
        auth.token = Some(CachedToken {
            value: value.clone(),
            expires_at,
        });
        Ok(value)
    }

    async fn authed(&self, method: Method, path: &str) -> Result<RequestBuilder, GithubError> {
        let token = self.installation_token().await?;
        Ok(self.request(method, path).bearer_auth(token.expose()))
    }

    /// GET `path` conditionally: with a remembered ETag it sends
    /// `If-None-Match`, and a 304 (free against the quota) reuses the
    /// remembered body.
    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, GithubError> {
        let mut rb = self.authed(Method::GET, path).await?;
        let known = self
            .etags
            .lock()
            .ok()
            .and_then(|m| m.get(path).map(|c| c.etag.clone()));
        if let Some(etag) = &known {
            rb = rb.header("If-None-Match", etag);
        }
        let resp = self.rate_limit.send(rb).await?;
        let status = resp.status();
        let now = unix_now();
        if status == StatusCode::NOT_MODIFIED {
            let body = self.etags.lock().ok().and_then(|mut m| {
                m.get_mut(path).map(|c| {
                    c.used_at = now;
                    c.body.clone()
                })
            });
            if let Some(body) = body {
                self.rate_limit.count_get(true);
                return serde_json::from_slice(&body)
                    .map_err(|e| GithubError::Decode(format!("{path}: {e}")));
            }
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(self.rate_limit.error("GET", path, status.as_u16(), &body));
        }
        self.rate_limit.count_get(false);
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let bytes = resp.bytes().await?;
        let parsed =
            serde_json::from_slice(&bytes).map_err(|e| GithubError::Decode(format!("{path}: {e}")));
        if let (Some(etag), Ok(_), Ok(mut m)) = (etag, &parsed, self.etags.lock()) {
            if m.len() >= ETAG_CACHE_MAX {
                m.retain(|_, c| now - c.used_at < ETAG_IDLE_SECS);
            }
            // Replacing an existing path never grows the cache. Otherwise a
            // changed jobs page keeps sending its old validator until eviction,
            // charging every poll even after the new response stops changing.
            if m.len() < ETAG_CACHE_MAX || m.contains_key(path) {
                m.insert(
                    path.to_owned(),
                    CachedGet {
                        etag,
                        body: bytes.to_vec(),
                        used_at: now,
                    },
                );
            }
        }
        parsed
    }

    async fn get_job_scan<T: DeserializeOwned>(&self, path: &str) -> Result<T, GithubError> {
        let _permit = self
            .job_scan_request_limit
            .acquire()
            .await
            .expect("job-scan request semaphore is never closed");
        self.get(path).await
    }

    /// Jobs in queued and in-progress workflows, including their completed jobs.
    ///
    /// Every listing is a conditional GET, so runs whose jobs did not change
    /// cost no quota. While quota is low the last view is reused for up to
    /// `LOW_QUOTA_REFRESH_SECS`.
    pub async fn workflow_jobs(&self, repo: &str) -> Result<Vec<WorkflowJob>, GithubError> {
        let now = unix_now();
        let view = self.rate_limit.view();
        let reused = self.last_jobs.lock().ok().and_then(|m| {
            m.get(repo)
                .filter(|(at, _)| reuse_jobs_view(&view, now, now - at))
                .map(|(_, jobs)| jobs.clone())
        });
        if let Some(jobs) = reused {
            self.rate_limit.count_reused_view();
            return Ok(jobs);
        }
        let jobs = self.list_workflow_jobs(repo).await?;
        if let Ok(mut m) = self.last_jobs.lock() {
            m.insert(repo.to_owned(), (now, jobs.clone()));
        }
        Ok(jobs)
    }

    /// Estimate a complete scan from the last view plus room for new run pages.
    fn estimated_job_scan_requests(&self, repos: &[String]) -> Option<u64> {
        let last_jobs = self.last_jobs.lock().ok()?;
        let next_poll = self.next_poll.lock().ok()?;
        let run_listing_pages = u64::from(MAX_PAGES).saturating_mul(2).saturating_add(1);
        repos.iter().try_fold(0_u64, |estimate, repo| {
            let (_, jobs) = last_jobs.get(repo)?;
            let mut jobs_per_run = HashMap::<u64, usize>::new();
            for job in jobs {
                let count = jobs_per_run.entry(job.run_id).or_default();
                *count = count.saturating_add(1);
            }
            let job_pages = jobs_per_run.values().try_fold(0_u64, |pages, count| {
                pages.checked_add(u64::try_from(count.div_ceil(JOB_SCAN_PAGE_SIZE)).ok()?)
            })?;
            let runs = next_poll.get(repo)?;
            let remembered_runs_without_jobs = runs
                .open
                .keys()
                .filter(|run| !jobs_per_run.contains_key(run))
                .count();
            let retry_pages = u64::try_from(runs.retry.len())
                .ok()?
                .saturating_mul(u64::from(MAX_PAGES));
            let repo_estimate = run_listing_pages
                .saturating_add(job_pages)
                .saturating_add(u64::try_from(remembered_runs_without_jobs).ok()?)
                .saturating_add(retry_pages)
                .saturating_add(NEW_RUN_HEADROOM_PER_REPO);
            Some(estimate.saturating_add(repo_estimate))
        })
    }

    /// Keep each repository's low-quota reuse check current before fanning out.
    fn job_scan_has_quota_headroom(&self, repos: &[String]) -> bool {
        let Some(estimated_requests) = self.estimated_job_scan_requests(repos) else {
            return false;
        };
        let view = self.rate_limit.view();
        let (Some(limit), Some(remaining), Some(reset_at)) =
            (view.limit, view.remaining, view.reset_at)
        else {
            return false;
        };
        if reset_at <= unix_now() {
            return false;
        }
        let reserve = limit / LOW_QUOTA_DIVISOR;
        remaining > reserve.saturating_add(estimated_requests)
    }

    pub(crate) async fn workflow_jobs_for_repos(
        &self,
        repos: &[String],
    ) -> Result<Vec<Vec<WorkflowJob>>, GithubError> {
        if self.job_scan_has_quota_headroom(repos) {
            try_join_all(repos.iter().map(|repo| self.workflow_jobs(repo))).await
        } else {
            // A completed scan updates the shared quota view before the next
            // repository decides whether to reuse its last jobs snapshot.
            let mut views = Vec::with_capacity(repos.len());
            for repo in repos {
                views.push(self.workflow_jobs(repo).await?);
            }
            Ok(views)
        }
    }

    async fn list_workflow_jobs(&self, repo: &str) -> Result<Vec<WorkflowJob>, GithubError> {
        #[derive(Deserialize)]
        struct Runs {
            workflow_runs: Vec<RunRef>,
        }
        let mut run_ids = BTreeSet::new();
        // Per run, its workflow: every job of the run is given it.
        let mut workflows: HashMap<u64, u64> = HashMap::new();
        let mut note = |runs: &[RunRef]| {
            workflows.extend(runs.iter().filter_map(|r| Some((r.id, r.workflow_id?))));
        };
        for status in ["queued", "in_progress"] {
            for page in 1..=MAX_PAGES {
                let runs: Runs = self
                    .get_job_scan(&format!(
                        "/repos/{repo}/actions/runs?status={status}&per_page={JOB_SCAN_PAGE_SIZE}&page={page}"
                    ))
                    .await?;
                let n = runs.workflow_runs.len();
                note(&runs.workflow_runs);
                run_ids.extend(runs.workflow_runs.into_iter().map(|r| r.id));
                if n < JOB_SCAN_PAGE_SIZE {
                    break;
                }
            }
        }
        // The status-filtered listings can omit a run that is still active:
        // on 2026-11-04 05:58-06:07Z a main publish run's queued deploy job
        // went uncounted for 9 minutes with no error while the run's own jobs
        // endpoint reported it queued. The newest page of the unfiltered
        // listing reads each run's live status, so an active run there joins
        // the poll; one logged here was missing from the filtered listings.
        let recent: Runs = self
            .get_job_scan(&format!(
                "/repos/{repo}/actions/runs?per_page={JOB_SCAN_PAGE_SIZE}"
            ))
            .await?;
        note(&recent.workflow_runs);
        for id in recent_active_missing(&run_ids, &recent.workflow_runs) {
            tracing::warn!(
                "run {repo}#{id} is active but missing from the status-filtered run listings; polling it anyway"
            );
            run_ids.insert(id);
        }
        // The newest unfiltered page covers only the last hundred runs: on
        // 2026-12-08 the main platform-ci run 47961089612 had hundreds of
        // newer runs within 35 minutes, so in 32 of 180 polls over 3 hours the
        // filtered listings left it out, nothing caught it, and its queued
        // `rust-visibility-scan (rust)` job dropped out of demand and out of
        // the pinned hold. A run seen with an open job is therefore read
        // again until its jobs are all completed, listed or not.
        // Commit both sets together only after the whole scan succeeds.
        let PollRuns {
            open: remembered,
            retry: retries,
        } = self
            .next_poll
            .lock()
            .ok()
            .and_then(|m| m.get(repo).cloned())
            .unwrap_or_default();
        let unlisted: BTreeSet<u64> = remembered
            .keys()
            .chain(retries.keys())
            .filter(|run| !run_ids.contains(run))
            .copied()
            .collect();
        for run in &unlisted {
            if let Some(&Some(workflow)) = remembered.get(run).or_else(|| retries.get(run)) {
                workflows.insert(*run, workflow);
            }
        }
        if !unlisted.is_empty() {
            tracing::info!(
                "{repo}: {} remembered run(s) are missing from the run listings; polling them anyway: {unlisted:?}",
                unlisted.len()
            );
            run_ids.extend(unlisted.iter().copied());
        }
        // One jobs listing per run dominates a tick (hundreds of runs across
        // the watched repositories), so list several runs at once. Workers
        // borrow the client and pull run ids from a shared index; results are
        // put back in run-id order so the output does not depend on timing.
        let run_ids: Vec<u64> = run_ids.into_iter().collect();
        let skipped: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());
        let next = AtomicUsize::new(0);
        let worker = || async {
            let mut got: Vec<(usize, Vec<WorkflowJob>)> = Vec::new();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(&run) = run_ids.get(i) else {
                    return Ok::<_, GithubError>(got);
                };
                // One run's listing failing transiently must not fail the
                // whole poll: skip the run this time (its jobs are read
                // again next poll) and keep the rest of the view.
                let jobs_of_run = match self
                    .run_jobs(repo, run, workflows.get(&run).copied(), "latest")
                    .await
                {
                    Ok(jobs) => jobs,
                    // Cooldown can prevent even sending the retry.
                    Err(e @ GithubError::RateLimited { .. }) if retries.contains_key(&run) => {
                        return Err(e);
                    }
                    // A remembered run that no listing returned may be gone
                    // (deleted, say): skipping it must not fail the poll.
                    Err(e) if e.is_transient() || unlisted.contains(&run) => {
                        tracing::warn!("skipping run {repo}#{run} this poll: {e}");
                        if e.is_transient()
                            && let Ok(mut s) = skipped.lock()
                        {
                            s.push(run);
                        }
                        Vec::new()
                    }
                    Err(e) => return Err(e),
                };
                got.push((i, jobs_of_run));
            }
        };
        // The shared request semaphore keeps this bound across repositories.
        let workers = join_all((0..JOB_SCAN_REQUEST_CONCURRENCY).map(|_| worker())).await;
        let mut parts = Vec::with_capacity(run_ids.len());
        for w in workers {
            parts.extend(w?);
        }
        parts.sort_unstable_by_key(|(i, _)| *i);
        let jobs: Vec<WorkflowJob> = parts.into_iter().flat_map(|(_, jobs)| jobs).collect();
        // Keep confirmed open runs through transient errors. Only a listing
        // can earn an unconfirmed run another attempt, never a failed retry.
        let mut open = runs_with_open_jobs(&jobs);
        let mut skipped = skipped.into_inner().unwrap_or_default();
        skipped.sort_unstable();
        open.extend(skipped.iter().filter(|r| remembered.contains_key(r)));
        let retry = skipped
            .into_iter()
            .filter(|r| !remembered.contains_key(r) && !unlisted.contains(r))
            .take(FIRST_READ_RETRIES)
            .map(|run| (run, workflows.get(&run).copied()))
            .collect();
        let open = open
            .into_iter()
            .map(|run| (run, workflows.get(&run).copied()))
            .collect();
        if let Ok(mut m) = self.next_poll.lock() {
            m.insert(repo.to_owned(), PollRuns { open, retry });
        }
        Ok(jobs)
    }

    /// The jobs of one run: its latest attempt's (`filter` `latest`) or every
    /// attempt's (`all`). Each job is given the run's id and, when known, its
    /// workflow.
    async fn run_jobs(
        &self,
        repo: &str,
        run: u64,
        workflow_id: Option<u64>,
        filter: &str,
    ) -> Result<Vec<WorkflowJob>, GithubError> {
        #[derive(Deserialize)]
        struct Jobs {
            jobs: Vec<WorkflowJob>,
        }
        let mut out = Vec::new();
        for page in 1..=MAX_PAGES {
            let jobs: Jobs = self
                .get_job_scan(&format!(
                    "/repos/{repo}/actions/runs/{run}/jobs?filter={filter}&per_page={JOB_SCAN_PAGE_SIZE}&page={page}"
                ))
                .await?;
            let n = jobs.jobs.len();
            let listed_at = unix_now();
            out.extend(jobs.jobs.into_iter().map(|mut job| {
                // The enclosing run is authoritative even if an older API omits run_id.
                job.run_id = run;
                job.workflow_id = workflow_id.or(job.workflow_id);
                job.listed_at = Some(listed_at);
                job
            }));
            if n < JOB_SCAN_PAGE_SIZE {
                break;
            }
        }
        Ok(out)
    }

    /// Every attempt's jobs of run `run`, ended or not. The queue poll reads
    /// active runs and their latest attempt only, so a job that ended with
    /// its run, or whose run was re-run since, is found here.
    pub(crate) async fn run_jobs_all(
        &self,
        repo: &str,
        run: u64,
        workflow_id: Option<u64>,
    ) -> Result<Vec<WorkflowJob>, GithubError> {
        self.run_jobs(repo, run, workflow_id, "all").await
    }

    pub async fn job(&self, repo: &str, job_id: u64) -> Result<WorkflowJob, GithubError> {
        self.get(&format!("/repos/{repo}/actions/jobs/{job_id}"))
            .await
    }

    /// Every self-hosted runner registered to the organization.
    pub async fn list_runners(&self) -> Result<Vec<Runner>, GithubError> {
        #[derive(Deserialize)]
        struct Runners {
            runners: Vec<Runner>,
        }
        let mut out = Vec::new();
        for page in 1..=MAX_PAGES {
            let r: Runners = self
                .get(&format!(
                    "/orgs/{}/actions/runners?per_page=100&page={page}",
                    self.org
                ))
                .await?;
            let n = r.runners.len();
            out.extend(r.runners);
            if n < 100 {
                break;
            }
        }
        Ok(out)
    }

    /// Register a one-shot (JIT) runner and return its config.
    pub async fn mint_jit_runner(
        &self,
        name: &str,
        runner_group_id: u64,
        labels: &[String],
        work_folder: &str,
    ) -> Result<Minted, GithubError> {
        #[derive(Deserialize)]
        struct Reply {
            runner: RunnerRef,
            encoded_jit_config: String,
        }
        #[derive(Deserialize)]
        struct RunnerRef {
            id: u64,
        }
        let path = format!("/orgs/{}/actions/runners/generate-jitconfig", self.org);
        let body = serde_json::json!({
            "name": name,
            "runner_group_id": runner_group_id,
            "labels": labels,
            "work_folder": work_folder,
        });
        let rb = self.authed(Method::POST, &path).await?.json(&body);
        let reply: Reply = self.send(Method::POST, &path, rb).await?;
        Ok(Minted {
            runner_id: reply.runner.id,
            jit_config: Secret::new(reply.encoded_jit_config),
        })
    }

    /// Delete a runner registration. A runner that is already gone is fine.
    pub async fn delete_runner(&self, runner_id: u64) -> Result<(), GithubError> {
        let path = format!("/orgs/{}/actions/runners/{runner_id}", self.org);
        let resp = self
            .rate_limit
            .send(self.authed(Method::DELETE, &path).await?)
            .await?;
        let status = resp.status();
        if status.is_success() || status.as_u16() == 404 {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(self
            .rate_limit
            .error("DELETE", &path, status.as_u16(), &body))
    }
}

fn static_method(m: &Method) -> &'static str {
    match *m {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::DELETE => "DELETE",
        _ => "REQUEST",
    }
}

#[cfg(test)]
mod job_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_jobs_view_is_reused_only_while_quota_is_low_and_the_view_is_young() {
        let view = |remaining| RateLimitView {
            limit: Some(15_000),
            remaining: Some(remaining),
            reset_at: Some(1_000),
            ..RateLimitView::default()
        };
        assert!(reuse_jobs_view(&view(1_499), 500, 60));
        assert!(!reuse_jobs_view(&view(1_500), 500, 60), "quota is not low");
        assert!(
            !reuse_jobs_view(&view(10), 500, LOW_QUOTA_REFRESH_SECS),
            "view too old"
        );
        assert!(
            !reuse_jobs_view(&view(10), 1_000, 60),
            "the quota has reset"
        );
        assert!(
            !reuse_jobs_view(&RateLimitView::default(), 500, 60),
            "quota unknown"
        );
    }

    #[test]
    fn active_runs_missing_from_the_filtered_listings_are_polled() {
        let listed: BTreeSet<u64> = [10, 11].into_iter().collect();
        let recent: Vec<RunRef> = serde_json::from_value(json!([
            {"id": 12, "status": "in_progress"},
            {"id": 11, "status": "queued"},
            {"id": 13, "status": "completed"},
            {"id": 14, "status": "waiting"},
            {"id": 15}
        ]))
        .unwrap();
        assert_eq!(recent_active_missing(&listed, &recent), vec![12, 14]);
    }

    #[test]
    fn missing_and_reversed_timestamps_do_not_invent_timings() {
        let mut value = json!({"id": 7, "run_id": 1, "name": "lint", "status": "completed", "conclusion": "success",
        "created_at": "bad", "started_at": "2026-10-11T10:00:00Z", "completed_at": "2026-10-11T10:00:30Z",
        "steps": [
            {"name": "second", "number": 2, "conclusion": "success", "started_at": "2026-10-11T10:00:10Z", "completed_at": "2026-10-11T10:00:20Z"},
            {"name": "first", "number": 1, "conclusion": "success", "started_at": "2026-10-11T10:00:00Z", "completed_at": "2026-10-11T10:00:10Z"},
            {"name": "unavailable", "number": 3, "conclusion": null, "started_at": null, "completed_at": null}
        ]});
        let job: WorkflowJob = serde_json::from_value(value.clone()).unwrap();
        let (telemetry, duration, _) = job.telemetry("example-org/app").unwrap();
        assert_eq!(duration, 30);
        assert_eq!(telemetry.queue_wait_secs, None);
        assert_eq!(
            telemetry
                .steps
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        value["completed_at"] = json!("2026-10-11T09:00:00Z");
        assert!(
            serde_json::from_value::<WorkflowJob>(value.clone())
                .unwrap()
                .telemetry("example-org/app")
                .is_none()
        );
        value["started_at"] = serde_json::Value::Null;
        assert!(
            serde_json::from_value::<WorkflowJob>(value)
                .unwrap()
                .telemetry("example-org/app")
                .is_none()
        );
    }

    fn test_pem() -> String {
        use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
        use aws_lc_rs::rsa::{KeyPair, KeySize};
        use base64::Engine as _;
        let key_pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
        let der = AsDer::<Pkcs8V1Der>::as_der(&key_pair).unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
        format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            encoded
                .as_bytes()
                .chunks(64)
                .map(std::str::from_utf8)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join("\n")
        )
    }

    #[tokio::test]
    async fn full_cache_refreshes_a_changed_resolver_before_the_next_poll() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        use axum::routing::{get, post};
        use axum::{Json, Router};

        // Synthetic resolver moves from pending to queued. Every later poll
        // must revalidate the queued representation and reuse its body.
        let server = Router::new()
            .route("/orgs/example-org/installation", get(|| async { Json(json!({"id": 1})) }))
            .route("/app/installations/1/access_tokens", post(|| async {
                Json(json!({"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}))
            }))
            .route("/repos/example-org/app/actions/runs/7/jobs", get(|headers: HeaderMap| async move {
                if headers.get("if-none-match").is_some_and(|tag| tag == "\"queued\"") {
                    return StatusCode::NOT_MODIFIED.into_response();
                }
                ([("etag", "\"queued\"")], Json(json!({"jobs": [{
                    "id": 8, "name": "resolve-lane-contract", "status": "queued",
                    "labels": ["example-light-deploy"], "created_at": "2026-12-27T06:26:10Z"
                }]}))).into_response()
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        let client = GithubClient::new(&base, "example-org", "1", test_pem().as_bytes()).unwrap();
        {
            let mut cache = client.etags.lock().unwrap();
            let entry = || CachedGet {
                etag: "\"pending\"".into(),
                body:
                    br#"{"jobs":[{"id":8,"status":"pending","created_at":"2026-12-27T06:26:10Z"}]}"#
                        .to_vec(),
                used_at: unix_now(),
            };
            for i in 0..ETAG_CACHE_MAX {
                cache.insert(format!("/repos/example-org/app/actions/runs/{i}/jobs?filter=latest&per_page=100&page=1"), entry());
            }
        }
        let before = client.rate_limit().view().gets_not_modified;
        for _ in 0..3 {
            let jobs = client
                .run_jobs("example-org/app", 7, Some(9), "latest")
                .await
                .unwrap();
            assert_eq!(jobs.len(), 1);
            assert!(jobs[0].queued("example-org/app").unwrap().is_some());
        }
        let after = client.rate_limit().view();
        assert_eq!(after.gets_not_modified - before, 2);
        assert_eq!(client.etags.lock().unwrap().len(), ETAG_CACHE_MAX);
    }

    #[tokio::test]
    async fn repository_scans_overlap_without_exceeding_the_request_bound() {
        use axum::extract::{Path, State};
        use axum::http::{HeaderMap, HeaderValue};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use std::time::Instant;

        #[derive(Default)]
        struct ScanProbe {
            runs_per_repo: AtomicUsize,
            remaining_quota: AtomicUsize,
            consume_quota: AtomicBool,
            list_requests: AtomicUsize,
            active_requests: AtomicUsize,
            max_active_requests: AtomicUsize,
            active_jobs: AtomicUsize,
            max_active_jobs: AtomicUsize,
        }

        async fn issue_token() -> Json<serde_json::Value> {
            Json(json!({
                "token": "installation-token",
                "expires_at": "2099-01-01T00:00:00Z"
            }))
        }

        fn quota_headers(probe: &ScanProbe) -> HeaderMap {
            let remaining = if probe.consume_quota.load(Ordering::Relaxed) {
                probe
                    .remaining_quota
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_sub(1))
                    })
                    .unwrap_or_default()
                    .saturating_sub(1)
            } else {
                probe.remaining_quota.load(Ordering::Relaxed)
            };
            let mut headers = HeaderMap::new();
            headers.insert("x-ratelimit-limit", HeaderValue::from_static("5000"));
            headers.insert("x-ratelimit-reset", HeaderValue::from_static("4000000000"));
            headers.insert(
                "x-ratelimit-remaining",
                remaining.to_string().parse::<HeaderValue>().unwrap(),
            );
            headers
        }

        async fn quota(
            State(probe): State<Arc<ScanProbe>>,
        ) -> (HeaderMap, Json<serde_json::Value>) {
            (quota_headers(&probe), Json(json!({})))
        }

        async fn runs(
            State(probe): State<Arc<ScanProbe>>,
            Path((_owner, repo)): Path<(String, String)>,
        ) -> (HeaderMap, Json<serde_json::Value>) {
            probe.list_requests.fetch_add(1, Ordering::Relaxed);
            let active = probe.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
            probe
                .max_active_requests
                .fetch_max(active, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(5)).await;
            probe.active_requests.fetch_sub(1, Ordering::Relaxed);
            let repo_index = repo
                .strip_prefix("repo-")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or_default() as u64;
            let runs: Vec<_> = (0..probe.runs_per_repo.load(Ordering::Relaxed))
                .map(|i| {
                    json!({
                        "id": repo_index * 1_000 + i as u64 + 1,
                        "status": "queued",
                        "workflow_id": 7
                    })
                })
                .collect();
            (
                quota_headers(&probe),
                Json(json!({ "workflow_runs": runs })),
            )
        }

        async fn run_jobs(
            State(probe): State<Arc<ScanProbe>>,
            Path((_owner, _repo, run)): Path<(String, String, u64)>,
        ) -> (HeaderMap, Json<serde_json::Value>) {
            probe.list_requests.fetch_add(1, Ordering::Relaxed);
            let active_requests = probe.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
            probe
                .max_active_requests
                .fetch_max(active_requests, Ordering::Relaxed);
            let active = probe.active_jobs.fetch_add(1, Ordering::Relaxed) + 1;
            probe.max_active_jobs.fetch_max(active, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(5)).await;
            probe.active_jobs.fetch_sub(1, Ordering::Relaxed);
            probe.active_requests.fetch_sub(1, Ordering::Relaxed);
            let body = Json(json!({
                "jobs": [{
                    "id": run + 100,
                    "name": format!("job-{run}"),
                    "run_id": run,
                    "status": "queued",
                    "labels": ["linux"],
                    "created_at": "2026-12-26T00:00:00Z"
                }]
            }));
            (quota_headers(&probe), body)
        }

        async fn serial_scan(
            client: &GithubClient,
            repos: &[String],
        ) -> Result<Vec<Vec<WorkflowJob>>, GithubError> {
            let mut views = Vec::with_capacity(repos.len());
            for repo in repos {
                views.push(client.workflow_jobs(repo).await?);
            }
            Ok(views)
        }

        fn assert_ordered_views(
            views: &[Vec<WorkflowJob>],
            repos: &[String],
            runs_per_repo: usize,
        ) {
            assert_eq!(views.len(), repos.len());
            for (repo_index, jobs) in views.iter().enumerate() {
                assert_eq!(jobs.len(), runs_per_repo);
                for (run_index, job) in jobs.iter().enumerate() {
                    assert_eq!(job.run_id, repo_index as u64 * 1_000 + run_index as u64 + 1);
                }
            }
        }

        fn median_ms(samples: &mut [u128]) -> f64 {
            samples.sort_unstable();
            samples[samples.len() / 2] as f64 / 1_000_000.0
        }

        let pem = test_pem();
        let probe = Arc::new(ScanProbe {
            runs_per_repo: AtomicUsize::new(66),
            remaining_quota: AtomicUsize::new(5_000),
            ..ScanProbe::default()
        });
        let app = Router::new()
            .route(
                "/orgs/example-org/installation",
                get(|| async { Json(json!({"id": 1})) }),
            )
            .route("/app/installations/1/access_tokens", post(issue_token))
            .route("/quota", get(quota))
            .route("/repos/{owner}/{repo}/actions/runs", get(runs))
            .route(
                "/repos/{owner}/{repo}/actions/runs/{run}/jobs",
                get(run_jobs),
            )
            .with_state(Arc::clone(&probe));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });

        let client = GithubClient::new(&api_base, "example-org", "1", pem.as_bytes()).unwrap();
        let repos: Vec<String> = (0..5).map(|i| format!("example-org/repo-{i}")).collect();
        serial_scan(&client, &repos).await.unwrap();
        client.workflow_jobs_for_repos(&repos).await.unwrap();

        let mut serial_samples = Vec::new();
        let mut parallel_samples = Vec::new();
        let requests_per_scan = repos.len() * (3 + 66);
        for sample in 0..5 {
            if sample % 2 == 0 {
                let before = probe.list_requests.load(Ordering::Relaxed);
                let started = Instant::now();
                let serial = serial_scan(&client, &repos).await.unwrap();
                serial_samples.push(started.elapsed().as_nanos());
                assert_ordered_views(&serial, &repos, 66);
                assert_eq!(
                    probe.list_requests.load(Ordering::Relaxed) - before,
                    requests_per_scan
                );

                let before = probe.list_requests.load(Ordering::Relaxed);
                let started = Instant::now();
                let parallel = client.workflow_jobs_for_repos(&repos).await.unwrap();
                parallel_samples.push(started.elapsed().as_nanos());
                assert_ordered_views(&parallel, &repos, 66);
                assert_eq!(
                    probe.list_requests.load(Ordering::Relaxed) - before,
                    requests_per_scan
                );
            } else {
                let before = probe.list_requests.load(Ordering::Relaxed);
                let started = Instant::now();
                let parallel = client.workflow_jobs_for_repos(&repos).await.unwrap();
                parallel_samples.push(started.elapsed().as_nanos());
                assert_ordered_views(&parallel, &repos, 66);
                assert_eq!(
                    probe.list_requests.load(Ordering::Relaxed) - before,
                    requests_per_scan
                );

                let before = probe.list_requests.load(Ordering::Relaxed);
                let started = Instant::now();
                let serial = serial_scan(&client, &repos).await.unwrap();
                serial_samples.push(started.elapsed().as_nanos());
                assert_ordered_views(&serial, &repos, 66);
                assert_eq!(
                    probe.list_requests.load(Ordering::Relaxed) - before,
                    requests_per_scan
                );
            }
        }

        let serial_p50_ms = median_ms(&mut serial_samples);
        let parallel_p50_ms = median_ms(&mut parallel_samples);
        println!(
            "borg repo scan benchmark: repos=5 runs_total=330 runs_per_repo=66 delay_ms=5 samples=5 requests_per_scan={requests_per_scan} serial_p50_ms={serial_p50_ms:.2} parallel_p50_ms={parallel_p50_ms:.2}"
        );
        assert!(parallel_p50_ms < serial_p50_ms);
        assert_eq!(
            probe.max_active_requests.load(Ordering::Relaxed),
            JOB_SCAN_REQUEST_CONCURRENCY
        );

        let many_repos: Vec<String> = (0..12).map(|i| format!("example-org/repo-{i}")).collect();
        let runs_per_repo = 10;
        probe.runs_per_repo.store(runs_per_repo, Ordering::Relaxed);
        let limit_client =
            GithubClient::new(&api_base, "example-org", "1", pem.as_bytes()).unwrap();
        limit_client
            .get::<serde_json::Value>("/quota")
            .await
            .unwrap();
        serial_scan(&limit_client, &many_repos).await.unwrap();
        probe.max_active_requests.store(0, Ordering::Relaxed);
        probe.max_active_jobs.store(0, Ordering::Relaxed);
        let before = probe.list_requests.load(Ordering::Relaxed);
        let views = limit_client
            .workflow_jobs_for_repos(&many_repos)
            .await
            .unwrap();
        assert_ordered_views(&views, &many_repos, runs_per_repo);
        assert_eq!(
            probe.list_requests.load(Ordering::Relaxed) - before,
            many_repos.len() * (runs_per_repo + RUN_LISTS_PER_REPO as usize)
        );
        assert_eq!(
            probe.max_active_requests.load(Ordering::Relaxed),
            JOB_SCAN_REQUEST_CONCURRENCY
        );
        assert_eq!(
            probe.max_active_jobs.load(Ordering::Relaxed),
            JOB_SCAN_REQUEST_CONCURRENCY
        );

        // Budget the worst case for an unknown run. Reusing the snapshot
        // must not consume the retry or send any requests for it.
        let estimate = client.estimated_job_scan_requests(&repos).unwrap();
        client
            .next_poll
            .lock()
            .unwrap()
            .get_mut(&repos[1])
            .unwrap()
            .retry
            .insert(999, Some(7));
        assert_eq!(
            client.estimated_job_scan_requests(&repos),
            Some(estimate + u64::from(MAX_PAGES))
        );
        probe.runs_per_repo.store(99, Ordering::Relaxed);
        probe.remaining_quota.store(501, Ordering::Relaxed);
        probe.consume_quota.store(false, Ordering::Relaxed);
        client.get::<serde_json::Value>("/quota").await.unwrap();
        probe.consume_quota.store(true, Ordering::Relaxed);
        let before = probe.list_requests.load(Ordering::Relaxed);
        let reused_before = client.rate_limit().view().jobs_views_reused;
        let low_quota_result = client.workflow_jobs_for_repos(&repos).await;
        let request_delta = probe.list_requests.load(Ordering::Relaxed) - before;
        let reused_delta = client.rate_limit().view().jobs_views_reused - reused_before;
        assert!(
            low_quota_result.is_ok(),
            "low-quota scan failed after {request_delta} GETs and reused {reused_delta} views: {:?}",
            low_quota_result.as_ref().err()
        );
        assert_eq!(request_delta, 102);
        assert_eq!(reused_delta, 4);
        assert!(
            client.next_poll.lock().unwrap()[&repos[1]]
                .retry
                .contains_key(&999)
        );
        let low_quota_views = low_quota_result.unwrap();
        assert_eq!(low_quota_views[0].len(), 99);
        assert!(low_quota_views.iter().skip(1).all(|jobs| jobs.len() == 66));
        assert!(client.rate_limit().view().remaining.unwrap() < 500);
    }
}
