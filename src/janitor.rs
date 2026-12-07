//! The supersede janitor: cancels queued pull-request workflow runs whose head
//! commit is no longer the pull request's head, runs for pull requests that
//! were closed or merged (any workflow once a pull-request read credential is
//! configured; `closed_pr_workflows` without one), and queued push runs on
//! listed branches that a newer run of the same workflow supersedes
//! (`superseded_push_branches`). Delivery workflows listed in
//! `superseded_unstarted_workflows` are superseded the same way but only
//! while no job of theirs has started: a running publish or release is
//! never cancelled. A superseded push run that already started
//! (one of its jobs is running or has concluded, even while GitHub still
//! reports the run `queued` because every other job waits for a runner) is
//! the batch verdict for every push since the previous one; it is cancelled
//! only once a job has failed, or a completed job was cancelled or timed out:
//! its verdict cannot pass,
//! and on a branch whose workflow keeps one running run per concurrency
//! group (platform-ci on main) it would otherwise hold the group for hours
//! while every newer push waits and is replaced unstarted (2026-11-08: a
//! 15:30Z main run, red since 15:57Z, held main CI until 17:25Z).
//! With `verdict_jobs` set, such a red run is first left to finish the jobs
//! that attest closure verdicts (bounded by `verdict_wait_secs` from its
//! first failure), so its passing units are banked and the next main run
//! does not test them again.
//! An unstarted run that holds its concurrency group is never cancelled for
//! the newer run waiting on that group (`pending`): GitHub keeps only the
//! newest tip pending, so the holder runs to a verdict however long it waits
//! for a runner.
//!
//! A push to a pull request branch makes every run of the older commit
//! pointless, but GitHub keeps them queued and they occupy runner demand. Two
//! further opt-ins remove other waste: `cancel_running` also cancels
//! superseded runs that already started, and `dedupe_same_sha` cancels queued
//! duplicates of a run of the same workflow, commit, event and pull request.
//! `dead_merge_queue_runs` cancels `merge_group` runs whose merge-queue
//! branch (`gh-readonly-queue/...`) is gone (a 404 on the ref; any other
//! answer keeps the run): the entry merged or left the queue, and jobs that
//! never got a runner cannot run their own self-cancel step.
//! Duplicate groups never include `workflow_dispatch` or `merge_group` runs,
//! and a running duplicate is never cancelled, even when its workflow still
//! reads `queued`. An unreadable jobs response also preserves the run. The
//! janitor is opt-in (`supersede_janitor` in the queen config). Cancelling
//! runs needs `actions: write`: the janitor uses the queen's App installation
//! token (minted and refreshed on demand) unless the config names a static
//! token.
//!
//! Safety rules, all enforced here:
//! * only runs that are `queued` are candidates (`in_progress` ones too when
//!   `cancel_running` is set), and the run is fetched again immediately before
//!   cancelling, so a run whose status changed in between is left alone;
//! * only `pull_request` runs that name exactly one pull request are touched;
//!   runs from forks (no pull request attached) and merge groups never are;
//! * the pull request's current head comes from the run's `pull_requests`
//!   entry, which GitHub fills at read time with the open pull requests whose
//!   head matches, and from the pulls API only when that entry has no head;
//! * a `pull_request` run with no open pull request is treated as belonging
//!   to a closed one only when its head repository is the repository itself
//!   (forks never) and either its workflow is listed in `closed_pr_workflows`
//!   or the pulls API shows the branch's pull request closed *after* the run
//!   was created (a run created after the close is the `closed` event's own
//!   handler and is kept), and a fresh read must still show no pull request;
//! * a rerun started after closure is kept only when the pulls API proves
//!   its exact head is the latest closed pull request's head; absent or
//!   invalid attempt metadata grants no exemption, including listed workflows;
//! * the pulls API is read with `compare_auth` when configured (tokens carry
//!   `contents: read` and `pull_requests: read`), else with the janitor's own
//!   token; a refused read is counted once per pass and keeps every run;
//! * at most `max_cancels_per_pass` cancellations per pass, one pass per
//!   `interval_secs`; superseded push runs take the cap before any
//!   pull-request, merge-queue or duplicate run, in every repository;
//! * a cancel that GitHub refuses with 409 is a no-op, counted as
//!   `uncancellable`;
//! * every cancellation (or, in dry-run, every would-be cancellation) is logged.
//!
//! `superseded_promotions` blocks thin one promotion workflow each (see
//! `promotions`): a pending run whose apply never ran yields to a newer
//! started or successful run covering its services, a run older than
//! `stale_after_hours` yields to a newer successful one, a nameless queued run
//! with no jobs is dropped after `ghost_after_hours`, and a run the janitor
//! cancelled that is still unfinished `force_cancel_after_mins` later is
//! force-cancelled. A newer run must be proven the same as or ahead of the
//! older one in its source repository, and no run is touched while a mutation
//! job of it runs.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use reqwest::{Method, RequestBuilder};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::config::JanitorSettings;

#[path = "janitor_promotions.rs"]
mod promotions;
use crate::github::{GithubError, RateLimit, TokenSource};
use crate::secret::Secret;

/// Upper bound on pages of queued runs read per repository (100 per page).
const MAX_PAGES: u32 = 5;

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PassReport {
    /// Pull-request runs examined (queued, plus running with `cancel_running`).
    pub considered: u32,
    /// Runs whose head is no longer the pull request's head.
    pub superseded: u32,
    /// Runs of `closed_pr_workflows` whose pull request is closed or merged.
    pub closed_pr: u32,
    /// Queued push runs on `superseded_push_branches` with a newer run of the
    /// same workflow on the branch.
    pub superseded_push: u32,
    /// Queued runs cancelled as superseded, closed-PR or superseded-push.
    pub cancelled: u32,
    /// Running runs cancelled as superseded or closed-PR (`cancel_running`).
    pub cancelled_running: u32,
    /// Runs beyond the first in a same-workflow, same-commit group
    /// (`dedupe_same_sha`), queued or running.
    pub duplicates: u32,
    /// Queued duplicates cancelled.
    pub dedup_cancelled: u32,
    /// Merge-group runs whose merge-queue branch is gone
    /// (`dead_merge_queue_runs`), queued or running.
    pub dead_merge_group: u32,
    /// Runs that dry-run would have cancelled, of any kind.
    pub would_cancel: u32,
    /// Runs left for a later pass by the per-pass cap.
    pub deferred: u32,
    /// Of `deferred`, superseded push runs (a holder on a listed branch).
    /// Push runs take the cap before any pull-request run, so this is
    /// nonzero only when the cap is smaller than the superseded pushes.
    pub deferred_push: u32,
    /// Superseded push runs left alone because one of their jobs started
    /// (running or concluded) and no job is known unable to pass. GitHub shows a run as
    /// `queued` while any job waits for a runner.
    pub started_push: u32,
    /// Red superseded push runs kept so their unfinished `verdict_jobs` can
    /// attest closure verdicts, within `verdict_wait_secs` of the first failure.
    pub awaiting_verdicts: u32,
    /// Runs left alone when a fresh status, head or active child job
    /// contradicted the listing used to select them.
    pub raced: u32,
    /// Runs whose cancel GitHub answered with 409 (already finished, or stuck
    /// in a state GitHub will not cancel).
    pub uncancellable: u32,
    /// Per-run or per-pull-request failures (logged, not fatal).
    pub errors: u32,
    /// Runs of `superseded_promotions` workflows examined.
    pub promotion_considered: u32,
    /// Pending promotion runs a newer started or successful run supersedes.
    pub promotion_superseded: u32,
    /// Promotion runs past `stale_after_hours` a newer successful run supersedes.
    pub promotion_stale: u32,
    /// Queued promotion runs with no jobs past `ghost_after_hours`.
    pub promotion_ghost: u32,
    /// Promotion runs cancelled for any of the three reasons above.
    pub promotion_cancelled: u32,
    /// Promotion runs whose superseding sha could not be proven (no source
    /// repository configured for the event).
    pub promotion_unprovable: u32,
    /// Janitor-cancelled runs still unfinished that were force-cancelled.
    pub force_cancelled: u32,
}

impl PassReport {
    fn add(&mut self, o: &PassReport) {
        self.considered += o.considered;
        self.superseded += o.superseded;
        self.closed_pr += o.closed_pr;
        self.superseded_push += o.superseded_push;
        self.cancelled += o.cancelled;
        self.cancelled_running += o.cancelled_running;
        self.duplicates += o.duplicates;
        self.dedup_cancelled += o.dedup_cancelled;
        self.dead_merge_group += o.dead_merge_group;
        self.would_cancel += o.would_cancel;
        self.deferred += o.deferred;
        self.deferred_push += o.deferred_push;
        self.started_push += o.started_push;
        self.awaiting_verdicts += o.awaiting_verdicts;
        self.raced += o.raced;
        self.uncancellable += o.uncancellable;
        self.errors += o.errors;
        self.promotion_considered += o.promotion_considered;
        self.promotion_superseded += o.promotion_superseded;
        self.promotion_stale += o.promotion_stale;
        self.promotion_ghost += o.promotion_ghost;
        self.promotion_cancelled += o.promotion_cancelled;
        self.promotion_unprovable += o.promotion_unprovable;
        self.force_cancelled += o.force_cancelled;
    }
}

/// The janitor as `/status` and `/metrics` show it.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct JanitorView {
    pub passes: u64,
    /// Unix time the queen started; `total` counts from here.
    since: i64,
    /// Unix time of the last pass; `None` before the first.
    last_pass_at: Option<i64>,
    /// What the last pass alone found. Runs still queued are found again by
    /// every pass, so this is the current state.
    pub last: PassReport,
    /// Sums over every pass since `since`. A run that stays queued is counted
    /// once per pass, so these grow with time even when nothing changes.
    pub total: PassReport,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Run {
    id: u64,
    #[serde(default)]
    workflow_id: u64,
    #[serde(default)]
    name: String,
    #[serde(default)]
    path: String,
    status: String,
    event: String,
    head_sha: String,
    #[serde(default)]
    head_branch: Option<String>,
    #[serde(default)]
    head_repository: Option<RepoRef>,
    #[serde(default)]
    pull_requests: Vec<PullRef>,
    #[serde(default)]
    display_title: String,
    #[serde(default)]
    created_at: String,
    #[serde(default)]
    run_attempt: u64,
    #[serde(default)]
    run_started_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RepoRef {
    // Embedded PR heads can carry only id/name/url. Missing identity is not proof.
    #[serde(default)]
    full_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PullRef {
    number: u64,
    #[serde(default)]
    head: Option<PullHead>,
}

#[derive(Debug, Deserialize)]
struct Pull {
    head: PullHead,
}

#[derive(Debug, Deserialize)]
struct PullHead {
    sha: String,
    #[serde(default)]
    repo: Option<RepoRef>,
}

/// A pull request as `GET /pulls?head=owner:branch&state=all` lists it.
#[derive(Debug, Deserialize)]
struct PullByHead {
    number: u64,
    state: String,
    head: PullHead,
    #[serde(default)]
    closed_at: Option<String>,
}

/// What a run of a branch with no open pull request in its listing deserves.
#[derive(Debug, PartialEq, Eq)]
enum BranchVerdict {
    /// The branch's pull request is open at another head.
    Superseded {
        number: u64,
        current: String,
    },
    /// The branch's newest pull request closed after the run was created.
    Closed {
        number: u64,
        closed_at: String,
    },
    Keep,
}

/// Decide for a run created at `created_at` (unix) from its branch's pull
/// requests, newest first.
fn branch_verdict(run_head: &str, created_at: Option<i64>, pulls: &[PullByHead]) -> BranchVerdict {
    if let Some(open) = pulls.iter().find(|p| p.state == "open") {
        return if open.head.sha == run_head {
            BranchVerdict::Keep
        } else {
            BranchVerdict::Superseded {
                number: open.number,
                current: open.head.sha.clone(),
            }
        };
    }
    let (Some(newest), Some(created)) = (pulls.first(), created_at) else {
        return BranchVerdict::Keep;
    };
    match newest.closed_at.as_deref().and_then(unix) {
        Some(closed) if closed > created => BranchVerdict::Closed {
            number: newest.number,
            closed_at: newest.closed_at.clone().unwrap_or_default(),
        },
        _ => BranchVerdict::Keep,
    }
}

fn post_close_rerun(repo: &str, run: &Run, pulls: &[PullByHead]) -> bool {
    let Some(newest) = pulls.first() else {
        return false;
    };
    if run.run_attempt <= 1
        || newest.state != "closed"
        || newest.head.sha != run.head_sha
        || !newest
            .head
            .repo
            .as_ref()
            .and_then(|head| head.full_name.as_deref())
            .is_some_and(|name| name.eq_ignore_ascii_case(repo))
        || pulls.iter().any(|p| p.state == "open")
    {
        return false;
    }
    match (
        unix(&run.created_at),
        run.run_started_at.as_deref().and_then(unix),
        newest.closed_at.as_deref().and_then(unix),
    ) {
        (Some(created), Some(started), Some(closed)) => created <= closed && closed < started,
        _ => false,
    }
}

fn unix(rfc3339: &str) -> Option<i64> {
    time::OffsetDateTime::parse(rfc3339, &time::format_description::well_known::Rfc3339)
        .ok()
        .map(time::OffsetDateTime::unix_timestamp)
}

pub struct Janitor {
    rate_limit: RateLimit,
    http: reqwest::Client,
    api_base: String,
    token: TokenSource,
    settings: JanitorSettings,
    view: Mutex<JanitorView>,
    promotion: Mutex<promotions::State>,
    /// Delivery runs this janitor cancelled as superseded and unstarted, by
    /// repository and run id, with the unix time of the cancel.
    delivery_cancels: Mutex<BTreeMap<(String, u64), i64>>,
    /// Contents-read credential for compares; `None` uses `token`.
    compare_auth: Option<crate::mirror_auth::MirrorAuth>,
}

impl Janitor {
    pub fn with_rate_limit(mut self, rate_limit: RateLimit) -> Self {
        self.rate_limit = rate_limit;
        self
    }

    /// A janitor with a fixed token.
    pub fn new(
        api_base: &str,
        token: Secret,
        settings: JanitorSettings,
    ) -> Result<Self, GithubError> {
        Self::with_token_source(api_base, TokenSource::Static(token), settings)
    }

    pub fn with_token_source(
        api_base: &str,
        token: TokenSource,
        settings: JanitorSettings,
    ) -> Result<Self, GithubError> {
        let http = reqwest::Client::builder()
            .user_agent("borg-queen-janitor")
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            rate_limit: token.rate_limit(),
            http,
            api_base: api_base.trim_end_matches('/').to_owned(),
            token,
            settings,
            view: Mutex::new(JanitorView {
                since: now(),
                ..JanitorView::default()
            }),
            promotion: Mutex::new(promotions::State::default()),
            delivery_cancels: Mutex::new(BTreeMap::new()),
            compare_auth: None,
        })
    }

    /// Read source repositories (compares) with this credential instead of
    /// the janitor's own token.
    pub fn with_compare_auth(mut self, auth: crate::mirror_auth::MirrorAuth) -> Self {
        self.compare_auth = Some(auth);
        self
    }

    pub fn view(&self) -> JanitorView {
        self.view.lock().expect("janitor view lock").clone()
    }

    pub fn settings(&self) -> &JanitorSettings {
        &self.settings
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

    /// GET with the compare credential when one is configured.
    async fn get_contents<T: DeserializeOwned>(&self, path: &str) -> Result<T, GithubError> {
        let Some(auth) = &self.compare_auth else {
            return self.get(path).await;
        };
        let token = auth.credential().await?.token;
        let rate_limit = auth.rate_limit();
        let resp = rate_limit
            .send(
                self.http
                    .get(format!("{}{path}", self.api_base))
                    .header("Accept", "application/vnd.github+json")
                    .header("X-GitHub-Api-Version", "2022-11-28")
                    .bearer_auth(token.expose()),
            )
            .await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(status_error(&rate_limit, "GET", path, status.as_u16(), resp).await);
        }
        let bytes = resp.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| GithubError::Decode(format!("{path}: {e}")))
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, GithubError> {
        let resp = self
            .rate_limit
            .send(self.request(Method::GET, path).await?)
            .await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(status_error(&self.rate_limit, "GET", path, status.as_u16(), resp).await);
        }
        let bytes = resp.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| GithubError::Decode(format!("{path}: {e}")))
    }

    /// Cancel a run. `Ok(false)` means GitHub says it can no longer be
    /// cancelled (already finished), which is fine.
    async fn cancel(&self, repo: &str, run: u64) -> Result<bool, GithubError> {
        let path = format!("/repos/{repo}/actions/runs/{run}/cancel");
        let resp = self
            .rate_limit
            .send(self.request(Method::POST, &path).await?)
            .await?;
        let status = resp.status();
        match status.as_u16() {
            200..=299 => Ok(true),
            409 => Ok(false),
            code => Err(status_error(&self.rate_limit, "POST", &path, code, resp).await),
        }
    }

    async fn list_runs(
        &self,
        repo: &str,
        status: &str,
        event: Option<&str>,
    ) -> Result<Vec<Run>, GithubError> {
        #[derive(Deserialize)]
        struct Runs {
            workflow_runs: Vec<Run>,
        }
        let event = event.map_or_else(String::new, |e| format!("&event={e}"));
        let mut out = Vec::new();
        for page in 1..=MAX_PAGES {
            let runs: Runs = self
                .get(&format!(
                    "/repos/{repo}/actions/runs?status={status}{event}&per_page=100&page={page}"
                ))
                .await?;
            let n = runs.workflow_runs.len();
            out.extend(runs.workflow_runs);
            if n < 100 {
                break;
            }
        }
        Ok(out)
    }

    /// One pass over `repos`. A failure to list a repository's runs aborts
    /// that repository only; the error is counted and logged.
    pub async fn pass(&self, repos: &[String]) -> PassReport {
        let mut report = PassReport::default();
        let mut budget = self.settings.max_cancels_per_pass;
        // A failure to list a repository's runs skips that repository only.
        let mut listed = Vec::with_capacity(repos.len());
        for repo in repos {
            match self.pass_runs(repo).await {
                Ok(runs) => listed.push((repo, runs, BTreeSet::new())),
                Err(e) => {
                    tracing::warn!("janitor: {repo}: {e}");
                    report.errors += 1;
                }
            }
        }
        // Superseded push runs take the cap first: a red holder on main
        // blocks every newer main run, closed pull requests block nothing.
        for (repo, runs, stale) in &mut listed {
            self.push_pass(repo, runs, &mut budget, &mut report, stale)
                .await;
        }
        for (repo, runs, stale) in &mut listed {
            self.pull_request_pass(repo, runs, &mut budget, &mut report, stale)
                .await;
        }
        self.promotion_passes(&mut budget, &mut report).await;
        tracing::debug!(
            "janitor pass: considered {} superseded {} closed_pr {} superseded_push {} cancelled {} cancelled_running {} duplicates {} dedup_cancelled {} would_cancel {} deferred {} deferred_push {} started_push {} awaiting_verdicts {} raced {} uncancellable {} errors {}",
            report.considered,
            report.superseded,
            report.closed_pr,
            report.superseded_push,
            report.cancelled,
            report.cancelled_running,
            report.duplicates,
            report.dedup_cancelled,
            report.would_cancel,
            report.deferred,
            report.deferred_push,
            report.started_push,
            report.awaiting_verdicts,
            report.raced,
            report.uncancellable,
            report.errors
        );
        let mut view = self.view.lock().expect("janitor view lock");
        view.passes += 1;
        view.last_pass_at = Some(now());
        view.total.add(&report);
        view.last = report.clone();
        drop(view);
        report
    }

    /// The runs one pass examines in `repo`: queued, plus running and
    /// pending ones where a rule needs them, each once.
    async fn pass_runs(&self, repo: &str) -> Result<Vec<Run>, GithubError> {
        let st = &self.settings;
        let all_events = st.dedupe_same_sha
            || st.dead_merge_queue_runs
            || !st.closed_pr_workflows.is_empty()
            || !st.superseded_push_branches.is_empty();
        let event = (!all_events).then_some("pull_request");
        let mut runs = self.list_runs(repo, "queued", event).await?;
        if st.cancel_running || st.dedupe_same_sha {
            runs.extend(self.list_runs(repo, "in_progress", event).await?);
        } else if !st.superseded_unstarted_workflows.is_empty()
            && !st.superseded_push_branches.is_empty()
        {
            // A running delivery run is never cancelled, but it is the newer
            // run an unstarted one is superseded by: without it a queued run
            // whose only successor has already started is kept. Only matching
            // delivery push runs are added, so no other rule sees running runs
            // it would not have listed.
            runs.extend(
                self.list_runs(repo, "in_progress", event)
                    .await?
                    .into_iter()
                    .filter(|r| {
                        r.event == "push"
                            && r.head_branch
                                .as_ref()
                                .is_some_and(|b| st.superseded_push_branches.contains(b))
                            && listed(&st.superseded_unstarted_workflows, r)
                    }),
            );
        }
        if !st.superseded_push_branches.is_empty() {
            // A push run waiting for its concurrency group is `pending`, not
            // `queued`: without this listing the newest main tip is invisible
            // and a red holder is never superseded (2026-11-08 22:45Z: the
            // merged fix waited behind the red run it fixed).
            runs.extend(self.list_runs(repo, "pending", event).await?);
        }
        // A run that changed state between the listings appears in several.
        runs.sort_by_key(|r| r.id);
        runs.dedup_by_key(|r| r.id);
        Ok(runs)
    }

    /// Superseded push runs on `superseded_push_branches`. `pass` runs this
    /// for every repository before any pull-request cleanup, so a red main
    /// holder is never deferred behind the per-pass cap (2026-12-03: 50
    /// closed-PR cancels a pass deferred a red main run for six hours while
    /// every newer main push was replaced unstarted).
    async fn push_pass(
        &self,
        repo: &str,
        runs: &[Run],
        budget: &mut u32,
        report: &mut PassReport,
        stale: &mut BTreeSet<u64>,
    ) {
        let st = &self.settings;
        let mut push_workflows = st.superseded_push_workflows.clone();
        if !push_workflows.is_empty() {
            push_workflows.extend(st.superseded_unstarted_workflows.iter().cloned());
        }
        let awaiting_cancel = self.force_stuck_delivery_cancels(repo, runs, report).await;
        for (run, newer) in superseded_pushes(runs, &st.superseded_push_branches, &push_workflows) {
            // Cancelled in an earlier pass and not finished yet: the cancel
            // is not sent again.
            if awaiting_cancel.contains(&run.id) {
                continue;
            }
            let unstarted_only = listed(&st.superseded_unstarted_workflows, run);
            let light = if unstarted_only {
                self.light_jobs(run)
            } else {
                &[]
            };
            report.superseded_push += 1;
            stale.insert(run.id);
            if *budget == 0 {
                report.deferred += 1;
                report.deferred_push += 1;
                continue;
            }
            let jobs = match self.job_states(repo, run.id, &st.verdict_jobs, light).await {
                Ok(j) => j,
                Err(e) => {
                    tracing::warn!("janitor: {repo} run {}: {e}", run.id);
                    report.errors += 1;
                    continue;
                }
            };
            let Some((mut why, kind)) =
                push_action(run, newer, jobs, st.cancel_running, unstarted_only)
            else {
                report.started_push += 1;
                continue;
            };
            if kind == Kind::Running {
                match verdict_hold(jobs, st.verdict_wait_secs, now()) {
                    VerdictHold::Wait => {
                        report.awaiting_verdicts += 1;
                        continue;
                    }
                    VerdictHold::Expired => {
                        why.push_str(&format!(
                            " (verdict jobs unfinished {}s after the first failure)",
                            st.verdict_wait_secs
                        ));
                    }
                    VerdictHold::Done => {}
                }
            }
            let outcome = self
                .cancel_checked(repo, run, &why, self.settings.dry_run, unstarted_only)
                .await;
            if unstarted_only && matches!(outcome, Ok(Outcome::Cancelled)) {
                self.delivery_cancels
                    .lock()
                    .expect("delivery cancels lock")
                    .insert((repo.to_owned(), run.id), now());
            }
            tally(report, budget, repo, run.id, kind, outcome);
        }
    }

    /// Pull-request, merge-queue and duplicate runs in `repo`, with what is
    /// left of the per-pass cap. `stale` holds the runs `push_pass` already
    /// selected, so a duplicate rule never picks one of them.
    async fn pull_request_pass(
        &self,
        repo: &str,
        runs: &[Run],
        budget: &mut u32,
        report: &mut PassReport,
        stale: &mut BTreeSet<u64>,
    ) {
        let st = &self.settings;
        let mut heads: BTreeMap<u64, Option<String>> = BTreeMap::new();
        let mut branches = BranchPulls::default();
        for run in runs {
            let running = run.status == "in_progress";
            if run.event != "pull_request"
                || !(run.status == "queued" || running && st.cancel_running)
            {
                continue;
            }
            let why = match run.pull_requests.as_slice() {
                // No open pull request matches this same-repository run: its
                // pull request was closed or merged, or moved to another head.
                // A fork's run never names a pull request either; forks are
                // left alone.
                [] if self.same_repository(repo, run) => {
                    if run.run_attempt > 1
                        && let Some(branch) = run.head_branch.as_deref()
                        && let Some(pulls) =
                            self.branch_pulls(repo, branch, &mut branches, report).await
                        && post_close_rerun(repo, run, &pulls)
                    {
                        continue;
                    }
                    if self.closed_pr_workflow(run) {
                        report.considered += 1;
                        report.closed_pr += 1;
                        format!(
                            "for branch {}: no open pull request",
                            run.head_branch.as_deref().unwrap_or("?")
                        )
                    } else {
                        let Some(branch) = run.head_branch.as_deref() else {
                            continue;
                        };
                        let Some(pulls) =
                            self.branch_pulls(repo, branch, &mut branches, report).await
                        else {
                            continue;
                        };
                        report.considered += 1;
                        match branch_verdict(&run.head_sha, unix(&run.created_at), &pulls) {
                            BranchVerdict::Superseded { number, current } => {
                                report.superseded += 1;
                                format!(
                                    "for #{number}: head {} superseded by {current}",
                                    run.head_sha
                                )
                            }
                            BranchVerdict::Closed { number, closed_at } => {
                                report.closed_pr += 1;
                                format!(
                                    "for branch {branch}: #{number} closed {closed_at}, run created {}",
                                    run.created_at
                                )
                            }
                            BranchVerdict::Keep => continue,
                        }
                    }
                }
                [pr] => {
                    report.considered += 1;
                    let Some(current) = self.pr_head(repo, pr, &mut heads, report).await else {
                        continue;
                    };
                    if run.head_sha == current {
                        continue;
                    }
                    report.superseded += 1;
                    format!(
                        "for #{}: head {} superseded by {current}",
                        pr.number, run.head_sha
                    )
                }
                // With more than one pull request the answer is ambiguous.
                _ => continue,
            };
            stale.insert(run.id);
            if *budget == 0 {
                report.deferred += 1;
                continue;
            }
            let kind = if running { Kind::Running } else { Kind::Stale };
            let outcome = self
                .cancel_if_unchanged(repo, run, &why, self.settings.dry_run)
                .await;
            tally(report, budget, repo, run.id, kind, outcome);
        }
        if st.dead_merge_queue_runs {
            for (run, branch) in merge_queue_runs(runs, st.cancel_running) {
                if !self.same_repository(repo, run) {
                    continue;
                }
                match self.branch_exists(repo, branch).await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(e) => {
                        tracing::warn!("janitor: {repo} ref {branch}: {e}; run {} kept", run.id);
                        report.errors += 1;
                        continue;
                    }
                }
                report.dead_merge_group += 1;
                stale.insert(run.id);
                if *budget == 0 {
                    report.deferred += 1;
                    continue;
                }
                let why = format!("merge queue branch {branch} is gone");
                let kind = if run.status == "in_progress" {
                    Kind::Running
                } else {
                    Kind::Stale
                };
                let outcome = self
                    .cancel_if_unchanged(repo, run, &why, self.settings.dry_run)
                    .await;
                tally(report, budget, repo, run.id, kind, outcome);
            }
        }
        if st.dedupe_same_sha {
            for (run, kept) in surplus(runs, stale) {
                report.duplicates += 1;
                if run.status != "queued" {
                    continue;
                }
                if *budget == 0 {
                    report.deferred += 1;
                    continue;
                }
                // A waiting sibling can keep the workflow queued after jobs start.
                match self.has_started_job(repo, run.id, &[]).await {
                    Ok(false) => {}
                    Ok(true) => {
                        report.raced += 1;
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!("janitor: {repo} run {}: {e}", run.id);
                        report.errors += 1;
                        continue;
                    }
                }
                let why = format!(
                    "duplicate of run {kept} (workflow {}, head {})",
                    run.workflow_id, run.head_sha
                );
                let outcome = self
                    .cancel_if_unchanged(repo, run, &why, self.settings.dry_run)
                    .await;
                tally(report, budget, repo, run.id, Kind::Duplicate, outcome);
            }
        }
    }

    /// Whether `branch` exists in `repo`: `Ok(false)` only on a 404, so an
    /// unreadable ref keeps the run.
    async fn branch_exists(&self, repo: &str, branch: &str) -> Result<bool, GithubError> {
        let path = format!("/repos/{repo}/git/ref/heads/{branch}");
        match self.get_contents::<serde_json::Value>(&path).await {
            Ok(_) => Ok(true),
            Err(GithubError::Status { status: 404, .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Whether `run`'s head is in `repo` itself (not a fork).
    fn same_repository(&self, repo: &str, run: &Run) -> bool {
        run.head_repository
            .as_ref()
            .and_then(|r| r.full_name.as_deref())
            .is_some_and(|name| name.eq_ignore_ascii_case(repo))
    }

    /// Whether `run` is a run of a `closed_pr_workflows` entry.
    fn closed_pr_workflow(&self, run: &Run) -> bool {
        self.settings
            .closed_pr_workflows
            .iter()
            .any(|w| *w == run.path || *w == run.name)
    }

    /// The pull requests of `branch` in `repo`, newest first, read once per
    /// branch per pass. `None` after a refused or failed read, which is
    /// logged and counted once per pass: every run of the repository is then
    /// kept.
    async fn branch_pulls(
        &self,
        repo: &str,
        branch: &str,
        cache: &mut BranchPulls,
        report: &mut PassReport,
    ) -> Option<std::sync::Arc<[PullByHead]>> {
        if cache.unreadable {
            return None;
        }
        if let Some(pulls) = cache.by_branch.get(branch) {
            return Some(pulls.clone());
        }
        let owner = repo.split('/').next().unwrap_or_default();
        let path = format!(
            "/repos/{repo}/pulls?state=all&head={owner}:{branch}&sort=updated&direction=desc&per_page=10"
        );
        match self.get_contents::<Vec<PullByHead>>(&path).await {
            Ok(pulls) => {
                let pulls: std::sync::Arc<[PullByHead]> = pulls.into();
                cache.by_branch.insert(branch.to_owned(), pulls.clone());
                Some(pulls)
            }
            Err(e) => {
                tracing::warn!(
                    "janitor: {repo} pulls for {branch}: {e}; runs of closed pull requests are kept this pass (set supersede_janitor.compare_auth to an App with pull_requests: read, or list the workflow in closed_pr_workflows)"
                );
                report.errors += 1;
                cache.unreadable = true;
                None
            }
        }
    }

    /// The pull request's current head: the run's own entry when GitHub filled
    /// it, else the pulls API (cached per pass; `None` after a logged error).
    async fn pr_head(
        &self,
        repo: &str,
        pr: &PullRef,
        heads: &mut BTreeMap<u64, Option<String>>,
        report: &mut PassReport,
    ) -> Option<String> {
        if let Some(head) = &pr.head {
            return Some(head.sha.clone());
        }
        if let Some(cached) = heads.get(&pr.number) {
            return cached.clone();
        }
        let fetched = match self
            .get_contents::<Pull>(&format!("/repos/{repo}/pulls/{}", pr.number))
            .await
        {
            Ok(p) => Some(p.head.sha),
            Err(e) => {
                tracing::warn!("janitor: {repo}#{}: {e}", pr.number);
                report.errors += 1;
                None
            }
        };
        heads.insert(pr.number, fetched.clone());
        fetched
    }

    /// Cancel `run` unless a fresh read shows its status or head changed.
    /// Whether any job of `run` started (running or concluded). A run reads
    /// `queued` while one job waits for a runner, even when others have
    /// started or finished.
    async fn has_started_job(
        &self,
        repo: &str,
        run: u64,
        light: &[String],
    ) -> Result<bool, GithubError> {
        Ok(self.job_states(repo, run, &[], light).await?.started)
    }

    /// The `superseded_unstarted_light_jobs` of `run`'s workflow: jobs that
    /// do not count as the run having started. Empty when none are listed.
    fn light_jobs(&self, run: &Run) -> &[String] {
        self.settings
            .superseded_unstarted_light_jobs
            .iter()
            .find(|(workflow, _)| **workflow == run.path || **workflow == run.name)
            .map(|(_, jobs)| jobs.as_slice())
            .unwrap_or_default()
    }

    /// Force-cancel delivery runs this janitor cancelled at least
    /// `superseded_unstarted_force_cancel_after_mins` ago that `runs` (this
    /// pass's listing) still holds, and forget those that finished. A run
    /// with a counted job started since the cancel is left alone: that job
    /// is the run's own end-of-run work. Returns the runs still waiting on
    /// their cancel.
    async fn force_stuck_delivery_cancels(
        &self,
        repo: &str,
        runs: &[Run],
        report: &mut PassReport,
    ) -> BTreeSet<u64> {
        let requested: Vec<(u64, i64)> = {
            let mut cancels = self.delivery_cancels.lock().expect("delivery cancels lock");
            cancels.retain(|(r, id), _| r != repo || runs.iter().any(|run| run.id == *id));
            cancels
                .iter()
                .filter(|((r, _), _)| r == repo)
                .map(|((_, id), at)| (*id, *at))
                .collect()
        };
        let mut waiting = BTreeSet::new();
        for (id, at) in requested {
            waiting.insert(id);
            let Some(mins) = self.settings.superseded_unstarted_force_cancel_after_mins else {
                continue;
            };
            let now = now();
            if now - at < i64::try_from(mins.saturating_mul(60)).unwrap_or(i64::MAX) {
                continue;
            }
            let Some(run) = runs.iter().find(|run| run.id == id) else {
                continue;
            };
            let forced = match self.has_started_job(repo, id, self.light_jobs(run)).await {
                Ok(true) => continue,
                Ok(false) => self.force_cancel(repo, id, self.settings.dry_run).await,
                Err(e) => Err(e),
            };
            match forced {
                Ok(true) => {
                    tracing::info!(
                        "janitor: force-cancelled {repo} run {id}: cancel requested {}s ago did not finish it (delivery run, no job started)",
                        now - at
                    );
                    report.force_cancelled += 1;
                    self.delivery_cancels
                        .lock()
                        .expect("delivery cancels lock")
                        .remove(&(repo.to_owned(), id));
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!("janitor: {repo} run {id}: {e}");
                    report.errors += 1;
                }
            }
        }
        waiting
    }

    /// Whether any latest-attempt job of `run` is running, whether any
    /// concluded `failure`, and whether a `verdict_jobs` job is unfinished.
    /// Jobs named in `light` do not count as started.
    async fn job_states(
        &self,
        repo: &str,
        run: u64,
        verdict_jobs: &[String],
        light: &[String],
    ) -> Result<JobStates, GithubError> {
        #[derive(Deserialize)]
        struct Jobs {
            jobs: Vec<Job>,
        }
        #[derive(Deserialize)]
        struct Job {
            #[serde(default)]
            name: String,
            status: String,
            #[serde(default)]
            conclusion: Option<String>,
            #[serde(default)]
            completed_at: Option<String>,
        }
        let mut out = JobStates::default();
        let mut seen = vec![false; verdict_jobs.len()];
        for page in 1..=MAX_PAGES {
            let jobs: Jobs = self
                .get(&format!(
                    "/repos/{repo}/actions/runs/{run}/jobs?filter=latest&per_page=100&page={page}"
                ))
                .await?;
            // A job that is running or has concluded means the run holds its
            // concurrency group: on a starved fleet the first job finishes
            // and every other job waits for a runner, with GitHub still
            // reporting the run as `queued` and no job `in_progress`.
            out.listed |= !jobs.jobs.is_empty();
            for job in &jobs.jobs {
                if !is_verdict_job(&job.name, light) {
                    out.include(&job.status, job.conclusion.as_deref());
                }
                out.include_verdict(
                    &job.name,
                    &job.status,
                    job.conclusion.as_deref(),
                    job.completed_at.as_deref().and_then(unix),
                    verdict_jobs,
                );
                mark_seen(&job.name, verdict_jobs, &mut seen);
            }
            if jobs.jobs.len() < 100 {
                break;
            }
        }
        out.require_seen(&seen);
        Ok(out)
    }

    async fn cancel_if_unchanged(
        &self,
        repo: &str,
        run: &Run,
        why: &str,
        dry_run: bool,
    ) -> Result<Outcome, GithubError> {
        self.cancel_checked(repo, run, why, dry_run, false).await
    }

    /// [`Self::cancel_if_unchanged`]; with `unstarted_only` (a delivery run)
    /// the run's jobs are read once more after the run itself, and a job that
    /// started since the first read keeps the run (`Raced`). A run can stay
    /// `queued` while a job starts, so the run fields alone miss it. The
    /// cancel request is still a separate call: this narrows the window to
    /// the time between this read and GitHub processing the cancel.
    async fn cancel_checked(
        &self,
        repo: &str,
        run: &Run,
        why: &str,
        dry_run: bool,
        unstarted_only: bool,
    ) -> Result<Outcome, GithubError> {
        let fresh: Run = self
            .get(&format!("/repos/{repo}/actions/runs/{}", run.id))
            .await?;
        if fresh.status != run.status
            || fresh.head_sha != run.head_sha
            || fresh.pull_requests.len() != run.pull_requests.len()
            || fresh.run_attempt != run.run_attempt
            || fresh.run_started_at != run.run_started_at
        {
            return Ok(Outcome::Raced);
        }
        if unstarted_only
            && self
                .has_started_job(repo, run.id, self.light_jobs(run))
                .await?
        {
            return Ok(Outcome::Raced);
        }
        let state = &run.status;
        if dry_run {
            tracing::info!(
                "janitor (dry-run): would cancel {state} {repo} run {} {why}",
                run.id
            );
            return Ok(Outcome::DryRun);
        }
        if self.cancel(repo, run.id).await? {
            tracing::info!("janitor: cancelled {state} {repo} run {} {why}", run.id);
            Ok(Outcome::Cancelled)
        } else {
            tracing::debug!("janitor: {repo} run {} answered 409 to cancel", run.id);
            Ok(Outcome::Uncancellable)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Stale,
    Running,
    Duplicate,
    Promotion,
}

fn tally(
    report: &mut PassReport,
    budget: &mut u32,
    repo: &str,
    run: u64,
    kind: Kind,
    outcome: Result<Outcome, GithubError>,
) {
    match outcome {
        Ok(Outcome::Cancelled) => {
            *budget -= 1;
            match kind {
                Kind::Stale => report.cancelled += 1,
                Kind::Running => report.cancelled_running += 1,
                Kind::Duplicate => report.dedup_cancelled += 1,
                Kind::Promotion => report.promotion_cancelled += 1,
            }
        }
        Ok(Outcome::DryRun) => {
            *budget -= 1;
            report.would_cancel += 1;
        }
        Ok(Outcome::Raced) => report.raced += 1,
        Ok(Outcome::Uncancellable) => report.uncancellable += 1,
        Err(e) => {
            tracing::warn!("janitor: {repo} run {run}: {e}");
            report.errors += 1;
        }
    }
}

/// Prefix of the branches GitHub's merge queue creates for each entry.
const MERGE_QUEUE_PREFIX: &str = "gh-readonly-queue/";

/// `merge_group` runs on a merge-queue branch that may be cancelled once that
/// branch is gone: queued ones, and running ones with `cancel_running`.
fn merge_queue_runs(runs: &[Run], cancel_running: bool) -> Vec<(&Run, &str)> {
    runs.iter()
        .filter(|r| r.event == "merge_group")
        .filter(|r| r.status == "queued" || (cancel_running && r.status == "in_progress"))
        .filter_map(|r| {
            let branch = r.head_branch.as_deref()?;
            branch
                .starts_with(MERGE_QUEUE_PREFIX)
                .then_some((r, branch))
        })
        .collect()
}

/// Runs to drop from each group of queued or running runs sharing workflow,
/// head commit, event and pull requests, each with the id of the run kept: the
/// lowest-id running run, else the lowest-id queued run. Dispatch payloads
/// are not represented by the head commit, so dispatch events and merge groups
/// are never grouped. `skip` ids are left out.
fn surplus<'a>(runs: &'a [Run], skip: &BTreeSet<u64>) -> Vec<(&'a Run, u64)> {
    type Key<'a> = (u64, &'a str, &'a str, Vec<u64>);
    let mut groups: BTreeMap<Key<'a>, Vec<&'a Run>> = BTreeMap::new();
    for run in runs {
        if skip.contains(&run.id)
            || matches!(
                run.event.as_str(),
                "workflow_dispatch" | "repository_dispatch" | "merge_group"
            )
            || !matches!(run.status.as_str(), "queued" | "in_progress")
        {
            continue;
        }
        let mut prs: Vec<u64> = run.pull_requests.iter().map(|p| p.number).collect();
        prs.sort_unstable();
        groups
            .entry((run.workflow_id, &run.head_sha, &run.event, prs))
            .or_default()
            .push(run);
    }
    let mut out = Vec::new();
    for mut group in groups.into_values() {
        group.sort_by_key(|r| (r.status != "in_progress", r.id));
        let kept = group[0].id;
        out.extend(group.into_iter().skip(1).map(|r| (r, kept)));
    }
    out
}

enum Outcome {
    Cancelled,
    DryRun,
    Raced,
    Uncancellable,
}

/// Pull requests read per branch during one pass of one repository.
#[derive(Default)]
struct BranchPulls {
    by_branch: BTreeMap<String, std::sync::Arc<[PullByHead]>>,
    /// The pulls API refused or failed once this pass: read no more.
    unreadable: bool,
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// What a run's latest-attempt jobs are doing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct JobStates {
    /// A job is running or concluded without an explicit skip: the run holds its concurrency
    /// group even while GitHub reports it `queued` (every remaining job is
    /// waiting for a runner).
    started: bool,
    // Preserve failure handling; cancellation and timeout require an explicit completion.
    nonpassing: bool,
    /// A `verdict_jobs` job has not completed: it may still attest closure
    /// verdicts for the units it tests, whatever other jobs concluded.
    verdict_pending: bool,
    /// When the earliest job that cannot pass completed (unix seconds).
    first_nonpassing_at: Option<i64>,
    /// The run lists any job: it got past its workflow concurrency group. A
    /// run waiting on that group lists none, while a holder whose jobs wait on
    /// job-level groups reads `pending` too.
    listed: bool,
}

impl JobStates {
    fn include(&mut self, status: &str, conclusion: Option<&str>) {
        // Explicit skips never acquired a runner. Keep unknown completions
        // conservative so they still protect work that may have started.
        self.started |=
            status == "in_progress" || (status == "completed" && conclusion != Some("skipped"));
        self.nonpassing |= conclusion == Some("failure")
            || (status == "completed" && matches!(conclusion, Some("cancelled" | "timed_out")));
    }

    /// Track `verdict_jobs` progress and the first failure's time for one job.
    fn include_verdict(
        &mut self,
        name: &str,
        status: &str,
        conclusion: Option<&str>,
        completed_at: Option<i64>,
        verdict_jobs: &[String],
    ) {
        if status != "completed" && is_verdict_job(name, verdict_jobs) {
            self.verdict_pending = true;
        }
        let failed = conclusion == Some("failure")
            || (status == "completed" && matches!(conclusion, Some("cancelled" | "timed_out")));
        if failed && let Some(at) = completed_at {
            self.first_nonpassing_at = Some(self.first_nonpassing_at.map_or(at, |t| t.min(at)));
        }
    }
}

/// Mark every `verdict_jobs` entry that job `name` matches.
fn mark_seen(name: &str, verdict_jobs: &[String], seen: &mut [bool]) {
    for (entry, hit) in verdict_jobs.iter().zip(seen.iter_mut()) {
        *hit |= is_verdict_job(name, std::slice::from_ref(entry));
    }
}

impl JobStates {
    /// A `verdict_jobs` entry with no job in the listing is still pending:
    /// GitHub lists a job only once its `needs` have finished, so an
    /// attester waiting on an unlisted prerequisite (platform-ui behind
    /// platform-ui-quality) is absent, not done. It appears, run or skipped,
    /// once its prerequisites finish; the cap bounds the wait otherwise.
    fn require_seen(&mut self, seen: &[bool]) {
        if seen.iter().any(|hit| !hit) {
            self.verdict_pending = true;
        }
    }
}

/// Whether job `name` is one of `verdict_jobs`: the exact name, or the name
/// followed by a parenthesized matrix or display suffix
/// (`full-rust-test-shard` matches `full-rust-test-shard (platform-api)`).
fn is_verdict_job(name: &str, verdict_jobs: &[String]) -> bool {
    verdict_jobs.iter().any(|v| {
        name == v
            || name
                .strip_prefix(v.as_str())
                .is_some_and(|rest| rest.starts_with(" ("))
    })
}

/// What to do with a red superseded push run that `superseded_push_action`
/// would cancel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VerdictHold {
    /// No verdict job is unfinished: cancel now.
    Done,
    /// A verdict job is unfinished and the cap has not passed: keep the run,
    /// so the job can attest closure verdicts the next main run then skips.
    Wait,
    /// A verdict job is unfinished but `verdict_wait_secs` have passed since
    /// the first failure (or that time is unknown): cancel anyway, so a red
    /// run on a starved fleet cannot hold the main group for hours.
    Expired,
}

fn verdict_hold(jobs: JobStates, wait_secs: u64, now: i64) -> VerdictHold {
    if !jobs.verdict_pending {
        return VerdictHold::Done;
    }
    let wait = i64::try_from(wait_secs).unwrap_or(i64::MAX);
    match jobs.first_nonpassing_at {
        Some(at) if now.saturating_sub(at) < wait => VerdictHold::Wait,
        _ => VerdictHold::Expired,
    }
}

/// Whether to cancel a superseded push run, why, and how to count it: a run
/// with no job started yet goes; a started one only with `cancel_running` and
/// once a job cannot pass (failure, or a completed cancellation or timeout).
/// A started run whose verdict may still pass is the batch verdict for every
/// push since the previous one and is never cancelled here.
///
/// An unstarted run that holds its concurrency group (`queued`) is never
/// cancelled for a newer run that waits on that group (`pending`): GitHub
/// already keeps only the newest tip pending, and cancelling the holder only
/// hands the group to a run that is just as unstarted. On a starved fleet
/// every holder waited minutes for a runner, so each pass cancelled it and
/// main had no verdict from 2026-12-02T18:58Z for over 34 hours (run
/// 47269718659: cancelled queued, superseded by pending run 47270018339).
/// A red holder still goes once a job of it cannot pass.
///
/// A holder whose jobs wait on job-level concurrency groups reads `pending`
/// like a run waiting on the workflow group, so a run that lists any job is a
/// holder whatever its status (2026-12-04: Publish Images run 47284768717,
/// `changes` done and its publish jobs queued, was cancelled as "pending" for
/// the newer tip, and with it the tool-executor publish of an outage fix).
fn superseded_push_action(
    run: &Run,
    newer: &Run,
    jobs: JobStates,
    cancel_running: bool,
) -> Option<(String, Kind)> {
    let branch = run.head_branch.as_deref().unwrap_or("?");
    let started = run.status == "in_progress" || jobs.started;
    let holds_group = run.status != "pending" || jobs.listed;
    let holder_of_pending_tip = holds_group && newer.status == "pending";
    let newer = newer.id;
    match (started, jobs.nonpassing && cancel_running) {
        (false, _) if holder_of_pending_tip => None,
        (false, _) => Some((
            format!("on {branch}: superseded by run {newer}"),
            Kind::Stale,
        )),
        (true, true) => Some((
            format!("on {branch}: superseded by run {newer} and has a job that cannot pass"),
            Kind::Running,
        )),
        (true, false) => None,
    }
}

/// [`superseded_push_action`], except that a run of a delivery workflow
/// (`unstarted_only`) goes only while none of its jobs has started, and then
/// the reason says so.
fn push_action(
    run: &Run,
    newer: &Run,
    jobs: JobStates,
    cancel_running: bool,
    unstarted_only: bool,
) -> Option<(String, Kind)> {
    if !unstarted_only {
        return superseded_push_action(run, newer, jobs, cancel_running);
    }
    superseded_push_action(run, newer, jobs, false)
        .filter(|(_, kind)| *kind == Kind::Stale)
        .map(|(why, kind)| (format!("{why} (delivery run, no job started)"), kind))
}

/// Whether `run`'s workflow is in `workflows`, by file path or name.
fn listed(workflows: &[String], run: &Run) -> bool {
    workflows.iter().any(|w| *w == run.path || *w == run.name)
}

/// Queued, running and pending `push` runs on `branches` (of `workflows`,
/// by path or name, when that list is not empty), each with the
/// newest such run of the same workflow on the same branch, when that newer
/// run is on another commit. A run waiting for its concurrency group is
/// `pending`; it is the newest tip the holder is compared against.
fn superseded_pushes<'a>(
    runs: &'a [Run],
    branches: &[String],
    workflows: &[String],
) -> Vec<(&'a Run, &'a Run)> {
    let mut newest: BTreeMap<(u64, &str), &Run> = BTreeMap::new();
    let on_branch = |r: &&'a Run| {
        matches!(r.status.as_str(), "queued" | "in_progress" | "pending")
            && supersedable_push(r, branches, workflows)
    };
    for run in runs.iter().filter(on_branch) {
        let key = (
            run.workflow_id,
            run.head_branch.as_deref().unwrap_or_default(),
        );
        let e = newest.entry(key).or_insert(run);
        if run.id > e.id {
            *e = run;
        }
    }
    runs.iter()
        .filter(on_branch)
        .filter_map(|r| {
            let n = newest[&(r.workflow_id, r.head_branch.as_deref().unwrap_or_default())];
            supersedes(n, r).then_some((r, n))
        })
        .collect()
}

/// A `push` run on `branches` (of `workflows`, by path or name, when that
/// list is not empty), whatever its status: the runs a newer run of the
/// same workflow and branch makes pointless.
fn supersedable_push(run: &Run, branches: &[String], workflows: &[String]) -> bool {
    run.event == "push"
        && run
            .head_branch
            .as_ref()
            .is_some_and(|b| branches.contains(b))
        && (workflows.is_empty() || workflows.iter().any(|w| *w == run.path || *w == run.name))
}

/// `newer` is a later run of `run`'s workflow and branch on another commit.
fn supersedes(newer: &Run, run: &Run) -> bool {
    newer.workflow_id == run.workflow_id
        && newer.head_branch == run.head_branch
        && newer.id > run.id
        && newer.head_sha != run.head_sha
}

/// For the requeuer: when `run` (any status) is a push run that
/// `superseded_push_branches` and `superseded_push_workflows` cover, the
/// path listing its workflow's runs and the branch to list them for; `None`
/// when no rule covers it.
pub(crate) fn supersedable_push_listing(
    repo: &str,
    run: &Run,
    branches: &[String],
    workflows: &[String],
) -> Option<(String, String)> {
    supersedable_push(run, branches, workflows).then(|| {
        (
            format!("/repos/{repo}/actions/workflows/{}/runs", run.workflow_id),
            run.head_branch.clone().unwrap_or_default(),
        )
    })
}

/// For the requeuer: the id of a run in `listed` that supersedes `run`.
pub(crate) fn superseding_run(run: &Run, listed: &[Run]) -> Option<u64> {
    listed
        .iter()
        .filter(|n| supersedes(n, run))
        .map(|n| n.id)
        .max()
}

impl Run {
    pub(crate) fn status(&self) -> &str {
        &self.status
    }
}

pub(crate) async fn status_error(
    rate_limit: &RateLimit,
    method: &'static str,
    path: &str,
    status: u16,
    resp: reqwest::Response,
) -> GithubError {
    // GitHub pretty-prints JSON errors over several lines; the journal shows
    // one line per record, so collapse the body to keep the message readable
    // in `journalctl | grep`.
    let body = resp
        .text()
        .await
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    rate_limit.error(method, path, status, &body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(id: u64, wf: u64, status: &str, event: &str, sha: &str, prs: &[u64]) -> Run {
        Run {
            id,
            workflow_id: wf,
            name: String::new(),
            path: String::new(),
            status: status.into(),
            event: event.into(),
            head_sha: sha.into(),
            head_branch: Some("main".into()),
            head_repository: None,
            pull_requests: prs
                .iter()
                .map(|&number| PullRef { number, head: None })
                .collect(),
            display_title: String::new(),
            created_at: String::new(),
            run_attempt: 0,
            run_started_at: None,
        }
    }

    /// A newer main run that holds no group yet is still `queued` (no
    /// concurrency group, or a different one).
    fn tip(id: u64) -> Run {
        run(id, 1, "queued", "push", "tip", &[])
    }

    /// The main Platform CI holder (run 47269718659, 2026-12-04) waited for
    /// a runner with no job started; the janitor cancelled it for the newest
    /// tip pending on its group, every pass, so main never reached a verdict.
    #[test]
    fn an_unstarted_main_holder_is_never_cancelled_for_the_pending_tip() {
        let ci = ".github/workflows/platform-ci.yml";
        let mut holder = run(1, 1, "queued", "push", "old", &[]);
        holder.path = ci.into();
        let mut pending = run(2, 1, "pending", "push", "new", &[]);
        pending.path = ci.into();
        let runs = [holder, pending];
        let candidates = superseded_pushes(&runs, &["main".into()], &[ci.into()]);
        let [(holder, newer)] = candidates.as_slice() else {
            panic!("the holder is superseded by the pending tip: {candidates:?}");
        };
        // No job started, or only skipped ones: still kept, with or without
        // cancel_running, as a verdict run or as a delivery run.
        let mut skipped = JobStates::default();
        skipped.include("completed", Some("skipped"));
        skipped.include("queued", None);
        for jobs in [JobStates::default(), skipped] {
            for cancel_running in [false, true] {
                assert_eq!(
                    superseded_push_action(holder, newer, jobs, cancel_running),
                    None
                );
                for unstarted_only in [false, true] {
                    assert_eq!(
                        push_action(holder, newer, jobs, cancel_running, unstarted_only),
                        None
                    );
                }
            }
        }
        // Started and green: kept, as before.
        let busy = JobStates {
            started: true,
            ..JobStates::default()
        };
        assert_eq!(superseded_push_action(holder, newer, busy, true), None);
        // A red holder still yields to the pending tip.
        let red = JobStates {
            started: true,
            nonpassing: true,
            ..JobStates::default()
        };
        assert_eq!(
            superseded_push_action(holder, newer, red, true).map(|(_, k)| k),
            Some(Kind::Running)
        );
        // A holder whose jobs wait on job-level groups reads `pending` too:
        // listing a job keeps it, as a verdict run or as a delivery run.
        let mut publishing = run(1, 1, "pending", "push", "old", &[]);
        publishing.path = ci.into();
        let selected = JobStates {
            listed: true,
            ..JobStates::default()
        };
        for unstarted_only in [false, true] {
            assert_eq!(
                push_action(&publishing, newer, selected, true, unstarted_only),
                None
            );
        }
        // An older pending run is no holder: GitHub replaces it anyway.
        let older_pending = run(0, 1, "pending", "push", "older", &[]);
        assert_eq!(
            superseded_push_action(&older_pending, newer, JobStates::default(), true)
                .map(|(_, k)| k),
            Some(Kind::Stale)
        );
    }

    fn picked(runs: &[Run]) -> Vec<(u64, u64)> {
        let mut v: Vec<_> = surplus(runs, &BTreeSet::new())
            .into_iter()
            .map(|(r, k)| (r.id, k))
            .collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn only_older_queued_pushes_on_listed_branches_are_superseded() {
        let runs = [
            run(1, 1, "queued", "push", "a", &[]),
            run(2, 1, "in_progress", "push", "b", &[]),
            // The newest tip waits for the concurrency group: `pending`.
            run(3, 1, "pending", "push", "c", &[]),
            run(4, 2, "queued", "push", "c", &[]),
            run(5, 2, "queued", "push", "c", &[]),
            run(6, 3, "queued", "pull_request", "a", &[9]),
            run(7, 3, "queued", "pull_request", "b", &[9]),
        ];
        let mut got: Vec<_> = superseded_pushes(&runs, &["main".into()], &[])
            .into_iter()
            .map(|(r, n)| (r.id, n.id))
            .collect();
        got.sort_unstable();
        // Run 2 is running (superseded_push_action decides); run 4 shares run
        // 5's commit.
        assert_eq!(got, [(1, 3), (2, 3)]);
        assert!(superseded_pushes(&runs, &["release".into()], &[]).is_empty());
    }

    /// With `superseded_push_workflows` set, only those workflows' push runs
    /// are superseded (by path or by name); a delivery workflow outside the
    /// list is never touched, however many newer runs it has.
    #[test]
    fn only_listed_workflows_push_runs_are_superseded() {
        let mut ci_old = run(1, 1, "queued", "push", "a", &[]);
        ci_old.path = ".github/workflows/platform-ci.yml".into();
        let mut ci_new = run(2, 1, "pending", "push", "b", &[]);
        ci_new.path = ".github/workflows/platform-ci.yml".into();
        let mut publish_old = run(3, 2, "in_progress", "push", "a", &[]);
        publish_old.path = ".github/workflows/publish.yml".into();
        publish_old.name = "Publish Images".into();
        let mut publish_new = run(4, 2, "queued", "push", "b", &[]);
        publish_new.path = ".github/workflows/publish.yml".into();
        publish_new.name = "Publish Images".into();
        let runs = [ci_old, ci_new, publish_old, publish_new];
        let ids = |workflows: &[String]| -> Vec<u64> {
            let mut v: Vec<u64> = superseded_pushes(&runs, &["main".into()], workflows)
                .into_iter()
                .map(|(r, _)| r.id)
                .collect();
            v.sort_unstable();
            v
        };
        assert_eq!(ids(&[]), [1, 3], "no list: every workflow, as before");
        assert_eq!(ids(&[".github/workflows/platform-ci.yml".into()]), [1]);
        assert_eq!(ids(&["Publish Images".into()]), [3], "names match too");
        assert!(ids(&["other.yml".into()]).is_empty());
    }

    #[test]
    fn a_started_superseded_push_run_is_cancelled_only_once_it_cannot_pass() {
        let queued = run(1, 1, "queued", "push", "a", &[]);
        let running = run(2, 1, "in_progress", "push", "b", &[]);
        let idle = JobStates::default();
        let busy = JobStates {
            started: true,
            nonpassing: false,
            ..JobStates::default()
        };
        let red = JobStates {
            started: true,
            nonpassing: true,
            ..JobStates::default()
        };
        // Not started: superseded is enough.
        assert_eq!(
            superseded_push_action(&queued, &tip(3), idle, false).map(|(_, k)| k),
            Some(Kind::Stale)
        );
        // A queued run whose first job started, or finished while every
        // other job waits for a runner, is started: it holds the group.
        assert_eq!(superseded_push_action(&queued, &tip(3), busy, true), None);
        assert_eq!(superseded_push_action(&queued, &tip(3), busy, false), None);
        // Started and still green: its verdict may still pass; keep it.
        assert_eq!(superseded_push_action(&running, &tip(3), busy, true), None);
        // Started and red: cancel, counted as running, with the reason.
        let (why, kind) = superseded_push_action(&running, &tip(3), red, true).unwrap();
        assert_eq!(kind, Kind::Running);
        assert!(
            why.ends_with("superseded by run 3 and has a job that cannot pass"),
            "{why}"
        );
        // Without cancel_running a started run is never cancelled.
        assert_eq!(superseded_push_action(&running, &tip(3), red, false), None);
    }

    #[test]
    fn a_delivery_run_is_superseded_only_before_any_job_starts() {
        // 2026-11-27: 192 queued "Publish Images" runs on main, one per
        // commit; each newer one selects every image missing from the
        // registry, so an unstarted older one does nothing the newest won't.
        let queued = run(1, 7, "queued", "push", "a", &[]);
        let running = run(2, 7, "in_progress", "push", "b", &[]);
        let idle = JobStates::default();
        let red = JobStates {
            started: true,
            nonpassing: true,
            ..JobStates::default()
        };
        let (why, kind) = push_action(&queued, &tip(3), idle, true, true).unwrap();
        assert_eq!(kind, Kind::Stale);
        assert!(why.ends_with("(delivery run, no job started)"), "{why}");
        // Started, even red and with cancel_running: never cancelled mid-flight.
        assert_eq!(push_action(&running, &tip(3), red, true, true), None);
        assert_eq!(
            push_action(&queued, &tip(3), red, true, true),
            None,
            "a started job"
        );
        // Non-delivery workflows keep the batch-verdict rule.
        assert_eq!(
            push_action(&running, &tip(3), red, true, false).map(|(_, k)| k),
            Some(Kind::Running)
        );
    }

    #[test]
    fn verdict_jobs_match_by_name_or_parenthesized_suffix() {
        let v = [
            "full-rust-test-shard".to_string(),
            "platform-ui".to_string(),
        ];
        assert!(is_verdict_job("full-rust-test-shard (platform-api)", &v));
        assert!(is_verdict_job(
            "full-rust-test-shard (platform-api parity)",
            &v
        ));
        assert!(is_verdict_job("platform-ui", &v));
        // Another job sharing a prefix is not a verdict job.
        assert!(!is_verdict_job("platform-ui-e2e (1/6)", &v));
        assert!(!is_verdict_job("platform-ui-quality (1/3)", &v));
        assert!(!is_verdict_job("full-rust-test-workspace", &v));
        assert!(!is_verdict_job("platform-ui", &[]));
    }

    #[test]
    fn a_red_run_is_kept_until_its_verdict_jobs_finish_within_the_cap() {
        // 2026-11-20 run 44655765005: `ci-contract-checks (corpus)` failed at
        // 02:19Z and the run was cancelled at 02:21Z with every
        // `full-rust-test-shard` job still unfinished, so no closure verdict
        // was attested and the next main run had to test those units again.
        let v = ["full-rust-test-shard".to_string()];
        let failed_at = 1_000_000;
        let mut jobs = JobStates::default();
        for (name, status, conclusion, at) in [
            (
                "ci-contract-checks (corpus)",
                "completed",
                Some("failure"),
                Some(failed_at),
            ),
            (
                "workspace-maestro",
                "completed",
                Some("failure"),
                Some(failed_at + 60),
            ),
            (
                "full-rust-test-shard (platform-api)",
                "in_progress",
                None,
                None,
            ),
            (
                "full-rust-test-shard (workspace-rest)",
                "queued",
                None,
                None,
            ),
        ] {
            jobs.include(status, conclusion);
            jobs.include_verdict(name, status, conclusion, at, &v);
        }
        assert!(jobs.nonpassing && jobs.verdict_pending);
        assert_eq!(jobs.first_nonpassing_at, Some(failed_at));
        assert_eq!(verdict_hold(jobs, 3600, failed_at + 120), VerdictHold::Wait);
        assert_eq!(
            verdict_hold(jobs, 3600, failed_at + 3599),
            VerdictHold::Wait
        );
        // The cap counts from the first failure, not the latest.
        assert_eq!(
            verdict_hold(jobs, 3600, failed_at + 3600),
            VerdictHold::Expired
        );
        // Without verdict jobs configured, a red run goes at once, as before.
        let mut plain = JobStates::default();
        plain.include("completed", Some("failure"));
        plain.include_verdict("x", "completed", Some("failure"), Some(failed_at), &[]);
        plain.include("in_progress", None);
        plain.include_verdict("full-rust-test-shard (a)", "in_progress", None, None, &[]);
        assert_eq!(verdict_hold(plain, 3600, failed_at), VerdictHold::Done);
    }

    #[test]
    fn a_red_run_whose_verdict_jobs_finished_is_cancelled_at_once() {
        let v = ["full-rust-test-shard".to_string()];
        let mut jobs = JobStates::default();
        for (name, status, conclusion) in [
            ("ci-contract-checks (corpus)", "completed", Some("failure")),
            (
                "full-rust-test-shard (platform-api)",
                "completed",
                Some("success"),
            ),
            (
                "full-rust-test-shard (workspace-rest)",
                "completed",
                Some("failure"),
            ),
            (
                "full-rust-test-shard (platform-api parity)",
                "completed",
                Some("skipped"),
            ),
            ("platform-ui-e2e (1/6)", "in_progress", None),
        ] {
            jobs.include(status, conclusion);
            jobs.include_verdict(name, status, conclusion, Some(10), &v);
        }
        assert!(!jobs.verdict_pending, "non-verdict jobs never hold the run");
        assert_eq!(verdict_hold(jobs, 3600, 20), VerdictHold::Done);
    }

    #[test]
    fn an_attester_not_yet_listed_still_holds_a_red_run() {
        // GitHub lists platform-ui only once platform-ui-quality finishes, so
        // while it waits it is absent from the jobs response, not finished.
        let v = [
            "full-rust-test-shard".to_string(),
            "platform-ui".to_string(),
            "full-rust-test-shard (platform-api parity)".to_string(),
        ];
        let listed = [
            ("ci-contract-checks (corpus)", "completed", Some("failure")),
            (
                "full-rust-test-shard (platform-api)",
                "completed",
                Some("success"),
            ),
            ("platform-ui-quality (1/3)", "in_progress", None),
        ];
        let mut jobs = JobStates::default();
        let mut seen = vec![false; v.len()];
        for (name, status, conclusion) in listed {
            jobs.include(status, conclusion);
            jobs.include_verdict(name, status, conclusion, Some(10), &v);
            mark_seen(name, &v, &mut seen);
        }
        jobs.require_seen(&seen);
        assert_eq!(seen, [true, false, false]);
        assert_eq!(verdict_hold(jobs, 3600, 20), VerdictHold::Wait);

        // Once both appear finished (run or skipped), the run may go.
        for (name, status, conclusion) in [
            ("platform-ui", "completed", Some("skipped")),
            (
                "full-rust-test-shard (platform-api parity)",
                "completed",
                Some("success"),
            ),
        ] {
            jobs = JobStates {
                verdict_pending: false,
                ..jobs
            };
            mark_seen(name, &v, &mut seen);
            jobs.include_verdict(name, status, conclusion, Some(10), &v);
        }
        jobs.require_seen(&seen);
        assert_eq!(verdict_hold(jobs, 3600, 20), VerdictHold::Done);
    }

    #[test]
    fn an_unknown_failure_time_never_holds_a_red_run() {
        let v = ["full-rust-test-shard".to_string()];
        let mut jobs = JobStates::default();
        jobs.include_verdict("lint", "completed", Some("failure"), None, &v);
        jobs.include_verdict("full-rust-test-shard (a)", "queued", None, None, &v);
        assert_eq!(verdict_hold(jobs, 3600, 0), VerdictHold::Expired);
    }

    #[test]
    fn skipped_jobs_do_not_pin_a_superseded_queued_push() {
        let queued = run(1, 1, "queued", "push", "a", &[]);
        let mut jobs = JobStates::default();
        jobs.include("completed", Some("skipped"));
        jobs.include("queued", None);

        assert!(!jobs.started, "a skipped job never acquired a runner");
        assert!(!jobs.nonpassing);
        assert_eq!(
            superseded_push_action(&queued, &tip(2), jobs, true).map(|(_, kind)| kind),
            Some(Kind::Stale)
        );
    }

    #[test]
    fn completed_cancelled_or_timed_out_jobs_release_a_superseded_push_holder() {
        let mut old = run(1, 1, "queued", "push", "old", &[]);
        old.path = ".github/workflows/platform-ci.yml".into();
        let mut new = run(2, 1, "pending", "push", "new", &[]);
        new.path = ".github/workflows/platform-ci.yml".into();
        let runs = [old, new];
        let candidates = superseded_pushes(
            &runs,
            &["main".into()],
            &[".github/workflows/platform-ci.yml".into()],
        );
        assert_eq!(candidates.len(), 1);
        let (holder, newer) = candidates[0];
        assert_eq!((holder.id, newer.id), (1, 2));

        for conclusion in ["cancelled", "timed_out"] {
            let mut jobs = JobStates::default();
            jobs.include("completed", Some("success"));
            jobs.include("completed", Some(conclusion));
            jobs.include("queued", None);

            assert_eq!(
                superseded_push_action(holder, newer, jobs, true).map(|(_, kind)| kind),
                Some(Kind::Running),
                "a completed {conclusion} job cannot produce a passing batch verdict"
            );
            assert_eq!(superseded_push_action(holder, newer, jobs, false), None);
        }
    }

    #[test]
    fn unfinished_cancelled_or_timed_out_jobs_preserve_a_started_push_holder() {
        let holder = run(1, 1, "queued", "push", "old", &[]);
        for status in ["queued", "pending", "waiting", "in_progress", "unknown"] {
            for conclusion in ["cancelled", "timed_out"] {
                let mut jobs = JobStates::default();
                jobs.include("in_progress", None);
                jobs.include(status, Some(conclusion));

                assert_eq!(
                    superseded_push_action(&holder, &tip(2), jobs, true),
                    None,
                    "unfinished job {status} {conclusion} must not retire healthy work"
                );
            }
        }
    }

    #[test]
    fn skipped_siblings_preserve_actual_or_uncertain_work() {
        let queued = run(1, 1, "queued", "push", "a", &[]);
        for (status, conclusion) in [
            ("in_progress", None),
            ("in_progress", Some("skipped")),
            ("completed", Some("success")),
            ("completed", Some("neutral")),
            ("completed", Some("unknown-conclusion")),
            ("completed", None),
            ("completed", Some("failure")),
        ] {
            let mut jobs = JobStates::default();
            jobs.include("completed", Some("skipped"));
            jobs.include(status, conclusion);

            assert!(jobs.started, "{status} {conclusion:?}");
            assert_eq!(jobs.nonpassing, conclusion == Some("failure"));
            assert_eq!(superseded_push_action(&queued, &tip(2), jobs, false), None);
            assert_eq!(
                superseded_push_action(&queued, &tip(2), jobs, true).map(|(_, kind)| kind),
                (conclusion == Some("failure")).then_some(Kind::Running),
                "{status} {conclusion:?}"
            );
        }
    }

    #[test]
    fn keeps_lowest_queued_run() {
        let runs = [
            run(7, 1, "queued", "pull_request", "a", &[3]),
            run(5, 1, "queued", "pull_request", "a", &[3]),
            run(9, 1, "queued", "pull_request", "a", &[3]),
        ];
        assert_eq!(picked(&runs), [(7, 5), (9, 5)]);
    }

    #[test]
    fn a_running_run_is_kept_over_lower_queued_ones() {
        let runs = [
            run(1, 1, "queued", "push", "a", &[]),
            run(8, 1, "in_progress", "push", "a", &[]),
            run(6, 1, "in_progress", "push", "a", &[]),
        ];
        assert_eq!(picked(&runs), [(1, 6), (8, 6)]);
    }

    #[test]
    fn repository_dispatches_at_same_head_preserve_distinct_rollout_verification() {
        // GitHub reports the default branch head, not the dispatched payload.
        // These runs may verify different rollout revisions and service digests.
        let runs = [
            run(1, 1, "in_progress", "repository_dispatch", "a", &[]),
            run(2, 1, "queued", "repository_dispatch", "a", &[]),
        ];
        assert!(picked(&runs).is_empty());
    }

    #[test]
    fn different_keys_and_exempt_events_do_not_group() {
        let runs = [
            run(1, 1, "queued", "pull_request", "a", &[3]),
            run(2, 2, "queued", "pull_request", "a", &[3]),
            run(3, 1, "queued", "pull_request", "b", &[3]),
            run(4, 1, "queued", "pull_request", "a", &[4]),
            run(5, 1, "queued", "workflow_dispatch", "a", &[]),
            run(6, 1, "queued", "workflow_dispatch", "a", &[]),
            run(7, 1, "queued", "merge_group", "a", &[]),
            run(8, 1, "queued", "merge_group", "a", &[]),
        ];
        assert!(picked(&runs).is_empty());
    }
}
