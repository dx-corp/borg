//! Runs of pull requests that conflict with their base (`conflicting_pr_workflows`).
//!
//! A pull request that conflicts with main cannot land at its current head, so
//! its queued jobs take a runner from one that can. The usual way out is a
//! push, which starts new runs. But main can also move so that the same head
//! merges again, and no event starts CI then. So a run is not only cancelled,
//! it is **parked**: a row in the queen's database, written before the cancel,
//! brings it back.
//!
//! A run is parked only when all of this holds:
//! * it is a queued or running `pull_request` run of a listed workflow, from
//!   the repository itself, that names exactly one pull request;
//! * its branch is not a merge bot's (`mergify/`);
//! * a pull request read in this pass is open, still at the run's head, and
//!   says `mergeable: false` with `mergeable_state: dirty`. GitHub answers
//!   `null` while it works that out, and that keeps the run;
//! * none of its jobs is running. A running job finishes first; finished jobs
//!   keep their results, and the resume does not run the passed ones again.
//!
//! Every pass then reads the pull request of each parked run. Closed, or at
//! another head: the row is dropped, since a push or a reopen starts its own
//! runs. Mergeable again at the same head: the run's cancelled and failed jobs
//! are re-run and the row is dropped once GitHub accepts. Anything else,
//! a refused re-run included, keeps the row for the next pass.

use std::collections::btree_map::Entry;

use super::*;
use crate::store::{ParkedRun, Store, StoreError};

/// Most runs parked in one pass, whatever `max_cancels_per_pass` allows.
const MAX_PARKED_PER_PASS: u32 = 10;
/// Branches a merge bot replays pull requests on.
const MERGE_BOT_BRANCHES: &str = "mergify/";

/// What one conflict pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct ConflictReport {
    /// Runs cancelled and recorded to be brought back.
    pub parked: u32,
    /// Runs `dry_run` would have parked.
    pub would_park: u32,
    /// Parked runs whose jobs were re-run: the pull request merges again.
    pub resumed: u32,
    /// Parked runs dropped: a new head, a closed pull request, or a run that
    /// someone already re-ran or that passed.
    pub dropped: u32,
    /// Parked runs whose pull request still conflicts, or whose cancel has not
    /// finished.
    pub waiting: u32,
    /// Failed calls. The run or the row is kept.
    pub errors: u32,
}

impl ConflictReport {
    fn add(&mut self, o: &ConflictReport) {
        self.parked += o.parked;
        self.would_park += o.would_park;
        self.resumed += o.resumed;
        self.dropped += o.dropped;
        self.waiting += o.waiting;
        self.errors += o.errors;
    }
}

/// `GET /pulls/{n}`.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct PullState {
    state: String,
    head: HeadSha,
    #[serde(default)]
    mergeable: Option<bool>,
    #[serde(default)]
    mergeable_state: String,
}

#[derive(Debug, Clone, Deserialize)]
struct HeadSha {
    sha: String,
}

impl PullState {
    pub(super) fn open_at(&self, head: &str) -> bool {
        self.state == "open" && self.head.sha == head
    }

    fn conflicts(&self) -> bool {
        self.mergeable == Some(false) && self.mergeable_state == "dirty"
    }
}

/// `GET /actions/runs/{id}` as the resume reads it.
#[derive(Debug, Deserialize)]
struct Finished {
    status: String,
    #[serde(default)]
    conclusion: Option<String>,
    #[serde(default)]
    run_attempt: u64,
}

impl Janitor {
    /// Resume parked runs whose conflict cleared, then park new ones.
    pub async fn conflict_pass(
        &self,
        store: &Store,
        repos: &[String],
    ) -> Result<ConflictReport, StoreError> {
        let mut report = ConflictReport::default();
        for row in store.parked_runs().await? {
            self.resume(store, &row, &mut report).await?;
        }
        if !self.settings.conflicting_pr_workflows.is_empty() {
            let mut budget = MAX_PARKED_PER_PASS.min(self.settings.max_cancels_per_pass);
            for repo in repos {
                self.park_conflicting(store, repo, &mut budget, &mut report)
                    .await?;
            }
        }
        let mut view = self.view.lock().expect("janitor view lock");
        view.conflicts_total.add(&report);
        view.conflicts = report.clone();
        drop(view);
        Ok(report)
    }

    pub(super) async fn pull_state(&self, repo: &str, pr: u64) -> Result<PullState, GithubError> {
        self.get_contents(&format!("/repos/{repo}/pulls/{pr}"))
            .await
    }

    async fn park_conflicting(
        &self,
        store: &Store,
        repo: &str,
        budget: &mut u32,
        report: &mut ConflictReport,
    ) -> Result<(), StoreError> {
        let mut runs = Vec::new();
        for status in ["queued", "in_progress"] {
            match self.list_runs(repo, status, Some("pull_request")).await {
                Ok(listed) => runs.extend(listed),
                Err(e) => {
                    tracing::warn!("janitor conflicts: {repo}: {e}");
                    report.errors += 1;
                    return Ok(());
                }
            }
        }
        runs.sort_by_key(|r| r.id);
        runs.dedup_by_key(|r| r.id);
        let mut pulls: BTreeMap<u64, Option<PullState>> = BTreeMap::new();
        for run in &runs {
            let [pr] = run.pull_requests.as_slice() else {
                continue;
            };
            if run.event != "pull_request"
                || !listed(&self.settings.conflicting_pr_workflows, run)
                || !self.same_repository(repo, run)
                || run
                    .head_branch
                    .as_deref()
                    .is_none_or(|b| b.starts_with(MERGE_BOT_BRANCHES))
            {
                continue;
            }
            if *budget == 0 {
                break;
            }
            if let Entry::Vacant(slot) = pulls.entry(pr.number) {
                let read = match self.pull_state(repo, pr.number).await {
                    Ok(p) => Some(p),
                    Err(e) => {
                        tracing::warn!("janitor conflicts: {repo}#{}: {e}", pr.number);
                        report.errors += 1;
                        None
                    }
                };
                slot.insert(read);
            }
            let conflicting = pulls[&pr.number]
                .as_ref()
                .is_some_and(|p| p.open_at(&run.head_sha) && p.conflicts());
            if !conflicting {
                continue;
            }
            match self.job_states(repo, run.id, &[]).await {
                Ok(jobs) if !jobs.running => {}
                Ok(_) => continue,
                Err(e) => {
                    tracing::warn!("janitor conflicts: {repo} run {}: {e}", run.id);
                    report.errors += 1;
                    continue;
                }
            }
            *budget -= 1;
            self.park(store, repo, run, pr.number, report).await?;
        }
        Ok(())
    }

    async fn park(
        &self,
        store: &Store,
        repo: &str,
        run: &Run,
        pr: u64,
        report: &mut ConflictReport,
    ) -> Result<(), StoreError> {
        let why = format!("for #{pr}: head {} conflicts with its base", run.head_sha);
        // The row goes in first: a queen that stops between the two brings
        // back a run it never cancelled, not the reverse.
        if !self.settings.dry_run {
            store
                .park_run(&ParkedRun {
                    repo: repo.to_owned(),
                    run_id: run.id,
                    pr,
                    head_sha: run.head_sha.clone(),
                    run_attempt: run.run_attempt,
                    parked_at: now(),
                })
                .await?;
        }
        match self
            .cancel_if_unchanged(repo, run, &why, self.settings.dry_run)
            .await
        {
            Ok(Outcome::Cancelled) => report.parked += 1,
            Ok(Outcome::DryRun) => report.would_park += 1,
            // Not cancelled, so there is nothing to bring back.
            Ok(Outcome::Raced | Outcome::Uncancellable) => {
                store.unpark_run(repo, run.id).await?;
            }
            // GitHub may have cancelled it all the same: keep the row.
            Err(e) => {
                tracing::warn!("janitor conflicts: {repo} run {}: {e}", run.id);
                report.errors += 1;
            }
        }
        Ok(())
    }

    async fn resume(
        &self,
        store: &Store,
        row: &ParkedRun,
        report: &mut ConflictReport,
    ) -> Result<(), StoreError> {
        let (repo, id, pr) = (row.repo.as_str(), row.run_id, row.pr);
        let failed = |report: &mut ConflictReport, e: &GithubError| {
            tracing::warn!("janitor conflicts: {repo} parked run {id} of #{pr}: {e}");
            report.errors += 1;
        };
        let pull = match self.pull_state(repo, pr).await {
            Ok(p) => p,
            Err(e) => {
                failed(report, &e);
                return Ok(());
            }
        };
        if !pull.open_at(&row.head_sha) {
            tracing::info!("janitor conflicts: {repo}#{pr} moved on, dropping parked run {id}");
            store.unpark_run(repo, id).await?;
            report.dropped += 1;
            return Ok(());
        }
        if pull.mergeable != Some(true) || self.settings.dry_run {
            report.waiting += 1;
            return Ok(());
        }
        let run: Finished = match self.get(&format!("/repos/{repo}/actions/runs/{id}")).await {
            Ok(r) => r,
            Err(e) => {
                failed(report, &e);
                return Ok(());
            }
        };
        if run.run_attempt > row.run_attempt || run.conclusion.as_deref() == Some("success") {
            store.unpark_run(repo, id).await?;
            report.dropped += 1;
            return Ok(());
        }
        if run.status != "completed" {
            report.waiting += 1;
            return Ok(());
        }
        match self.rerun_unpassed(repo, id).await {
            Ok(()) => {
                tracing::info!("janitor conflicts: {repo}#{pr} merges again, re-ran run {id}");
                store.unpark_run(repo, id).await?;
                report.resumed += 1;
            }
            Err(e) => failed(report, &e),
        }
        Ok(())
    }

    /// Re-run the jobs of a finished run that failed or were cancelled, and
    /// the jobs that depend on them.
    async fn rerun_unpassed(&self, repo: &str, run: u64) -> Result<(), GithubError> {
        let path = format!("/repos/{repo}/actions/runs/{run}/rerun-failed-jobs");
        let resp = self
            .rate_limit
            .send(self.request(Method::POST, &path).await?)
            .await?;
        match resp.status().as_u16() {
            200..=299 => Ok(()),
            code => Err(status_error(&self.rate_limit, "POST", &path, code, resp).await),
        }
    }
}
