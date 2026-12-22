//! Workflow runs the janitor cancelled because their pull request conflicts
//! with its base, kept until they are re-run or no longer matter. See
//! `janitor_conflicts.rs`.

use sqlx::Row;

use super::{Store, StoreError};

/// One parked run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedRun {
    pub(crate) repo: String,
    pub run_id: u64,
    pub(crate) pr: u64,
    pub(crate) head_sha: String,
    /// The attempt that was cancelled; a later one means someone re-ran it.
    pub(crate) run_attempt: u64,
    pub(crate) parked_at: i64,
}

fn signed(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

impl Store {
    /// Record a run before it is cancelled. A run parked again replaces its row.
    pub(crate) async fn park_run(&self, r: &ParkedRun) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR REPLACE INTO parked_runs (repo, run_id, pr, head_sha, run_attempt, parked_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&r.repo)
        .bind(signed(r.run_id))
        .bind(signed(r.pr))
        .bind(&r.head_sha)
        .bind(signed(r.run_attempt))
        .bind(r.parked_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Every parked run, oldest first.
    pub async fn parked_runs(&self) -> Result<Vec<ParkedRun>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT repo, run_id, pr, head_sha, run_attempt, parked_at FROM parked_runs ORDER BY parked_at, run_id",
        )
        .fetch_all(&self.pool)
        .await?;
        let unsigned = |r: &sqlx::sqlite::SqliteRow, column: &str| {
            u64::try_from(r.get::<i64, _>(column)).unwrap_or(0)
        };
        Ok(rows
            .iter()
            .map(|r| ParkedRun {
                repo: r.get("repo"),
                run_id: unsigned(r, "run_id"),
                pr: unsigned(r, "pr"),
                head_sha: r.get("head_sha"),
                run_attempt: unsigned(r, "run_attempt"),
                parked_at: r.get("parked_at"),
            })
            .collect())
    }

    /// Forget a parked run.
    pub(crate) async fn unpark_run(&self, repo: &str, run: u64) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM parked_runs WHERE repo = ? AND run_id = ?")
            .bind(repo)
            .bind(signed(run))
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
