//! Per-lease job telemetry: the wire format drones report in a lease result,
//! its validation, and its storage.
//!
//! # Wire format
//!
//! `POST /v1/leases/{id}/result` accepts an optional `telemetry` object next to
//! `exit_code`, `duration_secs` and `peak_rss_mib`:
//!
//! ```json
//! {
//!   "exit_code": 0,
//!   "duration_secs": 412,
//!   "telemetry": {
//!     "job_name": "rust-test (shard 2)",
//!     "repo": "example-org/app",
//!     "run_id": 123456789,
//!     "conclusion": "failure",
//!     "failure_class": "host",
//!     "queue_wait_secs": 18,
//!     "steps": [
//!       { "name": "Set up job", "duration_secs": 3, "conclusion": "success" },
//!       { "name": "cargo test", "duration_secs": 401, "conclusion": "failure" }
//!     ]
//!   }
//! }
//! ```
//!
//! * `job_name` (required, at most 120 characters) and `repo` (required,
//!   `owner/name`) identify the job; `run_id` is the workflow run id.
//! * `conclusion`: `success`, `failure`, `cancelled`, `skipped`, `timed_out` or
//!   `unknown` (the default; any unrecognized value also reads as `unknown`).
//! * `failure_class`: `host` (the machine or runner failed: out of disk,
//!   runner lost, docker daemon down), `code` (the job's own steps failed) or
//!   `unknown` (the default). Only meaningful for a job that did not succeed;
//!   the queen stores `unknown` for `success` and `skipped`.
//! * `queue_wait_secs` (optional): seconds the job waited between being queued
//!   and starting on this runner.
//! * `steps` (optional, at most 64, extra entries are dropped): name (at most
//!   120 characters), `duration_secs`, `conclusion`.
//!
//! Everything is optional from the queen's point of view: a result without
//! `telemetry` is accepted exactly as before, and a `telemetry` object the
//! queen cannot use (empty `job_name`, malformed `repo`) is dropped with a
//! warning while the result itself is still recorded. Control characters are
//! stripped from every string. Reporting the same lease twice replaces the
//! first report.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sqlx::{QueryBuilder, Row, Sqlite, sqlite::SqliteRow};

use crate::classes::{Class, Classes, Scope};
use crate::github::{QueuedJob, WorkflowJob};
use crate::hostlost::{HostLostRow, Outcome};
use crate::store::{LeaseRow, Store, StoreError};

/// Exit code Borg's runner reports after it has to kill a job process group.
pub const KILLED_EXIT_CODE: i32 = 137;

pub const MAX_STEPS: usize = 64;
pub const MAX_NAME_CHARS: usize = 120;
/// Rows the report reads at most (newest first).
pub const MAX_REPORT_ROWS: i64 = 100_000;
/// Bound the queue-phase response for one workflow run.
pub const MAX_RUN_QUEUE_ROWS: i64 = 2_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Conclusion {
    Success,
    Failure,
    Cancelled,
    Skipped,
    TimedOut,
    #[default]
    #[serde(other)]
    Unknown,
}

/// The outcome of a Borg lease's runner process, independent of GitHub's
/// eventual job conclusion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobOutcome {
    Success,
    Failure,
    Killed,
    #[default]
    #[serde(other)]
    Unknown,
}

impl JobOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Killed => "killed",
            Self::Unknown => "unknown",
        }
    }

    /// Derive the process outcome recorded with a lease result.
    pub fn from_result(exit_code: i32, preempted: bool) -> Self {
        if preempted || exit_code == KILLED_EXIT_CODE {
            Self::Killed
        } else if exit_code == 0 {
            Self::Success
        } else if exit_code > 0 {
            Self::Failure
        } else {
            Self::Unknown
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FailureClass {
    Host,
    Code,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepTiming {
    pub name: String,
    pub duration_secs: u64,
    #[serde(default)]
    pub conclusion: Conclusion,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTelemetry {
    pub job_name: String,
    pub repo: String,
    #[serde(default)]
    pub run_id: u64,
    #[serde(default)]
    pub conclusion: Conclusion,
    #[serde(default)]
    pub failure_class: FailureClass,
    #[serde(default)]
    pub queue_wait_secs: Option<u64>,
    #[serde(default)]
    pub steps: Vec<StepTiming>,
}

/// A job, repository or step name as the store keeps it: no control
/// characters, at most [`MAX_NAME_CHARS`], trimmed.
pub(crate) fn clean_name(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_control())
        .take(MAX_NAME_CHARS)
        .collect::<String>()
        .trim()
        .to_owned()
}

impl JobTelemetry {
    /// The report as the queen stores it, or `None` if it is unusable.
    pub fn sanitized(mut self) -> Option<Self> {
        self.job_name = clean_name(&self.job_name);
        self.repo = clean_name(&self.repo);
        let repo_ok = self.repo.split('/').filter(|p| !p.is_empty()).count() == 2
            && !self.repo.contains(char::is_whitespace);
        if self.job_name.is_empty() || !repo_ok {
            return None;
        }
        self.steps.truncate(MAX_STEPS);
        for s in &mut self.steps {
            s.name = clean_name(&s.name);
        }
        if matches!(self.conclusion, Conclusion::Success | Conclusion::Skipped) {
            self.failure_class = FailureClass::Unknown;
        }
        Some(self)
    }
}

/// One stored report with the lease facts the queen added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryRow {
    pub lease_id: String,
    pub drone: String,
    pub class: Class,
    pub scope: Scope,
    pub duration_secs: u64,
    pub finished_at: i64,
    pub telemetry: JobTelemetry,
    pub queue_timing: Option<QueueTiming>,
}

/// Only intervals supported by both endpoint timestamps are reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueTiming {
    pub class: Option<Class>,
    pub scope: Option<Scope>,
    pub queued_at: i64,
    pub first_seen_at: Option<i64>,
    pub runner_minted_at: Option<i64>,
    pub started_at: Option<i64>,
    pub burst_enrollment_secs: Option<u64>,
}

impl QueueTiming {
    fn from_row(row: &SqliteRow) -> Result<Option<Self>, StoreError> {
        let Some(queued_at) = row.get::<Option<i64>, _>("queued_at") else {
            return Ok(None);
        };
        let parse_column = |column| row.get::<Option<String>, _>(column);
        Ok(Some(Self {
            class: parse_column("queue_class")
                .as_deref()
                .map(parse)
                .transpose()?,
            scope: parse_column("queue_scope")
                .as_deref()
                .map(parse)
                .transpose()?,
            queued_at,
            first_seen_at: row.get("first_seen_at"),
            runner_minted_at: row.get("placement_at"),
            started_at: row.get("started_at"),
            burst_enrollment_secs: row.get::<Option<i64>, _>("vm_boot_secs").map(to_u64),
        }))
    }

    pub fn intervals(&self) -> [(&'static str, Option<u64>); 5] {
        let started = self.started_at;
        let seen = self.first_seen_at;
        let minted = self.runner_minted_at;
        let elapsed = |start: Option<i64>, end: Option<i64>| {
            let (start, end) = start.zip(end)?;
            let delta = (self.queued_at <= start && started.is_none_or(|s| end <= s))
                .then_some(end.saturating_sub(start))?;
            u64::try_from(delta).ok()
        };
        [
            ("total", elapsed(Some(self.queued_at), started)),
            ("discovery", elapsed(Some(self.queued_at), seen)),
            ("placement", elapsed(seen, minted)),
            ("runner_pickup", elapsed(minted, started)),
            ("burst_enrollment", self.burst_enrollment_secs),
        ]
    }

    pub fn phase_durations(&self) -> QueuePhaseDurations {
        let [
            (_, total),
            (_, discovery),
            (_, placement),
            (_, runner_pickup),
            (_, burst_enrollment),
        ] = self.intervals();
        QueuePhaseDurations {
            total_secs: total,
            discovery_secs: discovery,
            placement_secs: placement,
            runner_pickup_secs: runner_pickup,
            burst_enrollment_secs: burst_enrollment,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePhaseDurations {
    pub total_secs: Option<u64>,
    pub discovery_secs: Option<u64>,
    pub placement_secs: Option<u64>,
    pub runner_pickup_secs: Option<u64>,
    pub burst_enrollment_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunQueueJob {
    pub job_id: Option<u64>,
    pub repo: String,
    pub job_name: String,
    pub class: Class,
    pub scope: Scope,
    pub queue_timing: Option<QueueTiming>,
    pub phases: Option<QueuePhaseDurations>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobFitQueueEntry {
    pub repo: String,
    pub job_id: u64,
    pub class: Option<Class>,
    pub scope: Option<Scope>,
    pub started_at: Option<i64>,
}

type JobQueueObservation<'a> = (&'a QueuedJob, i64, Option<String>, Option<String>);
const MAX_JOB_QUEUE_INSERT_ROWS: usize = 128;

/// How long one finished job of a class ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobDuration {
    pub class: Class,
    pub duration_secs: u64,
}

fn text<T: Serialize>(v: &T) -> Result<String, StoreError> {
    match serde_json::to_value(v) {
        Ok(serde_json::Value::String(s)) => Ok(s),
        _ => Err(StoreError::Corrupt("enum is not a string".to_owned())),
    }
}

fn parse<T: for<'de> Deserialize<'de>>(s: &str) -> Result<T, StoreError> {
    serde_json::from_str(&format!("\"{s}\"")).map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

impl Store {
    pub(crate) async fn observe_job_queue(
        &self,
        queued: &[QueuedJob],
        classes: &Classes,
    ) -> Result<(), StoreError> {
        let mut observations = Vec::with_capacity(MAX_JOB_QUEUE_INSERT_ROWS);
        for job in queued {
            let (class, scope) = if let Some((class, scope)) = classes.labels_scope(&job.labels) {
                (Some(text(&class)?), Some(text(&scope)?))
            } else {
                (None, None)
            };
            observations.push((job, to_i64(job.run_id), class, scope));
            if observations.len() == MAX_JOB_QUEUE_INSERT_ROWS {
                self.insert_job_queue_batch(&observations).await?;
                observations.clear();
            }
        }
        if !observations.is_empty() {
            self.insert_job_queue_batch(&observations).await?;
        }
        Ok(())
    }

    async fn insert_job_queue_batch(
        &self,
        observations: &[JobQueueObservation<'_>],
    ) -> Result<(), StoreError> {
        // Seven binds per row stay below SQLite's default 999 bind limit.
        let mut query = QueryBuilder::<Sqlite>::new(
            "INSERT INTO github_job_queue (repo, job_id, run_id, created_at, first_seen_at, class, scope) ",
        );
        query.push_values(observations, |mut values, row| {
            values
                .push_bind(&row.0.repo)
                .push_bind(to_i64(row.0.id))
                .push_bind(row.1)
                .push_bind(row.0.created_at.unix_timestamp())
                .push_bind(row.0.listed_at)
                .push_bind(row.2.as_deref())
                .push_bind(row.3.as_deref());
        });
        query.push(" ON CONFLICT(repo, job_id) DO NOTHING");
        let query = query.build();
        // sqlx-runtime-query: the VALUES row count is runtime-dependent, with no checked-in .sqlx metadata or build-time database
        let _rows = query.fetch_all(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn job_fit_queue_for_run(
        &self,
        run_id: u64,
        limit: i64,
    ) -> Result<(Vec<JobFitQueueEntry>, bool), StoreError> {
        let limit = limit.clamp(1, MAX_RUN_QUEUE_ROWS);
        // sqlx-runtime-query: the standalone SQLite store has no build-time database metadata
        let rows = sqlx::query(
            "SELECT repo, job_id, class, scope, started_at \
             FROM github_job_queue WHERE run_id = ? \
             ORDER BY repo, job_id LIMIT ?",
        )
        .bind(to_i64(run_id))
        .bind(limit.saturating_add(1))
        .fetch_all(&self.pool)
        .await?;
        let truncated = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let entries = rows
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|row| {
                Ok(JobFitQueueEntry {
                    repo: row.try_get("repo")?,
                    job_id: to_u64(row.try_get("job_id")?),
                    class: row
                        .try_get::<Option<String>, _>("class")?
                        .as_deref()
                        .map(parse)
                        .transpose()?,
                    scope: row
                        .try_get::<Option<String>, _>("scope")?
                        .as_deref()
                        .map(parse)
                        .transpose()?,
                    started_at: row.try_get("started_at")?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok((entries, truncated))
    }

    pub(crate) async fn bind_job_queue(
        &self,
        lease: &LeaseRow,
        repo: &str,
        job: &WorkflowJob,
        (class, scope): (Class, Scope),
    ) -> Result<(), StoreError> {
        let Some((created, started)) = job.queue_timestamps() else {
            return Ok(());
        };
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT INTO github_job_queue
                 (repo, job_id, run_id, created_at, lease_id, placement_at, started_at, vm_boot_secs, class, scope)
             VALUES (?1, ?2, ?3, ?4, ?5, (SELECT minted_at FROM leases WHERE id=?5), ?6,
                     (SELECT d.first_heartbeat - b.created_at FROM burst_vms b
                      JOIN drones d ON d.name=b.drone WHERE b.drone=?7
                      AND b.created_at >= ?4 AND d.first_heartbeat BETWEEN b.created_at AND ?6), ?8, ?9)
             ON CONFLICT(repo, job_id) DO UPDATE SET
                run_id=excluded.run_id, lease_id=excluded.lease_id, placement_at=excluded.placement_at, started_at=excluded.started_at,
                vm_boot_secs=excluded.vm_boot_secs, class=excluded.class, scope=excluded.scope
             WHERE github_job_queue.created_at=excluded.created_at AND github_job_queue.lease_id IS NULL",
        )
        .bind(repo).bind(to_i64(job.id)).bind(to_i64(job.run_id)).bind(created).bind(&lease.id)
        .bind(started).bind(&lease.drone).bind(text(&class)?).bind(text(&scope)?)
        .execute(&self.pool).await?;
        Ok(())
    }

    pub async fn github_job_queue(
        &self,
        repo: &str,
        job_id: u64,
    ) -> Result<Option<QueueTiming>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query(
            "SELECT created_at AS queued_at, first_seen_at, placement_at, started_at, vm_boot_secs,
                class AS queue_class, scope AS queue_scope FROM github_job_queue WHERE repo=? AND job_id=?",
        ).bind(repo).bind(to_i64(job_id)).fetch_optional(&self.pool).await?;
        row.as_ref().map_or(Ok(None), QueueTiming::from_row)
    }

    /// Queue phase timings for the completed Borg jobs in a workflow run.
    pub async fn queue_timing_for_run(
        &self,
        run_id: u64,
        limit: i64,
    ) -> Result<(Vec<RunQueueJob>, bool), StoreError> {
        let limit = limit.clamp(1, MAX_RUN_QUEUE_ROWS);
        // sqlx-runtime-query: standalone-buildable SQLite store; query! needs a build-time database.
        let rows = sqlx::query(
            "SELECT t.repo, t.job_name, t.class, t.scope, q.job_id AS queue_job_id,
                    q.created_at AS queued_at, q.first_seen_at, q.placement_at,
                    q.started_at, q.vm_boot_secs, q.class AS queue_class,
                    q.scope AS queue_scope
             FROM job_telemetry t
             LEFT JOIN github_job_queue q ON q.lease_id = t.lease_id
             WHERE t.run_id = ?
             ORDER BY COALESCE(q.created_at, t.finished_at), t.repo, t.job_name
             LIMIT ?",
        )
        .bind(to_i64(run_id))
        .bind(limit.saturating_add(1))
        .fetch_all(&self.pool)
        .await?;
        let truncated = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let jobs = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|row| {
                let queue_timing = QueueTiming::from_row(row)?;
                Ok(RunQueueJob {
                    job_id: row.get::<Option<i64>, _>("queue_job_id").map(to_u64),
                    repo: row.get("repo"),
                    job_name: row.get("job_name"),
                    class: parse(&row.get::<String, _>("class"))?,
                    scope: parse(&row.get::<String, _>("scope"))?,
                    phases: queue_timing.as_ref().map(QueueTiming::phase_durations),
                    queue_timing,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok((jobs, truncated))
    }

    /// Match both GitHub runner coordinates; never attribute a static or reused name.
    pub async fn lease_for_runner(
        &self,
        id: u64,
        name: &str,
    ) -> Result<Option<LeaseRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT * FROM leases WHERE runner_id = ? AND runner_name = ?")
            .bind(to_i64(id))
            .bind(name)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(Self::lease_from_row).transpose()
    }

    /// Persist one GitHub job per ephemeral lease. Existing drone telemetry wins.
    pub async fn remember_job(
        &self,
        lease: &LeaseRow,
        repo: &str,
        job_id: u64,
        now: i64,
    ) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT OR IGNORE INTO lease_jobs (lease_id, repo, job_id, observed_at)
            SELECT ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM job_telemetry WHERE lease_id = ?)",
        )
        .bind(&lease.id)
        .bind(repo)
        .bind(to_i64(job_id))
        .bind(now)
        .bind(&lease.id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn pending_jobs(&self) -> Result<Vec<(LeaseRow, String, u64)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT leases.*, lease_jobs.repo AS job_repo, lease_jobs.job_id AS observed_job_id
            FROM lease_jobs JOIN leases ON leases.id = lease_jobs.lease_id
            WHERE NOT EXISTS (SELECT 1 FROM job_telemetry WHERE job_telemetry.lease_id = leases.id)
            ORDER BY lease_jobs.observed_at, lease_jobs.lease_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok((
                    Self::lease_from_row(row)?,
                    row.get("job_repo"),
                    to_u64(row.get("observed_job_id")),
                ))
            })
            .collect()
    }

    pub async fn forget_job(&self, lease_id: &str) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM lease_jobs WHERE lease_id = ?")
            .bind(lease_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Store (or replace) the telemetry of a finished lease.
    pub async fn record_telemetry(
        &self,
        lease: &LeaseRow,
        t: &JobTelemetry,
        duration_secs: u64,
        now: i64,
    ) -> Result<(), StoreError> {
        self.write_telemetry(lease, t, duration_secs, now, true)
            .await
    }

    /// Fill a missing report atomically; a concurrent drone report takes precedence.
    pub async fn record_github_telemetry(
        &self,
        lease: &LeaseRow,
        t: &JobTelemetry,
        duration_secs: u64,
        now: i64,
    ) -> Result<(), StoreError> {
        self.write_telemetry(lease, t, duration_secs, now, false)
            .await
    }

    async fn write_telemetry(
        &self,
        lease: &LeaseRow,
        t: &JobTelemetry,
        duration_secs: u64,
        now: i64,
        replace: bool,
    ) -> Result<(), StoreError> {
        let steps =
            serde_json::to_string(&t.steps).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "INSERT INTO job_telemetry
             (lease_id, drone, class, scope, repo, run_id, job_name, conclusion, failure_class,
              duration_secs, queue_wait_secs, steps, finished_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(lease_id) DO UPDATE SET
               drone=excluded.drone, class=excluded.class, scope=excluded.scope,
               repo=excluded.repo, run_id=excluded.run_id, job_name=excluded.job_name,
               conclusion=excluded.conclusion, failure_class=excluded.failure_class,
               duration_secs=excluded.duration_secs, queue_wait_secs=excluded.queue_wait_secs,
               steps=excluded.steps, finished_at=excluded.finished_at
             WHERE ?",
        )
        .bind(&lease.id)
        .bind(&lease.drone)
        .bind(text(&lease.class)?)
        .bind(text(&lease.scope)?)
        .bind(&t.repo)
        .bind(to_i64(t.run_id))
        .bind(&t.job_name)
        .bind(text(&t.conclusion)?)
        .bind(text(&t.failure_class)?)
        .bind(to_i64(duration_secs))
        .bind(t.queue_wait_secs.map(to_i64))
        .bind(steps)
        .bind(now)
        .bind(replace)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Reports finished at or after `since`, newest first, at most `limit`.
    pub async fn telemetry_since(
        &self,
        since: i64,
        limit: i64,
    ) -> Result<Vec<TelemetryRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT t.*, q.created_at AS queued_at, q.first_seen_at, q.placement_at,
                    q.started_at, q.vm_boot_secs, q.class AS queue_class, q.scope AS queue_scope
             FROM job_telemetry t LEFT JOIN github_job_queue q ON q.lease_id=t.lease_id
             WHERE t.finished_at >= ? ORDER BY t.finished_at DESC LIMIT ?",
        )
        .bind(since)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let steps: String = r.get("steps");
                Ok(TelemetryRow {
                    lease_id: r.get("lease_id"),
                    drone: r.get("drone"),
                    class: parse(&r.get::<String, _>("class"))?,
                    scope: parse(&r.get::<String, _>("scope"))?,
                    queue_timing: QueueTiming::from_row(r)?,
                    duration_secs: to_u64(r.get("duration_secs")),
                    finished_at: r.get("finished_at"),
                    telemetry: JobTelemetry {
                        job_name: r.get("job_name"),
                        repo: r.get("repo"),
                        run_id: to_u64(r.get("run_id")),
                        conclusion: parse(&r.get::<String, _>("conclusion"))?,
                        failure_class: parse(&r.get::<String, _>("failure_class"))?,
                        queue_wait_secs: r.get::<Option<i64>, _>("queue_wait_secs").map(to_u64),
                        steps: serde_json::from_str(&steps)
                            .map_err(|e| StoreError::Corrupt(e.to_string()))?,
                    },
                })
            })
            .collect()
    }

    /// How long each job finished since `since` ran, with its class, newest
    /// first, at most `limit`: how long a class's jobs usually run, for the
    /// rollout's drain estimate. Skipped jobs ran nothing. A job's own usual
    /// run time is learned from [`Self::job_memory_samples`], by job
    /// identity, not from here: a job name alone does not tell two
    /// workflows' jobs apart.
    pub(crate) async fn job_durations(
        &self,
        since: i64,
        limit: i64,
    ) -> Result<Vec<JobDuration>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT class, duration_secs FROM job_telemetry
             WHERE finished_at >= ? AND conclusion != 'skipped'
             ORDER BY finished_at DESC LIMIT ?",
        )
        .bind(since)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(JobDuration {
                    class: parse(&r.get::<String, _>("class"))?,
                    duration_secs: to_u64(r.get("duration_secs")),
                })
            })
            .collect()
    }

    /// Record the GitHub job a lease's runner took: repository, workflow and
    /// job name, the identity [`crate::jobmem`] learns by. Kept on the lease,
    /// so a finished lease is evidence for exactly one job. The workflow is
    /// its id, which a rename keeps; its display name is stored beside it
    /// for `/status`. A job whose workflow is not known is not recorded: its
    /// lease then teaches nothing.
    pub async fn set_lease_job(
        &self,
        lease_id: &str,
        repo: &str,
        (workflow_id, workflow): (Option<u64>, Option<&str>),
        job_name: &str,
    ) -> Result<(), StoreError> {
        let (Some(workflow_id), name) = (workflow_id, clean_name(job_name)) else {
            return Ok(());
        };
        if name.is_empty() {
            return Ok(());
        }
        let workflow = workflow.map(clean_name).filter(|w| !w.is_empty());
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "UPDATE leases SET job_repo = ?1, job_workflow_id = ?2, job_name = ?3,
               job_workflow = COALESCE(?4, job_workflow)
             WHERE id = ?5 AND (job_repo IS NOT ?1 OR job_workflow_id IS NOT ?2
               OR job_name IS NOT ?3 OR (?4 IS NOT NULL AND job_workflow IS NOT ?4))",
        )
        .bind(repo)
        .bind(to_i64(workflow_id))
        .bind(name)
        .bind(workflow)
        .bind(lease_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Finished leases since `since` that teach [`crate::jobmem`] something:
    ///
    /// - leases with their job recorded on them ([`Self::set_lease_job`]) and
    ///   a memory reading or an OOM kill. A lease the queen ended without a
    ///   drone result measured nothing and is left out;
    /// - OOM-killed leases with no workflow recorded, with whatever names
    ///   their job: the job name in their telemetry or host diagnostics, or
    ///   nothing. These are evidence for no job, but hold back what they can
    ///   name ([`crate::jobmem::JobMemoryProfiles`]).
    ///
    /// A lease from before workflows were recorded that was not killed is
    /// left out: a job name alone does not say which workflow's job it was.
    /// Each sample names its job by [`crate::jobmem::JobSample::key`], which
    /// is what any reader that groups leases by job should group by. Newest
    /// first, at most `limit`.
    pub async fn job_memory_samples(
        &self,
        since: i64,
        limit: i64,
    ) -> Result<Vec<crate::jobmem::JobSample>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT l.class AS class, l.peak_rss_mib AS peak_rss_mib,
                    l.peak_held_mib AS peak_held_mib, l.oom_killed AS oom_killed,
                    l.reserve_mib AS reserve_mib, l.duration_secs AS duration_secs,
                    l.finished_at AS finished_at, l.job_workflow_id AS workflow_id,
                    l.job_workflow AS workflow,
                    COALESCE(l.job_repo, t.repo, h.repo) AS job_repo,
                    COALESCE(l.job_name, t.job_name, h.job_name) AS job_name
             FROM leases l
             LEFT JOIN job_telemetry t ON t.lease_id = l.id
             LEFT JOIN lease_hosts h ON h.lease_id = l.id
             WHERE l.finished_at >= ? AND l.state = 'done'
               AND (l.oom_killed != 0
                 OR (l.job_workflow_id IS NOT NULL AND l.peak_rss_mib IS NOT NULL))
             ORDER BY l.finished_at DESC LIMIT ?",
        )
        .bind(since)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(crate::jobmem::JobSample {
                    repo: r.get("job_repo"),
                    workflow_id: r.get::<Option<i64>, _>("workflow_id").map(to_u64),
                    workflow: r.get("workflow"),
                    job_name: r.get("job_name"),
                    class: parse(&r.get::<String, _>("class"))?,
                    peak_rss_mib: r.get::<Option<i64>, _>("peak_rss_mib").map(to_u64),
                    peak_held_mib: r.get::<Option<i64>, _>("peak_held_mib").map(to_u64),
                    oom_killed: r.get("oom_killed"),
                    reserve_mib: r.get::<Option<i64>, _>("reserve_mib").map(to_u64),
                    duration_secs: r.get::<Option<i64>, _>("duration_secs").map_or(0, to_u64),
                    finished_at: r.get("finished_at"),
                })
            })
            .collect()
    }

    /// OOM-killed leases finished since `since` whose job is not recorded
    /// with its workflow. The drone's result names no job, so a job that
    /// started and was killed between two passes has none until the queen
    /// finds it in GitHub's listings. Each with when it finished.
    pub(crate) async fn unidentified_oom_leases(
        &self,
        since: i64,
    ) -> Result<Vec<(LeaseRow, i64)>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT * FROM leases
             WHERE finished_at >= ? AND state = 'done' AND oom_killed != 0
               AND job_workflow_id IS NULL
             ORDER BY finished_at, id",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| Ok((Self::lease_from_row(r)?, r.get("finished_at"))))
            .collect()
    }

    /// A number that changes whenever the OOM kills finished since `since`
    /// teach something new: a kill is recorded, or one gains its job name or
    /// its workflow. A learned profile built at another value is stale.
    pub(crate) async fn oom_evidence(&self, since: i64) -> Result<u64, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let r = sqlx::query(
            "SELECT COUNT(*) AS kills, COUNT(l.job_workflow_id) AS with_workflow,
                    COUNT(COALESCE(l.job_name, t.job_name, h.job_name)) AS named
             FROM leases l
             LEFT JOIN job_telemetry t ON t.lease_id = l.id
             LEFT JOIN lease_hosts h ON h.lease_id = l.id
             WHERE l.finished_at >= ? AND l.state = 'done' AND l.oom_killed != 0",
        )
        .bind(since)
        .fetch_one(&self.pool)
        .await?;
        let n = |col: &str| to_u64(r.get::<i64, _>(col)) & 0xF_FFFF;
        Ok(n("kills") << 40 | n("with_workflow") << 20 | n("named"))
    }

    /// Delete reports finished before `before`; returns how many.
    pub async fn prune_telemetry(&self, before: i64) -> Result<u64, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "DELETE FROM github_job_queue AS q WHERE q.created_at < ?1
             AND NOT EXISTS (
                SELECT 1 FROM job_telemetry t WHERE t.lease_id = q.lease_id AND t.finished_at >= ?1
             )
             AND NOT EXISTS (
                SELECT 1 FROM leases l WHERE l.id = q.lease_id
                AND (l.finished_at IS NULL OR l.finished_at >= ?1)
             )",
        )
        .bind(before)
        .execute(&self.pool)
        .await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "DELETE FROM lease_jobs WHERE observed_at < ? OR EXISTS
            (SELECT 1 FROM job_telemetry WHERE job_telemetry.lease_id = lease_jobs.lease_id)",
        )
        .bind(before)
        .execute(&self.pool)
        .await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let r = sqlx::query("DELETE FROM job_telemetry WHERE finished_at < ?")
            .bind(before)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected())
    }
}

// ---------------------------------------------------------------- report

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTime {
    pub repo: String,
    pub job_name: String,
    pub runs: u32,
    pub total_secs: u64,
    pub avg_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepTime {
    pub job_name: String,
    pub step: String,
    pub runs: u32,
    pub total_secs: u64,
    pub avg_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueWait {
    pub class: Class,
    /// Jobs that reported a queue wait.
    pub samples: u32,
    pub avg_secs: u64,
    pub p95_secs: u64,
    pub max_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStage {
    pub class: Class,
    pub scope: Scope,
    pub stage: String,
    pub samples: u32,
    pub p50_secs: u64,
    pub p95_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cancellation {
    pub jobs: u32,
    pub cancelled: u32,
    /// `cancelled / jobs`, 0 when there are no jobs.
    pub share: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DroneHealth {
    pub drone: String,
    pub jobs: u32,
    /// Jobs that failed or timed out (any class).
    pub failed: u32,
    /// Jobs whose failure was caused by the host.
    pub host_failures: u32,
    pub code_failures: u32,
    pub cancelled: u32,
    /// Leases that ended because this drone's host was lost.
    #[serde(default)]
    pub host_lost: u32,
    /// Of those, jobs the queen re-run automatically.
    #[serde(default)]
    pub auto_reruns: u32,
}

/// Jobs whose runner host was lost in the window; see [`crate::hostlost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostLostReport {
    pub lost: u32,
    /// Re-run automatically.
    pub rerun: u32,
    /// Still waiting for a decision (backoff, caps, run in progress).
    pub pending: u32,
    /// Left alone, by reason.
    pub skipped: BTreeMap<String, u32>,
    /// The newest records (at most the report's `limit`).
    pub recent: Vec<HostLostRow>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub now: i64,
    pub window_secs: i64,
    pub jobs: u32,
    pub by_job: Vec<JobTime>,
    pub by_step: Vec<StepTime>,
    pub queue_wait: Vec<QueueWait>,
    #[serde(default)]
    pub queue_stages: Vec<QueueStage>,
    pub cancellation: Cancellation,
    pub drones: Vec<DroneHealth>,
    #[serde(default)]
    pub host_lost: HostLostReport,
}

#[derive(Default)]
struct Sum {
    runs: u32,
    total: u64,
}

impl Sum {
    fn add(&mut self, secs: u64) {
        self.runs += 1;
        self.total = self.total.saturating_add(secs);
    }

    fn avg(&self) -> u64 {
        self.total / u64::from(self.runs.max(1))
    }
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

fn drone_health(drone: &str) -> DroneHealth {
    DroneHealth {
        drone: drone.to_owned(),
        jobs: 0,
        failed: 0,
        host_failures: 0,
        code_failures: 0,
        cancelled: 0,
        host_lost: 0,
        auto_reruns: 0,
    }
}

/// Aggregate `rows` (all finished within the last `window_secs`) and `lost`
/// (host-lost leases of the same window, newest first). The by-job and
/// by-step lists hold the `limit` entries with the most total time.
pub fn build_report(
    rows: &[TelemetryRow],
    lost: &[HostLostRow],
    now: i64,
    window_secs: i64,
    limit: usize,
) -> Report {
    let mut jobs: BTreeMap<(&str, &str), Sum> = BTreeMap::new();
    let mut steps: BTreeMap<(&str, &str), Sum> = BTreeMap::new();
    let mut waits: BTreeMap<Class, Vec<u64>> = BTreeMap::new();
    let mut stages: BTreeMap<(Class, Scope, &str), Vec<u64>> = BTreeMap::new();
    let mut drones: BTreeMap<&str, DroneHealth> = BTreeMap::new();
    let mut cancelled = 0u32;

    for r in rows {
        let t = &r.telemetry;
        jobs.entry((t.repo.as_str(), t.job_name.as_str()))
            .or_default()
            .add(r.duration_secs);
        for s in &t.steps {
            steps
                .entry((t.job_name.as_str(), s.name.as_str()))
                .or_default()
                .add(s.duration_secs);
        }
        if let Some(w) = t.queue_wait_secs {
            waits.entry(r.class).or_default().push(w);
        }
        if let Some(timing) = &r.queue_timing
            && let (Some(class), Some(scope)) = (timing.class, timing.scope)
        {
            for (stage, secs) in timing.intervals() {
                if let Some(secs) = secs {
                    stages.entry((class, scope, stage)).or_default().push(secs);
                }
            }
        }
        let d = drones
            .entry(r.drone.as_str())
            .or_insert_with(|| drone_health(&r.drone));
        d.jobs += 1;
        let failed = matches!(t.conclusion, Conclusion::Failure | Conclusion::TimedOut);
        if failed {
            d.failed += 1;
        }
        if t.conclusion == Conclusion::Cancelled {
            d.cancelled += 1;
            cancelled += 1;
        }
        match t.failure_class {
            FailureClass::Host => d.host_failures += 1,
            FailureClass::Code => d.code_failures += 1,
            FailureClass::Unknown => {}
        }
    }

    let mut host_lost = HostLostReport {
        lost: count(lost.len()),
        recent: lost.iter().take(limit).cloned().collect(),
        ..HostLostReport::default()
    };
    for l in lost {
        // A drone can lose its host before any of its jobs reports telemetry.
        let d = drones
            .entry(l.drone.as_str())
            .or_insert_with(|| drone_health(&l.drone));
        d.host_lost += 1;
        match l.outcome {
            Some(Outcome::Rerun) => {
                d.auto_reruns += 1;
                host_lost.rerun += 1;
            }
            Some(Outcome::Skipped) => {
                *host_lost
                    .skipped
                    .entry(l.reason.clone().unwrap_or_else(|| "unknown".to_owned()))
                    .or_default() += 1;
            }
            None => host_lost.pending += 1,
        }
    }

    let mut by_job: Vec<JobTime> = jobs
        .into_iter()
        .map(|((repo, job), s)| JobTime {
            repo: repo.to_owned(),
            job_name: job.to_owned(),
            runs: s.runs,
            total_secs: s.total,
            avg_secs: s.avg(),
        })
        .collect();
    by_job.sort_by_key(|j| std::cmp::Reverse(j.total_secs));
    by_job.truncate(limit);

    let mut by_step: Vec<StepTime> = steps
        .into_iter()
        .map(|((job, step), s)| StepTime {
            job_name: job.to_owned(),
            step: step.to_owned(),
            runs: s.runs,
            total_secs: s.total,
            avg_secs: s.avg(),
        })
        .collect();
    by_step.sort_by_key(|s| std::cmp::Reverse(s.total_secs));
    by_step.truncate(limit);

    let queue_wait = waits
        .into_iter()
        .map(|(class, mut v)| {
            v.sort_unstable();
            let n = v.len();
            // Nearest-rank p95.
            let rank = (n * 95).div_ceil(100).max(1);
            QueueWait {
                class,
                samples: count(n),
                avg_secs: v.iter().sum::<u64>() / u64::try_from(n).unwrap_or(1).max(1),
                p95_secs: v.get(rank - 1).copied().unwrap_or(0),
                max_secs: v.last().copied().unwrap_or(0),
            }
        })
        .collect();

    let total = count(rows.len());
    let queue_stages = stages
        .into_iter()
        .map(|((class, scope, stage), mut values)| {
            values.sort_unstable();
            let n = values.len();
            QueueStage {
                class,
                scope,
                stage: stage.to_owned(),
                samples: count(n),
                p50_secs: values[(n * 50).div_ceil(100) - 1],
                p95_secs: values[(n * 95).div_ceil(100) - 1],
            }
        })
        .collect();
    let share = if total == 0 {
        0.0
    } else {
        f64::from(cancelled) / f64::from(total)
    };
    let mut drones: Vec<DroneHealth> = drones.into_values().collect();
    drones.sort_by(|a, b| {
        (b.host_failures, b.host_lost)
            .cmp(&(a.host_failures, a.host_lost))
            .then_with(|| a.drone.cmp(&b.drone))
    });
    Report {
        now,
        window_secs,
        jobs: total,
        by_job,
        by_step,
        queue_wait,
        queue_stages,
        cancellation: Cancellation {
            jobs: total,
            cancelled,
            share,
        },
        drones,
        host_lost,
    }
}

fn dur(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m{:02}s", secs / 60, secs % 60),
        _ => format!("{}h{:02}m", secs / 3600, secs % 3600 / 60),
    }
}

/// Plain-text rendering for `borg report`.
pub fn render_text(r: &Report) -> String {
    use std::fmt::Write as _;
    let mut o = String::new();
    let _ = writeln!(
        o,
        "borg report: last {}, {} job(s) with telemetry\n",
        dur(u64::try_from(r.window_secs).unwrap_or(0)),
        r.jobs
    );
    let _ = writeln!(
        o,
        "Time by job\n  {:>9} {:>5} {:>8}  job",
        "total", "runs", "avg"
    );
    for j in &r.by_job {
        let _ = writeln!(
            o,
            "  {:>9} {:>5} {:>8}  {} / {}",
            dur(j.total_secs),
            j.runs,
            dur(j.avg_secs),
            j.repo,
            j.job_name
        );
    }
    let _ = writeln!(
        o,
        "\nTime by step\n  {:>9} {:>5} {:>8}  step",
        "total", "runs", "avg"
    );
    for s in &r.by_step {
        let _ = writeln!(
            o,
            "  {:>9} {:>5} {:>8}  {} / {}",
            dur(s.total_secs),
            s.runs,
            dur(s.avg_secs),
            s.job_name,
            s.step
        );
    }
    let _ = writeln!(
        o,
        "\nQueue wait by class\n  {:<8} {:>7} {:>8} {:>8} {:>8}",
        "class", "samples", "avg", "p95", "max"
    );
    for q in &r.queue_wait {
        let _ = writeln!(
            o,
            "  {:<8} {:>7} {:>8} {:>8} {:>8}",
            q.class,
            q.samples,
            dur(q.avg_secs),
            dur(q.p95_secs),
            dur(q.max_secs)
        );
    }
    if !r.queue_stages.is_empty() {
        let _ = writeln!(o, "\nQueue stages by job class and scope");
        for q in &r.queue_stages {
            let _ = writeln!(
                o,
                "  {:<8} {:<6} {:<17} {:>5} samples  p50 {:>7}  p95 {:>7}",
                q.class,
                q.scope.as_str(),
                q.stage,
                q.samples,
                dur(q.p50_secs),
                dur(q.p95_secs)
            );
        }
    }
    let c = &r.cancellation;
    let _ = writeln!(
        o,
        "\nCancellations: {} of {} job(s) ({:.1}%)",
        c.cancelled,
        c.jobs,
        c.share * 100.0
    );
    let _ = writeln!(
        o,
        "\nDrones\n  {:<20} {:>5} {:>7} {:>5} {:>5} {:>9} {:>9} {:>6}",
        "drone", "jobs", "failed", "host", "code", "cancelled", "host-lost", "rerun"
    );
    for d in &r.drones {
        let _ = writeln!(
            o,
            "  {:<20} {:>5} {:>7} {:>5} {:>5} {:>9} {:>9} {:>6}",
            d.drone,
            d.jobs,
            d.failed,
            d.host_failures,
            d.code_failures,
            d.cancelled,
            d.host_lost,
            d.auto_reruns
        );
    }
    let h = &r.host_lost;
    let _ = writeln!(
        o,
        "\nHost-lost jobs: {} lost, {} re-run automatically, {} waiting, {} left alone",
        h.lost,
        h.rerun,
        h.pending,
        h.skipped.values().sum::<u32>()
    );
    for (reason, n) in &h.skipped {
        let _ = writeln!(o, "  left alone ({reason}): {n}");
    }
    for l in &h.recent {
        let outcome = match (l.outcome, l.reason.as_deref()) {
            (Some(Outcome::Rerun), _) => "re-run".to_owned(),
            (Some(Outcome::Skipped), why) => format!("left alone ({})", why.unwrap_or("unknown")),
            (None, _) => "waiting".to_owned(),
        };
        let _ = writeln!(
            o,
            "  {:<20} {} / {} (run {}): {outcome}",
            l.drone,
            l.repo.as_deref().unwrap_or("?"),
            l.job_name.as_deref().unwrap_or("job not seen"),
            l.run_id.map_or_else(|| "?".to_owned(), |id| id.to_string()),
        );
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(
        drone: &str,
        class: Class,
        job: &str,
        conclusion: Conclusion,
        fc: FailureClass,
    ) -> TelemetryRow {
        TelemetryRow {
            lease_id: format!("{drone}-{job}"),
            drone: drone.to_owned(),
            class,
            scope: Scope::Pr,
            duration_secs: 100,
            finished_at: 1000,
            queue_timing: None,
            telemetry: JobTelemetry {
                job_name: job.to_owned(),
                repo: "o/r".to_owned(),
                run_id: 1,
                conclusion,
                failure_class: fc,
                queue_wait_secs: Some(10),
                steps: vec![
                    StepTiming {
                        name: "build".into(),
                        duration_secs: 60,
                        conclusion,
                    },
                    StepTiming {
                        name: "test".into(),
                        duration_secs: 30,
                        conclusion,
                    },
                ],
            },
        }
    }

    #[test]
    fn wire_format_reads_defaults_and_unknown_values() {
        let t: JobTelemetry = serde_json::from_str(
            r#"{"job_name":"j","repo":"o/r","conclusion":"weird","failure_class":"cosmic",
                "steps":[{"name":"s","duration_secs":3}]}"#,
        )
        .unwrap();
        assert_eq!(t.conclusion, Conclusion::Unknown);
        assert_eq!(t.failure_class, FailureClass::Unknown);
        assert_eq!(t.steps[0].conclusion, Conclusion::Unknown);
        assert_eq!((t.run_id, t.queue_wait_secs), (0, None));
        let timed: Conclusion = serde_json::from_str("\"timed_out\"").unwrap();
        assert_eq!(timed, Conclusion::TimedOut);
    }

    #[test]
    fn sanitizing_bounds_and_cleans() {
        let mut t = row(
            "d",
            Class::Light,
            "j",
            Conclusion::Success,
            FailureClass::Host,
        )
        .telemetry;
        t.job_name = format!("a\u{7}b{}", "x".repeat(500));
        t.steps = vec![
            StepTiming {
                name: "s".into(),
                duration_secs: 1,
                conclusion: Conclusion::Success
            };
            200
        ];
        let s = t.clone().sanitized().unwrap();
        assert_eq!(s.job_name.chars().count(), MAX_NAME_CHARS);
        assert!(!s.job_name.contains('\u{7}'));
        assert_eq!(s.steps.len(), MAX_STEPS);
        // A successful job has no failure class.
        assert_eq!(s.failure_class, FailureClass::Unknown);
        for bad in [("", "o/r"), ("j", "nope"), ("j", "a/b/c"), ("j", "a b/c")] {
            let mut t = t.clone();
            (t.job_name, t.repo) = (bad.0.into(), bad.1.into());
            assert!(t.sanitized().is_none(), "{bad:?}");
        }
    }

    #[test]
    fn report_aggregates_time_waits_cancellations_and_host_failures() {
        let rows = vec![
            row(
                "d1",
                Class::Light,
                "lint",
                Conclusion::Success,
                FailureClass::Unknown,
            ),
            row(
                "d1",
                Class::Light,
                "lint",
                Conclusion::Failure,
                FailureClass::Host,
            ),
            row(
                "d2",
                Class::Heavy,
                "test",
                Conclusion::Failure,
                FailureClass::Code,
            ),
            row(
                "d2",
                Class::Heavy,
                "test",
                Conclusion::Cancelled,
                FailureClass::Unknown,
            ),
        ];
        let r = build_report(&rows, &[], 2000, 86_400, 10);
        assert_eq!(r.jobs, 4);
        assert_eq!(r.by_job.len(), 2);
        assert_eq!(
            (
                r.by_job[0].runs,
                r.by_job[0].total_secs,
                r.by_job[0].avg_secs
            ),
            (2, 200, 100)
        );
        let build = r
            .by_step
            .iter()
            .find(|s| s.job_name == "lint" && s.step == "build")
            .unwrap();
        assert_eq!((build.runs, build.total_secs, build.avg_secs), (2, 120, 60));
        assert_eq!(r.queue_wait.len(), 2);
        assert_eq!(
            (
                r.queue_wait[0].class,
                r.queue_wait[0].samples,
                r.queue_wait[0].p95_secs
            ),
            (Class::Light, 2, 10)
        );
        assert_eq!(r.cancellation.cancelled, 1);
        assert!((r.cancellation.share - 0.25).abs() < f64::EPSILON);
        // Worst host first.
        assert_eq!(r.drones[0].drone, "d1");
        assert_eq!((r.drones[0].host_failures, r.drones[0].failed), (1, 1));
        assert_eq!((r.drones[1].code_failures, r.drones[1].cancelled), (1, 1));
        let text = render_text(&r);
        assert!(
            text.contains("Cancellations: 1 of 4 job(s) (25.0%)"),
            "{text}"
        );
        assert!(text.contains("o/r / lint"), "{text}");
    }

    #[test]
    fn limit_keeps_the_biggest_and_an_empty_report_is_zeroed() {
        let mut rows = vec![row(
            "d",
            Class::Light,
            "small",
            Conclusion::Success,
            FailureClass::Unknown,
        )];
        let mut big = row(
            "d",
            Class::Light,
            "big",
            Conclusion::Success,
            FailureClass::Unknown,
        );
        big.duration_secs = 900;
        rows.push(big);
        let r = build_report(&rows, &[], 0, 60, 1);
        assert_eq!(r.by_job.len(), 1);
        assert_eq!(r.by_job[0].job_name, "big");
        let empty = build_report(&[], &[], 0, 60, 5);
        assert_eq!((empty.jobs, empty.cancellation.share), (0, 0.0));
        assert!(render_text(&empty).contains("0 job(s)"));
    }

    #[tokio::test]
    async fn store_round_trips_replaces_and_prunes() {
        let s = Store::open_in_memory().await.unwrap();
        s.enroll("d1", "h", 0).await.unwrap();
        let lease = LeaseRow {
            id: "l1".into(),
            drone: "d1".into(),
            class: Class::Medium,
            scope: Scope::Main,
            labels: vec![],
            runner_name: "r".into(),
            runner_id: 1,
            jit_config: None,
            state: crate::store::LeaseStatus::Done,
            created_at: 0,
            expires_at: 0,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        };
        let t = row(
            "d1",
            Class::Medium,
            "j",
            Conclusion::Failure,
            FailureClass::Host,
        )
        .telemetry;
        let mut fallback = t.clone();
        fallback.failure_class = FailureClass::Unknown;
        s.record_github_telemetry(&lease, &fallback, 20, 450)
            .await
            .unwrap();
        s.record_telemetry(&lease, &t, 77, 500).await.unwrap();
        s.record_github_telemetry(&lease, &fallback, 20, 550)
            .await
            .unwrap();
        assert_eq!(s.telemetry_since(0, 10).await.unwrap()[0].telemetry, t);
        s.record_telemetry(&lease, &t, 88, 600).await.unwrap();
        let rows = s.telemetry_since(0, 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].duration_secs, rows[0].finished_at), (88, 600));
        assert_eq!(rows[0].telemetry, t);
        assert_eq!((rows[0].class, rows[0].scope), (Class::Medium, Scope::Main));
        assert!(s.telemetry_since(601, 10).await.unwrap().is_empty());
        assert_eq!(s.prune_telemetry(601).await.unwrap(), 1);
        assert!(s.telemetry_since(0, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn run_queue_history_marks_api_row_cap_truncation() {
        let s = Store::open_in_memory().await.unwrap();
        s.enroll("d1", "h", 0).await.unwrap();
        for n in 1..=2 {
            let lease = LeaseRow {
                id: format!("l{n}"),
                drone: "d1".into(),
                class: Class::Medium,
                scope: Scope::Main,
                labels: vec![],
                runner_name: "r".into(),
                runner_id: n,
                jit_config: None,
                state: crate::store::LeaseStatus::Done,
                created_at: 0,
                expires_at: 0,
                reserve_mib: None,
                work_disk_mib: None,
                job_disk_mib: None,
            };
            let mut telemetry = row(
                "d1",
                Class::Medium,
                "job",
                Conclusion::Success,
                FailureClass::Unknown,
            )
            .telemetry;
            telemetry.job_name = format!("job-{n}");
            telemetry.run_id = 9;
            s.record_telemetry(&lease, &telemetry, 10, i64::try_from(n).unwrap())
                .await
                .unwrap();
        }

        let (jobs, truncated) = s.queue_timing_for_run(9, 1).await.unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(truncated);
        let (jobs, truncated) = s.queue_timing_for_run(9, 2).await.unwrap();
        assert_eq!(jobs.len(), 2);
        assert!(!truncated);
    }

    #[tokio::test]
    async fn pending_job_identity_survives_restart_and_expires_with_telemetry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queen.sqlite");
        let s = Store::open(&path).await.unwrap();
        s.enroll("d1", "h", 0).await.unwrap();
        let lease = LeaseRow {
            id: "l1".into(),
            drone: "d1".into(),
            class: Class::Light,
            scope: Scope::Pr,
            labels: vec![],
            runner_name: "borg-d1-l1".into(),
            runner_id: 123,
            jit_config: None,
            state: crate::store::LeaseStatus::Running,
            created_at: 1,
            expires_at: 500,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        };
        s.insert_lease(&lease).await.unwrap();
        s.remember_job(&lease, "example-org/app", 77, 100)
            .await
            .unwrap();
        s.remember_job(&lease, "other/repo", 88, 200).await.unwrap();
        s.pool.close().await;
        let reopened = Store::open(&path).await.unwrap();
        let pending = reopened.pending_jobs().await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            (&pending[0].0.id, pending[0].1.as_str(), pending[0].2),
            (&lease.id, "example-org/app", 77)
        );
        reopened.prune_telemetry(101).await.unwrap();
        assert!(reopened.pending_jobs().await.unwrap().is_empty());
        reopened
            .remember_job(&lease, "example-org/app", 77, 200)
            .await
            .unwrap();
        assert_eq!(reopened.remove_drone("d1").await.unwrap(), Some(1));
        assert!(reopened.pending_jobs().await.unwrap().is_empty());
        assert!(reopened.lease(&lease.id).await.unwrap().is_none());
        assert!(reopened.drones().await.unwrap().is_empty());
    }
}
