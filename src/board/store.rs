//! The board's rows, beside the units they describe.
//!
//! A test or error is "failing on main" by the newest evidence, where newest
//! is the commit's own time and then the time the run ended, so a slow run of
//! an older commit can neither reopen nor close what a newer commit decided.
//! Every row ends by itself: nothing here has to be cleaned up by hand.

use sqlx::Row;

use super::log::{self, Findings};
use super::{About, Answer, Known, MainFailure, NewPost, Post, Run, names_failure, same_crate};
use crate::classes::Scope;
use crate::store::{Store, StoreError};
use crate::units::{Unit, UnitState};

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS board_posts (
    id         TEXT PRIMARY KEY,
    author     TEXT NOT NULL,
    body       TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS board_runs (
    unit_id      TEXT NOT NULL,
    client       TEXT NOT NULL,
    lane         TEXT NOT NULL,
    commit_sha   TEXT,
    committed_at INTEGER,
    at           INTEGER NOT NULL,
    PRIMARY KEY (unit_id, client, lane)
);
CREATE TABLE IF NOT EXISTS board_failures (
    what     TEXT NOT NULL,
    unit_id  TEXT NOT NULL,
    tree_sha TEXT NOT NULL,
    at       INTEGER NOT NULL,
    PRIMARY KEY (what, unit_id)
);
CREATE TABLE IF NOT EXISTS board_main (
    what         TEXT PRIMARY KEY,
    failing      INTEGER NOT NULL,
    is_error     INTEGER NOT NULL,
    commit_sha   TEXT,
    committed_at INTEGER NOT NULL,
    ended_at     INTEGER NOT NULL,
    first_at     INTEGER NOT NULL,
    argv         TEXT NOT NULL,
    uncompiled   TEXT NOT NULL
);
";

/// How long a failure and a run's sender are remembered.
const KEEP_SECS: i64 = 86_400;
/// Live posts of one client, and of everyone. Many lanes can share a client.
const MAX_PER_AUTHOR: usize = 150;
const MAX_POSTS: usize = 500;
/// Most of each kind of line in one answer.
const MAX_LINES: usize = 5;
/// Log bytes read back from a finished unit.
const MAX_LOG: usize = 16 << 20;

/// What became of a request to end a post.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closed {
    Yes,
    NotFound,
    NotYours,
}

/// A failure on the default branch as stored.
struct MainRow {
    what: String,
    commit: Option<String>,
    committed_at: i64,
    ended_at: i64,
    first_at: i64,
    argv: Vec<String>,
    uncompiled: Vec<String>,
    is_error: bool,
}

/// What a finished unit shows about the default branch.
struct Evidence {
    argv: Vec<String>,
    exit_code: i32,
    found: Findings,
}

impl Evidence {
    /// Whether it passed what `row` failed.
    fn passes(&self, row: &MainRow) -> bool {
        if row.is_error {
            self.exit_code == 0 && log::covers(&self.argv, &row.argv, &row.uncompiled)
        } else {
            self.found.passed_tests.contains(&row.what)
        }
    }
}

/// Who asked for a unit and at which commit.
#[derive(Debug, Clone)]
struct Sender {
    lane: String,
    commit: Option<String>,
    committed_at: Option<i64>,
}

fn corrupt(e: &serde_json::Error) -> StoreError {
    StoreError::Corrupt(e.to_string())
}

// formal: begin board_known_failures/check_board.supersedes
/// Whether evidence from a run that just ended outranks what is stored: an
/// older commit never does, and on one commit the later run does.
fn supersedes(committed_at: i64, stored: i64) -> bool {
    committed_at >= stored
}
// formal: end board_known_failures/check_board.supersedes

/// Keep the first `MAX_LINES` and count the rest.
fn keep<T>(list: &mut Vec<T>, more: &mut u32) {
    let extra = list.len().saturating_sub(MAX_LINES);
    *more = more.saturating_add(u32::try_from(extra).unwrap_or(u32::MAX));
    list.truncate(MAX_LINES);
}

impl Store {
    async fn board_prune(&self, now: i64) -> Result<(), StoreError> {
        for (sql, before) in [
            ("DELETE FROM board_posts WHERE expires_at <= ?", now),
            ("DELETE FROM board_runs WHERE at < ?", now - 2 * KEEP_SECS),
            ("DELETE FROM board_failures WHERE at < ?", now - KEEP_SECS),
            ("DELETE FROM board_main WHERE ended_at < ?", now - KEEP_SECS),
        ] {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query(sql).bind(before).execute(&self.pool).await?;
        }
        Ok(())
    }

    /// Live posts, newest first.
    pub async fn board_posts(&self, now: i64) -> Result<Vec<Post>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT id, author, body, created_at, expires_at FROM board_posts WHERE expires_at > ? ORDER BY created_at DESC, id")
            .bind(now)
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|r| {
                Ok(Post {
                    id: r.get("id"),
                    author: r.get("author"),
                    created_at: r.get("created_at"),
                    expires_at: r.get("expires_at"),
                    body: serde_json::from_str(&r.get::<String, _>("body"))
                        .map_err(|e| corrupt(&e))?,
                })
            })
            .collect()
    }

    /// Store a checked post. The same author and lane posting about the same
    /// subject again replaces the earlier post. `None` when the board is full.
    pub async fn board_add(
        &self,
        author: &str,
        body: NewPost,
        now: i64,
    ) -> Result<Option<Post>, StoreError> {
        self.board_prune(now).await?;
        let live = self.board_posts(now).await?;
        let replaced: Vec<&Post> = live
            .iter()
            .filter(|p| p.author == author && p.body.same_subject(&body))
            .collect();
        let own = live.iter().filter(|p| p.author == author).count();
        if replaced.is_empty() && (own >= MAX_PER_AUTHOR || live.len() >= MAX_POSTS) {
            return Ok(None);
        }
        for old in replaced {
            self.board_delete(&old.id).await?;
        }
        let hours = body.hours.unwrap_or_else(|| body.kind.default_hours());
        let post = Post {
            id: crate::queen::new_unit_id().replacen("u-", "b-", 1),
            author: author.to_owned(),
            created_at: now,
            expires_at: now + i64::from(hours) * 3600,
            body,
        };
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("INSERT INTO board_posts (id, author, body, created_at, expires_at) VALUES (?, ?, ?, ?, ?)")
            .bind(&post.id)
            .bind(author)
            .bind(serde_json::to_string(&post.body).map_err(|e| corrupt(&e))?)
            .bind(now)
            .bind(post.expires_at)
            .execute(&self.pool)
            .await?;
        Ok(Some(post))
    }

    async fn board_delete(&self, id: &str) -> Result<(), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM board_posts WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// End a post early. Only the client that wrote it may.
    pub async fn board_close(
        &self,
        id: &str,
        client: &str,
        now: i64,
    ) -> Result<Closed, StoreError> {
        let live = self.board_posts(now).await?;
        let Some(post) = live.iter().find(|p| p.id == id) else {
            return Ok(Closed::NotFound);
        };
        if post.author != client {
            return Ok(Closed::NotYours);
        }
        self.board_delete(id).await?;
        Ok(Closed::Yes)
    }

    /// Remember which lane asked for a unit, and at which commit.
    pub async fn board_sender(
        &self,
        unit: &str,
        client: &str,
        lane: &str,
        commit: Option<(&str, i64)>,
        now: i64,
    ) -> Result<(), StoreError> {
        self.board_prune(now).await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("INSERT OR REPLACE INTO board_runs (unit_id, client, lane, commit_sha, committed_at, at) VALUES (?, ?, ?, ?, ?, ?)")
            .bind(unit)
            .bind(client)
            .bind(lane)
            .bind(commit.map(|(sha, _)| sha))
            // A commit from the future would outrank every later run.
            .bind(commit.map(|(_, at)| at.min(now)))
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn board_senders(&self, unit: &str) -> Result<Vec<Sender>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT lane, commit_sha, committed_at FROM board_runs WHERE unit_id = ? ORDER BY at, client, lane")
            .bind(unit)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .iter()
            .map(|r| Sender {
                lane: r.get("lane"),
                commit: r.get("commit_sha"),
                committed_at: r.get("committed_at"),
            })
            .collect())
    }

    async fn board_findings(&self, unit: &str) -> Result<Findings, StoreError> {
        let log = self.read_unit_log(unit, 0, MAX_LOG).await?;
        Ok(log::read(&String::from_utf8_lossy(&log)))
    }

    /// Read what a finished unit says failed, and for a default-branch unit
    /// what it says passes again.
    pub async fn board_observe(
        &self,
        unit: &Unit,
        exit_code: i32,
        now: i64,
    ) -> Result<(), StoreError> {
        if exit_code == 0 && unit.scope != Scope::Main {
            return Ok(());
        }
        self.board_prune(now).await?;
        let found = self.board_findings(&unit.id).await?;
        if exit_code != 0 {
            for what in found.failures() {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query("INSERT OR REPLACE INTO board_failures (what, unit_id, tree_sha, at) VALUES (?, ?, ?, ?)")
                    .bind(what)
                    .bind(&unit.id)
                    .bind(&unit.tree_sha)
                    .bind(now)
                    .execute(&self.pool)
                    .await?;
            }
        }
        if unit.scope != Scope::Main {
            return Ok(());
        }
        let senders = self.board_senders(&unit.id).await?;
        let named = !senders.is_empty();
        let newest = senders
            .into_iter()
            .filter_map(|s| Some((s.committed_at?, s.commit)))
            .max();
        // Its sender said it runs no default-branch commit, such as a fix
        // tested in `main` scope before it merges.
        if named && newest.is_none() {
            return Ok(());
        }
        let seen = Evidence {
            argv: unit.argv.clone(),
            exit_code,
            found,
        };
        // formal: begin board_known_failures/check_board.board
        if exit_code != 0 {
            // With no commit time, the commit is at most as new as the unit.
            let (committed_at, commit) = newest.clone().unwrap_or((unit.created_at, None));
            // A pass that closed nothing left no row, so a newer one is looked
            // up in the units themselves.
            let newer = self.board_newer_evidence(committed_at).await?;
            for what in seen.found.failures() {
                let row = MainRow {
                    what: what.clone(),
                    commit: commit.clone(),
                    committed_at,
                    ended_at: now,
                    first_at: now,
                    argv: unit.argv.clone(),
                    uncompiled: seen.found.uncompiled.clone(),
                    is_error: seen.found.errors.contains(what),
                };
                if !newer.iter().any(|e| e.passes(&row)) {
                    self.board_open(&row).await?;
                }
            }
        }
        // A pass closes a failure only when the commit it ran is known.
        let Some((committed_at, commit)) = newest else {
            return Ok(());
        };
        for row in self.board_main_failing(now).await? {
            if seen.passes(&row) && supersedes(committed_at, row.committed_at) {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query("UPDATE board_main SET failing = 0, commit_sha = ?, committed_at = ?, ended_at = ? WHERE what = ?")
                    .bind(commit.as_deref())
                    .bind(committed_at)
                    .bind(now)
                    .bind(&row.what)
                    .execute(&self.pool)
                    .await?;
            }
        }
        // formal: end board_known_failures/check_board.board
        self.board_close_passing(&seen.found, committed_at, now)
            .await
    }

    /// Store a failure on the default branch, unless a row from a newer commit
    /// already decides it.
    async fn board_open(&self, row: &MainRow) -> Result<(), StoreError> {
        let at: Option<i64> =
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query_scalar("SELECT committed_at FROM board_main WHERE what = ?")
                .bind(&row.what)
                .fetch_optional(&self.pool)
                .await?;
        if at.is_some_and(|at| !supersedes(row.committed_at, at)) {
            return Ok(());
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("INSERT INTO board_main (what, failing, is_error, commit_sha, committed_at, ended_at, first_at, argv, uncompiled) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(what) DO UPDATE SET first_at = CASE WHEN failing = 1 THEN first_at ELSE excluded.first_at END, failing = 1, is_error = excluded.is_error, commit_sha = excluded.commit_sha, committed_at = excluded.committed_at, ended_at = excluded.ended_at, argv = excluded.argv, uncompiled = excluded.uncompiled")
            .bind(&row.what)
            .bind(i64::from(row.is_error))
            .bind(row.commit.as_deref())
            .bind(row.committed_at)
            .bind(row.ended_at)
            .bind(row.first_at)
            .bind(serde_json::to_string(&row.argv).map_err(|e| corrupt(&e))?)
            .bind(serde_json::to_string(&row.uncompiled).map_err(|e| corrupt(&e))?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// The ten newest finished default-branch units of commits after
    /// `committed_at`.
    async fn board_newer_evidence(&self, committed_at: i64) -> Result<Vec<Evidence>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let ids: Vec<String> = sqlx::query_scalar("SELECT u.id FROM units u JOIN board_runs r ON r.unit_id = u.id WHERE u.scope = 'main' AND u.state = 'done' AND r.committed_at > ? GROUP BY u.id ORDER BY MAX(r.committed_at) DESC LIMIT 10")
            .bind(committed_at)
            .fetch_all(&self.pool)
            .await?;
        let mut out = Vec::new();
        for id in ids {
            if let Some(unit) = self.unit(&id).await? {
                out.push(Evidence {
                    argv: unit.argv,
                    exit_code: unit.exit_code.unwrap_or(1),
                    found: self.board_findings(&id).await?,
                });
            }
        }
        Ok(out)
    }

    /// Drop each test that passes at `committed_at` from the broken posts
    /// written before that commit, and end a post that has none left. Only an
    /// exact name counts: closing the wrong note is worse than keeping it.
    async fn board_close_passing(
        &self,
        found: &Findings,
        committed_at: i64,
        now: i64,
    ) -> Result<(), StoreError> {
        let passed: std::collections::HashSet<&str> = found
            .passed_tests
            .iter()
            .flat_map(|what| [what.as_str(), what.split(" (").next().unwrap_or(what)])
            .collect();
        for mut post in self.board_posts(now).await? {
            let before = post.body.tests.len();
            if post.body.kind != super::Kind::Broken || post.created_at > committed_at {
                continue;
            }
            post.body.tests.retain(|t| !passed.contains(t.as_str()));
            if post.body.tests.is_empty() {
                self.board_delete(&post.id).await?;
            } else if post.body.tests.len() < before {
                // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
                sqlx::query("UPDATE board_posts SET body = ? WHERE id = ?")
                    .bind(serde_json::to_string(&post.body).map_err(|e| corrupt(&e))?)
                    .bind(&post.id)
                    .execute(&self.pool)
                    .await?;
            }
        }
        Ok(())
    }

    async fn board_main_failing(&self, now: i64) -> Result<Vec<MainRow>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT * FROM board_main WHERE failing = 1 AND ended_at >= ? ORDER BY ended_at DESC, what")
            .bind(now - KEEP_SECS)
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|r| {
                let words = |column: &str| {
                    serde_json::from_str(&r.get::<String, _>(column)).map_err(|e| corrupt(&e))
                };
                Ok(MainRow {
                    what: r.get("what"),
                    commit: r.get("commit_sha"),
                    committed_at: r.get("committed_at"),
                    ended_at: r.get("ended_at"),
                    first_at: r.get("first_at"),
                    argv: words("argv")?,
                    uncompiled: words("uncompiled")?,
                    is_error: r.get::<i64, _>("is_error") != 0,
                })
            })
            .collect()
    }

    /// Other trees `what` failed on in the last day, and who ran them.
    async fn board_elsewhere(
        &self,
        what: &str,
        tree: &str,
        now: i64,
    ) -> Result<(u32, Vec<String>), StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT f.tree_sha AS tree, r.lane AS lane FROM board_failures f LEFT JOIN board_runs r ON r.unit_id = f.unit_id WHERE f.what = ? AND f.tree_sha != ? AND f.at >= ? ORDER BY f.at DESC LIMIT 200")
            .bind(what)
            .bind(tree)
            .bind(now - KEEP_SECS)
            .fetch_all(&self.pool)
            .await?;
        let trees: std::collections::HashSet<String> = rows.iter().map(|r| r.get("tree")).collect();
        let mut lanes: Vec<String> = Vec::new();
        for lane in rows
            .iter()
            .filter_map(|r| r.get::<Option<String>, _>("lane"))
        {
            if !lanes.contains(&lane) && lanes.len() < 4 {
                lanes.push(lane);
            }
        }
        Ok((u32::try_from(trees.len()).unwrap_or(u32::MAX), lanes))
    }

    /// Units for this commit or tree from the last day, then active units
    /// that build the same crates.
    async fn board_related_runs(
        &self,
        about: &About,
        viewer: Option<&str>,
        now: i64,
    ) -> Result<Vec<Run>, StoreError> {
        let mut units: Vec<(Unit, bool)> = Vec::new();
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM units WHERE created_at >= ?1 AND (tree_sha = ?2 OR id IN (SELECT unit_id FROM board_runs WHERE ?3 IS NOT NULL AND substr(commit_sha, 1, length(?3)) = ?3)) ORDER BY created_at DESC LIMIT 20")
            .bind(now - KEEP_SECS)
            .bind(about.tree.as_deref())
            .bind(about.sha.as_deref())
            .fetch_all(&self.pool)
            .await?;
        for id in ids {
            if let Some(unit) = self.unit(&id).await? {
                units.push((unit, true));
            }
        }
        for unit in self
            .units_in(&[UnitState::Queued, UnitState::Leased, UnitState::Running])
            .await?
        {
            let packages = crate::cargo_shim::parse(log::cargo_words(&unit.argv)).packages;
            let shares = about.all
                || about
                    .crates
                    .iter()
                    .any(|c| packages.iter().any(|p| same_crate(c, p)));
            if shares && !units.iter().any(|(u, _)| u.id == unit.id) {
                units.push((unit, false));
            }
        }
        let mut runs = Vec::new();
        for (unit, same_commit) in units {
            if about.unit.as_ref() == Some(&unit.id)
                || viewer.is_some_and(|client| client != unit.client)
            {
                continue;
            }
            let state = match (unit.state, unit.exit_code) {
                (UnitState::Queued | UnitState::Leased, _) => "queued",
                (UnitState::Running, _) => "running",
                (UnitState::Done, Some(0)) => "passed",
                (UnitState::Done, _) => "failed",
                // Cancelled or lost: it says nothing about the commit.
                (UnitState::Failed, _) => continue,
            };
            let senders = self.board_senders(&unit.id).await?;
            runs.push(Run {
                client: unit.client,
                commit: senders.iter().find_map(|s| s.commit.clone()),
                lanes: senders.into_iter().map(|s| s.lane).collect(),
                command: log::shown_command(&unit.argv),
                state: state.to_owned(),
                since: unit
                    .finished_at
                    .or(unit.started_at)
                    .unwrap_or(unit.created_at),
                same_commit,
                unit_id: unit.id,
            });
        }
        Ok(runs)
    }

    /// What someone about to do `about` should know, in a few entries.
    /// `viewer` limits units to that client's own (temporary clients).
    pub async fn board_about(
        &self,
        about: &About,
        viewer: Option<&str>,
        now: i64,
    ) -> Result<Answer, StoreError> {
        let mut about = about.clone();
        let mut answer = Answer {
            now,
            ..Answer::default()
        };
        let main = self.board_main_failing(now).await?;
        let mut known: Vec<Known> = Vec::new();
        let mut own_tree = about.tree.clone().unwrap_or_default();
        if let Some(id) = &about.unit
            && let Some(unit) = self.unit(id).await?
        {
            own_tree = unit.tree_sha;
            let found = self.board_findings(id).await?;
            about.tests.extend(found.failures().cloned());
        }
        for what in &about.tests {
            let on_main = main.iter().find(|m| names_failure(what, &m.what));
            let full = on_main.map_or(what.as_str(), |m| m.what.as_str());
            let (other_trees, lanes) = self.board_elsewhere(full, &own_tree, now).await?;
            if on_main.is_some() || other_trees > 0 {
                known.push(Known {
                    what: full.to_owned(),
                    main: on_main.map(MainRow::failure),
                    other_trees,
                    lanes,
                });
            }
        }
        for row in &main {
            if known.iter().any(|k| k.what == row.what) {
                continue;
            }
            if about.all || (about.unit.is_none() && row.touches(&about.crates)) {
                known.push(Known {
                    what: row.what.clone(),
                    main: Some(row.failure()),
                    other_trees: 0,
                    lanes: Vec::new(),
                });
            }
        }
        // Failing on main first, then the most widely shared.
        known.sort_by_key(|k| (k.main.is_none(), std::cmp::Reverse(k.other_trees)));
        answer.known = known;
        if about.unit.is_none() {
            answer.runs = self.board_related_runs(&about, viewer, now).await?;
        }
        // Posts about a shown failure belong in the answer too.
        about
            .tests
            .extend(answer.known.iter().map(|k| k.what.clone()));
        answer.posts = self
            .board_posts(now)
            .await?
            .into_iter()
            .filter(|p| p.concerns(&about))
            // A run that just failed asks only about its failures.
            .filter(|p| about.unit.is_none() || !p.body.tests.is_empty())
            .collect();
        // A post that names its subject before one about everything.
        answer.posts.sort_by_key(|p| p.body.names_nothing());
        if !about.all {
            keep(&mut answer.known, &mut answer.more);
            keep(&mut answer.runs, &mut answer.more);
            keep(&mut answer.posts, &mut answer.more);
        }
        Ok(answer)
    }
}

impl MainRow {
    fn failure(&self) -> MainFailure {
        MainFailure {
            commit: self.commit.clone(),
            first_at: self.first_at,
            last_at: self.ended_at,
        }
    }

    /// Whether it was found building one of `crates`.
    fn touches(&self, crates: &[String]) -> bool {
        let packages = crate::cargo_shim::parse(log::cargo_words(&self.argv)).packages;
        let named: Vec<&String> = if self.uncompiled.is_empty() {
            packages.iter().collect()
        } else {
            self.uncompiled.iter().collect()
        };
        named
            .iter()
            .any(|n| crates.iter().any(|c| same_crate(n, c)))
    }
}
