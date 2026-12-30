//! Watch a repository's branch and pull-request heads with `git ls-remote`.
//!
//! Off unless the queen config has `heads`. Every `poll_secs` the leader asks
//! the first of `urls` that answers for its refs, compares them with the heads
//! it stored, and appends one row per created, moved or deleted ref to a log
//! that survives a restart. A reader keeps its own position in that log, so a
//! head that changed while the queen was down is seen once it is back.
//!
//! The first complete read of a repository only stores what is there: the
//! thousands of refs that already exist are not changes. A source that cannot
//! be read changes nothing; the next URL is tried, and `/status` `heads` shows
//! which one answered and the last failure.
//!
//! No GitHub API call is made. A `https://github.com/` URL is read with the
//! queen's `mirror_auth` App token when one is configured.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::store::{Store, StoreError};

fn default_poll_secs() -> u64 {
    5
}

fn default_refs() -> Vec<String> {
    vec!["refs/heads/*".to_owned(), "refs/pull/*/head".to_owned()]
}

fn default_git() -> String {
    "git".to_owned()
}

/// Bounds for `poll_secs`.
pub const POLL_SECS: std::ops::RangeInclusive<u64> = 1..=3600;
/// Seconds one `git ls-remote` may take.
const LS_REMOTE_TIMEOUT: Duration = Duration::from_secs(30);
/// Most refs one answer may hold; a larger answer is refused whole.
const MAX_REFS: usize = 500_000;
/// Seconds a logged change is kept.
const KEEP_CHANGES_SECS: i64 = 7 * 24 * 3600;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadsSettings {
    /// The repository watched, as `owner/name`.
    pub repo: String,
    /// Where its refs are read, in order of preference (our own git copy
    /// first, GitHub as the fallback). Each pass uses the first that answers.
    pub urls: Vec<String>,
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    /// The ref patterns asked for.
    #[serde(default = "default_refs")]
    pub refs: Vec<String>,
    #[serde(default = "default_git")]
    pub git: String,
}

impl HeadsSettings {
    /// What is wrong with the settings, if anything.
    pub fn problem(&self) -> Option<String> {
        if self.repo.split('/').count() != 2 || self.repo.split('/').any(str::is_empty) {
            return Some(format!("heads.repo {:?} is not owner/name", self.repo));
        }
        if self.urls.is_empty() {
            return Some("heads.urls is empty".to_owned());
        }
        if let Some(url) = self
            .urls
            .iter()
            .find(|u| u.is_empty() || u.starts_with('-'))
        {
            return Some(format!("heads.urls has {url:?}, which is not a git URL"));
        }
        if self.refs.is_empty() || self.refs.iter().any(|r| !r.starts_with("refs/")) {
            return Some("heads.refs must be patterns under refs/".to_owned());
        }
        if !POLL_SECS.contains(&self.poll_secs) {
            return Some(format!(
                "heads.poll_secs is {}, outside {}..={}",
                self.poll_secs,
                POLL_SECS.start(),
                POLL_SECS.end()
            ));
        }
        None
    }
}

/// One ref that was created, moved or deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeadChange {
    /// Position in the log; a reader asks for changes after the last it saw.
    pub seq: i64,
    pub repo: String,
    pub ref_name: String,
    /// Absent for a new ref.
    pub old_sha: Option<String>,
    /// Absent for a deleted ref.
    pub new_sha: Option<String>,
    pub at: i64,
}

/// What one complete read did to the stored heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct Applied {
    /// The repository had no stored heads: they were stored, none logged.
    pub seeded: bool,
    pub changed: usize,
    pub tracked: usize,
}

/// The pull request a ref is the head of (`refs/pull/<n>/head`).
pub fn pull_of(ref_name: &str) -> Option<u64> {
    ref_name
        .strip_prefix("refs/pull/")?
        .strip_suffix("/head")?
        .parse()
        .ok()
}

/// `git ls-remote` output as ref → commit. Anything that is not
/// `<40 or 64 hex>\t<ref>` on every line is refused whole: half an answer
/// would read as deleted refs.
pub fn parse_ls_remote(text: &str) -> Result<BTreeMap<String, String>, String> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let Some((sha, name)) = line.split_once('\t') else {
            return Err("an ls-remote line has no tab".to_owned());
        };
        let hex = matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit());
        if !hex || !name.starts_with("refs/") || name.len() > 1024 {
            return Err("an ls-remote line is not `<sha>\\t<ref>`".to_owned());
        }
        // A peeled tag (`refs/tags/v1^{}`) is not a ref of its own.
        if name.ends_with("^{}") {
            continue;
        }
        if out.len() == MAX_REFS {
            return Err(format!("more than {MAX_REFS} refs"));
        }
        out.insert(name.to_owned(), sha.to_ascii_lowercase());
    }
    Ok(out)
}

/// The `-c` value that reads a `https://github.com/` URL as an App
/// installation. Given per command, so the token is never stored.
pub fn github_auth_config(token: &str) -> String {
    use base64::Engine as _;
    let basic = base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"));
    format!("http.extraheader=AUTHORIZATION: basic {basic}")
}

/// Read `refs` of `url`. `auth` is a `-c` value (an authorization header) and
/// never appears in the error.
pub async fn ls_remote(
    git: &str,
    url: &str,
    refs: &[String],
    auth: Option<&str>,
) -> Result<BTreeMap<String, String>, String> {
    #[allow(
        clippy::disallowed_methods,
        reason = "the configured git binary with a fixed ls-remote command; the URL and refs follow --"
    )]
    let mut cmd = tokio::process::Command::new(git);
    if let Some(auth) = auth {
        cmd.args(["-c", auth]);
    }
    cmd.args(["ls-remote", "--refs", "--", url])
        .args(refs)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        // A pass abandoned at shutdown or on timeout takes git with it.
        .kill_on_drop(true);
    let out = tokio::time::timeout(LS_REMOTE_TIMEOUT, cmd.output())
        .await
        .map_err(|_| format!("no answer within {}s", LS_REMOTE_TIMEOUT.as_secs()))?
        .map_err(|e| format!("{git}: {e}"))?;
    if !out.status.success() {
        return Err(format!("git ls-remote ended with {}", out.status));
    }
    let text = String::from_utf8(out.stdout).map_err(|_| "the answer is not UTF-8".to_owned())?;
    parse_ls_remote(&text)
}

impl Store {
    /// Make the stored heads of `repo` equal `heads` (one complete read) and
    /// log what changed, in one transaction. The first read of a repository
    /// logs nothing.
    pub async fn apply_heads(
        &self,
        repo: &str,
        heads: &BTreeMap<String, String>,
        now: i64,
    ) -> Result<Applied, StoreError> {
        let mut tx = self.pool.begin().await?;
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT ref, sha FROM watched_heads WHERE repo = ?")
            .bind(repo)
            .fetch_all(&mut *tx)
            .await?;
        let stored: BTreeMap<String, String> =
            rows.iter().map(|r| (r.get("ref"), r.get("sha"))).collect();
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let seeded_before = sqlx::query("SELECT 1 FROM watched_repos WHERE repo = ?")
            .bind(repo)
            .fetch_optional(&mut *tx)
            .await?
            .is_some();
        let mut changed = 0usize;
        for (name, sha) in heads {
            let old = stored.get(name);
            if old == Some(sha) {
                continue;
            }
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("INSERT INTO watched_heads (repo, ref, sha, changed_at) VALUES (?, ?, ?, ?) ON CONFLICT (repo, ref) DO UPDATE SET sha = excluded.sha, changed_at = excluded.changed_at")
                .bind(repo)
                .bind(name)
                .bind(sha)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            if seeded_before {
                log_change(&mut tx, repo, name, old.map(String::as_str), Some(sha), now).await?;
                changed += 1;
            }
        }
        for (name, old) in stored.iter().filter(|(name, _)| !heads.contains_key(*name)) {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("DELETE FROM watched_heads WHERE repo = ? AND ref = ?")
                .bind(repo)
                .bind(name)
                .execute(&mut *tx)
                .await?;
            log_change(&mut tx, repo, name, Some(old), None, now).await?;
            changed += 1;
        }
        if !seeded_before {
            // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
            sqlx::query("INSERT INTO watched_repos (repo, seeded_at) VALUES (?, ?)")
                .bind(repo)
                .bind(now)
                .execute(&mut *tx)
                .await?;
        }
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query("DELETE FROM head_changes WHERE at < ?")
            .bind(now - KEEP_CHANGES_SECS)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Applied {
            seeded: !seeded_before,
            changed,
            tracked: heads.len(),
        })
    }

    /// Logged changes after position `after`, oldest first, at most `limit`.
    pub async fn head_changes_after(
        &self,
        after: i64,
        limit: u32,
    ) -> Result<Vec<HeadChange>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT seq, repo, ref, old_sha, new_sha, at FROM head_changes WHERE seq > ? ORDER BY seq LIMIT ?")
            .bind(after)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.iter().map(change_from_row).collect())
    }

    /// The newest logged changes, newest first.
    pub async fn recent_head_changes(&self, limit: u32) -> Result<Vec<HeadChange>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query("SELECT seq, repo, ref, old_sha, new_sha, at FROM head_changes ORDER BY seq DESC LIMIT ?")
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.iter().map(change_from_row).collect())
    }

    /// The stored commit of `ref_name`, if the ref exists.
    pub async fn watched_head(
        &self,
        repo: &str,
        ref_name: &str,
    ) -> Result<Option<String>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let row = sqlx::query("SELECT sha FROM watched_heads WHERE repo = ? AND ref = ?")
            .bind(repo)
            .bind(ref_name)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get("sha")))
    }
}

fn change_from_row(r: &sqlx::sqlite::SqliteRow) -> HeadChange {
    HeadChange {
        seq: r.get("seq"),
        repo: r.get("repo"),
        ref_name: r.get("ref"),
        old_sha: r.get("old_sha"),
        new_sha: r.get("new_sha"),
        at: r.get("at"),
    }
}

async fn log_change(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    repo: &str,
    name: &str,
    old: Option<&str>,
    new: Option<&str>,
    now: i64,
) -> Result<(), StoreError> {
    // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
    sqlx::query(
        "INSERT INTO head_changes (repo, ref, old_sha, new_sha, at) VALUES (?, ?, ?, ?, ?)",
    )
    .bind(repo)
    .bind(name)
    .bind(old)
    .bind(new)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `/status` `heads`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct HeadsView {
    pub repo: String,
    /// The URL that answered the last complete read.
    pub source: Option<String>,
    pub last_ok_at: Option<i64>,
    /// Why the last pass read nothing, or why a preferred URL was passed
    /// over. Cleared by a pass whose first URL answers.
    pub last_error: Option<String>,
    pub tracked: usize,
    /// Changes logged since this queen started.
    pub changes: u64,
    pub last_change_at: Option<i64>,
}

/// The watcher: settings plus what `/status` shows.
#[derive(Debug)]
pub struct HeadWatcher {
    settings: HeadsSettings,
    view: std::sync::Mutex<HeadsView>,
}

impl HeadWatcher {
    pub fn new(settings: HeadsSettings) -> Self {
        let view = HeadsView {
            repo: settings.repo.clone(),
            ..HeadsView::default()
        };
        Self {
            settings,
            view: std::sync::Mutex::new(view),
        }
    }

    pub fn settings(&self) -> &HeadsSettings {
        &self.settings
    }

    pub fn view(&self) -> HeadsView {
        self.view.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// One pass: read the first URL that answers and store what it says.
    /// `github_auth` is the `-c` value for `https://github.com/` URLs.
    /// Returns what was applied, or `None` when no URL answered (nothing was
    /// changed).
    pub async fn pass(
        &self,
        store: &Store,
        github_auth: Option<&str>,
        now: i64,
    ) -> Result<Option<Applied>, StoreError> {
        let s = &self.settings;
        let mut failures = Vec::new();
        for (i, url) in s.urls.iter().enumerate() {
            let auth = github_auth.filter(|_| url.starts_with("https://github.com/"));
            match ls_remote(&s.git, url, &s.refs, auth).await {
                Ok(heads) => {
                    let applied = store.apply_heads(&s.repo, &heads, now).await?;
                    let mut v = self.view.lock().unwrap_or_else(|e| e.into_inner());
                    v.source = Some(url.clone());
                    v.last_ok_at = Some(now);
                    v.tracked = applied.tracked;
                    v.last_error = (!failures.is_empty()).then(|| failures.join("; "));
                    if applied.changed > 0 {
                        v.changes = v.changes.saturating_add(applied.changed as u64);
                        v.last_change_at = Some(now);
                    }
                    return Ok(Some(applied));
                }
                Err(e) => failures.push(format!("source {}: {e}", i + 1)),
            }
        }
        let mut v = self.view.lock().unwrap_or_else(|e| e.into_inner());
        v.last_error = Some(failures.join("; "));
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "cccccccccccccccccccccccccccccccccccccccc";

    fn heads(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(name, sha)| ((*name).to_owned(), (*sha).to_owned()))
            .collect()
    }

    #[test]
    fn ls_remote_output_is_parsed_whole_or_refused() {
        let text = format!("{A}\trefs/heads/main\n{B}\trefs/pull/7/head\n{C}\trefs/tags/v1^{{}}\n");
        assert_eq!(
            parse_ls_remote(&text).unwrap(),
            heads(&[("refs/heads/main", A), ("refs/pull/7/head", B)])
        );
        assert!(parse_ls_remote("").unwrap().is_empty());
        for bad in [
            format!("{A} refs/heads/main\n"),
            format!("{A}\tHEAD\n"),
            format!("{}\trefs/heads/main\n", &A[..39]),
            format!("{A}\trefs/heads/main\nfatal: the remote end hung up\n"),
            format!("{}z\trefs/heads/main\n", &A[..39]),
        ] {
            assert!(parse_ls_remote(&bad).is_err(), "{bad:?}");
        }
        assert_eq!(
            github_auth_config("t"),
            "http.extraheader=AUTHORIZATION: basic eC1hY2Nlc3MtdG9rZW46dA=="
        );
        assert_eq!(pull_of("refs/pull/7/head"), Some(7));
        assert_eq!(pull_of("refs/pull/7/merge"), None);
        assert_eq!(pull_of("refs/heads/pull/7/head"), None);
    }

    #[test]
    fn settings_are_checked() {
        let ok = HeadsSettings {
            repo: "example-org/app".to_owned(),
            urls: vec!["https://git.example.test/app.git".to_owned()],
            poll_secs: 5,
            refs: default_refs(),
            git: default_git(),
        };
        assert_eq!(ok.problem(), None);
        let bad = [
            HeadsSettings {
                repo: "app".to_owned(),
                ..ok.clone()
            },
            HeadsSettings {
                urls: Vec::new(),
                ..ok.clone()
            },
            HeadsSettings {
                urls: vec!["--upload-pack=x".to_owned()],
                ..ok.clone()
            },
            HeadsSettings {
                poll_secs: 0,
                ..ok.clone()
            },
            HeadsSettings {
                refs: vec!["HEAD".to_owned()],
                ..ok.clone()
            },
        ];
        for s in bad {
            assert!(s.problem().is_some(), "{s:?}");
        }
    }

    #[tokio::test]
    async fn the_first_read_seeds_and_later_reads_log_each_change_once() {
        let store = Store::open_in_memory().await.unwrap();
        let repo = "example-org/app";
        let first = heads(&[("refs/heads/main", A), ("refs/pull/1/head", B)]);
        assert_eq!(
            store.apply_heads(repo, &first, 100).await.unwrap(),
            Applied {
                seeded: true,
                changed: 0,
                tracked: 2
            }
        );
        assert!(store.head_changes_after(0, 100).await.unwrap().is_empty());
        // The same answer again changes nothing.
        assert_eq!(
            store.apply_heads(repo, &first, 105).await.unwrap().changed,
            0
        );

        // One head moves, one appears, one goes.
        let second = heads(&[("refs/heads/main", C), ("refs/pull/2/head", B)]);
        let applied = store.apply_heads(repo, &second, 110).await.unwrap();
        assert_eq!(
            (applied.seeded, applied.changed, applied.tracked),
            (false, 3, 2)
        );
        let log = store.head_changes_after(0, 100).await.unwrap();
        let seen: Vec<_> = log
            .iter()
            .map(|c| {
                (
                    c.ref_name.as_str(),
                    c.old_sha.as_deref(),
                    c.new_sha.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            seen,
            [
                ("refs/heads/main", Some(A), Some(C)),
                ("refs/pull/2/head", None, Some(B)),
                ("refs/pull/1/head", Some(B), None),
            ]
        );
        assert_eq!(
            store
                .watched_head(repo, "refs/heads/main")
                .await
                .unwrap()
                .as_deref(),
            Some(C)
        );
        assert_eq!(
            store.watched_head(repo, "refs/pull/1/head").await.unwrap(),
            None
        );
        // A reader resumes after the last change it saw.
        assert_eq!(
            store.head_changes_after(log[1].seq, 100).await.unwrap(),
            log[2..]
        );
        assert_eq!(store.recent_head_changes(1).await.unwrap(), log[2..]);

        // A repository that was seeded empty still logs its first ref, and
        // another repository is seeded on its own.
        store
            .apply_heads("example-org/empty", &heads(&[]), 120)
            .await
            .unwrap();
        let grown = store
            .apply_heads("example-org/empty", &heads(&[("refs/heads/main", A)]), 121)
            .await
            .unwrap();
        assert_eq!((grown.seeded, grown.changed), (false, 1));

        // Old log rows are dropped; the stored heads stay.
        store
            .apply_heads(repo, &second, 110 + KEEP_CHANGES_SECS + 20)
            .await
            .unwrap();
        assert!(store.head_changes_after(0, 100).await.unwrap().is_empty());
        assert_eq!(
            store
                .watched_head(repo, "refs/pull/2/head")
                .await
                .unwrap()
                .as_deref(),
            Some(B)
        );
    }
}
