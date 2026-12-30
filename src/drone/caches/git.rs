//! Bare git mirrors: one per configured repository under
//! `<cache_root>/git/<owner>/<repo>.git`, refreshed on a timer and at lease
//! startup. Jobs learn the path from `BORG_GIT_MIRROR_<OWNER>_<REPO>`,
//! set only while the mirror exists, so they can fall back to a plain clone.
//!
//! A work unit's repository gets a mirror on first use when it is not
//! configured (same path, remote and credential rules), and the timer keeps
//! it current from then on; see [`GitMirrors::unit_mirror`].
//!
//! **Where a mirror fetches from.** The queen's git copy
//! ([`crate::git_copy`]) first, once a heartbeat has delivered its read
//! token, then the configured remote (GitHub). The copy is on our own
//! network, and it still answers when GitHub does not. A copy that fails is
//! skipped for [`COPY_RETRY_AFTER`], so an outage of the copy costs one
//! failed attempt a minute, not one per fetch.
//!
//! **Freshness is by object, not by clock.** A unit names the tree or commit
//! it needs. A mirror that already holds it is used as it is, with no fetch.
//! One that does not fetches exactly that object, and only when no source
//! serves it by id does it fall back to fetching every branch.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::drone::config::GitCaches;
use crate::drone::exec::Exec;
use crate::drone::fsops::FsOps;
use crate::mirror_auth::MirrorCredential;

/// A mirror refreshed this recently is not refreshed again for a new lease.
const MIN_REFRESH_GAP: Duration = Duration::from_secs(15);
/// Upper bound for one mirror refresh (the first clone of a large repository included).
const REFRESH_TIMEOUT: Duration = Duration::from_secs(1800);
/// Upper bound for fetching one object by id from the queen's git copy.
/// Past it the copy counts as down and the next source is tried.
const COPY_OBJECT_TIMEOUT: Duration = Duration::from_secs(60);
/// After the copy failed, fetch from the configured remote only for this long.
const COPY_RETRY_AFTER: Duration = Duration::from_secs(60);
const BRANCHES: &str = "+refs/heads/*:refs/heads/*";
const PREFIX: &str = "BORG_GIT_MIRROR_";

/// Environment variable naming the mirror of `owner/repo`: upper-cased with
/// every non-alphanumeric character replaced by `_`
/// (`example-org/app` becomes `BORG_GIT_MIRROR_EXAMPLE_ORG_APP`).
pub fn mirror_var(repo: &str) -> String {
    let body: String = repo
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("{PREFIX}{body}")
}

/// Whether `repo` is a plain `owner/name` that is safe as a path below the
/// git cache and in a remote URL: two components of ASCII letters, digits,
/// `-`, `_` and `.`, neither `.` nor `..` nor starting with `-`. Repository
/// names reach the drone from the queen, so they are checked here again.
pub fn valid_repo(repo: &str) -> bool {
    let part = |p: &str| {
        !p.is_empty()
            && p.len() <= 100
            && p != "."
            && p != ".."
            && !p.starts_with('-')
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    let mut parts = repo.split('/');
    matches!(
        (parts.next(), parts.next(), parts.next()),
        (Some(owner), Some(name), None) if part(owner) && part(name)
    )
}

/// `<cache_root>/git/<owner>/<repo>.git`
pub fn mirror_path(cache_root: &Path, repo: &str) -> PathBuf {
    cache_root.join("git").join(format!("{repo}.git"))
}

/// The URL a mirror fetches from: `base` and `owner/repo.git`, joined by `/`
/// unless `base` already ends in `/` or `:` (scp-style `git@host:`).
pub fn remote_url(base: &str, repo: &str) -> String {
    if base.ends_with('/') || base.ends_with(':') {
        format!("{base}{repo}.git")
    } else {
        format!("{base}/{repo}.git")
    }
}

const EXTRAHEADER: &str = "http.extraheader=";

/// `args` for a log line, with the credential header hidden.
fn redacted(args: &[&str]) -> String {
    args.iter()
        .map(|a| {
            if a.starts_with(EXTRAHEADER) {
                "http.extraheader=<redacted>"
            } else {
                a
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn base64(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The `-c` value that authenticates a fetch from GitHub over https as an
/// App installation. Passed per command, so the token is never written to the
/// mirror's config or the stored remote URL.
pub(crate) fn auth_header_config(token: &str) -> String {
    let basic = base64(format!("x-access-token:{token}").as_bytes());
    format!("{EXTRAHEADER}AUTHORIZATION: basic {basic}")
}

/// The `-c` value that authenticates a fetch from the queen's git copy.
fn copy_header_config(token: &str) -> String {
    format!("{EXTRAHEADER}Authorization: Bearer {token}")
}

/// Whether `oid` is safe as a git argument: 40 or 64 hex digits.
fn valid_oid(oid: &str) -> bool {
    matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit())
}

enum GitFailure {
    /// git ran and exited non-zero.
    Failed(String),
    /// git could not be started or ran out of time.
    Unreachable(String),
}

impl GitFailure {
    fn message(&self) -> &str {
        match self {
            Self::Failed(m) | Self::Unreachable(m) => m,
        }
    }
}

fn run_git(exec: &dyn Exec, git: &str, args: &[&str], deadline: Instant) -> Result<(), GitFailure> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(GitFailure::Unreachable(format!(
            "`git {}` not started: refresh deadline passed",
            redacted(args)
        )));
    }
    match exec.run_timed(git, args, left) {
        Ok(out) if out.success => Ok(()),
        Ok(_) => Err(GitFailure::Failed(format!(
            "`git {}` failed",
            redacted(args)
        ))),
        Err(e) => Err(GitFailure::Unreachable(format!("{git}: {e}"))),
    }
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

/// One place a mirror fetches from.
struct Source {
    /// `None` is the configured remote, fetched as `origin`.
    copy_url: Option<String>,
    auth: Option<String>,
}

impl Source {
    fn name(&self) -> &'static str {
        if self.copy_url.is_some() {
            "the queen's git copy"
        } else {
            "origin"
        }
    }
}

/// What one pass over a mirror did.
#[derive(Default)]
struct Synced {
    /// Every branch and tag was fetched from some source.
    refreshed: bool,
    /// The copy could not be reached or could not serve a full fetch.
    copy_failed: bool,
    errors: Vec<String>,
}

/// Create the mirror if needed and point it at `url`. Idempotent: a mirror
/// whose creation was interrupted (a `HEAD` without `objects` or `refs`) is
/// initialized again, which keeps whatever it already holds.
fn prepare_mirror(
    exec: &dyn Exec,
    fs_ops: &dyn FsOps,
    git: &str,
    path: &Path,
    url: &str,
    deadline: Instant,
) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs_ops
            .mkdir_p(parent)
            .map_err(|e| format!("{}: {e}", parent.display()))?;
    }
    let p = path.to_string_lossy();
    let step =
        |args: &[&str]| run_git(exec, git, args, deadline).map_err(|e| e.message().to_owned());
    let half_made = path.join("HEAD").exists()
        && !(path.join("objects").is_dir() && path.join("refs").is_dir());
    if !path.join("HEAD").exists() || half_made {
        step(&["init", "--bare", "--quiet", &p])?;
    }
    step(&["-C", &p, "config", "remote.origin.url", url])?;
    step(&["-C", &p, "config", "remote.origin.fetch", BRANCHES])?;
    // Objects only accumulate: a job borrowing them via alternates must never
    // see them pruned underneath it.
    step(&["-C", &p, "config", "gc.auto", "0"])
}

/// Run one fetch against `source`: `what` is everything after `fetch`'s
/// flags (the remote and any refspecs or object ids).
fn fetch_from(
    exec: &dyn Exec,
    git: &str,
    path: &Path,
    source: &Source,
    flags: &[&str],
    what: &[&str],
    deadline: Instant,
) -> Result<(), GitFailure> {
    let p = path.to_string_lossy();
    let mut args = vec![
        "-C",
        &p,
        "-c",
        "http.lowSpeedLimit=1000",
        "-c",
        "http.lowSpeedTime=60",
    ];
    if let Some(header) = &source.auth {
        args.extend(["-c", header.as_str()]);
    }
    args.push("fetch");
    args.extend(flags);
    args.push(source.copy_url.as_deref().unwrap_or("origin"));
    args.extend(what);
    run_git(exec, git, &args, deadline)
}

fn has_object(exec: &dyn Exec, git: &str, path: &Path, oid: &str) -> bool {
    let p = path.to_string_lossy();
    exec.run(
        git,
        &["-C", &p, "cat-file", "-e", &format!("{oid}^{{tree}}")],
    )
    .is_ok_and(|out| out.success)
}

/// Bring a mirror up to date from `sources`, in order.
///
/// With `want`, fetch exactly that object from the first source that serves
/// it and stop there. Otherwise, or when no source serves it by id and
/// `full` allows, fetch every branch and tag from the first source that
/// answers. A source that fails never stops the next one from being tried.
#[allow(clippy::too_many_arguments)]
fn sync_mirror(
    exec: &dyn Exec,
    fs_ops: &dyn FsOps,
    git: &str,
    path: &Path,
    url: &str,
    sources: &[Source],
    want: Option<&str>,
    full: bool,
    deadline: Instant,
) -> Synced {
    let mut done = Synced::default();
    if let Err(e) = prepare_mirror(exec, fs_ops, git, path, url, deadline) {
        done.errors.push(e);
        return done;
    }
    if let Some(oid) = want {
        for source in sources {
            let limit = if source.copy_url.is_some() {
                deadline.min(Instant::now() + COPY_OBJECT_TIMEOUT)
            } else {
                deadline
            };
            let flags = ["--no-tags", "--quiet"];
            match fetch_from(exec, git, path, source, &flags, &[oid], limit) {
                Ok(()) if has_object(exec, git, path, oid) => return done,
                Ok(()) => {}
                // The usual cause is a source that does not have the object
                // yet. The next source is asked.
                Err(GitFailure::Failed(_)) => {}
                Err(GitFailure::Unreachable(e)) => {
                    done.copy_failed |= source.copy_url.is_some();
                    done.errors.push(format!("{}: {e}", source.name()));
                }
            }
        }
    }
    if !full {
        return done;
    }
    for source in sources {
        if done.copy_failed && source.copy_url.is_some() {
            continue;
        }
        let flags = ["--prune", "--tags", "--force", "--quiet"];
        let what: &[&str] = if source.copy_url.is_some() {
            &[BRANCHES]
        } else {
            &[]
        };
        match fetch_from(exec, git, path, source, &flags, what, deadline) {
            Ok(()) => {
                done.refreshed = true;
                return done;
            }
            Err(e) => {
                done.copy_failed |= source.copy_url.is_some();
                done.errors
                    .push(format!("{}: {}", source.name(), e.message()));
            }
        }
    }
    done
}

/// The queen's git copy as this drone reaches it.
struct CopyAccess {
    /// `<queen url>/git`.
    base: String,
    /// The `-c` value carrying the read token.
    header: String,
    failed_at: Option<Instant>,
}

struct Mirror {
    repo: String,
    path: PathBuf,
    url: String,
    refreshed: Mutex<Option<Instant>>,
}

impl Mirror {
    fn new(cache_root: &Path, remote_base: &str, repo: &str) -> Self {
        Self {
            repo: repo.to_owned(),
            path: mirror_path(cache_root, repo),
            url: remote_url(remote_base, repo),
            refreshed: Mutex::new(None),
        }
    }
}

pub struct GitMirrors {
    git: String,
    exec: Arc<dyn Exec>,
    fs_ops: Arc<dyn FsOps>,
    mirrors: Vec<Arc<Mirror>>,
    /// Mirrors made for work units' repositories that are not configured.
    /// Never advertised to leases: only configured mirrors are.
    on_demand: std::sync::Mutex<BTreeMap<String, Arc<Mirror>>>,
    cache_root: PathBuf,
    remote_base: String,
    /// Fetch credentials apply only to an `https://` remote base.
    https: bool,
    /// The queen's latest token; memory only, replaced on each heartbeat.
    credential: std::sync::Mutex<Option<MirrorCredential>>,
    /// The queen's git copy, once a heartbeat named it; memory only.
    copy: std::sync::Mutex<Option<CopyAccess>>,
    /// Leases that were handed a mirror / ran without one.
    served: AtomicU64,
    missed: AtomicU64,
}

impl GitMirrors {
    pub fn new(
        cfg: &GitCaches,
        cache_root: &Path,
        exec: Arc<dyn Exec>,
        fs_ops: Arc<dyn FsOps>,
    ) -> Self {
        let mirrors = cfg
            .mirrors
            .iter()
            .map(|repo| Arc::new(Mirror::new(cache_root, &cfg.remote_base, repo)))
            .collect();
        Self {
            git: cfg.bin.clone(),
            exec,
            fs_ops,
            mirrors,
            on_demand: std::sync::Mutex::new(BTreeMap::new()),
            cache_root: cache_root.to_owned(),
            remote_base: cfg.remote_base.clone(),
            https: cfg.remote_base.starts_with("https://"),
            credential: std::sync::Mutex::new(None),
            copy: std::sync::Mutex::new(None),
            served: AtomicU64::new(0),
            missed: AtomicU64::new(0),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.mirrors.is_empty()
    }

    /// Keep the queen's latest credential. Returns true when mirrors were
    /// configured and no usable credential was held before, so the caller can
    /// refresh them now instead of at the next timer tick.
    pub fn set_credential(&self, credential: MirrorCredential) -> bool {
        let now = unix_now();
        let Ok(mut held) = self.credential.lock() else {
            return false;
        };
        let was_usable = held.as_ref().is_some_and(|c| c.expires_at > now);
        *held = Some(credential);
        !was_usable && !self.mirrors.is_empty() && self.https
    }

    /// The `-c` auth setting for `repo`, when a held credential covers it and
    /// has not expired; an expired one is dropped.
    fn auth_for(&self, repo: &str) -> Option<String> {
        if !self.https {
            return None;
        }
        let mut held = self.credential.lock().ok()?;
        if held.as_ref().is_some_and(|c| c.expires_at <= unix_now()) {
            *held = None;
        }
        let c = held.as_ref()?;
        c.repositories
            .iter()
            .any(|r| r == repo)
            .then(|| auth_header_config(c.token.expose()))
    }

    /// Fetch from the queen's git copy at `<queen_url>/git` before the
    /// configured remote, authenticated with `token`. Called on every
    /// heartbeat that carries the token; a changed queen URL or token
    /// replaces what is held and clears a remembered failure.
    pub fn set_copy(&self, queen_url: &str, token: &str) {
        let base = format!("{}/git", queen_url.trim_end_matches('/'));
        let header = copy_header_config(token);
        let Ok(mut held) = self.copy.lock() else {
            return;
        };
        if held
            .as_ref()
            .is_some_and(|c| c.base == base && c.header == header)
        {
            return;
        }
        *held = Some(CopyAccess {
            base,
            header,
            failed_at: None,
        });
    }

    /// Where `mirror` fetches from, in order: the queen's git copy unless it
    /// failed in the last [`COPY_RETRY_AFTER`], then the configured remote.
    fn sources(&self, mirror: &Mirror) -> Vec<Source> {
        let mut sources = Vec::with_capacity(2);
        if let Ok(held) = self.copy.lock()
            && let Some(copy) = held.as_ref()
            && copy
                .failed_at
                .is_none_or(|at| at.elapsed() >= COPY_RETRY_AFTER)
        {
            sources.push(Source {
                copy_url: Some(remote_url(&copy.base, &mirror.repo)),
                auth: Some(copy.header.clone()),
            });
        }
        sources.push(Source {
            copy_url: None,
            auth: self.auth_for(&mirror.repo),
        });
        sources
    }

    fn note_copy(&self, failed: bool) {
        if let Ok(mut held) = self.copy.lock()
            && let Some(copy) = held.as_mut()
        {
            if failed {
                copy.failed_at = Some(Instant::now());
            } else if copy
                .failed_at
                .is_some_and(|at| at.elapsed() >= COPY_RETRY_AFTER)
            {
                copy.failed_at = None;
            }
        }
    }

    /// One pass over `mirror` while the caller holds its lock (`last`).
    /// `want` is an object the caller needs; see [`sync_mirror`].
    async fn sync(
        &self,
        mirror: &Mirror,
        last: &mut Option<Instant>,
        want: Option<&str>,
        full: bool,
    ) {
        let (exec, fs_ops, git, path, url, sources, want) = (
            Arc::clone(&self.exec),
            Arc::clone(&self.fs_ops),
            self.git.clone(),
            mirror.path.clone(),
            mirror.url.clone(),
            self.sources(mirror),
            want.map(str::to_owned),
        );
        let tried_copy = sources.iter().any(|s| s.copy_url.is_some());
        // The deadline is enforced on git itself: a timed-out fetch is
        // killed with its process group, and the refresh waits for that
        // while it still holds the mirror's lock. Before 2026-11-27 the wait
        // gave up at 30 minutes but git ran on, the lock was released, and
        // the next pass started a second full fetch of the same mirror.
        let deadline = Instant::now() + REFRESH_TIMEOUT;
        let job = tokio::task::spawn_blocking(move || {
            sync_mirror(
                exec.as_ref(),
                fs_ops.as_ref(),
                &git,
                &path,
                &url,
                &sources,
                want.as_deref(),
                full,
                deadline,
            )
        });
        match job.await {
            Ok(done) => {
                if tried_copy {
                    self.note_copy(done.copy_failed);
                }
                if done.refreshed {
                    *last = Some(Instant::now());
                }
                for e in &done.errors {
                    tracing::warn!("git mirror {}: {e}", mirror.repo);
                }
            }
            Err(e) => tracing::warn!("git mirror {} refresh task failed: {e}", mirror.repo),
        }
    }

    async fn refresh(&self, mirror: &Mirror, force: bool) {
        let mut last = mirror.refreshed.lock().await;
        if !force && last.is_some_and(|t| t.elapsed() < MIN_REFRESH_GAP) {
            return;
        }
        self.sync(mirror, &mut last, None, true).await;
    }

    /// Only wait for the initial population. An existing mirror can supply
    /// objects while checkout fetches the exact job revision from origin.
    pub(super) async fn populate_missing(&self) -> bool {
        let mut warm = false;
        for m in &self.mirrors {
            if self.usable(m) {
                warm = true;
            } else {
                self.refresh(m, false).await;
            }
        }
        warm
    }

    pub async fn refresh_stale(&self) {
        for m in &self.mirrors {
            self.refresh(m, false).await;
        }
    }

    pub async fn refresh_all(&self) {
        for m in &self.mirrors {
            self.refresh(m, true).await;
        }
        for m in self.on_demand_list() {
            self.refresh(&m, true).await;
        }
    }

    fn on_demand_list(&self) -> Vec<Arc<Mirror>> {
        self.on_demand
            .lock()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn git_bin(&self) -> &str {
        &self.git
    }

    /// The bare mirror of a work unit's `repo`, made to hold the object
    /// `want` (a tree or commit id) when a source has it.
    ///
    /// Without `force`, a mirror that already holds `want` is returned as it
    /// is, with no fetch: what the unit asked for decides freshness, not how
    /// long ago the mirror was refreshed. Otherwise `want` is fetched by id,
    /// from the queen's git copy first and then the configured remote. Only
    /// when neither serves it by id are all branches fetched (with `force`,
    /// else unless that happened in the last 15 seconds).
    ///
    /// The mirror's lock is held throughout, so two units that need the same
    /// new commit fetch it once: the second finds it present.
    ///
    /// A repository that is not configured gets a mirror on first use, kept
    /// current by the timer from then on. `None` for a name that is not a
    /// plain `owner/name` or a `want` that is not an object id. The mirror
    /// may still lack the object (no source has it); the caller checks.
    pub async fn unit_mirror(&self, repo: &str, want: &str, force: bool) -> Option<PathBuf> {
        if !valid_repo(repo) || !valid_oid(want) {
            return None;
        }
        let mirror = match self.mirrors.iter().find(|m| m.repo == repo) {
            Some(m) => Arc::clone(m),
            None => {
                let mut extra = self.on_demand.lock().ok()?;
                Arc::clone(extra.entry(repo.to_owned()).or_insert_with(|| {
                    Arc::new(Mirror::new(&self.cache_root, &self.remote_base, repo))
                }))
            }
        };
        let mut last = mirror.refreshed.lock().await;
        if !force && self.holds(&mirror, want).await {
            return Some(mirror.path.clone());
        }
        let full = force || !last.is_some_and(|t| t.elapsed() < MIN_REFRESH_GAP);
        self.sync(&mirror, &mut last, Some(want), full).await;
        Some(mirror.path.clone())
    }

    /// Whether the mirror exists and holds `oid`.
    async fn holds(&self, mirror: &Mirror, oid: &str) -> bool {
        if !mirror.path.join("HEAD").is_file() {
            return false;
        }
        let (exec, git, path, oid) = (
            Arc::clone(&self.exec),
            self.git.clone(),
            mirror.path.clone(),
            oid.to_owned(),
        );
        tokio::task::spawn_blocking(move || has_object(exec.as_ref(), &git, &path, &oid))
            .await
            .unwrap_or(false)
    }

    /// Advertise only mirrors with a real branch ref. `git init --bare`
    /// creates HEAD before the first fetch; if that fetch fails, handing the
    /// empty repository to a job makes its "local" checkout fetch everything.
    /// `show-ref` reads loose and packed refs without fetching blob contents.
    fn usable(&self, mirror: &Mirror) -> bool {
        if !mirror.path.join("HEAD").is_file() {
            return false;
        }
        let path = mirror.path.to_string_lossy();
        self.exec
            .run(&self.git, &["-C", &path, "show-ref", "--heads", "--quiet"])
            .is_ok_and(|output| output.success)
    }

    /// The `BORG_GIT_MIRROR_*` variables for usable mirrors only, counting
    /// a lease as a miss if initialization or the first fetch never finished.
    pub fn env(&self) -> Vec<(String, String)> {
        let mut env = Vec::new();
        for m in &self.mirrors {
            if self.usable(m) {
                self.served.fetch_add(1, Ordering::Relaxed);
                env.push((mirror_var(&m.repo), m.path.to_string_lossy().into_owned()));
            } else {
                self.missed.fetch_add(1, Ordering::Relaxed);
            }
        }
        env
    }

    pub fn hit_counts(&self) -> (u64, u64) {
        (
            self.served.load(Ordering::Relaxed),
            self.missed.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::cleanup::testing::FakeExec;
    use crate::drone::fsops::LocalFs;

    fn cfg(mirrors: &[&str]) -> GitCaches {
        GitCaches {
            mirrors: mirrors.iter().map(|m| (*m).to_owned()).collect(),
            remote_base: "https://git.example.test".to_owned(),
            ..GitCaches::default()
        }
    }

    #[test]
    fn unit_repositories_must_be_plain_owner_and_name() {
        for ok in ["dx-corp/mono", "example-org/app", "o/.github", "a_b/c.d"] {
            assert!(valid_repo(ok), "{ok}");
        }
        for bad in [
            "", "mono", "o/r/x", "../etc", "o/..", "./r", "o/-r", "o/r ", "o//r", "/o/r", "o/r\n",
        ] {
            assert!(!valid_repo(bad), "{bad:?}");
        }
    }

    #[tokio::test]
    async fn a_unit_repository_gets_a_mirror_on_demand_that_the_timer_keeps_current() {
        let root = tempfile::tempdir().unwrap();
        let x = Arc::new(FakeExec::default());
        let m = GitMirrors::new(&cfg(&[]), root.path(), x.clone(), Arc::new(LocalFs));
        let oid = "a".repeat(40);
        assert!(m.unit_mirror("../escape", &oid, false).await.is_none());
        assert!(
            m.unit_mirror("example-org/app", "main", false)
                .await
                .is_none()
        );
        assert!(x.calls().is_empty(), "an unsafe name or id runs nothing");

        let path = mirror_path(root.path(), "example-org/app");
        let p = path.display().to_string();
        // No source serves the object by id, so every branch is fetched.
        x.fail(&format!("git -C {p} cat-file -e {oid}^{{tree}}"));
        assert_eq!(
            m.unit_mirror("example-org/app", &oid, false).await.unwrap(),
            path
        );
        assert_eq!(x.calls()[0], format!("git init --bare --quiet {p}"));
        assert!(
            x.calls()[1].ends_with("https://git.example.test/example-org/app.git"),
            "{:?}",
            x.calls()
        );
        let by_id = format!("fetch --no-tags --quiet origin {oid}");
        let all = "fetch --prune --tags --force --quiet origin";
        let count = |needle: &str| x.calls().iter().filter(|c| c.contains(needle)).count();
        assert_eq!((count(&by_id), count(all)), (1, 1));
        m.unit_mirror("example-org/app", &oid, false).await.unwrap();
        assert_eq!(
            (count(&by_id), count(all)),
            (2, 1),
            "the object is asked for again, all branches are rate limited"
        );
        m.unit_mirror("example-org/app", &oid, true).await.unwrap();
        assert_eq!((count(&by_id), count(all)), (3, 2), "force fetches all");

        let before_timer = x.calls().len();
        m.refresh_all().await;
        assert!(
            x.calls()[before_timer..]
                .iter()
                .any(|c| c.contains(&p) && c.contains("fetch --prune")),
            "the timer refreshes on-demand mirrors"
        );
        assert!(
            m.env().is_empty(),
            "on-demand mirrors are not advertised to leases"
        );
    }

    #[test]
    fn variable_names_paths_and_urls() {
        assert_eq!(
            mirror_var("example-org/app"),
            "BORG_GIT_MIRROR_EXAMPLE_ORG_APP"
        );
        assert_eq!(mirror_var("a.b/c_d"), "BORG_GIT_MIRROR_A_B_C_D");
        assert_eq!(
            mirror_path(Path::new("/cache"), "example-org/app"),
            Path::new("/cache/git/example-org/app.git")
        );
        assert_eq!(
            remote_url("https://git.example.test", "o/r"),
            "https://git.example.test/o/r.git"
        );
        assert_eq!(
            remote_url("https://git.example.test/", "o/r"),
            "https://git.example.test/o/r.git"
        );
        assert_eq!(
            remote_url("git@git.example.test:", "o/r"),
            "git@git.example.test:o/r.git"
        );
    }

    #[tokio::test]
    async fn refresh_runs_the_expected_steps_and_is_rate_limited() {
        let root = tempfile::tempdir().unwrap();
        let x = Arc::new(FakeExec::default());
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            x.clone(),
            Arc::new(LocalFs),
        );
        let path = mirror_path(root.path(), "example-org/app")
            .display()
            .to_string();

        m.refresh_stale().await;
        let calls = x.calls();
        assert_eq!(calls[0], format!("git init --bare --quiet {path}"));
        assert_eq!(
            calls[1],
            format!(
                "git -C {path} config remote.origin.url https://git.example.test/example-org/app.git"
            )
        );
        assert_eq!(
            calls[2],
            format!("git -C {path} config remote.origin.fetch +refs/heads/*:refs/heads/*")
        );
        assert_eq!(calls[3], format!("git -C {path} config gc.auto 0"));
        assert!(
            calls[4].contains("fetch --prune --tags --force --quiet origin"),
            "{}",
            calls[4]
        );
        assert_eq!(calls.len(), 5);

        m.refresh_stale().await;
        assert_eq!(
            x.calls().len(),
            5,
            "a lease right after a refresh does not refresh again"
        );
        m.refresh_all().await;
        assert!(
            x.calls().len() > 5,
            "the timer refresh ignores the rate limit"
        );
    }

    fn credential(expires_at: i64, repos: &[&str]) -> MirrorCredential {
        MirrorCredential {
            token: crate::secret::Secret::new("ghs_mirror_token"),
            expires_at,
            repositories: repos.iter().map(|r| (*r).to_owned()).collect(),
        }
    }

    #[test]
    fn base64_matches_the_standard_alphabet_and_padding() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"foob"), "Zm9vYg==");
        assert_eq!(base64(b"x-access-token:abc"), "eC1hY2Nlc3MtdG9rZW46YWJj");
    }

    #[tokio::test]
    async fn the_credential_rides_the_fetch_command_and_never_the_stored_url() {
        let root = tempfile::tempdir().unwrap();
        let x = Arc::new(FakeExec::default());
        let m = GitMirrors::new(
            &cfg(&["example-org/app", "example-org/other"]),
            root.path(),
            x.clone(),
            Arc::new(LocalFs),
        );
        let far = unix_now() + 3600;
        assert!(
            m.set_credential(credential(far, &["example-org/app"])),
            "the first usable credential asks for a refresh"
        );
        assert!(
            !m.set_credential(credential(far, &["example-org/app"])),
            "a replacement does not"
        );
        m.refresh_all().await;

        let header = format!(
            "http.extraheader=AUTHORIZATION: basic {}",
            base64(b"x-access-token:ghs_mirror_token")
        );
        let calls = x.calls();
        let fetch = |repo: &str| {
            calls
                .iter()
                .find(|c| c.contains("fetch --prune") && c.contains(&format!("{repo}.git")))
                .cloned()
                .unwrap()
        };
        assert!(fetch("example-org/app").contains(&format!("-c {header} fetch")));
        assert!(
            !fetch("example-org/other").contains("extraheader"),
            "repositories the credential does not name get no header"
        );
        for call in &calls {
            if call.contains("config remote.origin.url") {
                assert!(
                    call.ends_with("https://git.example.test/example-org/app.git")
                        || call.ends_with("https://git.example.test/example-org/other.git"),
                    "{call}"
                );
            }
            if !call.contains("fetch --prune") {
                assert!(!call.contains("ghs_mirror_token"), "{call}");
            }
        }
    }

    #[tokio::test]
    async fn an_expired_credential_is_dropped_and_ssh_bases_ignore_it() {
        let root = tempfile::tempdir().unwrap();
        let x = Arc::new(FakeExec::default());
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            x.clone(),
            Arc::new(LocalFs),
        );
        m.set_credential(credential(unix_now() - 1, &["example-org/app"]));
        m.refresh_all().await;
        assert!(x.calls().iter().all(|c| !c.contains("extraheader")));
        assert!(m.credential.lock().unwrap().is_none());

        let ssh = GitCaches {
            remote_base: "git@git.example.test:".to_owned(),
            ..cfg(&["example-org/app"])
        };
        let m = GitMirrors::new(&ssh, root.path(), x.clone(), Arc::new(LocalFs));
        assert!(!m.set_credential(credential(unix_now() + 3600, &["example-org/app"])));
        m.refresh_all().await;
        assert!(x.calls().iter().all(|c| !c.contains("extraheader")));
    }

    #[test]
    fn failure_messages_hide_the_header() {
        let header = auth_header_config("ghs_mirror_token");
        let shown = redacted(&["-c", &header, "fetch"]);
        assert_eq!(shown, "-c http.extraheader=<redacted> fetch");
    }

    #[tokio::test]
    async fn a_failed_refresh_is_retried_by_the_next_lease() {
        let root = tempfile::tempdir().unwrap();
        let x = Arc::new(FakeExec::default());
        let path = mirror_path(root.path(), "example-org/app")
            .display()
            .to_string();
        x.fail(&format!(
            "git -C {path} -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=60 fetch --prune --tags --force --quiet origin"
        ));
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            x.clone(),
            Arc::new(LocalFs),
        );
        m.refresh_stale().await;
        let after_first = x.calls().len();
        m.refresh_stale().await;
        assert!(
            x.calls().len() > after_first,
            "failure does not start the rate-limit window"
        );
    }

    #[test]
    fn empty_bare_mirror_is_not_advertised_after_failed_fetch() {
        // Real Git fixture: a failed first fetch can leave a valid HEAD file
        // but no branches or objects. The runner must use its normal fallback.
        let root = tempfile::tempdir().unwrap();
        let path = mirror_path(root.path(), "example-org/app");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let init = crate::drone::exec::SystemExec
            .run(
                "git",
                &["init", "--bare", "--quiet", path.to_str().unwrap()],
            )
            .unwrap();
        assert!(init.success);
        assert!(path.join("HEAD").exists());
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            Arc::new(crate::drone::exec::SystemExec),
            Arc::new(LocalFs),
        );
        assert!(m.env().is_empty(), "a bare HEAD is not a populated mirror");
        assert_eq!(m.hit_counts(), (0, 1));
    }

    #[test]
    fn populated_bare_mirror_is_advertised() {
        let root = tempfile::tempdir().unwrap();
        let path = mirror_path(root.path(), "example-org/app");
        let seed = root.path().join("seed");
        let exec = crate::drone::exec::SystemExec;
        for args in [
            vec!["init", "--quiet", "-b", "main", seed.to_str().unwrap()],
            vec![
                "-C",
                seed.to_str().unwrap(),
                "-c",
                "user.email=ci@example.test",
                "-c",
                "user.name=CI",
                "commit",
                "--allow-empty",
                "-m",
                "init",
                "--quiet",
            ],
        ] {
            assert!(exec.run("git", &args).unwrap().success);
        }
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        assert!(
            exec.run(
                "git",
                &["init", "--bare", "--quiet", path.to_str().unwrap()]
            )
            .unwrap()
            .success
        );
        assert!(
            exec.run(
                "git",
                &[
                    "-C",
                    path.to_str().unwrap(),
                    "fetch",
                    "--quiet",
                    seed.to_str().unwrap(),
                    "main:main"
                ]
            )
            .unwrap()
            .success
        );
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            Arc::new(crate::drone::exec::SystemExec),
            Arc::new(LocalFs),
        );
        assert_eq!(m.env().len(), 1);
        assert_eq!(m.hit_counts(), (1, 0));
    }

    #[tokio::test]
    async fn a_lease_borrows_a_populated_mirror_while_another_fetch_holds_the_lock() {
        let root = tempfile::tempdir().unwrap();
        let exec = Arc::new(FakeExec::default());
        let m = GitMirrors::new(
            &cfg(&["example-org/app"]),
            root.path(),
            exec.clone(),
            Arc::new(LocalFs),
        );
        assert!(!m.populate_missing().await);
        assert!(exec.calls().iter().any(|call| call.contains("fetch ")));
        let mirror = &m.mirrors[0];
        std::fs::create_dir_all(&mirror.path).unwrap();
        std::fs::write(mirror.path.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        let _fetch = mirror.refreshed.lock().await;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), m.populate_missing())
                .await
                .expect("a warm lease must not wait for the refresh lock")
        );
        assert_eq!(m.env().len(), 1);
    }

    #[test]
    fn env_lists_only_existing_mirrors_and_counts_hits_and_misses() {
        let root = tempfile::tempdir().unwrap();
        let m = GitMirrors::new(
            &cfg(&["example-org/app", "example-org/other"]),
            root.path(),
            Arc::new(FakeExec::default()),
            Arc::new(LocalFs),
        );
        let present = mirror_path(root.path(), "example-org/app");
        std::fs::create_dir_all(&present).unwrap();
        std::fs::write(present.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        let env = m.env();
        assert_eq!(
            env,
            [(
                "BORG_GIT_MIRROR_EXAMPLE_ORG_APP".to_owned(),
                present.display().to_string()
            )]
        );
        assert_eq!(m.hit_counts(), (1, 1));
    }

    /// Real git: an "upstream" and a "queen copy" as local bare repositories.
    struct Fixture {
        root: tempfile::TempDir,
        work: PathBuf,
    }

    fn run_status(dir: &Path, args: &[&str]) -> bool {
        #[allow(
            clippy::disallowed_methods,
            reason = "fixed git commands on a temporary test repository"
        )]
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .unwrap();
        out.status.success()
    }

    fn run(dir: &Path, args: &[&str]) -> String {
        #[allow(
            clippy::disallowed_methods,
            reason = "fixed git commands on a temporary test repository"
        )]
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.email=ci@example.test", "-c", "user.name=CI"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let work = root.path().join("work");
            std::fs::create_dir_all(&work).unwrap();
            run(&work, &["init", "--quiet", "-b", "main", "."]);
            let fixture = Self { root, work };
            for bare in [fixture.upstream(), fixture.copy()] {
                std::fs::create_dir_all(&bare).unwrap();
                run(&bare, &["init", "--bare", "--quiet", "-b", "main", "."]);
                run(&bare, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
            }
            fixture
        }

        fn upstream(&self) -> PathBuf {
            self.root.path().join("upstream/example-org/app.git")
        }

        /// Where `set_copy(<root>/queen, ..)` makes mirrors look.
        fn copy(&self) -> PathBuf {
            self.root.path().join("queen/git/example-org/app.git")
        }

        /// A new commit on `main`, pushed to each of `to`. Returns its id.
        fn commit(&self, message: &str, to: &[PathBuf]) -> String {
            run(
                &self.work,
                &["commit", "--allow-empty", "-m", message, "--quiet"],
            );
            for bare in to {
                run(
                    &self.work,
                    &["push", "--quiet", bare.to_str().unwrap(), "+main:main"],
                );
            }
            run(&self.work, &["rev-parse", "HEAD"])
        }

        fn mirrors(&self, exec: Arc<dyn Exec>) -> GitMirrors {
            let cfg = GitCaches {
                remote_base: self.root.path().join("upstream").display().to_string(),
                ..GitCaches::default()
            };
            let m = GitMirrors::new(
                &cfg,
                &self.root.path().join("cache"),
                exec,
                Arc::new(LocalFs),
            );
            m.set_copy(&self.root.path().join("queen").display().to_string(), "t");
            m
        }

        fn mirror(&self) -> PathBuf {
            mirror_path(&self.root.path().join("cache"), "example-org/app")
        }

        fn mirror_has(&self, oid: &str) -> bool {
            let dir = self.mirror();
            run_status(&dir, &["cat-file", "-e", &format!("{oid}^{{commit}}")])
        }
    }

    /// The system executor, recording each command line.
    #[derive(Default)]
    struct Recording(std::sync::Mutex<Vec<String>>);

    impl Recording {
        fn fetches(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c.contains(" fetch "))
                .cloned()
                .collect()
        }
    }

    impl Exec for Recording {
        fn run(&self, program: &str, args: &[&str]) -> std::io::Result<crate::drone::exec::Output> {
            self.0.lock().unwrap().push(args.join(" "));
            crate::drone::exec::SystemExec.run(program, args)
        }
    }

    #[tokio::test]
    async fn the_copy_is_asked_first_and_a_held_commit_needs_no_fetch() {
        let f = Fixture::new();
        let both = f.commit("one", &[f.upstream(), f.copy()]);
        // Only the copy has this one, so a mirror that gets it used the copy.
        let ours = f.commit("two", &[f.copy()]);
        let exec = Arc::new(Recording::default());
        let m = f.mirrors(exec.clone());

        m.unit_mirror("example-org/app", &ours, false)
            .await
            .unwrap();
        assert!(f.mirror_has(&ours) && f.mirror_has(&both));
        let fetches = exec.fetches();
        assert_eq!(fetches.len(), 1, "{fetches:?}");
        assert!(fetches[0].contains("queen/git/example-org/app.git"));
        assert!(fetches[0].ends_with(&ours), "fetched by id: {}", fetches[0]);

        m.unit_mirror("example-org/app", &both, false)
            .await
            .unwrap();
        assert_eq!(exec.fetches().len(), 1, "a held commit is not fetched");
    }

    #[tokio::test]
    async fn a_commit_missing_from_the_copy_comes_from_the_remote() {
        let f = Fixture::new();
        f.commit("one", &[f.upstream(), f.copy()]);
        let newer = f.commit("two", &[f.upstream()]);
        let exec = Arc::new(Recording::default());
        let m = f.mirrors(exec.clone());

        m.unit_mirror("example-org/app", &newer, false)
            .await
            .unwrap();
        assert!(f.mirror_has(&newer));
        let fetches = exec.fetches();
        assert_eq!(fetches.len(), 2, "{fetches:?}");
        assert!(fetches[0].contains("queen/git/"), "{fetches:?}");
        assert!(
            fetches[1].ends_with(&format!("origin {newer}")),
            "{fetches:?}"
        );
        // A copy that merely lacks a commit is not treated as down.
        assert_eq!(m.sources(&m.on_demand_list()[0]).len(), 2);
    }

    #[tokio::test]
    async fn the_copy_serves_units_while_the_remote_is_down() {
        let f = Fixture::new();
        let one = f.commit("one", &[f.upstream(), f.copy()]);
        std::fs::rename(
            f.root.path().join("upstream"),
            f.root.path().join("upstream-gone"),
        )
        .unwrap();
        let m = f.mirrors(Arc::new(Recording::default()));
        m.unit_mirror("example-org/app", &one, false).await.unwrap();
        assert!(f.mirror_has(&one));
        // The timer's refresh also succeeds from the copy alone.
        let two = f.commit("two", &[f.copy()]);
        m.refresh_all().await;
        assert!(f.mirror_has(&two));
    }

    #[tokio::test]
    async fn a_copy_that_is_down_is_skipped_for_a_while() {
        let f = Fixture::new();
        let one = f.commit("one", &[f.upstream()]);
        std::fs::remove_dir_all(f.root.path().join("queen")).unwrap();
        let exec = Arc::new(Recording::default());
        let m = f.mirrors(exec.clone());
        // The timer's pass finds the copy gone and uses the remote.
        m.unit_mirror("example-org/app", &one, false).await.unwrap();
        m.refresh_all().await;
        assert!(f.mirror_has(&one));
        assert_eq!(
            m.sources(&m.on_demand_list()[0]).len(),
            1,
            "the copy is left out after it failed"
        );
        let before = exec.fetches().len();
        let two = f.commit("two", &[f.upstream()]);
        m.unit_mirror("example-org/app", &two, false).await.unwrap();
        assert!(f.mirror_has(&two));
        let after = exec.fetches();
        assert_eq!(after.len(), before + 1, "{after:?}");
        assert!(!after[before].contains("queen/git/"), "{after:?}");
    }

    #[tokio::test]
    async fn a_corrupt_copy_and_a_half_written_mirror_both_recover() {
        let f = Fixture::new();
        let one = f.commit("one", &[f.upstream(), f.copy()]);
        // The copy: its only pack is cut short and its refs point nowhere.
        for entry in std::fs::read_dir(f.copy().join("objects")).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path).unwrap();
            }
        }
        std::fs::create_dir_all(f.copy().join("objects/pack")).unwrap();
        std::fs::write(f.copy().join("objects/pack/pack-0000.pack"), b"PACK").unwrap();
        // The mirror: what a killed first `git init` and fetch leave behind.
        let mirror = f.mirror();
        std::fs::create_dir_all(mirror.join("objects/pack")).unwrap();
        std::fs::write(mirror.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(mirror.join("objects/pack/tmp_pack_killed"), b"PACK\0\0").unwrap();

        let m = f.mirrors(Arc::new(Recording::default()));
        m.unit_mirror("example-org/app", &one, false).await.unwrap();
        assert!(f.mirror_has(&one), "the remote filled the repaired mirror");
    }

    #[tokio::test]
    async fn two_units_that_need_the_same_new_commit_fetch_it_once() {
        let f = Fixture::new();
        let one = f.commit("one", &[f.upstream(), f.copy()]);
        let exec = Arc::new(Recording::default());
        let m = Arc::new(f.mirrors(exec.clone()));
        let (a, b) = tokio::join!(
            m.unit_mirror("example-org/app", &one, false),
            m.unit_mirror("example-org/app", &one, false)
        );
        assert_eq!(a.unwrap(), b.unwrap());
        assert!(f.mirror_has(&one));
        assert_eq!(exec.fetches().len(), 1, "{:?}", exec.fetches());
    }
}
