//! The git copy: bare repositories on the queen's own disk that follow
//! GitHub in the background and are served over the queen's existing HTTP
//! listener, so a drone can get code while GitHub is unreachable.
//!
//! * **Layout.** `<root>/<owner>/<name>.git`, one per configured repository.
//! * **Following.** Every `follow_interval_secs` the leader fetches GitHub's
//!   branches and tags into `refs/heads/*` and `refs/tags/*` with the mirror
//!   App's read-only token ([`crate::mirror_auth`]). The copy only ever
//!   fetches from GitHub; nothing here pushes to it.
//! * **Serving.** `GET /git/<owner>/<name>.git/info/refs` and
//!   `POST .../git-upload-pack` run `git http-backend`, so the protocol is
//!   git's own. A read needs the copy's read token (handed to drones in the
//!   heartbeat response) or a client token.
//! * **Pushes.** `git-receive-pack` needs a client token (the same one
//!   `borg run` uses) and a `pre-receive` hook accepts `refs/push/*` only.
//!   The followed namespaces are written by the follower alone, so a push
//!   can never change what `refs/heads/main` means here, and it never
//!   reaches GitHub. Drone and read tokens cannot push.
//!
//! The read token is a random value kept in `<root>/read-token` (mode 0600).
//! It does not come from GitHub, so it keeps working through an outage and a
//! queen restart. Delete the file and restart the queen to replace it.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as UrlPath, RawQuery, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use crate::api::ApiError;
use crate::drone::caches::git::{remote_url, valid_repo};
use crate::enroll::hash_token;
use crate::queen::Queen;
use crate::secret::Secret;

/// The only namespace a push may write.
pub const PUSH_NAMESPACE: &str = "refs/push/";
/// Upper bound for one follow fetch (the first one clones the repository).
const FOLLOW_TIMEOUT: Duration = Duration::from_secs(1800);
/// Requests served by git at once; more wait their turn.
const MAX_SERVING: usize = 8;

const PRE_RECEIVE: &str = "#!/bin/sh\n\
# Written by the borg queen at startup; edits are overwritten.\n\
while read -r _old _new ref; do\n\
  case \"$ref\" in\n\
    refs/push/*) ;;\n\
    *) echo \"borg git copy: only refs/push/* accepts pushes ($ref follows GitHub)\" >&2; exit 1 ;;\n\
  esac\n\
done\n";

fn default_git() -> String {
    "git".to_owned()
}
fn default_upstream() -> String {
    "https://github.com".to_owned()
}
fn default_follow_interval() -> u64 {
    15
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitCopySettings {
    /// Directory that holds the bare repositories and the read token.
    pub root: PathBuf,
    /// Repositories (`owner/name`) to keep.
    pub repositories: Vec<String>,
    #[serde(default = "default_follow_interval")]
    pub follow_interval_secs: u64,
    #[serde(default = "default_git")]
    pub git: String,
    /// Where the copy follows from; `<base>/<owner>/<name>.git`.
    #[serde(default = "default_upstream")]
    pub upstream_base: String,
}

impl GitCopySettings {
    pub fn validate(&self) -> Result<(), String> {
        if !self.root.is_absolute() {
            return Err("git_copy.root must be an absolute path".to_owned());
        }
        if self.repositories.is_empty() {
            return Err("git_copy.repositories must name at least one repository".to_owned());
        }
        if let Some(bad) = self.repositories.iter().find(|r| !valid_repo(r)) {
            return Err(format!(
                "git_copy.repositories entry {bad:?} is not owner/name"
            ));
        }
        if self.follow_interval_secs == 0 {
            return Err("git_copy.follow_interval_secs must be at least 1".to_owned());
        }
        Ok(())
    }
}

pub struct GitCopy {
    settings: GitCopySettings,
    read_token: Secret,
    read_token_hash: String,
    serving: Arc<tokio::sync::Semaphore>,
    /// One follow fetch per repository at a time.
    following: tokio::sync::Mutex<()>,
}

fn load_or_create_token(root: &Path) -> std::io::Result<Secret> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let path = root.join("read-token");
    match std::fs::read_to_string(&path) {
        Ok(text) if text.trim().len() >= 32 => return Ok(Secret::new(text.trim())),
        Ok(_) => std::fs::remove_file(&path)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let token = hex::encode(rand::random::<[u8; 32]>());
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    Ok(Secret::new(token))
}

async fn run_git(git: &str, args: &[&str], limit: Duration) -> Result<(), String> {
    #[allow(
        clippy::disallowed_methods,
        reason = "the configured git binary with arguments built by the queen; repository names are validated and no argument comes from a request"
    )]
    let mut command = tokio::process::Command::new(git);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("GIT_TERMINAL_PROMPT", "0")
        .kill_on_drop(true);
    let child = command.spawn().map_err(|e| format!("{git}: {e}"))?;
    match tokio::time::timeout(limit, child.wait_with_output()).await {
        Ok(Ok(out)) if out.status.success() => Ok(()),
        Ok(Ok(out)) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            let last = stderr.lines().last().unwrap_or("").trim();
            Err(format!(
                "git {} failed: {last}",
                args.first().unwrap_or(&"")
            ))
        }
        Ok(Err(e)) => Err(format!("{git}: {e}")),
        Err(_) => Err(format!("git timed out after {limit:?}")),
    }
}

impl GitCopy {
    /// Create the root and the read token. Repositories are created by the
    /// first follow pass.
    pub fn open(settings: GitCopySettings) -> std::io::Result<Self> {
        std::fs::create_dir_all(&settings.root)?;
        let read_token = load_or_create_token(&settings.root)?;
        Ok(Self {
            read_token_hash: hash_token(read_token.expose()),
            read_token,
            settings,
            serving: Arc::new(tokio::sync::Semaphore::new(MAX_SERVING)),
            following: tokio::sync::Mutex::new(()),
        })
    }

    pub fn settings(&self) -> &GitCopySettings {
        &self.settings
    }

    /// What drones present to read the copy.
    pub fn read_token(&self) -> Secret {
        self.read_token.clone()
    }

    fn serves(&self, repo: &str) -> bool {
        self.settings.repositories.iter().any(|r| r == repo)
    }

    pub fn repo_path(&self, repo: &str) -> PathBuf {
        self.settings.root.join(format!("{repo}.git"))
    }

    /// Create the repository if needed and (re)write its settings and hook.
    /// Idempotent, so an interrupted first run heals on the next pass.
    async fn prepare(&self, repo: &str) -> Result<PathBuf, String> {
        let path = self.repo_path(repo);
        let git = &self.settings.git;
        let short = Duration::from_secs(60);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("{}: {e}", parent.display()))?;
        }
        let p = path.to_string_lossy().into_owned();
        if !path.join("HEAD").exists() || !path.join("objects").is_dir() {
            run_git(git, &["init", "--bare", "--quiet", &p], short).await?;
        }
        for (key, value) in [
            // Drones ask for one commit or tree by id.
            ("uploadpack.allowAnySHA1InWant", "true"),
            ("uploadpack.allowFilter", "true"),
            // The handler decides who may push; git only has to allow it.
            ("http.receivepack", "true"),
            ("receive.denyDeletes", "false"),
            ("receive.fsckObjects", "true"),
            ("fetch.writeCommitGraph", "true"),
            ("repack.writeBitmaps", "true"),
        ] {
            run_git(git, &["-C", &p, "config", key, value], short).await?;
        }
        let hooks = path.join("hooks");
        std::fs::create_dir_all(&hooks).map_err(|e| format!("{}: {e}", hooks.display()))?;
        let hook = hooks.join("pre-receive");
        let current = std::fs::read_to_string(&hook).unwrap_or_default();
        if current != PRE_RECEIVE {
            use std::os::unix::fs::PermissionsExt;
            let staged = hooks.join("pre-receive.new");
            std::fs::write(&staged, PRE_RECEIVE).map_err(|e| format!("write hook: {e}"))?;
            std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))
                .map_err(|e| format!("hook mode: {e}"))?;
            std::fs::rename(&staged, &hook).map_err(|e| format!("install hook: {e}"))?;
        }
        Ok(path)
    }

    /// Fetch GitHub's branches and tags into `repo`. `auth` is the
    /// `http.extraheader` value for the upstream, when one is held.
    pub async fn follow(&self, repo: &str, auth: Option<&str>) -> Result<(), String> {
        let _one = self.following.lock().await;
        let path = self.prepare(repo).await?;
        let p = path.to_string_lossy().into_owned();
        let url = remote_url(&self.settings.upstream_base, repo);
        let mut args = vec![
            "-C",
            &p,
            "-c",
            "http.lowSpeedLimit=1000",
            "-c",
            "http.lowSpeedTime=60",
        ];
        if let Some(header) = auth {
            args.extend(["-c", header]);
        }
        // `--prune` only prunes inside these refspecs, so refs/push/* stays.
        args.extend([
            "fetch",
            "--prune",
            "--force",
            "--no-tags",
            "--quiet",
            &url,
            "+refs/heads/*:refs/heads/*",
            "+refs/tags/*:refs/tags/*",
        ]);
        run_git(&self.settings.git, &args, FOLLOW_TIMEOUT).await
    }
}

/// Follow every configured repository until `stop` fires. Only the leader
/// follows; a failed pass is logged and retried at the next interval.
pub fn spawn_follow(
    queen: Arc<Queen>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    let interval = queen.git_copy()?.settings().follow_interval_secs;
    Some(tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_secs(interval));
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = every.tick() => {
                    let Some(copy) = queen.git_copy() else { return };
                    if !queen.is_leader() {
                        continue;
                    }
                    let credential = match queen.mirror_auth() {
                        Some(mirror) => mirror.credential().await.ok(),
                        None => None,
                    };
                    for repo in &copy.settings().repositories {
                        let auth = credential
                            .as_ref()
                            .filter(|c| c.repositories.iter().any(|r| r == repo))
                            .map(|c| crate::drone::caches::git::auth_header_config(c.token.expose()));
                        if let Err(e) = copy.follow(repo, auth.as_deref()).await {
                            tracing::warn!("git copy {repo}: follow failed: {e}");
                        }
                    }
                }
                _ = stop.changed() => break,
            }
        }
    }))
}

pub fn routes() -> Router<Arc<Queen>> {
    Router::new()
        .route("/git/{owner}/{repo}/info/refs", get(info_refs))
        .route("/git/{owner}/{repo}/{service}", post(service_rpc))
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
}

/// Who is asking. A read accepts the read token or a client token; a push
/// accepts a client token only and returns the client's name.
async fn authorize(
    queen: &Queen,
    copy: &GitCopy,
    headers: &HeaderMap,
    push: bool,
) -> Result<Option<String>, ApiError> {
    let presented = bearer(headers).ok_or(ApiError::Unauthorized)?;
    if !push && hash_token(presented) == copy.read_token_hash {
        return Ok(None);
    }
    crate::units_api::authenticate_client(queen, headers)
        .await
        .map(Some)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

struct Call<'a> {
    repo: &'a str,
    tail: &'a str,
    method: &'static str,
    query: &'a str,
    client: Option<&'a str>,
}

/// Run `git http-backend` for one request and stream its answer.
async fn backend(copy: &GitCopy, call: Call<'_>, headers: &HeaderMap, body: Body) -> Response {
    let Ok(permit) = Arc::clone(&copy.serving).acquire_owned().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    #[allow(
        clippy::disallowed_methods,
        reason = "git http-backend for a repository name checked against the configured list; request data reaches it only as CGI variables and standard input"
    )]
    let mut command = tokio::process::Command::new(&copy.settings.git);
    command
        .arg("http-backend")
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("GIT_PROJECT_ROOT", &copy.settings.root)
        .env("GIT_HTTP_EXPORT_ALL", "1")
        .env("PATH_INFO", format!("/{}.git/{}", call.repo, call.tail))
        .env("REQUEST_METHOD", call.method)
        .env("QUERY_STRING", call.query)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    for (name, var) in [
        ("content-type", "CONTENT_TYPE"),
        ("content-length", "CONTENT_LENGTH"),
        ("content-encoding", "HTTP_CONTENT_ENCODING"),
        ("git-protocol", "GIT_PROTOCOL"),
    ] {
        if let Some(value) = header_str(headers, name) {
            command.env(var, value);
        }
    }
    if let Some(client) = call.client {
        command.env("REMOTE_USER", client);
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            tracing::warn!("git copy: start git http-backend: {e}");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    tokio::spawn(async move {
        let mut frames = body.into_data_stream();
        while let Some(Ok(chunk)) = frames.next().await {
            if stdin.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = stdin.shutdown().await;
    });
    let mut reader = BufReader::new(stdout);
    let mut status = StatusCode::OK;
    let mut out = HeaderMap::new();
    let mut complete = false;
    for _ in 0..64 {
        let mut line = String::new();
        match reader.read_line(&mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            complete = true;
            break;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if name.eq_ignore_ascii_case("status") {
            let code = value.split(' ').next().unwrap_or("");
            status = code
                .parse::<u16>()
                .ok()
                .and_then(|c| StatusCode::from_u16(c).ok())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        } else if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            out.append(name, value);
        }
    }
    if !complete {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    let stream = futures_util::stream::unfold(Some((reader, child, permit)), |state| async move {
        let (mut reader, mut child, permit) = state?;
        let mut buf = vec![0u8; 64 * 1024];
        match reader.read(&mut buf).await {
            Ok(0) => {
                let _ = child.wait().await;
                None
            }
            Ok(n) => {
                buf.truncate(n);
                Some((
                    Ok::<_, std::io::Error>(bytes::Bytes::from(buf)),
                    Some((reader, child, permit)),
                ))
            }
            Err(e) => Some((Err(e), None)),
        }
    });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    *response.headers_mut() = out;
    response
}

/// `owner` and `name.git` from the URL as a served `owner/name`.
fn served_repo(copy: &GitCopy, owner: &str, repo: &str) -> Result<String, ApiError> {
    let name = repo.strip_suffix(".git").ok_or(ApiError::NotFound)?;
    let full = format!("{owner}/{name}");
    if valid_repo(&full) && copy.serves(&full) {
        Ok(full)
    } else {
        Err(ApiError::NotFound)
    }
}

async fn info_refs(
    State(queen): State<Arc<Queen>>,
    UrlPath((owner, repo)): UrlPath<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let copy = queen.git_copy().ok_or(ApiError::NotFound)?;
    let query = query.unwrap_or_default();
    let push = match query.as_str() {
        "service=git-upload-pack" => false,
        "service=git-receive-pack" => true,
        // The "dumb" protocol would serve files without git checking them.
        _ => return Err(ApiError::BadRequest("unsupported git service".into())),
    };
    let client = authorize(&queen, copy, &headers, push).await?;
    let full = served_repo(copy, &owner, &repo)?;
    let call = Call {
        repo: &full,
        tail: "info/refs",
        method: "GET",
        query: &query,
        client: client.as_deref(),
    };
    Ok(backend(copy, call, &headers, Body::empty()).await)
}

async fn service_rpc(
    State(queen): State<Arc<Queen>>,
    UrlPath((owner, repo, service)): UrlPath<(String, String, String)>,
    request: Request,
) -> Result<Response, ApiError> {
    let copy = queen.git_copy().ok_or(ApiError::NotFound)?;
    let (tail, push) = match service.as_str() {
        "git-upload-pack" => ("git-upload-pack", false),
        "git-receive-pack" => ("git-receive-pack", true),
        _ => return Err(ApiError::NotFound),
    };
    let (parts, body) = request.into_parts();
    let client = authorize(&queen, copy, &parts.headers, push).await?;
    let full = served_repo(copy, &owner, &repo)?;
    let call = Call {
        repo: &full,
        tail,
        method: "POST",
        query: "",
        client: client.as_deref(),
    };
    Ok(backend(copy, call, &parts.headers, body).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(root: &Path) -> GitCopySettings {
        GitCopySettings {
            root: root.to_owned(),
            repositories: vec!["example-org/app".to_owned()],
            follow_interval_secs: 15,
            git: "git".to_owned(),
            upstream_base: root.join("upstream").display().to_string(),
        }
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        #[allow(
            clippy::disallowed_methods,
            reason = "fixed git commands on a temporary test repository"
        )]
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args([
                "-c",
                "user.email=ci@example.test",
                "-c",
                "user.name=CI",
                "-c",
                "protocol.file.allow=always",
            ])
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

    /// An upstream at `<root>/upstream/example-org/app.git` with one commit
    /// on `main`. Returns its working clone.
    fn upstream(root: &Path) -> PathBuf {
        let bare = root.join("upstream/example-org/app.git");
        std::fs::create_dir_all(&bare).unwrap();
        git(&bare, &["init", "--bare", "--quiet", "-b", "main", "."]);
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        git(&work, &["init", "--quiet", "-b", "main", "."]);
        git(&work, &["commit", "--allow-empty", "-m", "one", "--quiet"]);
        git(
            &work,
            &["push", "--quiet", bare.to_str().unwrap(), "main:main"],
        );
        work
    }

    #[test]
    fn settings_must_name_safe_repositories_under_an_absolute_root() {
        let ok = settings(Path::new("/var/lib/borg/git"));
        assert!(ok.validate().is_ok());
        let mut bad = ok.clone();
        bad.repositories = vec!["../etc".to_owned()];
        assert!(bad.validate().is_err());
        let mut bad = ok.clone();
        bad.root = PathBuf::from("git");
        assert!(bad.validate().is_err());
        let mut bad = ok;
        bad.repositories.clear();
        assert!(bad.validate().is_err());
    }

    #[test]
    fn the_read_token_survives_a_restart_and_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let first = GitCopy::open(settings(root.path())).unwrap().read_token();
        let again = GitCopy::open(settings(root.path())).unwrap().read_token();
        assert_eq!(first.expose(), again.expose());
        assert!(first.expose().bytes().all(|b| b.is_ascii_hexdigit()));
        let mode = std::fs::metadata(root.path().join("read-token"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[tokio::test]
    async fn following_copies_branches_and_never_touches_pushed_refs() {
        let root = tempfile::tempdir().unwrap();
        let work = upstream(root.path());
        let copy = GitCopy::open(settings(root.path())).unwrap();
        copy.follow("example-org/app", None).await.unwrap();
        let path = copy.repo_path("example-org/app");
        let one = git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(git(&path, &["rev-parse", "refs/heads/main"]), one);

        // A ref pushed to the copy survives the next follow, which prunes.
        git(&path, &["update-ref", "refs/push/mine", &one]);
        git(&work, &["commit", "--allow-empty", "-m", "two", "--quiet"]);
        let bare = root.path().join("upstream/example-org/app.git");
        git(
            &work,
            &["push", "--quiet", bare.to_str().unwrap(), "main:main"],
        );
        copy.follow("example-org/app", None).await.unwrap();
        assert_eq!(
            git(&path, &["rev-parse", "refs/heads/main"]),
            git(&work, &["rev-parse", "HEAD"])
        );
        assert_eq!(git(&path, &["rev-parse", "refs/push/mine"]), one);
    }

    #[tokio::test]
    async fn a_push_lands_only_under_refs_push_and_leaves_upstream_alone() {
        let root = tempfile::tempdir().unwrap();
        let work = upstream(root.path());
        let copy = GitCopy::open(settings(root.path())).unwrap();
        copy.follow("example-org/app", None).await.unwrap();
        let path = copy.repo_path("example-org/app");
        let bare = root.path().join("upstream/example-org/app.git");
        let upstream_main = git(&bare, &["rev-parse", "refs/heads/main"]);

        git(&work, &["commit", "--allow-empty", "-m", "mine", "--quiet"]);
        let mine = git(&work, &["rev-parse", "HEAD"]);
        let push = |refspec: &str| {
            #[allow(
                clippy::disallowed_methods,
                reason = "fixed git commands on a temporary test repository"
            )]
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["push", "--quiet", path.to_str().unwrap(), refspec])
                .output()
                .unwrap();
            out
        };
        let refused = push("HEAD:refs/heads/main");
        assert!(!refused.status.success(), "main must refuse a push");
        assert!(String::from_utf8_lossy(&refused.stderr).contains("only refs/push/*"));
        assert!(!push("HEAD:refs/tags/v1").status.success());
        assert!(push("HEAD:refs/push/mine").status.success());

        assert_eq!(git(&path, &["rev-parse", "refs/push/mine"]), mine);
        assert_eq!(git(&path, &["rev-parse", "refs/heads/main"]), upstream_main);
        assert_eq!(
            git(&bare, &["rev-parse", "refs/heads/main"]),
            upstream_main,
            "nothing reaches the upstream"
        );
    }

    #[tokio::test]
    async fn an_interrupted_first_follow_heals_on_the_next_pass() {
        let root = tempfile::tempdir().unwrap();
        let work = upstream(root.path());
        let copy = GitCopy::open(settings(root.path())).unwrap();
        // What a killed `git init` can leave: a HEAD and nothing else.
        let path = copy.repo_path("example-org/app");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        copy.follow("example-org/app", None).await.unwrap();
        assert_eq!(
            git(&path, &["rev-parse", "refs/heads/main"]),
            git(&work, &["rev-parse", "HEAD"])
        );
        // An unreachable upstream fails the pass and keeps what is there.
        std::fs::rename(root.path().join("upstream"), root.path().join("gone")).unwrap();
        assert!(copy.follow("example-org/app", None).await.is_err());
        assert_eq!(
            git(&path, &["rev-parse", "refs/heads/main"]),
            git(&work, &["rev-parse", "HEAD"])
        );
    }
}
