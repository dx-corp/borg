//! `borg board`, and the lines `borg run` and `borg cargo` add around a run.
//!
//! Every call is best effort with a short limit: without a queen, a token or
//! an answer the command says so on standard error and exits 0, and a build
//! carries on unchanged.

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::api::SentRun;
use super::{About, Answer, Kind, MAX_ITEMS, NewPost, Outcome, Post, PrRef, render, valid_lane};
use crate::secret::Secret;

/// How long one request may take beside a build.
const BUILD_LIMIT: Duration = Duration::from_secs(2);
/// How long a build spends on the board in all, before and after it runs.
const BUILD_TOTAL: Duration = Duration::from_secs(4);
/// Most changed paths sent with one question.
const MAX_PATHS: usize = 300;

/// Short notes between the agents working in this repository. With no
/// subcommand: what to know before working on this checkout's changes, or on
/// the pull request, paths, crates or test named. Advice only: nothing here
/// waits for anyone.
#[derive(clap::Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct Args {
    #[command(subcommand)]
    command: Option<Action>,
    #[command(flatten)]
    about: AboutArgs,
    #[command(flatten)]
    queen: QueenArgs,
}

#[derive(clap::Args)]
struct QueenArgs {
    /// Queen base URL.
    #[arg(long, env = "BORG_QUEEN", global = true)]
    queen: Option<String>,
    /// Additional configured Queen endpoints allowed as 307 redirect targets.
    #[arg(
        long = "queen-url",
        env = "BORG_QUEEN_URLS",
        value_delimiter = ',',
        global = true
    )]
    queen_urls: Vec<String>,
    /// Client token file (same defaults as `borg run`).
    #[arg(long, env = "BORG_CLIENT_TOKEN_FILE", global = true)]
    token_file: Option<PathBuf>,
}

#[derive(clap::Args)]
struct AboutArgs {
    /// A pull request you are about to test or merge (repeatable).
    #[arg(long)]
    pr: Vec<u64>,
    #[arg(long)]
    path: Vec<String>,
    #[arg(long = "crate")]
    crates: Vec<String>,
    /// A failing test or error line.
    #[arg(long)]
    test: Vec<String>,
    /// Everything on the board.
    #[arg(long)]
    all: bool,
    #[arg(long)]
    json: bool,
}

#[derive(clap::Subcommand)]
enum Action {
    /// Add a note. With no --pr, --path, --crate or --test, a working,
    /// verifying, combine or handoff note covers this checkout's changes.
    Post(PostArgs),
    /// End one of your notes before it expires.
    Done { id: String },
}

#[derive(clap::Args)]
struct PostArgs {
    #[arg(value_enum)]
    kind: Kind,
    /// Up to 280 characters.
    #[arg(default_value = "")]
    text: String,
    /// `N` or `N@sha`; several make one group tested together.
    #[arg(long, value_parser = parse_pr)]
    pr: Vec<PrRef>,
    #[arg(long)]
    path: Vec<String>,
    #[arg(long = "crate")]
    crates: Vec<String>,
    /// Exact test name or error line.
    #[arg(long)]
    test: Vec<String>,
    /// The pull request that fixes it.
    #[arg(long)]
    fix_pr: Option<u64>,
    #[arg(long, value_enum)]
    result: Option<Outcome>,
    /// Hours until it disappears (default 2 to 24 by kind).
    #[arg(long)]
    hours: Option<u32>,
    /// Your lane's name (default: BORG_LANE, else this checkout's directory).
    #[arg(long, env = "BORG_LANE")]
    lane: Option<String>,
}

fn parse_pr(text: &str) -> Result<PrRef, String> {
    let (number, sha) = match text.split_once('@') {
        Some((number, sha)) => (number, Some(sha.to_owned())),
        None => (text, None),
    };
    let number = number
        .trim_start_matches('#')
        .parse()
        .map_err(|_| "use N or N@sha".to_owned())?;
    Ok(PrRef { number, sha })
}

/// The queen's board, with the client's token.
pub struct Board {
    http: reqwest::Client,
    base: String,
    allowed: Vec<String>,
    token: Secret,
}

/// Why the board gave no answer.
enum Trouble {
    /// No queen, an old queen, or no connection: carry on without it.
    Away(String),
    /// The queen refused what was sent.
    Refused(String),
}

impl Board {
    pub fn new(base: &str, more: &[String], token: Secret, limit: Duration) -> Option<Self> {
        let base = base.trim_end_matches('/').to_owned();
        let mut allowed = vec![base.clone()];
        allowed.extend(more.iter().cloned());
        Some(Self {
            http: reqwest::Client::builder()
                .timeout(limit)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .ok()?,
            base,
            allowed,
            token,
        })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response, Trouble> {
        let response = crate::queen_redirect::send_to_queen(
            &self.http,
            request.bearer_auth(self.token.expose()),
            &self.allowed,
        )
        .await
        .map_err(|e| Trouble::Away(e.to_string()))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let why = response.text().await.unwrap_or_default();
        let why: String = super::clean(&why).chars().take(300).collect();
        let why = if why.is_empty() {
            format!("the queen answered {status}")
        } else {
            why
        };
        Err(match status.as_u16() {
            400 | 403 | 413 | 429 => Trouble::Refused(why),
            _ => Trouble::Away(why),
        })
    }

    async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &impl serde::Serialize,
    ) -> Result<T, Trouble> {
        self.send(self.http.post(format!("{}{path}", self.base)).json(body))
            .await?
            .json()
            .await
            .map_err(|e| Trouble::Away(e.to_string()))
    }
}

async fn output(dir: &Path, mut command: tokio::process::Command, args: &[&str]) -> Option<String> {
    let out = command
        .args(args)
        .current_dir(dir)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(10), out)
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

async fn git(dir: &Path, args: &[&str]) -> Option<String> {
    if !board_git_read(args) {
        return None;
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "read checkout metadata with a fixed git query"
    )]
    let command = tokio::process::Command::new("git");
    output(dir, command, args).await
}

fn board_git_read(args: &[&str]) -> bool {
    match args {
        ["rev-parse", "--show-toplevel" | "HEAD"]
        | ["log", "origin/main", "--since=4.days", "--format=%s"]
        | ["log", "-1", "--format=%H %ct %T", "HEAD"]
        | ["merge-base", "HEAD", "origin/main"]
        | ["rev-list", "--count", "HEAD", "^origin/main"] => true,
        ["diff", "--name-only", base] => !base.is_empty() && !base.starts_with('-'),
        ["rev-parse", "--verify", "-q", tree] => {
            !tree.starts_with('-') && tree.ends_with("^{tree}")
        }
        _ => false,
    }
}

/// `BORG_LANE`, else the checkout's directory name.
async fn lane(dir: &Path) -> Option<String> {
    let named = std::env::var("BORG_LANE").ok().filter(|l| !l.is_empty());
    let lane = match named {
        Some(lane) => lane,
        None => {
            let root = git(dir, &["rev-parse", "--show-toplevel"]).await?;
            Path::new(&root).file_name()?.to_str()?.to_owned()
        }
    };
    valid_lane(&lane).then_some(lane)
}

/// Pull requests whose squash commit is on `origin/main` as this checkout
/// last fetched it, from the `(#N)` that ends each subject.
async fn merged(dir: &Path) -> HashSet<u64> {
    git(
        dir,
        &["log", "origin/main", "--since=4.days", "--format=%s"],
    )
    .await
    .unwrap_or_default()
    .lines()
    .filter_map(merged_number)
    .collect()
}

fn merged_number(subject: &str) -> Option<u64> {
    subject
        .trim_end()
        .strip_suffix(')')?
        .rsplit_once("(#")?
        .1
        .parse()
        .ok()
}

/// The package each path belongs to: the nearest `Cargo.toml` above it that
/// names one.
fn crates_of(root: &Path, paths: &[String]) -> Vec<String> {
    let mut found = BTreeSet::new();
    let mut asked = HashSet::new();
    for path in paths {
        let mut dir = Path::new(path).parent();
        while let Some(at) = dir {
            if !asked.insert(at.to_path_buf()) {
                break;
            }
            let manifest = std::fs::read_to_string(root.join(at).join("Cargo.toml"))
                .ok()
                .and_then(|text| toml::from_str::<toml::Table>(&text).ok());
            if let Some(name) = manifest
                .as_ref()
                .and_then(|m| m.get("package")?.get("name")?.as_str())
            {
                found.insert(name.to_owned());
                break;
            }
            dir = at.parent();
        }
    }
    found.into_iter().collect()
}

/// This checkout's changed files since it left `origin/main`, with edits that
/// are not committed yet.
async fn changed(dir: &Path) -> Vec<String> {
    let Some(base) = git(dir, &["merge-base", "HEAD", "origin/main"]).await else {
        return Vec::new();
    };
    git(dir, &["diff", "--name-only", &base])
        .await
        .unwrap_or_default()
        .lines()
        .take(MAX_PATHS)
        .map(str::to_owned)
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhPull {
    state: String,
    head_ref_oid: String,
    #[serde(default)]
    files: Vec<GhFile>,
}

#[derive(Deserialize)]
struct GhFile {
    path: String,
}

async fn pull(dir: &Path, number: u64) -> Option<GhPull> {
    let number = number.to_string();
    let args = ["pr", "view", &number, "--json", "state,headRefOid,files"];
    #[allow(
        clippy::disallowed_methods,
        reason = "read pull request state, head and paths with gh pr view and a numeric PR number"
    )]
    let command = tokio::process::Command::new("gh");
    let text = output(dir, command, &args).await?;
    serde_json::from_str(&text).ok()
}

async fn root_of(dir: &Path) -> PathBuf {
    git(dir, &["rev-parse", "--show-toplevel"])
        .await
        .map_or_else(|| dir.to_path_buf(), PathBuf::from)
}

/// At most [`MAX_ITEMS`] paths that hold all of `paths`: files, or the
/// directories above them when there are too many.
fn few(paths: Vec<String>) -> Vec<String> {
    let mut paths: BTreeSet<String> = paths.into_iter().collect();
    while paths.len() > MAX_ITEMS {
        let deepest = paths.iter().map(|p| p.matches('/').count()).max();
        let Some(depth) = deepest.filter(|d| *d > 0) else {
            break;
        };
        paths = paths
            .into_iter()
            .map(|p| match p.rsplit_once('/') {
                Some((dir, _)) if p.matches('/').count() == depth => dir.to_owned(),
                _ => p,
            })
            .collect();
    }
    paths.into_iter().take(MAX_ITEMS).collect()
}

async fn question(dir: &Path, a: &AboutArgs, notes: &mut Vec<String>) -> About {
    let root = root_of(dir).await;
    let mut about = About {
        prs: a.pr.clone(),
        paths: a.path.clone(),
        crates: a.crates.clone(),
        tests: a.test.clone(),
        all: a.all,
        ..About::default()
    };
    for number in &a.pr {
        let Some(pull) = pull(dir, *number).await else {
            notes.push(format!(
                "#{number}: gh gave no answer, so only notes naming it are shown"
            ));
            continue;
        };
        notes.push(format!(
            "#{number} is {} at {}",
            pull.state.to_lowercase(),
            pull.head_ref_oid.chars().take(12).collect::<String>()
        ));
        about.paths.extend(pull.files.into_iter().map(|f| f.path));
        // One commit can be asked about; a group is found by its numbers.
        about.sha.get_or_insert(pull.head_ref_oid);
    }
    let named = !(a.pr.is_empty() && a.path.is_empty() && a.crates.is_empty() && a.test.is_empty());
    if !named && !a.all {
        about.paths = changed(dir).await;
        // At an unchanged main there is no work of this checkout to look up.
        if !about.paths.is_empty() {
            about.sha = git(dir, &["rev-parse", "HEAD"]).await;
        }
    }
    if let Some(sha) = &about.sha {
        about.tree = git(
            dir,
            &["rev-parse", "--verify", "-q", &format!("{sha}^{{tree}}")],
        )
        .await;
    }
    about.paths.truncate(MAX_PATHS);
    about.crates.extend(crates_of(&root, &about.paths));
    about.crates.truncate(MAX_PATHS);
    about
}

async fn read(board: &Board, dir: &Path, a: &AboutArgs) -> Result<(), Trouble> {
    let mut notes = Vec::new();
    let about = question(dir, a, &mut notes).await;
    let answer: Answer = board.post("/v1/board/about", &about).await?;
    if a.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&answer).unwrap_or_default()
        );
        return Ok(());
    }
    for note in notes {
        println!("{note}");
    }
    let lines = render::lines(&answer, &merged(dir).await);
    if lines.is_empty() {
        println!("nothing on the board about this");
        return Ok(());
    }
    println!("({})", render::PREAMBLE);
    for line in lines {
        println!("  {line}");
    }
    Ok(())
}

async fn write(board: &Board, dir: &Path, a: PostArgs) -> Result<(), Trouble> {
    let mut body = NewPost {
        lane: match a.lane.filter(|l| !l.is_empty()) {
            Some(lane) => Some(lane),
            None => lane(dir).await,
        },
        prs: a.pr,
        paths: a.path,
        crates: a.crates,
        tests: a.test,
        fix_pr: a.fix_pr,
        result: a.result,
        hours: a.hours,
        ..NewPost::new(a.kind, a.text)
    };
    if body.names_nothing() && !matches!(body.kind, Kind::Note | Kind::Broken) {
        let paths = changed(dir).await;
        body.crates = crates_of(&root_of(dir).await, &paths);
        body.crates.truncate(MAX_ITEMS);
        body.paths = few(paths);
    }
    if body.kind == Kind::Verifying {
        for pr in body.prs.iter_mut().filter(|pr| pr.sha.is_none()) {
            pr.sha = pull(dir, pr.number).await.map(|p| p.head_ref_oid);
        }
    }
    let body = body.checked().map_err(Trouble::Refused)?;
    let post: Post = board.post("/v1/board/posts", &body).await?;
    println!("{}", render::post(&post, post.created_at, &HashSet::new()));
    Ok(())
}

/// Runs `borg board` and returns its exit code: 1 when the queen refused what
/// was sent, 0 otherwise, so a script never stops because the board is away.
pub async fn main(args: Args, token: Option<String>) -> u8 {
    let dir = match std::env::current_dir() {
        Ok(dir) => dir,
        Err(e) => {
            eprintln!("borg board: {e}");
            return 1;
        }
    };
    let board = args
        .queen
        .queen
        .as_deref()
        .filter(|q| !q.is_empty())
        .zip(token)
        .and_then(|(queen, token)| {
            Board::new(
                queen,
                &args.queen.queen_urls,
                Secret::new(token),
                Duration::from_secs(10),
            )
        });
    let Some(board) = board else {
        eprintln!("borg board: no queen or client token is configured; carry on without it");
        return 0;
    };
    let done = match args.command {
        None => read(&board, &dir, &args.about).await,
        Some(Action::Post(post)) => write(&board, &dir, post).await,
        Some(Action::Done { id }) => {
            if id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                let url = format!("{}/v1/board/posts/{id}", board.base);
                board.send(board.http.delete(url)).await.map(|_| ())
            } else {
                Err(Trouble::Refused("that is not a post id".into()))
            }
        }
    };
    match done {
        Ok(()) => 0,
        Err(Trouble::Away(why)) => {
            eprintln!("borg board: no answer ({why}); carry on without it");
            0
        }
        Err(Trouble::Refused(why)) => {
            eprintln!("borg board: not done: {why}");
            1
        }
    }
}

impl Args {
    pub fn token_file(&self) -> Option<&Path> {
        self.queen.token_file.as_deref()
    }
}

async fn say(dir: &Path, answer: &Answer) {
    let lines = render::lines(answer, &merged(dir).await);
    if lines.is_empty() {
        return;
    }
    eprintln!("borg board ({}):", render::PREAMBLE);
    for line in lines {
        eprintln!("  {line}");
    }
}

/// Tell the queen which lane asked for `unit`, and print what else runs or
/// ran for the same code.
pub async fn before_run(
    queen: &str,
    queen_urls: &[String],
    token: &Secret,
    dir: &Path,
    tree: &str,
    unit: &str,
) {
    let Some(board) = Board::new(queen, queen_urls, token.clone(), BUILD_LIMIT) else {
        return;
    };
    let _ = tokio::time::timeout(BUILD_TOTAL, announce(&board, dir, tree, unit)).await;
}

async fn announce(board: &Board, dir: &Path, tree: &str, unit: &str) {
    let Some(lane) = lane(dir).await else { return };
    // The commit names the run only when its tree is what runs.
    let head = git(dir, &["log", "-1", "--format=%H %ct %T", "HEAD"]).await;
    let head = head.as_deref().and_then(|line| {
        let mut words = line.split(' ');
        let (commit, at, of) = (words.next()?, words.next()?, words.next()?);
        (of == tree).then(|| (commit.to_owned(), at.parse::<i64>().ok()))
    });
    // Only a commit that is on the default branch says anything about it: a
    // fix branch may run in `main` scope too.
    let on_main = git(dir, &["rev-list", "--count", "HEAD", "^origin/main"]).await;
    let head = head.filter(|_| on_main.as_deref() == Some("0"));
    let (commit, committed_at) = head.unzip();
    let sent = SentRun {
        unit_id: unit.to_owned(),
        lane,
        commit,
        committed_at: committed_at.flatten(),
    };
    if let Ok(answer) = board.post::<Answer>("/v1/board/runs", &sent).await {
        say(dir, &answer).await;
    }
}

/// After a unit failed: which of its failures others have already seen.
pub async fn after_failure(
    queen: &str,
    queen_urls: &[String],
    token: &Secret,
    dir: &Path,
    unit: &str,
) {
    let Some(board) = Board::new(queen, queen_urls, token.clone(), BUILD_LIMIT) else {
        return;
    };
    let about = About {
        unit: Some(unit.to_owned()),
        ..About::default()
    };
    let look = async {
        if let Ok(answer) = board.post::<Answer>("/v1/board/about", &about).await {
            say(dir, &answer).await;
        }
    };
    let _ = tokio::time::timeout(BUILD_TOTAL, look).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn board_git_queries_cannot_write_or_substitute_options_for_revisions() {
        assert!(board_git_read(&["rev-parse", "--show-toplevel"]));
        assert!(board_git_read(&["diff", "--name-only", "abc123"]));
        assert!(board_git_read(&[
            "rev-parse",
            "--verify",
            "-q",
            "abc123^{tree}"
        ]));
        for args in [
            &["push", "origin", "HEAD"][..],
            &["checkout", "main"],
            &["log", "--output=other"],
            &["diff", "--name-only", "--output=other"],
            &["rev-parse", "--verify", "-q", "--output=other^{tree}"],
            &["rev-parse", "HEAD", "extra"],
        ] {
            assert!(!board_git_read(args), "{args:?}");
        }
    }

    #[test]
    fn many_changed_files_become_the_directories_that_hold_them() {
        let files = (0..40).map(|i| format!("a/b{}/f{i}.rs", i % 3)).collect();
        assert_eq!(few(files), ["a/b0", "a/b1", "a/b2"]);
        assert_eq!(few(vec!["x.rs".into()]), ["x.rs"]);
        // Forty files at the root have no directory to stand for them.
        assert_eq!(few((0..40).map(|i| format!("f{i}")).collect()).len(), 12);
    }

    #[test]
    fn a_squash_subject_names_its_pull_request() {
        assert_eq!(merged_number("fix(x): y (#33608)"), Some(33608));
        assert_eq!(merged_number("fix: revert (#1) again"), None);
        assert_eq!(merged_number("Merge (#12a)"), None);
    }

    #[test]
    fn a_path_belongs_to_the_nearest_package() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("rust/crates/a/src")).unwrap();
        std::fs::write(root.join("rust/Cargo.toml"), "[workspace]\n").unwrap();
        std::fs::write(
            root.join("rust/crates/a/Cargo.toml"),
            "[package]\nname = \"a-core\"\n",
        )
        .unwrap();
        let paths = [
            "rust/crates/a/src/lib.rs".to_owned(),
            "docs/x.md".to_owned(),
        ];
        assert_eq!(crates_of(root, &paths), ["a-core"]);
    }

    #[test]
    fn a_pull_request_may_carry_its_commit() {
        assert_eq!(
            parse_pr("#12@abcdef0").unwrap(),
            PrRef {
                number: 12,
                sha: Some("abcdef0".into())
            }
        );
        assert_eq!(parse_pr("12").unwrap().sha, None);
        assert!(parse_pr("x").is_err());
    }
}
