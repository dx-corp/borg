//! `borg checks`: plan a head's checks, or run them on the fleet by hand.
//!
//! `borg checks plan` reads this checkout and prints what the head declares
//! and what the change selects; it contacts nothing. `borg checks run` submits
//! the selected checks to the queen as work units, in `needs` order, and
//! prints one result per check. It exits 0 when the verdict is `pass`, 1 when
//! a required check's command failed, 2 when the check file is invalid or
//! the head cannot be read, and 125 when the only losses were checks that
//! never produced a verdict (the queen or a drone, not the command).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::git::{GitRepo, Outcome, Planned, plan};
use super::{CheckFile, CheckState, Head, Verdict, state_of_unit, step, unit_for, verdict};
use crate::secret::Secret;
use crate::units::UnitState;
use crate::units_api::SubmitResponse;

/// Plan or run the pull-request checks a tree declares in
/// `config/borg/pr-checks.toml`.
#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    command: Action,
}

#[derive(clap::Subcommand)]
enum Action {
    /// Show the checks the head declares and which of them the change
    /// selects. Runs nothing.
    Plan(HeadArgs),
    /// Run the head's selected checks on the fleet and print each result.
    Run(RunArgs),
}

#[derive(clap::Args)]
struct HeadArgs {
    /// The commit whose checks run. It must be pushed: drones read it from
    /// their git mirror.
    #[arg(long, default_value = "HEAD")]
    head: String,
    /// The branch the change targets; the checks see its merge base with the
    /// head.
    #[arg(long, default_value = "origin/main")]
    base: String,
    /// The pull request number, passed to the checks as BORG_CHECK_PR.
    #[arg(long)]
    pr: Option<u64>,
    /// Repository as owner/name (default: from the origin remote).
    #[arg(long)]
    repo: Option<String>,
    /// Print JSON instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct RunArgs {
    #[command(flatten)]
    head: HeadArgs,
    /// Queen base URL.
    #[arg(long, env = "BORG_QUEEN")]
    queen: Option<String>,
    /// Additional configured Queen endpoints allowed as 307 redirect targets.
    #[arg(long = "queen-url", env = "BORG_QUEEN_URLS", value_delimiter = ',')]
    queen_urls: Vec<String>,
    /// Client token file (same defaults as `borg run`).
    #[arg(long, env = "BORG_CLIENT_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Platform the checks run on.
    #[arg(long, default_value = "linux-x86_64")]
    platform: String,
    /// Seconds a check may wait for a drone before it is given up.
    #[arg(long, default_value_t = 900)]
    wait_secs: u64,
    /// Run each check even if it already passed for this head.
    #[arg(long)]
    force: bool,
}

impl Args {
    pub fn token_file(&self) -> Option<&Path> {
        match &self.command {
            Action::Plan(_) => None,
            Action::Run(a) => a.token_file.as_deref(),
        }
    }
}

/// How `borg checks run` reaches the queen.
#[derive(Debug, Clone)]
pub struct RunOptions {
    pub queen: String,
    pub queen_urls: Vec<String>,
    pub token: Secret,
    pub platform: String,
    pub wait: Duration,
    pub force: bool,
    /// How often unit states are read.
    pub poll: Duration,
}

/// One check's result for a head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CheckResult {
    pub id: String,
    pub required: bool,
    pub state: CheckState,
    pub unit_id: Option<String>,
    /// The drone that ran it.
    pub host: Option<String>,
    pub duration_secs: Option<u64>,
    /// Why it is blocked or errored.
    pub detail: Option<String>,
}

#[derive(Deserialize)]
struct UnitSeen {
    state: UnitState,
    exit_code: Option<i32>,
    drone: Option<String>,
    duration_secs: Option<u64>,
    failure: Option<String>,
}

struct Remote<'a> {
    http: reqwest::Client,
    opts: &'a RunOptions,
    urls: Vec<String>,
}

impl Remote<'_> {
    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.opts.queen.trim_end_matches('/'))
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response, String> {
        crate::queen_redirect::send_to_queen(
            &self.http,
            request.bearer_auth(self.opts.token.expose()),
            &self.urls,
        )
        .await
        .map_err(|e| e.to_string())
    }

    async fn submit(&self, head: &Head, check: &super::Check) -> Result<String, String> {
        let mut unit = unit_for(head, check, &self.opts.platform);
        unit.force = self.opts.force;
        let response = self
            .send(self.http.post(self.url("/v1/units")).json(&unit))
            .await
            .map_err(|e| format!("the queen did not take it ({e})"))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            let body: String = body.chars().filter(|c| !c.is_control()).take(200).collect();
            return Err(format!("the queen refused it ({status} {body})"));
        }
        response
            .json::<SubmitResponse>()
            .await
            .map(|s| s.unit_id)
            .map_err(|e| format!("unreadable answer from the queen ({e})"))
    }

    async fn unit(&self, id: &str) -> Result<UnitSeen, String> {
        self.send(self.http.get(self.url(&format!("/v1/units/{id}"))))
            .await?
            .error_for_status()
            .map_err(|e| e.to_string())?
            .json()
            .await
            .map_err(|e| e.to_string())
    }

    async fn cancel(&self, id: &str) {
        let _ = self
            .send(self.http.post(self.url(&format!("/v1/units/{id}/cancel"))))
            .await;
    }
}

/// Consecutive unreadable unit states before a check is given up.
const MAX_READ_FAILURES: u32 = 30;

/// Submit the selected checks in `needs` order and wait for every result.
/// Results come back in file order.
pub async fn run_plan(
    head: &Head,
    file: &CheckFile,
    selected: &BTreeSet<String>,
    opts: &RunOptions,
) -> Result<Vec<CheckResult>, String> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(40))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| e.to_string())?;
    let mut urls = vec![opts.queen.trim_end_matches('/').to_owned()];
    for url in &opts.queen_urls {
        if !urls.contains(url) {
            urls.push(url.clone());
        }
    }
    let q = Remote { http, opts, urls };
    let mut results: BTreeMap<String, CheckResult> = file
        .checks()
        .iter()
        .map(|c| {
            let state = if selected.contains(&c.id) {
                CheckState::Waiting
            } else {
                CheckState::Skipped
            };
            (
                c.id.clone(),
                CheckResult {
                    id: c.id.clone(),
                    required: c.required,
                    state,
                    unit_id: None,
                    host: None,
                    duration_secs: None,
                    detail: None,
                },
            )
        })
        .collect();
    let mut submitted: BTreeMap<String, Instant> = BTreeMap::new();
    let mut read_failures: BTreeMap<String, u32> = BTreeMap::new();
    loop {
        let states: BTreeMap<String, CheckState> = results
            .iter()
            .map(|(id, r)| (id.clone(), r.state))
            .collect();
        let next = step(file, &states);
        for (id, why) in next.block {
            if let Some(r) = results.get_mut(&id) {
                r.state = CheckState::Blocked;
                r.detail = Some(why);
            }
        }
        for id in next.submit {
            let Some(check) = file.check(&id) else {
                continue;
            };
            let outcome = q.submit(head, check).await;
            let Some(r) = results.get_mut(&id) else {
                continue;
            };
            match outcome {
                Ok(unit) => {
                    r.unit_id = Some(unit);
                    r.state = CheckState::Queued;
                    submitted.insert(id, Instant::now());
                }
                Err(why) => {
                    r.state = CheckState::Errored;
                    r.detail = Some(why);
                }
            }
        }
        if results.values().all(|r| r.state.is_final()) {
            break;
        }
        tokio::time::sleep(opts.poll).await;
        for r in results.values_mut().filter(|r| !r.state.is_final()) {
            let Some(unit) = r.unit_id.clone() else {
                continue;
            };
            match q.unit(&unit).await {
                Ok(seen) => {
                    read_failures.remove(&r.id);
                    r.state = state_of_unit(seen.state, seen.exit_code);
                    r.host = seen.drone;
                    r.duration_secs = seen.duration_secs;
                    if r.state == CheckState::Errored {
                        r.detail = Some(
                            seen.failure
                                .unwrap_or_else(|| "the unit ended without a result".to_owned()),
                        );
                    }
                }
                Err(why) => {
                    let failures = read_failures.entry(r.id.clone()).or_default();
                    *failures += 1;
                    if *failures >= MAX_READ_FAILURES {
                        r.state = CheckState::Errored;
                        r.detail = Some(format!("its unit could not be read ({why})"));
                    }
                }
            }
            let waited = submitted.get(&r.id).map(Instant::elapsed);
            if r.state == CheckState::Queued && waited.is_some_and(|w| w > opts.wait) {
                q.cancel(&unit).await;
                r.state = CheckState::Errored;
                r.detail = Some(format!("no drone took it within {}s", opts.wait.as_secs()));
            }
        }
    }
    Ok(file
        .checks()
        .iter()
        .filter_map(|c| results.remove(&c.id))
        .collect())
}

/// The verdict over `results`.
pub fn verdict_of(file: &CheckFile, results: &[CheckResult]) -> Verdict {
    let states = results.iter().map(|r| (r.id.clone(), r.state)).collect();
    verdict(file, &states)
}

/// The process exit code for `results`; see the module docs.
pub fn exit_code(file: &CheckFile, results: &[CheckResult]) -> u8 {
    match verdict_of(file, results) {
        Verdict::Pass => 0,
        Verdict::Pending => 125,
        Verdict::Fail => {
            let command_said_no = results
                .iter()
                .any(|r| r.required && r.state == CheckState::Failed);
            if command_said_no { 1 } else { 125 }
        }
    }
}

/// Results as a table, one check per line, then the verdict.
pub fn render(file: &CheckFile, results: &[CheckResult]) -> String {
    let width = results.iter().map(|r| r.id.len()).max().unwrap_or(0).max(5);
    let mut out = format!(
        "{:width$}  {:10}  {:>6}  {:16}  detail\n",
        "check", "state", "secs", "host"
    );
    for r in results {
        let secs = r
            .duration_secs
            .map_or_else(|| "-".to_owned(), |s| s.to_string());
        let mut detail = r.detail.clone().unwrap_or_default();
        if !r.required {
            detail = format!("(not required) {detail}").trim_end().to_owned();
        }
        if let Some(unit) = &r.unit_id {
            detail = format!("{unit} {detail}").trim_end().to_owned();
        }
        out.push_str(&format!(
            "{:width$}  {:10}  {:>6}  {:16}  {}\n",
            r.id,
            r.state.as_str(),
            secs,
            r.host.as_deref().unwrap_or("-"),
            detail
        ));
    }
    out.push_str(&format!(
        "verdict: {}\n",
        verdict_of(file, results).as_str()
    ));
    out
}

fn show_plan(planned: &Planned, json: bool) -> u8 {
    let head = &planned.head;
    if json {
        let (state, problems, checks) = match &planned.outcome {
            Outcome::NoFile => ("no_file", Vec::new(), Vec::new()),
            Outcome::Invalid(problems) => ("invalid", problems.clone(), Vec::new()),
            Outcome::Checks { file, selected } => (
                "ok",
                Vec::new(),
                file.checks()
                    .iter()
                    .map(|c| serde_json::json!({"check": c, "selected": selected.contains(&c.id)}))
                    .collect(),
            ),
        };
        let body = serde_json::json!({"head": head, "file": state, "problems": problems, "checks": checks});
        println!("{body}");
    } else {
        println!(
            "{} head {} base {} tree {}",
            head.repo,
            short(&head.head),
            short(&head.base),
            short(&head.tree)
        );
    }
    match &planned.outcome {
        Outcome::NoFile => {
            if !json {
                println!(
                    "{} is not in this head: no checks are declared",
                    super::CHECKS_FILE
                );
            }
            0
        }
        Outcome::Invalid(problems) => {
            if !json {
                println!("{} is invalid; this head fails:", super::CHECKS_FILE);
                for p in problems {
                    println!("  {p}");
                }
            }
            2
        }
        Outcome::Checks { file, selected } => {
            if !json {
                for c in file.checks() {
                    let mark = if selected.contains(&c.id) {
                        "run "
                    } else {
                        "skip"
                    };
                    println!(
                        "{mark}  {:8}  {}  {}",
                        c.class.as_str(),
                        c.id,
                        c.argv.join(" ")
                    );
                }
            }
            0
        }
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn read_head(a: &HeadArgs) -> Result<Planned, String> {
    let dir = std::env::current_dir().map_err(|e| e.to_string())?;
    let repo = GitRepo::new(&dir);
    let name = match &a.repo {
        Some(name) => name.clone(),
        None => repo
            .run(&["remote", "get-url", "origin"])
            .ok()
            .and_then(|url| crate::run::repo_from_remote(&url))
            .ok_or("cannot tell the repository (no origin remote); pass --repo")?,
    };
    plan(&repo, &name, &a.head, &a.base, a.pr)
}

/// `borg checks`; returns the process exit code.
pub async fn main(args: Args, token: Option<String>) -> u8 {
    let (head_args, run) = match &args.command {
        Action::Plan(h) => (h, None),
        Action::Run(r) => (&r.head, Some(r)),
    };
    let planned = match read_head(head_args) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("borg checks: {e}");
            return 2;
        }
    };
    let Some(run) = run else {
        return show_plan(&planned, head_args.json);
    };
    let Outcome::Checks { file, selected } = &planned.outcome else {
        // Nothing to run; an invalid file is the head's failure.
        return show_plan(&planned, head_args.json);
    };
    let (Some(queen), Some(token)) = (run.queen.clone(), token) else {
        eprintln!(
            "borg checks: no queen or client token (set BORG_QUEEN and a client token, as for `borg run`)"
        );
        return 125;
    };
    let opts = RunOptions {
        queen,
        queen_urls: run.queen_urls.clone(),
        token: Secret::new(token),
        platform: run.platform.clone(),
        wait: Duration::from_secs(run.wait_secs),
        force: run.force,
        poll: Duration::from_secs(2),
    };
    let results = match run_plan(&planned.head, file, selected, &opts).await {
        Ok(r) => r,
        Err(e) => {
            eprintln!("borg checks: {e}");
            return 125;
        }
    };
    let mut out = std::io::stdout();
    let text = if head_args.json {
        let body = serde_json::json!({
            "head": planned.head,
            "verdict": verdict_of(file, &results),
            "checks": results,
        });
        format!("{body}\n")
    } else {
        render(file, &results)
    };
    let _ = out.write_all(text.as_bytes());
    exit_code(file, &results)
}
