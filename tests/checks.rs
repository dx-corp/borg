//! `borg checks`: planning from a real temporary git repository, and running a
//! plan against the queen with a drone that answers as the test says.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use borg::checks::cli::{CheckResult, RunOptions, exit_code, render, run_plan, verdict_of};
use borg::checks::git::{GitRepo, Outcome, plan};
use borg::checks::{CHECKS_FILE, CheckFile, CheckState, Head, Verdict};
use borg::enroll;
use serde_json::{Value, json};

use crate::support::Harness;

const FIXTURE: &str = include_str!("fixtures/pr-checks.toml");
const TREE: &str = "0123456789abcdef0123456789abcdef01234567";

fn git(dir: &Path, args: &[&str]) -> String {
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture: scratch git repositories built with the real git binary"
    )]
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.test",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn write(dir: &Path, path: &str, text: &str) {
    let file = dir.join(path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, text).unwrap();
}

fn commit(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-qm", message]);
    git(dir, &["rev-parse", "HEAD"])
}

/// A repository whose `main` declares the fixture checks, on a branch `work`.
fn repo() -> (tempfile::TempDir, String) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    git(dir, &["init", "-q", "-b", "main"]);
    write(dir, CHECKS_FILE, FIXTURE);
    write(dir, "rust/a.rs", "fn a() {}\n");
    write(dir, "docs/a.md", "a\n");
    write(
        dir,
        "rust-toolchain.toml",
        "[toolchain]\nchannel = \"1.95.0\"\n",
    );
    let base = commit(dir, "base");
    git(dir, &["checkout", "-q", "-b", "work"]);
    (tmp, base)
}

fn selected(outcome: &Outcome) -> Vec<&str> {
    match outcome {
        Outcome::Checks { selected, .. } => selected.iter().map(String::as_str).collect(),
        other => panic!("not a plan: {other:?}"),
    }
}

#[test]
fn a_head_is_planned_from_its_own_tree_against_the_merge_base() {
    let (tmp, base) = repo();
    let dir = tmp.path();
    let repo = GitRepo::new(dir);

    write(dir, "docs/a.md", "b\n");
    let docs = commit(dir, "docs");
    let p = plan(&repo, "example-org/app", "HEAD", "main", Some(5)).unwrap();
    assert_eq!(
        (p.head.head.as_str(), p.head.base.as_str(), p.head.pr),
        (docs.as_str(), base.as_str(), Some(5))
    );
    assert_eq!(p.head.tree, git(dir, &["rev-parse", "HEAD^{tree}"]));
    assert_eq!(p.head.rust_toolchain.as_deref(), Some("1.95.0"));
    assert_eq!(selected(&p.outcome), ["docs", "plan"]);

    // The whole change since the merge base decides, not the last commit.
    write(dir, "rust/b.rs", "fn b() {}\n");
    commit(dir, "rust");
    // Main moving on does not change what the head changed.
    git(dir, &["checkout", "-q", "main"]);
    write(dir, "other.txt", "x\n");
    commit(dir, "main moves");
    git(dir, &["checkout", "-q", "work"]);
    let p = plan(&repo, "example-org/app", "work", "main", None).unwrap();
    assert_eq!(p.head.base, base);
    assert_eq!(selected(&p.outcome), ["clippy", "docs", "fmt", "plan"]);

    assert!(plan(&repo, "example-org/app", "no-such-branch", "main", None).is_err());
    assert!(plan(&repo, "example-org/app", "--upload-pack=x", "main", None).is_err());
}

#[test]
fn a_check_file_that_does_not_parse_fails_the_head_and_a_missing_one_declares_nothing() {
    let (tmp, _) = repo();
    let dir = tmp.path();
    let repo = GitRepo::new(dir);

    write(
        dir,
        CHECKS_FILE,
        "[[check]]\nid = \"fmt\"\nargv = [\"true\"\n",
    );
    commit(dir, "break the list");
    let broken = plan(&repo, "example-org/app", "HEAD", "main", None).unwrap();
    let Outcome::Invalid(problems) = &broken.outcome else {
        panic!("a broken file must not plan: {:?}", broken.outcome)
    };
    assert!(
        problems[0].contains("not a valid check list"),
        "{problems:?}"
    );

    // Emptied: still a failure, never a pass with nothing to run.
    write(dir, CHECKS_FILE, "# all checks removed\n");
    commit(dir, "empty the list");
    let emptied = plan(&repo, "example-org/app", "HEAD", "main", None).unwrap();
    assert_eq!(
        emptied.outcome,
        Outcome::Invalid(vec!["declares no [[check]]".to_owned()])
    );

    std::fs::remove_file(dir.join(CHECKS_FILE)).unwrap();
    commit(dir, "remove the list");
    let gone = plan(&repo, "example-org/app", "HEAD", "main", None).unwrap();
    assert_eq!(gone.outcome, Outcome::NoFile);
}

struct Rig {
    h: Harness,
    opts: RunOptions,
    file: CheckFile,
}

impl Rig {
    async fn new() -> Self {
        let h = Harness::start(json!({"drone_stale_secs": 1_000_000, "units": {"enabled": true}}))
            .await;
        let token = enroll::new_token();
        h.queen
            .store()
            .enroll_client("agent", &enroll::hash_token(&token), 0)
            .await
            .unwrap();
        let opts = RunOptions {
            queen: h.url.clone(),
            queen_urls: Vec::new(),
            token: borg::secret::Secret::new(token),
            platform: "linux-x86_64".to_owned(),
            wait: Duration::from_secs(30),
            force: false,
            poll: Duration::from_millis(20),
        };
        Self {
            h,
            opts,
            file: CheckFile::parse(FIXTURE).unwrap(),
        }
    }

    fn head(&self) -> Head {
        Head {
            repo: "example-org/app".to_owned(),
            head: "a".repeat(40),
            tree: TREE.to_owned(),
            base: "c".repeat(40),
            pr: Some(9),
            rust_toolchain: None,
        }
    }

    async fn drone(&self, name: &str) -> String {
        let token = self.h.enroll(name).await;
        self.h.heartbeat(&token, &[]).await;
        token
    }

    /// Place and take units until `done`, ending each as `result` says for
    /// the command the unit runs (its last argument). `ran` gets them in
    /// order. It stops between passes: dropping a pass mid-query would close
    /// the one in-memory connection, and the database with it.
    async fn drive(
        &self,
        drone: &str,
        result: impl Fn(&str) -> Value,
        ran: &Mutex<Vec<String>>,
        done: &AtomicBool,
    ) {
        while !done.load(Ordering::SeqCst) {
            self.h.tick().await;
            let hb = self.h.heartbeat_with(drone, json!({})).await;
            for grant in hb["units"].as_array().cloned().unwrap_or_default() {
                let id = grant["unit_id"].as_str().unwrap().to_owned();
                let argv = grant["argv"].as_array().unwrap();
                let command = argv.last().and_then(Value::as_str).unwrap().to_owned();
                assert_eq!(argv[0], "env");
                assert_eq!(grant["tree_sha"], TREE);
                self.h
                    .heartbeat_with(drone, json!({"active_units": [id]}))
                    .await;
                let status = self
                    .h
                    .http
                    .post(format!("{}/v1/units/{id}/result", self.h.url))
                    .bearer_auth(drone)
                    .json(&result(&command))
                    .send()
                    .await
                    .unwrap()
                    .status();
                assert_eq!(status.as_u16(), 204);
                ran.lock().unwrap().push(command);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn run(
        &self,
        selected: &[&str],
        drone: Option<&str>,
        result: impl Fn(&str) -> Value,
    ) -> (Vec<CheckResult>, Vec<String>) {
        let selected: BTreeSet<String> = selected.iter().map(|s| (*s).to_owned()).collect();
        let ran = Mutex::new(Vec::new());
        let head = self.head();
        let done = AtomicBool::new(false);
        let results = tokio::time::timeout(Duration::from_secs(60), async {
            let plan = async {
                let results = run_plan(&head, &self.file, &selected, &self.opts).await;
                done.store(true, Ordering::SeqCst);
                results
            };
            match drone {
                Some(drone) => tokio::join!(plan, self.drive(drone, result, &ran, &done)).0,
                None => plan.await,
            }
        })
        .await
        .expect("the run finishes")
        .unwrap();
        (results, ran.into_inner().unwrap())
    }
}

fn exited(code: i32) -> Value {
    json!({"exit_code": code, "duration_secs": 3})
}

fn states(results: &[CheckResult]) -> Vec<(&str, CheckState)> {
    results.iter().map(|r| (r.id.as_str(), r.state)).collect()
}

#[tokio::test]
async fn selected_checks_run_as_units_in_needs_order_and_report_each_result() {
    let r = Rig::new().await;
    let d1 = r.drone("d1").await;
    let (results, ran) = r
        .run(&["plan", "fmt", "clippy"], Some(&d1), |_| exited(0))
        .await;
    assert_eq!(
        states(&results),
        [
            ("plan", CheckState::Passed),
            ("fmt", CheckState::Passed),
            ("clippy", CheckState::Passed),
            ("docs", CheckState::Skipped),
        ]
    );
    // clippy needs fmt: it is not even submitted until fmt passed.
    let at = |c: &str| ran.iter().position(|x| x == c).unwrap();
    assert!(at("echo fmt") < at("echo clippy"), "{ran:?}");
    assert_eq!(ran.len(), 3, "the unselected check never ran: {ran:?}");
    let fmt = &results[1];
    assert_eq!(fmt.host.as_deref(), Some("d1"));
    assert_eq!(fmt.duration_secs, Some(3));
    assert!(fmt.unit_id.is_some());
    assert_eq!(verdict_of(&r.file, &results), Verdict::Pass);
    assert_eq!(exit_code(&r.file, &results), 0);
    let text = render(&r.file, &results);
    assert!(text.ends_with("verdict: pass\n"), "{text}");

    // The same head again is answered from the receipts: nothing runs.
    let (again, ran) = r
        .run(&["plan", "fmt", "clippy"], Some(&d1), |_| exited(1))
        .await;
    assert_eq!(verdict_of(&r.file, &again), Verdict::Pass);
    assert!(ran.is_empty(), "{ran:?}");
}

#[tokio::test]
async fn a_failed_check_blocks_what_needs_it_and_fails_the_head() {
    let r = Rig::new().await;
    let d1 = r.drone("d1").await;
    let (results, ran) = r
        .run(&["plan", "fmt", "clippy", "docs"], Some(&d1), |command| {
            exited(i32::from(command == "echo fmt" || command == "echo docs"))
        })
        .await;
    assert_eq!(
        states(&results),
        [
            ("plan", CheckState::Passed),
            ("fmt", CheckState::Failed),
            ("clippy", CheckState::Blocked),
            ("docs", CheckState::Failed),
        ]
    );
    assert!(!ran.contains(&"echo clippy".to_owned()), "{ran:?}");
    assert_eq!(
        results[2].detail.as_deref(),
        Some("needs fmt, which is failed")
    );
    assert_eq!(verdict_of(&r.file, &results), Verdict::Fail);
    assert_eq!(exit_code(&r.file, &results), 1);

    // Only the check that is not required failed: the head passes.
    let r = Rig::new().await;
    let d1 = r.drone("d1").await;
    let (results, _) = r
        .run(&["plan", "docs"], Some(&d1), |command| {
            exited(i32::from(command == "echo docs"))
        })
        .await;
    assert_eq!(results[3].state, CheckState::Failed);
    assert_eq!(verdict_of(&r.file, &results), Verdict::Pass);
}

#[tokio::test]
async fn a_unit_that_gave_no_verdict_is_an_error_not_a_pass_or_a_command_failure() {
    // The drone could not run the command to completion.
    let r = Rig::new().await;
    let d1 = r.drone("d1").await;
    let (results, _) = r
        .run(
            &["plan"],
            Some(&d1),
            |_| json!({"exit_code": 0, "duration_secs": 1, "failure": "timed out after 5s"}),
        )
        .await;
    assert_eq!(results[0].state, CheckState::Errored);
    assert_eq!(results[0].detail.as_deref(), Some("timed out after 5s"));
    assert_eq!(verdict_of(&r.file, &results), Verdict::Fail);
    assert_eq!(exit_code(&r.file, &results), 125);

    // No drone at all: the wait ends, the unit is cancelled, nothing passes.
    let mut r = Rig::new().await;
    r.opts.wait = Duration::from_millis(100);
    let (results, _) = r.run(&["plan", "fmt", "clippy"], None, |_| exited(0)).await;
    assert_eq!(
        states(&results),
        [
            ("plan", CheckState::Errored),
            ("fmt", CheckState::Errored),
            ("clippy", CheckState::Blocked),
            ("docs", CheckState::Skipped),
        ]
    );
    assert!(
        results[0]
            .detail
            .as_deref()
            .unwrap()
            .contains("no drone took it"),
        "{results:?}"
    );
    assert_eq!(exit_code(&r.file, &results), 125);
    let left =
        r.h.queen
            .store()
            .client_active_units("agent")
            .await
            .unwrap();
    assert_eq!(left, 0, "given-up units are cancelled");

    // The queen refuses the submission (a bad token): an error per check.
    let mut r = Rig::new().await;
    r.opts.token = borg::secret::Secret::new("not-a-token");
    let (results, _) = r.run(&["plan"], None, |_| exited(0)).await;
    assert_eq!(results[0].state, CheckState::Errored);
    assert!(
        results[0].detail.as_deref().unwrap().contains("refused"),
        "{results:?}"
    );
}
