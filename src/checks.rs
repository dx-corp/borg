//! Pull-request checks declared in the tree and run as work units.
//!
//! `config/borg/pr-checks.toml` lists the checks of a repository:
//!
//! ```toml
//! [[check]]
//! id = "fmt"
//! argv = ["cargo", "fmt", "--check"]
//! class = "light"            # light | medium | heavy
//! paths = ["rust/**"]        # globs; empty or absent = always
//! needs = []                 # ids that must pass first
//! timeout_secs = 600         # absent = the queen's default
//! required = true            # absent = true
//! ```
//!
//! This module is the pure part: it reads and validates the file
//! ([`CheckFile::parse`]), selects the checks a change needs
//! ([`CheckFile::selected`]), says which may start and which can no longer
//! run ([`step`]), turns a check into a work unit ([`unit_for`]) and gives a
//! head's verdict ([`verdict`]). [`git`] reads a head from a repository and
//! [`cli`] is `borg checks`.
//!
//! * **A file that does not parse is a failure.** Every problem is reported;
//!   nothing in the file runs, and the head's verdict is `fail`. A file with
//!   no check is invalid too, so an emptied file cannot read as a pass.
//! * **Selection.** A check is selected when it has no `paths` or one of its
//!   globs matches a changed path (`*` and `?` stay inside one path
//!   component, `**` crosses them, a trailing `/` means everything below).
//!   Selecting a check selects what it `needs`. When the changed paths are
//!   not known, every check is selected.
//! * **Units.** A check runs as `env BORG_CHECK_BASE=<base> BORG_CHECK_HEAD=<head>
//!   [BORG_CHECK_PR=<n>] <argv...>` at the head's tree. The variables ride in
//!   the unit's argv, so they are part of its key and reach a drone of any
//!   version. A result is therefore reused only for the same head and base.
//! * **Verdict.** `pass` needs every selected required check to pass. A
//!   required check that failed, could not run to completion or was blocked
//!   by a failed need makes it `fail`. Anything else is `pending`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::classes::Class;
use crate::units::{SubmitUnit, UnitState};

pub mod cli;
pub mod git;

/// Where a repository declares its checks.
pub const CHECKS_FILE: &str = "config/borg/pr-checks.toml";
/// Most checks one file may declare.
pub const MAX_CHECKS: usize = 200;
/// Longest glob in `paths`.
const MAX_GLOB: usize = 200;
/// Most `*` in one glob; bounds the matcher's work.
const MAX_GLOB_STARS: usize = 8;
/// Arguments `unit_for` puts before a check's own: `env` and three variables.
const ENV_ARGS: usize = 4;

fn yes() -> bool {
    true
}

/// One declared check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub id: String,
    pub argv: Vec<String>,
    pub class: Class,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub needs: Vec<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default = "yes")]
    pub required: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    #[serde(default)]
    check: Vec<Check>,
}

/// Why a check file cannot be used: every problem found, one per entry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}", .0.join("; "))]
pub struct Invalid(pub Vec<String>);

/// A validated check file. Checks keep their file order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckFile {
    checks: Vec<Check>,
}

fn valid_id(id: &str) -> bool {
    let mut bytes = id.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && id.len() <= 64
        && bytes.all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
        })
}

fn glob_problem(glob: &str) -> Option<&'static str> {
    if glob.is_empty() {
        Some("is empty")
    } else if glob.len() > MAX_GLOB {
        Some("is longer than 200 bytes")
    } else if glob.starts_with('/') {
        Some("starts with / (paths are relative to the repository root)")
    } else if glob.chars().any(char::is_control) {
        Some("holds a control character")
    } else if glob.bytes().filter(|b| *b == b'*').count() > MAX_GLOB_STARS {
        Some("has more than 8 `*`")
    } else {
        None
    }
}

impl CheckFile {
    /// Read and validate `text`. Every problem is reported, not only the
    /// first.
    pub fn parse(text: &str) -> Result<Self, Invalid> {
        let raw: RawFile = toml::from_str(text).map_err(|e| {
            let shown = e
                .to_string()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            Invalid(vec![format!("not a valid check list: {shown}")])
        })?;
        let mut problems = Vec::new();
        if raw.check.is_empty() {
            problems.push("declares no [[check]]".to_owned());
        }
        if raw.check.len() > MAX_CHECKS {
            problems.push(format!("declares more than {MAX_CHECKS} checks"));
        }
        let mut ids = BTreeSet::new();
        for c in &raw.check {
            if !valid_id(&c.id) {
                problems.push(format!(
                    "check id {:?} must be 1 to 64 of a-z, 0-9, `-`, `_`, `.` and start with a letter or digit",
                    c.id
                ));
            }
            if !ids.insert(c.id.as_str()) {
                problems.push(format!("check id {:?} is declared twice", c.id));
            }
        }
        for c in &raw.check {
            let id = &c.id;
            let argv_ok = !c.argv.is_empty()
                && c.argv.len() <= 64 - ENV_ARGS
                && c.argv.iter().all(|a| a.len() <= 4096 && !a.contains('\0'));
            if !argv_ok {
                problems.push(format!(
                    "check {id:?}: argv must have 1 to {} arguments of at most 4096 bytes",
                    64 - ENV_ARGS
                ));
            }
            // `env` would read a leading NAME=value as a variable.
            if c.argv
                .first()
                .is_some_and(|a| a.is_empty() || a.contains('=') || a.starts_with('-'))
            {
                problems.push(format!(
                    "check {id:?}: argv[0] must name a program (not empty, no `=`, no leading `-`)"
                ));
            }
            if c.timeout_secs == Some(0) {
                problems.push(format!("check {id:?}: timeout_secs must be at least 1"));
            }
            for glob in &c.paths {
                if let Some(why) = glob_problem(glob) {
                    problems.push(format!("check {id:?}: path {glob:?} {why}"));
                }
            }
            let mut seen = BTreeSet::new();
            for need in &c.needs {
                if need == id {
                    problems.push(format!("check {id:?} needs itself"));
                } else if !ids.contains(need.as_str()) {
                    problems.push(format!(
                        "check {id:?} needs {need:?}, which is not declared"
                    ));
                }
                if !seen.insert(need.as_str()) {
                    problems.push(format!("check {id:?} lists need {need:?} twice"));
                }
            }
        }
        // A cycle: peel off checks whose needs are all peeled; what stays
        // waits on itself.
        if problems.is_empty() {
            let mut done: BTreeSet<&str> = BTreeSet::new();
            loop {
                let before = done.len();
                for c in &raw.check {
                    if c.needs.iter().all(|n| done.contains(n.as_str())) {
                        done.insert(c.id.as_str());
                    }
                }
                if done.len() == before {
                    break;
                }
            }
            let stuck: Vec<&str> = raw
                .check
                .iter()
                .map(|c| c.id.as_str())
                .filter(|id| !done.contains(id))
                .collect();
            if !stuck.is_empty() {
                problems.push(format!("needs form a cycle among: {}", stuck.join(", ")));
            }
        }
        if problems.is_empty() {
            Ok(Self { checks: raw.check })
        } else {
            Err(Invalid(problems))
        }
    }

    /// The checks in file order.
    pub fn checks(&self) -> &[Check] {
        &self.checks
    }

    pub fn check(&self, id: &str) -> Option<&Check> {
        self.checks.iter().find(|c| c.id == id)
    }

    /// The ids a change to `changed` selects, with everything they need.
    /// `None` (the changed paths are not known) selects every check.
    pub fn selected(&self, changed: Option<&[String]>) -> BTreeSet<String> {
        let Some(changed) = changed else {
            return self.checks.iter().map(|c| c.id.clone()).collect();
        };
        let mut out: BTreeSet<String> = self
            .checks
            .iter()
            .filter(|c| {
                c.paths.is_empty()
                    || c.paths
                        .iter()
                        .any(|glob| changed.iter().any(|path| glob_match(glob, path)))
            })
            .map(|c| c.id.clone())
            .collect();
        loop {
            let more: Vec<String> = self
                .checks
                .iter()
                .filter(|c| out.contains(&c.id))
                .flat_map(|c| c.needs.iter())
                .filter(|n| !out.contains(*n))
                .cloned()
                .collect();
            if more.is_empty() {
                return out;
            }
            out.extend(more);
        }
    }
}

/// Whether `path` (relative, `/`-separated) matches `glob`. `*` and `?` stay
/// inside one component, `**` crosses components (`**/` also matches no
/// component at all), and a glob ending in `/` matches everything below it.
pub fn glob_match(glob: &str, path: &str) -> bool {
    if glob.ends_with('/') {
        return glob_at(format!("{glob}**").as_bytes(), path.as_bytes());
    }
    glob_at(glob.as_bytes(), path.as_bytes())
}

fn glob_at(glob: &[u8], path: &[u8]) -> bool {
    match glob.split_first() {
        None => path.is_empty(),
        Some((b'*', rest)) if rest.first() == Some(&b'*') => {
            let rest = &rest[1..];
            match rest.split_first() {
                Some((b'/', after)) => {
                    glob_at(after, path)
                        || (0..path.len())
                            .any(|i| path[i] == b'/' && glob_at(after, &path[i + 1..]))
                }
                _ => (0..=path.len()).any(|i| glob_at(rest, &path[i..])),
            }
        }
        Some((b'*', rest)) => {
            let mut i = 0;
            loop {
                if glob_at(rest, &path[i..]) {
                    return true;
                }
                if i >= path.len() || path[i] == b'/' {
                    return false;
                }
                i += 1;
            }
        }
        Some((b'?', rest)) => path
            .split_first()
            .is_some_and(|(c, tail)| *c != b'/' && glob_at(rest, tail)),
        Some((c, rest)) => path
            .split_first()
            .is_some_and(|(p, tail)| p == c && glob_at(rest, tail)),
    }
}

/// Where one check of one head stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckState {
    /// The change does not select it; it does not run.
    Skipped,
    /// Selected, not submitted yet: something it needs has not passed.
    Waiting,
    /// Its unit is queued or placed.
    Queued,
    Running,
    /// The command exited 0.
    Passed,
    /// The command exited nonzero.
    Failed,
    /// No verdict of the command's: the unit could not be submitted, timed
    /// out, lost its drone too often or was cancelled.
    Errored,
    /// Something it needs did not pass, so it never ran.
    Blocked,
    /// A newer head replaced this one before it finished.
    Superseded,
}

impl CheckState {
    pub const ALL: [Self; 9] = [
        Self::Skipped,
        Self::Waiting,
        Self::Queued,
        Self::Running,
        Self::Passed,
        Self::Failed,
        Self::Errored,
        Self::Blocked,
        Self::Superseded,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skipped => "skipped",
            Self::Waiting => "waiting",
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Errored => "errored",
            Self::Blocked => "blocked",
            Self::Superseded => "superseded",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|v| v.as_str() == s)
    }

    /// Nothing further will happen to it.
    pub fn is_final(self) -> bool {
        !matches!(self, Self::Waiting | Self::Queued | Self::Running)
    }
}

/// The state a check has while its unit is in `state`.
pub fn state_of_unit(state: UnitState, exit_code: Option<i32>) -> CheckState {
    match (state, exit_code) {
        (UnitState::Queued | UnitState::Leased, _) => CheckState::Queued,
        (UnitState::Running, _) => CheckState::Running,
        (UnitState::Done, Some(0)) => CheckState::Passed,
        (UnitState::Done, Some(_)) => CheckState::Failed,
        (UnitState::Done, None) | (UnitState::Failed, _) => CheckState::Errored,
    }
}

/// What to do next for a head, given each selected check's state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Step {
    /// Waiting checks whose needs have all passed: submit them now.
    pub submit: Vec<String>,
    /// Waiting checks that can no longer run, each with the reason.
    pub block: Vec<(String, String)>,
}

/// The next step. A check without a state counts as [`CheckState::Skipped`].
/// Blocking cascades: a check that needs a blocked check is blocked in the
/// same step.
pub fn step(file: &CheckFile, states: &BTreeMap<String, CheckState>) -> Step {
    let mut states = states.clone();
    let mut out = Step::default();
    loop {
        let mut changed = false;
        for c in file.checks() {
            if states.get(&c.id) != Some(&CheckState::Waiting) {
                continue;
            }
            let lost = c.needs.iter().find_map(|n| {
                let s = states.get(n).copied().unwrap_or(CheckState::Skipped);
                (s.is_final() && s != CheckState::Passed).then_some((n, s))
            });
            if let Some((need, state)) = lost {
                let why = format!("needs {need}, which is {}", state.as_str());
                states.insert(c.id.clone(), CheckState::Blocked);
                out.block.push((c.id.clone(), why));
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    for c in file.checks() {
        if states.get(&c.id) == Some(&CheckState::Waiting)
            && c.needs
                .iter()
                .all(|n| states.get(n) == Some(&CheckState::Passed))
        {
            out.submit.push(c.id.clone());
        }
    }
    out
}

/// A head's overall result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pending,
    Pass,
    Fail,
}

impl Verdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Pass => "pass",
            Self::Fail => "fail",
        }
    }
}

/// The verdict over the required checks; see the module docs. A superseded
/// check never passes: its head stays `pending` unless something failed.
pub fn verdict(file: &CheckFile, states: &BTreeMap<String, CheckState>) -> Verdict {
    let mut pending = false;
    for c in file.checks().iter().filter(|c| c.required) {
        match states.get(&c.id).copied().unwrap_or(CheckState::Skipped) {
            CheckState::Failed | CheckState::Errored | CheckState::Blocked => {
                return Verdict::Fail;
            }
            CheckState::Waiting
            | CheckState::Queued
            | CheckState::Running
            | CheckState::Superseded => pending = true,
            CheckState::Skipped | CheckState::Passed => {}
        }
    }
    if pending {
        Verdict::Pending
    } else {
        Verdict::Pass
    }
}

/// The commit whose checks run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    /// `owner/name`.
    pub repo: String,
    /// The head commit.
    pub head: String,
    /// The head commit's tree: what a unit checks out.
    pub tree: String,
    /// The merge base with the target branch.
    pub base: String,
    pub pr: Option<u64>,
    /// The Rust toolchain the tree names, so its units go to a drone that
    /// has it.
    pub rust_toolchain: Option<String>,
}

/// The work unit that runs `check` for `head` on `platform`.
pub fn unit_for(head: &Head, check: &Check, platform: &str) -> SubmitUnit {
    let mut argv = vec![
        "env".to_owned(),
        format!("BORG_CHECK_BASE={}", head.base),
        format!("BORG_CHECK_HEAD={}", head.head),
    ];
    if let Some(pr) = head.pr {
        argv.push(format!("BORG_CHECK_PR={pr}"));
    }
    argv.extend(check.argv.iter().cloned());
    // Built from its wire form, so a field the unit API gains with a default
    // needs no change here.
    serde_json::from_value(serde_json::json!({
        "repo": head.repo,
        "tree_sha": head.tree,
        "argv": argv,
        "platform": platform,
        "class": check.class,
        "timeout_secs": check.timeout_secs,
        "rust_toolchain": head.rust_toolchain,
    }))
    .expect("a planned check is a well-formed unit submission")
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = r#"
[[check]]
id = "fmt"
argv = ["cargo", "fmt", "--check"]
class = "light"
paths = ["rust/**"]
timeout_secs = 600

[[check]]
id = "plan"
argv = ["scripts/ci/plan"]
class = "light"

[[check]]
id = "clippy"
argv = ["cargo", "clippy"]
class = "heavy"
paths = ["rust/**", "Cargo.lock"]
needs = ["fmt"]

[[check]]
id = "ui-lint"
argv = ["npm", "run", "lint"]
class = "medium"
paths = ["apps/ui/"]
required = false
"#;

    fn file() -> CheckFile {
        CheckFile::parse(FILE).unwrap()
    }

    fn paths(list: &[&str]) -> Vec<String> {
        list.iter().map(|p| (*p).to_owned()).collect()
    }

    fn ids(set: &BTreeSet<String>) -> Vec<&str> {
        set.iter().map(String::as_str).collect()
    }

    #[test]
    fn a_valid_file_keeps_order_and_defaults() {
        let f = file();
        let listed: Vec<&str> = f.checks().iter().map(|c| c.id.as_str()).collect();
        assert_eq!(listed, ["fmt", "plan", "clippy", "ui-lint"]);
        let fmt = f.check("fmt").unwrap();
        assert_eq!(
            (fmt.class, fmt.timeout_secs, fmt.required),
            (Class::Light, Some(600), true)
        );
        let plan = f.check("plan").unwrap();
        assert!(plan.paths.is_empty() && plan.needs.is_empty());
        assert_eq!((plan.timeout_secs, plan.required), (None, true));
        assert!(!f.check("ui-lint").unwrap().required);
    }

    #[test]
    fn a_file_that_does_not_parse_or_validate_is_refused_with_every_problem() {
        for (text, expect) in [
            ("[[check]\nid = 1", "not a valid check list"),
            ("", "declares no [[check]]"),
            ("# only a comment\n", "declares no [[check]]"),
            // An unknown key is not silently dropped (`require` for `required`).
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\nrequire=false\n",
                "not a valid check list",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"huge\"\n",
                "not a valid check list",
            ),
            (
                "[[check]]\nid=\"a\"\nclass=\"light\"\n",
                "not a valid check list",
            ),
            (
                "[[check]]\nid=\"A b\"\nargv=[\"true\"]\nclass=\"light\"\n",
                "check id",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[]\nclass=\"light\"\n",
                "argv must have",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"X=1\", \"true\"]\nclass=\"light\"\n",
                "argv[0] must name a program",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\ntimeout_secs=0\n",
                "timeout_secs",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\npaths=[\"/abs\"]\n",
                "starts with /",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"b\"]\n",
                "which is not declared",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"a\"]\n",
                "needs itself",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\n[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\n",
                "declared twice",
            ),
            (
                "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"b\"]\n[[check]]\nid=\"b\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"a\"]\n",
                "cycle among: a, b",
            ),
        ] {
            let err = CheckFile::parse(text).unwrap_err();
            assert!(err.to_string().contains(expect), "{text:?}: {err}");
        }
        // Every problem, not the first only.
        let two =
            CheckFile::parse("[[check]]\nid=\"a\"\nargv=[]\nclass=\"light\"\nneeds=[\"zz\"]\n")
                .unwrap_err();
        assert_eq!(two.0.len(), 2, "{two}");
    }

    #[test]
    fn globs_keep_stars_inside_a_component_unless_doubled() {
        for (glob, path, want) in [
            ("rust/**", "rust/a/b.rs", true),
            ("rust/**", "rust", false),
            ("rust/**", "rusty/a.rs", false),
            ("rust/", "rust/a/b.rs", true),
            ("rust/", "rust", false),
            ("*.md", "README.md", true),
            ("*.md", "docs/a.md", false),
            ("**/*.md", "docs/a.md", true),
            ("**/*.md", "README.md", true),
            ("**/*.md", "docs/a.mdx", false),
            ("docs/*/a.md", "docs/x/a.md", true),
            ("docs/*/a.md", "docs/x/y/a.md", false),
            ("docs/**/a.md", "docs/x/y/a.md", true),
            ("docs/**/a.md", "docs/a.md", true),
            ("Cargo.lock", "Cargo.lock", true),
            ("Cargo.lock", "rust/Cargo.lock", false),
            ("a?c", "abc", true),
            ("a?c", "a/c", false),
            ("**", "anything/at/all", true),
            ("rust/**/tests/*.rs", "rust/tools/borg/tests/units.rs", true),
        ] {
            assert_eq!(glob_match(glob, path), want, "{glob} vs {path}");
        }
    }

    #[test]
    fn selection_follows_paths_and_pulls_in_needs() {
        let f = file();
        // Only the always-check for a change nothing else names.
        assert_eq!(ids(&f.selected(Some(&paths(&["docs/a.md"])))), ["plan"]);
        assert_eq!(ids(&f.selected(Some(&[]))), ["plan"]);
        assert_eq!(
            ids(&f.selected(Some(&paths(&["rust/tools/borg/src/lib.rs"])))),
            ["clippy", "fmt", "plan"]
        );
        // `Cargo.lock` selects clippy only, and clippy needs fmt.
        assert_eq!(
            ids(&f.selected(Some(&paths(&["Cargo.lock"])))),
            ["clippy", "fmt", "plan"]
        );
        assert_eq!(
            ids(&f.selected(Some(&paths(&["apps/ui/src/a.ts"])))),
            ["plan", "ui-lint"]
        );
        // Unknown changes: everything.
        assert_eq!(f.selected(None).len(), 4);
    }

    fn states(list: &[(&str, CheckState)]) -> BTreeMap<String, CheckState> {
        list.iter().map(|(id, s)| ((*id).to_owned(), *s)).collect()
    }

    #[test]
    fn a_check_starts_once_its_needs_passed_and_is_blocked_when_one_did_not() {
        use CheckState::{Blocked, Errored, Failed, Passed, Queued, Running, Waiting};
        let f = file();
        let first = step(
            &f,
            &states(&[("fmt", Waiting), ("plan", Waiting), ("clippy", Waiting)]),
        );
        assert_eq!(first.submit, ["fmt", "plan"]);
        assert!(first.block.is_empty());
        for busy in [Queued, Running] {
            let s = step(
                &f,
                &states(&[("fmt", busy), ("plan", Passed), ("clippy", Waiting)]),
            );
            assert_eq!(s, Step::default());
        }
        let go = step(
            &f,
            &states(&[("fmt", Passed), ("plan", Passed), ("clippy", Waiting)]),
        );
        assert_eq!(go.submit, ["clippy"]);
        for lost in [Failed, Errored, Blocked] {
            let s = step(&f, &states(&[("fmt", lost), ("clippy", Waiting)]));
            assert!(s.submit.is_empty());
            assert_eq!(s.block.len(), 1);
            assert_eq!(s.block[0].0, "clippy");
            assert!(s.block[0].1.contains("needs fmt"), "{:?}", s.block);
        }
    }

    #[test]
    fn blocking_cascades_through_a_chain_in_one_step() {
        let f = CheckFile::parse(
            "[[check]]\nid=\"a\"\nargv=[\"true\"]\nclass=\"light\"\n[[check]]\nid=\"b\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"a\"]\n[[check]]\nid=\"c\"\nargv=[\"true\"]\nclass=\"light\"\nneeds=[\"b\"]\n",
        )
        .unwrap();
        let s = step(
            &f,
            &states(&[
                ("a", CheckState::Failed),
                ("b", CheckState::Waiting),
                ("c", CheckState::Waiting),
            ]),
        );
        let blocked: Vec<&str> = s.block.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(blocked, ["b", "c"]);
        assert!(s.submit.is_empty());
    }

    #[test]
    fn the_verdict_passes_only_when_every_required_selected_check_passed() {
        use CheckState::{
            Blocked, Errored, Failed, Passed, Queued, Running, Skipped, Superseded, Waiting,
        };
        let f = file();
        let all = |fmt, plan, clippy, ui| {
            verdict(
                &f,
                &states(&[
                    ("fmt", fmt),
                    ("plan", plan),
                    ("clippy", clippy),
                    ("ui-lint", ui),
                ]),
            )
        };
        assert_eq!(all(Passed, Passed, Passed, Skipped), Verdict::Pass);
        assert_eq!(all(Skipped, Passed, Skipped, Skipped), Verdict::Pass);
        // A check that is not required does not decide.
        assert_eq!(all(Passed, Passed, Passed, Failed), Verdict::Pass);
        assert_eq!(all(Passed, Passed, Passed, Running), Verdict::Pass);
        for busy in [Waiting, Queued, Running, Superseded] {
            assert_eq!(all(Passed, busy, Passed, Skipped), Verdict::Pending);
        }
        for lost in [Failed, Errored, Blocked] {
            assert_eq!(all(Passed, Passed, lost, Skipped), Verdict::Fail);
            // A failure decides even while others still run.
            assert_eq!(all(Running, lost, Waiting, Skipped), Verdict::Fail);
        }
        // A missing state is a skipped check, never a failure or a wait.
        assert_eq!(verdict(&f, &states(&[("plan", Passed)])), Verdict::Pass);
    }

    #[test]
    fn unit_states_map_to_check_states_and_only_exit_zero_passes() {
        assert_eq!(state_of_unit(UnitState::Queued, None), CheckState::Queued);
        assert_eq!(state_of_unit(UnitState::Leased, None), CheckState::Queued);
        assert_eq!(state_of_unit(UnitState::Running, None), CheckState::Running);
        assert_eq!(state_of_unit(UnitState::Done, Some(0)), CheckState::Passed);
        assert_eq!(state_of_unit(UnitState::Done, Some(1)), CheckState::Failed);
        assert_eq!(state_of_unit(UnitState::Done, None), CheckState::Errored);
        // A unit that failed (timed out, cancelled, lost) gave no verdict,
        // whatever exit code rides along.
        assert_eq!(
            state_of_unit(UnitState::Failed, Some(0)),
            CheckState::Errored
        );
        assert_eq!(state_of_unit(UnitState::Failed, None), CheckState::Errored);
        for s in CheckState::ALL {
            assert_eq!(CheckState::parse(s.as_str()), Some(s));
        }
        assert_eq!(CheckState::parse("green"), None);
    }

    fn head(pr: Option<u64>) -> Head {
        Head {
            repo: "example-org/app".into(),
            head: "a".repeat(40),
            tree: "b".repeat(40),
            base: "c".repeat(40),
            pr,
            rust_toolchain: Some("1.95.0".into()),
        }
    }

    #[test]
    fn a_unit_runs_the_check_at_the_head_tree_with_its_variables_in_the_key() {
        let f = file();
        let fmt = f.check("fmt").unwrap();
        let unit = unit_for(&head(Some(7)), fmt, "linux-x86_64");
        assert!(unit.validate().is_ok());
        assert_eq!(
            unit.argv,
            [
                "env".to_owned(),
                format!("BORG_CHECK_BASE={}", "c".repeat(40)),
                format!("BORG_CHECK_HEAD={}", "a".repeat(40)),
                "BORG_CHECK_PR=7".to_owned(),
                "cargo".to_owned(),
                "fmt".to_owned(),
                "--check".to_owned(),
            ]
        );
        assert_eq!(unit.tree_sha, "b".repeat(40));
        assert_eq!((unit.class, unit.timeout_secs), (Class::Light, Some(600)));
        assert_eq!(unit.rust_toolchain.as_deref(), Some("1.95.0"));
        assert_eq!(unit.scope, crate::classes::Scope::Pr);
        assert!(!unit.force && !unit.bundle && !unit.record);

        let branch = unit_for(&head(None), fmt, "linux-x86_64");
        assert!(!branch.argv.iter().any(|a| a.starts_with("BORG_CHECK_PR=")));
        // Another head, base or pull request is other work, even on one tree.
        let mut other = head(Some(7));
        other.head = "d".repeat(40);
        let mut rebased = head(Some(7));
        rebased.base = "e".repeat(40);
        for different in [other, rebased, head(Some(8)), head(None)] {
            assert_ne!(unit_for(&different, fmt, "linux-x86_64").key(), unit.key());
        }
        assert_eq!(
            unit_for(&head(Some(7)), fmt, "linux-x86_64").key(),
            unit.key()
        );
        // The longest argv a file may declare still fits a unit.
        let long = Check {
            argv: vec!["x".to_owned(); 64 - ENV_ARGS],
            ..fmt.clone()
        };
        assert!(
            unit_for(&head(Some(7)), &long, "linux-x86_64")
                .validate()
                .is_ok()
        );
    }
}
