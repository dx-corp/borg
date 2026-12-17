//! `borg board`: short, expiring notes that let agents working in one
//! repository divide work and stop repeating each other.
//!
//! The board is advice. It holds no lock, queue or gate: no post makes
//! another client wait, a post ends on its own at its expiry, and every
//! caller carries on when the queen does not answer.
//!
//! Most of what it shows nobody has to write. The queen already sees which
//! commands run for which tree and reads each finished unit's log, so it
//! knows what is being tested, what failed on the default branch, and which
//! failures several trees share ([`log`], [`store`]). Agents add the rest as
//! typed posts.
//!
//! A post is text from another agent, and may repeat text from outside. It is
//! data: bounded, stripped of control and invisible characters on the way in
//! and again on the way out, shown in quotes, and attributed to the client
//! whose token sent it. `lane` is the sender's own label and is shown as one.

use serde::{Deserialize, Serialize};

pub mod api;
pub mod cli;
pub mod log;
pub mod render;
pub mod store;

/// Longest free text of a post, in characters.
pub const MAX_TEXT: usize = 280;
/// Longest path, test name or error line, in characters.
pub const MAX_ITEM: usize = 200;
/// Most paths, crates, tests or pull requests in one post.
pub const MAX_ITEMS: usize = 12;
/// Longest a post may live.
pub const MAX_HOURS: u32 = 72;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Someone is changing these paths or crates.
    Working,
    /// Someone is testing or landing these pull requests at these commits.
    Verifying,
    /// A test or error that fails on the default branch, with its cause or
    /// the pull request that fixes it when known.
    Broken,
    /// The author would share a test run of these crates.
    Combine,
    /// A fact about a machine or a tool.
    Note,
    /// Work the author has put down and someone may take.
    Handoff,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Verifying => "verifying",
            Self::Broken => "broken",
            Self::Combine => "combine",
            Self::Note => "note",
            Self::Handoff => "handoff",
        }
    }

    /// How long a post lives when its author does not say.
    pub fn default_hours(self) -> u32 {
        match self {
            Self::Verifying | Self::Combine => 2,
            Self::Working => 4,
            Self::Broken | Self::Note | Self::Handoff => 24,
        }
    }
}

/// A pull request and the commit a post is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrRef {
    pub number: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Passed,
    Failed,
}

/// What a client posts. Several pull requests in one post are one group, for
/// example the members of a combined test run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewPost {
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prs: Vec<PrRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crates: Vec<String>,
    /// Exact test names or error lines.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_pr: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Outcome>,
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hours: Option<u32>,
}

impl NewPost {
    pub fn new(kind: Kind, text: impl Into<String>) -> Self {
        Self {
            kind,
            lane: None,
            prs: Vec::new(),
            paths: Vec::new(),
            crates: Vec::new(),
            tests: Vec::new(),
            fix_pr: None,
            result: None,
            text: text.into(),
            hours: None,
        }
    }

    /// The post as it is stored: every string cleaned, or why it is refused.
    pub fn checked(mut self) -> Result<Self, String> {
        self.text = clean(&self.text);
        if self.text.chars().count() > MAX_TEXT {
            return Err(format!("text must be at most {MAX_TEXT} characters"));
        }
        if self.hours.is_some_and(|h| h == 0 || h > MAX_HOURS) {
            return Err(format!("hours must be 1 to {MAX_HOURS}"));
        }
        if let Some(lane) = &self.lane
            && !valid_lane(lane)
        {
            return Err("lane must be 1 to 64 letters, digits, '.', '_', '/' or '-'".into());
        }
        if [
            self.prs.len(),
            self.paths.len(),
            self.crates.len(),
            self.tests.len(),
        ]
        .iter()
        .any(|n| *n > MAX_ITEMS)
        {
            return Err(format!(
                "a post names at most {MAX_ITEMS} pull requests, paths, crates or tests each"
            ));
        }
        for pr in &mut self.prs {
            if let Some(sha) = &mut pr.sha {
                sha.make_ascii_lowercase();
                if !valid_sha(sha) {
                    return Err("a commit is 7 to 40 hex digits".into());
                }
            }
        }
        for path in &mut self.paths {
            *path = clean(path).trim_matches('/').to_owned();
            if path.is_empty() || path.split('/').any(|part| part == "..") {
                return Err("a path is relative to the repository root".into());
            }
        }
        if self.crates.iter().any(|name| !valid_crate(name)) {
            return Err("a crate name has only letters, digits, '_' and '-'".into());
        }
        for test in &mut self.tests {
            *test = clean(test);
            if test.is_empty() {
                return Err("a test name is empty".into());
            }
        }
        if self
            .paths
            .iter()
            .chain(&self.tests)
            .any(|item| item.chars().count() > MAX_ITEM)
        {
            return Err(format!(
                "a path or test name must be at most {MAX_ITEM} characters"
            ));
        }
        if std::iter::once(&self.text)
            .chain(&self.paths)
            .chain(&self.tests)
            .any(|text| looks_secret(text))
        {
            return Err("this looks like it holds a credential; the board is readable by every client, so it was not stored".into());
        }
        if self.text.is_empty() && self.names_nothing() {
            return Err("say something, or name a pull request, path, crate or test".into());
        }
        if self.kind == Kind::Broken && self.tests.is_empty() {
            return Err("a broken post names the exact test or error (--test)".into());
        }
        Ok(self)
    }

    /// No pull request, path, crate or test: it is about everything.
    pub fn names_nothing(&self) -> bool {
        self.prs.is_empty()
            && self.paths.is_empty()
            && self.crates.is_empty()
            && self.tests.is_empty()
    }

    /// Whether `other` says the same thing about the same subject, so posting
    /// it again replaces this one instead of adding a line.
    fn same_subject(&self, other: &Self) -> bool {
        let numbers = |p: &Self| p.prs.iter().map(|pr| pr.number).collect::<Vec<_>>();
        self.kind == other.kind
            && self.lane == other.lane
            && numbers(self) == numbers(other)
            && self.paths == other.paths
            && self.crates == other.crates
            && self.tests == other.tests
            && (!self.names_nothing() || self.text == other.text)
    }
}

/// A stored post. `author` is the client whose token posted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Post {
    pub id: String,
    pub author: String,
    pub created_at: i64,
    pub expires_at: i64,
    #[serde(flatten)]
    pub body: NewPost,
}

/// What a reader is about to do; every field is optional.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct About {
    pub prs: Vec<u64>,
    pub sha: Option<String>,
    pub tree: Option<String>,
    pub paths: Vec<String>,
    pub crates: Vec<String>,
    pub tests: Vec<String>,
    /// A finished unit: its failures are looked up.
    pub unit: Option<String>,
    /// Everything current, whatever it is about.
    pub all: bool,
}

/// One command the fleet runs or ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub unit_id: String,
    pub client: String,
    pub lanes: Vec<String>,
    pub commit: Option<String>,
    pub command: String,
    /// `queued`, `running`, `passed` or `failed`.
    pub state: String,
    pub since: i64,
    /// For exactly the commit or tree asked about; otherwise it only builds
    /// the same crates.
    pub same_commit: bool,
}

/// A failure the queen read from unit logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Known {
    pub what: String,
    /// The default-branch commit it last failed on, when it fails there.
    pub main: Option<MainFailure>,
    /// Other trees it failed on in the last day, and the lanes that ran them.
    pub other_trees: u32,
    pub lanes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainFailure {
    pub commit: Option<String>,
    pub first_at: i64,
    pub last_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Answer {
    pub now: i64,
    pub known: Vec<Known>,
    pub runs: Vec<Run>,
    pub posts: Vec<Post>,
    /// Matches left out to keep the answer short.
    pub more: u32,
}

/// `text` on one line, without control characters or characters that do not
/// show (direction overrides, zero-width and tag characters), trimmed.
pub fn clean(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let invisible = matches!(
            u32::from(c),
            0xAD | 0x61C | 0x180E | 0x200B..=0x200F | 0x2028..=0x202E
                | 0x2060..=0x206F | 0xFE00..=0xFE0F | 0xFEFF | 0xFFF9..=0xFFFB
                | 0xE0000..=0xE0FFF
        );
        if c.is_whitespace() {
            if !out.ends_with(' ') {
                out.push(' ');
            }
        } else if !c.is_control() && !invisible {
            out.push(c);
        }
    }
    out.trim().to_owned()
}

/// A long unbroken word that mixes digits and capitals, as issued tokens do,
/// or a private key's header. Object ids, test names and paths do not match.
/// It catches a paste, not someone who means to leak.
fn looks_secret(text: &str) -> bool {
    text.contains("PRIVATE KEY")
        || text
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
            .any(|word| {
                word.len() >= 20
                    && word.bytes().filter(u8::is_ascii_digit).count() >= 3
                    && word.bytes().filter(u8::is_ascii_uppercase).count() >= 3
            })
}

pub(crate) fn valid_sha(sha: &str) -> bool {
    (7..=40).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn valid_lane(lane: &str) -> bool {
    (1..=64).contains(&lane.len())
        && lane
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
}

fn valid_crate(name: &str) -> bool {
    (1..=100).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

/// One path is the other, or holds it.
fn paths_meet(a: &str, b: &str) -> bool {
    let holds = |dir: &str, path: &str| {
        path.strip_prefix(dir)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    holds(a, b) || holds(b, a)
}

fn shas_meet(a: &str, b: &str) -> bool {
    a.len().min(b.len()) >= 7 && (a.starts_with(b) || b.starts_with(a))
}

/// Cargo spells a crate's library with `_` and its package often with `-`.
fn same_crate(a: &str, b: &str) -> bool {
    a.replace('-', "_") == b.replace('-', "_")
}

/// `named` is how a person wrote a test or error; `what` is how [`log`] did.
fn names_failure(named: &str, what: &str) -> bool {
    let test = what.split(" (").next().unwrap_or(what);
    named == what || named == test || test.ends_with(&format!("::{named}"))
}

impl Post {
    fn concerns(&self, about: &About) -> bool {
        let b = &self.body;
        about.all
            || b.names_nothing()
            || b.prs.iter().any(|pr| {
                about.prs.contains(&pr.number)
                    || matches!((&pr.sha, &about.sha), (Some(a), Some(b)) if shas_meet(a, b))
            })
            || b.paths
                .iter()
                .any(|p| about.paths.iter().any(|q| paths_meet(p, q)))
            || b.crates
                .iter()
                .any(|c| about.crates.iter().any(|d| same_crate(c, d)))
            || b.tests.iter().any(|t| {
                about
                    .tests
                    .iter()
                    .any(|u| t == u || names_failure(u, t) || names_failure(t, u))
            })
    }
}

#[cfg(test)]
mod tests;
