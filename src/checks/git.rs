//! Reading a head's checks from a git repository.
//!
//! [`plan`] resolves the head commit, its tree and its merge base with the
//! target branch, reads the check file at the head and selects the checks the
//! change needs. It reads only commits, trees and the few files it names, so
//! it works in a bare repository fetched without blobs.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::{CHECKS_FILE, CheckFile, Head};

/// A local repository and the git binary that reads it.
#[derive(Debug, Clone)]
pub struct GitRepo {
    git: String,
    dir: PathBuf,
}

impl GitRepo {
    pub fn new(dir: &Path) -> Self {
        Self {
            git: "git".to_owned(),
            dir: dir.to_path_buf(),
        }
    }

    /// Use this git binary instead of `git` from `PATH`.
    #[must_use]
    pub fn with_git(mut self, git: &str) -> Self {
        self.git = git.to_owned();
        self
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Run git here. `Err` carries the command and its standard error.
    pub fn run(&self, args: &[&str]) -> Result<String, String> {
        #[allow(
            clippy::disallowed_methods,
            reason = "fixed read-only git subcommands in the repository the caller named; revisions are passed after validation as object ids or behind --verify"
        )]
        let out = Command::new(&self.git)
            .args(args)
            .current_dir(&self.dir)
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .map_err(|e| format!("{}: {e}", self.git))?;
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
        } else {
            Err(format!(
                "git {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    }

    /// The commit `rev` names.
    pub fn commit(&self, rev: &str) -> Result<String, String> {
        if rev.starts_with('-') {
            return Err(format!("not a revision: {rev:?}"));
        }
        self.run(&[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{rev}^{{commit}}"),
        ])
        .map_err(|e| format!("no commit {rev:?} ({e})"))
    }

    /// The tree of `commit`.
    pub fn tree(&self, commit: &str) -> Result<String, String> {
        self.run(&["rev-parse", "--verify", &format!("{commit}^{{tree}}")])
    }

    pub fn merge_base(&self, a: &str, b: &str) -> Result<String, String> {
        self.run(&["merge-base", a, b])
    }

    /// Paths that differ between two commits. A rename lists both names.
    pub fn changed(&self, base: &str, head: &str) -> Result<Vec<String>, String> {
        let out = self.run(&["diff", "--name-only", "--no-renames", "-z", base, head])?;
        Ok(out
            .split('\0')
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .collect())
    }

    /// The text of `path` at `commit`; `None` when the commit has no such
    /// file.
    pub fn file(&self, commit: &str, path: &str) -> Result<Option<String>, String> {
        let listed = self.run(&["ls-tree", "--name-only", commit, "--", path])?;
        if listed.is_empty() {
            return Ok(None);
        }
        self.run(&["show", &format!("{commit}:{path}")]).map(Some)
    }
}

/// What a head's check file says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The head has no check file: nothing is declared, nothing runs.
    NoFile,
    /// The file cannot be used. This is a failure of the head.
    Invalid(Vec<String>),
    Checks {
        file: CheckFile,
        /// Ids the change selects.
        selected: BTreeSet<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub head: Head,
    pub outcome: Outcome,
}

/// Plan the checks of `head_rev` against `base_rev` (the target branch; its
/// merge base with the head is the base the checks see). `Err` means the
/// repository could not be read, which says nothing about the head.
pub fn plan(
    repo: &GitRepo,
    name: &str,
    head_rev: &str,
    base_rev: &str,
    pr: Option<u64>,
) -> Result<Planned, String> {
    let head = repo.commit(head_rev)?;
    let target = repo.commit(base_rev)?;
    let base = repo
        .merge_base(&target, &head)
        .map_err(|e| format!("no merge base of {base_rev} and {head_rev} ({e})"))?;
    let tree = repo.tree(&head)?;
    let mut rust_toolchain = None;
    for path in [
        "rust-toolchain.toml",
        "rust/rust-toolchain.toml",
        "rust-toolchain",
    ] {
        if let Some(text) = repo.file(&head, path)? {
            rust_toolchain = crate::run::parse_toolchain_channel(&text);
            break;
        }
    }
    let text = repo.file(&head, CHECKS_FILE)?;
    let head = Head {
        repo: name.to_owned(),
        head,
        tree,
        base,
        pr,
        rust_toolchain,
    };
    let outcome = match text {
        None => Outcome::NoFile,
        Some(text) => match CheckFile::parse(&text) {
            Err(invalid) => Outcome::Invalid(invalid.0),
            Ok(file) => {
                // An unreadable diff selects everything rather than nothing.
                let changed = repo.changed(&head.base, &head.head).ok();
                let selected = file.selected(changed.as_deref());
                Outcome::Checks { file, selected }
            }
        },
    };
    Ok(Planned { head, outcome })
}
