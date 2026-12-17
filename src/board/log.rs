//! What a finished command's log says failed and passed: libtest and nextest
//! result lines, and rustc and clippy errors. Only names and the compiler's
//! one-line message are kept, never a panic message or program output.

use super::{MAX_ITEM, clean};

/// Most failures kept from one log. A broken environment fails everything,
/// and the first lines say so as well as the rest.
pub const MAX_FAILURES: usize = 40;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Findings {
    /// `name (binary)` of a test, or `message (file)` of a compiler error.
    pub failed_tests: Vec<String>,
    pub errors: Vec<String>,
    pub passed_tests: Vec<String>,
    /// The crates cargo could not compile.
    pub uncompiled: Vec<String>,
}

impl Findings {
    pub fn failures(&self) -> impl Iterator<Item = &String> {
        self.errors
            .iter()
            .chain(&self.failed_tests)
            .take(MAX_FAILURES)
    }
}

/// A line without its terminal color sequences.
fn plain(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            if chars.next() == Some('[') {
                for c in chars.by_ref() {
                    if ('@'..='~').contains(&c) {
                        break;
                    }
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn clip(text: &str) -> String {
    clean(text).chars().take(MAX_ITEM).collect()
}

/// `target/debug/deps/connectors_core-0a1b2c3d` names the binary
/// `connectors_core`.
fn binary(running: &str) -> Option<String> {
    let file = running
        .rsplit_once('(')?
        .1
        .trim_end_matches(')')
        .rsplit('/')
        .next()?;
    let (stem, hash) = file.rsplit_once('-')?;
    hash.bytes()
        .all(|b| b.is_ascii_hexdigit())
        .then(|| stem.replace('-', "_"))
}

/// nextest: `FAIL [   0.012s] (12/30) crate::binary module::test`.
fn nextest(line: &str) -> Option<(bool, String)> {
    let (verdict, rest) = line.trim_start().split_once(' ')?;
    let passed = match verdict {
        "PASS" => true,
        "FAIL" | "SIGABRT" | "SIGSEGV" | "SIGKILL" | "TIMEOUT" => false,
        _ => return None,
    };
    let rest = rest.trim_start().strip_prefix('[')?.split_once(']')?.1;
    let mut words = rest.split_whitespace().skip_while(|w| w.starts_with('('));
    // `(12/30)` can be padded into two words: `( 2/30)`.
    let mut id = words.next()?;
    if id.ends_with(')') {
        id = words.next()?;
    }
    let name = words.next()?;
    let binary = id.rsplit("::").next().unwrap_or(id).replace('-', "_");
    Some((passed, format!("{name} ({binary})")))
}

pub fn read(log: &str) -> Findings {
    let mut found = Findings::default();
    let mut current: Option<String> = None;
    let mut pending: Option<String> = None;
    let add = |list: &mut Vec<String>, item: String| {
        if !list.contains(&item) && !super::looks_secret(&item) {
            list.push(item);
        }
    };
    for raw in log.lines() {
        let line = plain(raw);
        let line = line.trim_end();
        let word = line.trim_start();
        if let Some(message) = pending.take()
            && let Some(at) = word.strip_prefix("--> ")
        {
            let file = at.split(':').next().unwrap_or(at);
            if found.errors.len() < MAX_FAILURES {
                add(&mut found.errors, clip(&format!("{message} ({file})")));
            }
            continue;
        }
        if word.starts_with("Running ") {
            current = binary(word);
        } else if word.starts_with("Doc-tests ") {
            current = Some("doc".to_owned());
        } else if let Some(rest) = line.strip_prefix("test ")
            && let Some((name, verdict)) = rest.rsplit_once(" ... ")
        {
            let name = name.trim_end_matches(" - should panic");
            let what = clip(&match &current {
                Some(binary) => format!("{name} ({binary})"),
                None => name.to_owned(),
            });
            if verdict == "FAILED" {
                if found.failed_tests.len() < MAX_FAILURES {
                    add(&mut found.failed_tests, what);
                }
            } else if verdict == "ok" {
                found.passed_tests.push(what);
            }
        } else if let Some((passed, what)) = nextest(line) {
            let what = clip(&what);
            if passed {
                found.passed_tests.push(what);
            } else if found.failed_tests.len() < MAX_FAILURES {
                add(&mut found.failed_tests, what);
            }
        } else if let Some(rest) = line.strip_prefix("error: could not compile `") {
            if let Some((name, _)) = rest.split_once('`') {
                add(&mut found.uncompiled, name.to_owned());
            }
        } else if line.starts_with("error: ") || line.starts_with("error[") {
            pending = Some(line.to_owned());
        }
    }
    // A retried test that passed in the end did not fail.
    let passed: std::collections::HashSet<&String> = found.passed_tests.iter().collect();
    found.failed_tests.retain(|t| !passed.contains(t));
    found
}

/// The words after `cargo` in a unit's command, or the whole command. Units
/// sent by `borg cargo` wrap cargo in `env` and `sh`.
pub fn cargo_words(argv: &[String]) -> &[String] {
    argv.iter()
        .position(|w| w == "cargo" || w.ends_with("/cargo"))
        .map_or(argv, |i| &argv[i + 1..])
}

/// One short line for a command: without cargo's `--config` options, which
/// say how it runs and not what.
pub fn shown_command(argv: &[String]) -> String {
    let words = cargo_words(argv);
    let mut out = String::new();
    if words.len() != argv.len() {
        out.push_str("cargo");
    }
    let mut skip = false;
    for word in words {
        if std::mem::take(&mut skip) {
            continue;
        }
        if word == "--config" {
            skip = true;
            continue;
        }
        if word.starts_with("--config=") || word == "--locked" {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    let out = clean(&out);
    if out.chars().count() > 140 {
        format!("{}...", out.chars().take(137).collect::<String>())
    } else {
        out
    }
}

/// Whether `passed`, a command that exited 0, checked at least what `failed`
/// did for `uncompiled`: the same words, or the same subcommand over every
/// target of each of those crates.
pub fn covers(passed: &[String], failed: &[String], uncompiled: &[String]) -> bool {
    let (p, f) = (cargo_words(passed), cargo_words(failed));
    if p == f {
        return true;
    }
    let (pi, fi) = (crate::cargo_shim::parse(p), crate::cargo_shim::parse(f));
    let sub = |i: &crate::cargo_shim::Invocation| i.subcommand.as_ref().map(|(_, s)| s.clone());
    // A feature set the other command did not name may be what broke it.
    let features = |words: &[String]| {
        words
            .iter()
            .any(|w| w.starts_with("--features") || w == "-F" || w == "--all-features")
    };
    !uncompiled.is_empty()
        && sub(&pi).is_some()
        && sub(&pi) == sub(&fi)
        && !features(f)
        && p.iter().any(|w| w == "--all-targets")
        && uncompiled
            .iter()
            .all(|c| pi.packages.iter().any(|q| super::same_crate(q, c)))
}
