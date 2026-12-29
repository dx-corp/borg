//! `borg cargo`: `cargo`, with every build admitted by borg first.
//!
//! Installed as `cargo` ahead of the real one on `PATH` (the binary answers
//! to that name), it sorts each invocation three ways:
//!
//! * **Pass through**: anything that does not compile (`fmt`, `metadata`,
//!   `tree`, `--version`, help, ...) and any cargo started by a build that is
//!   already admitted. The real cargo replaces this process.
//! * **Fleet**: a compile whose only result is its verdict (`check` and
//!   `clippy` by default, `BORG_CARGO_FLEET` to change the list). It is
//!   submitted as a work unit, as `borg run --publish` would, for the tree of
//!   the tracked files as they are on disk now, uncommitted edits included.
//!   (With an untracked file that is not ignored the build stays here: the
//!   tree would not hold it, and nothing git was not given is uploaded.)
//!   Identical invocations for an identical tree run once: the
//!   others join it or reuse its receipt. The queen orders units `deploy`,
//!   `main`, `pr`; `BORG_RUN_SCOPE=main` marks a red-main fix.
//! * **Here, under a local token**: a compile whose result is in this
//!   checkout or this environment (`build`, `run`, `test`, `nextest`, `doc`
//!   and the rest), and any fleet invocation the fleet did not finish. A work
//!   unit runs in a fresh checkout on the drone, with the drone's
//!   environment and the drone's target directory, so its artifacts, its
//!   services and its standard streams are not the caller's. The command
//!   runs in place, after the drone on this host grants a token (see
//!   [`crate::drone::admission`]).
//!
//! There is no ungated path: when no drone answers on the admission socket
//! the build is refused (exit 125) with the command that starts one.
//! `BORG_CARGO_BYPASS=1` runs the real cargo anyway, for the one build that
//! repairs the drone itself, and says so on standard error.
//!
//! Every gated build gets `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=0`
//! and `CARGO_PROFILE_TEST_DEBUG=0` unless the caller exported its own value,
//! and the whole-workspace refusals of `scripts/dev/cargo-slot`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::time::Duration;

use crate::classes::{Class, Scope};
use crate::drone::admission::{self, AcquireError};
use crate::run::{RunOptions, TreeSource};
use crate::secret::Secret;

/// Exit code when borg, not cargo, could not run the build.
pub const INFRASTRUCTURE_EXIT: i32 = 125;
/// Exit code of a refused invocation, as `cargo-slot` uses.
pub const REFUSED_EXIT: i32 = 2;
/// Exit code of a build stopped at its time limit, as `timeout(1)` uses.
pub const TIMEOUT_EXIT: i32 = 124;
/// The shell's exit code for a command it cannot find.
const COMMAND_NOT_FOUND_EXIT: i32 = 127;

/// The profile every gated build gets unless the caller set its own value
/// (`docs/development.md`, "Rust builds for agents").
pub const PROFILE_ENV: [(&str, &str); 3] = [
    ("CARGO_INCREMENTAL", "0"),
    ("CARGO_PROFILE_DEV_DEBUG", "0"),
    ("CARGO_PROFILE_TEST_DEBUG", "0"),
];

/// Set for everything an admitted build starts, so a nested `cargo` (a
/// `cargo-nextest` or build script calling back in) passes straight through.
pub const HELD_ENV: &str = "BORG_CARGO_HELD";

/// Subcommands that compile. Everything else passes through.
const GATED: [&str; 15] = [
    "build", "check", "clippy", "test", "run", "nextest", "doc", "bench", "install", "rustc",
    "rustdoc", "fix", "hawk", "kani", "llvm-cov",
];
/// Environment that changes what a compile means. A work unit runs with the
/// drone's environment, so a caller that exports one of these builds here.
const VERDICT_ENV: [&str; 9] = [
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_BUILD_RUSTFLAGS",
    "RUSTDOCFLAGS",
    "CARGO_BUILD_TARGET",
    "RUSTC",
    "RUSTC_BOOTSTRAP",
    "RUSTC_WORKSPACE_WRAPPER",
    "SQLX_OFFLINE",
];
/// Subcommands the whole-workspace refusal applies to.
const WORKSPACE_REFUSED: [&str; 8] = [
    "build", "check", "test", "clippy", "doc", "bench", "nextest", "llvm-cov",
];
/// Cargo options before the subcommand that take a value.
const GLOBAL_VALUE_FLAGS: [&str; 5] = ["--color", "--config", "-Z", "-C", "--explain"];

/// Cargo's built-in one-letter aliases.
fn canonical(subcommand: &str) -> &str {
    match subcommand {
        "b" => "build",
        "c" => "check",
        "d" => "doc",
        "r" => "run",
        "t" => "test",
        other => other,
    }
}

/// The parts of a cargo command line the shim decides by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    /// Index of the subcommand in the arguments, and its canonical name.
    pub subcommand: Option<(usize, String)>,
    /// `-p` / `--package` values, before any `--`.
    pub packages: Vec<String>,
    pub manifest_path: Option<PathBuf>,
    /// `--workspace` or `--all`.
    pub workspace: bool,
    /// `--help`, `-h`, `--version` or `-V`: cargo only prints.
    pub prints_only: bool,
    /// `--message-format`: a tool reads cargo's standard output.
    pub machine_output: bool,
    /// `-j` / `--jobs`: the caller chose its own job count.
    pub jobs_flag: bool,
    /// `--fix`, `--target-dir`, `--timings` and the like: the caller wants
    /// files written in its own checkout or a directory it named.
    pub writes_here: bool,
    /// `--locked` or `--frozen`: cargo will not write `Cargo.lock`.
    pub locked: bool,
    /// `--offline` or `--frozen`.
    pub offline: bool,
}

/// Read a cargo command line (without the program name).
pub fn parse(args: &[String]) -> Invocation {
    let mut inv = Invocation {
        subcommand: None,
        packages: Vec::new(),
        manifest_path: None,
        workspace: false,
        prints_only: false,
        machine_output: false,
        jobs_flag: false,
        writes_here: false,
        locked: false,
        offline: false,
    };
    let mut i = 0;
    // Global options and the toolchain override come before the subcommand.
    while i < args.len() {
        let arg = args[i].as_str();
        if matches!(arg, "--help" | "-h" | "--version" | "-V" | "--list") {
            inv.prints_only = true;
        } else if arg == "--locked" {
            // Cargo takes these before the subcommand as well as after it.
            inv.locked = true;
        } else if arg == "--offline" {
            inv.offline = true;
        } else if arg == "--frozen" {
            inv.locked = true;
            inv.offline = true;
        } else if GLOBAL_VALUE_FLAGS.contains(&arg) {
            i += 1;
        } else if !(arg.starts_with('+') || arg.starts_with('-')) {
            inv.subcommand = Some((i, canonical(arg).to_owned()));
            i += 1;
            break;
        }
        i += 1;
    }
    let mut value_of: Option<&str> = None;
    for arg in args.iter().skip(i).map(String::as_str) {
        if arg == "--" {
            break;
        }
        match value_of.take() {
            Some("package") => {
                inv.packages.push(arg.to_owned());
                continue;
            }
            Some(_) => {
                inv.manifest_path = Some(PathBuf::from(arg));
                continue;
            }
            None => {}
        }
        match arg {
            "-p" | "--package" => value_of = Some("package"),
            "--manifest-path" => value_of = Some("manifest"),
            "--workspace" | "--all" => inv.workspace = true,
            "--help" | "-h" | "--version" | "-V" => inv.prints_only = true,
            "-j" | "--jobs" => inv.jobs_flag = true,
            "--locked" => inv.locked = true,
            "--offline" => inv.offline = true,
            "--frozen" => {
                inv.locked = true;
                inv.offline = true;
            }
            "--fix" | "--target-dir" | "--timings" | "--artifact-dir" | "--out-dir" | "--open" => {
                inv.writes_here = true;
            }
            _ => {
                if let Some(p) = arg.strip_prefix("--package=") {
                    inv.packages.push(p.to_owned());
                } else if let Some(p) = arg.strip_prefix("-p").filter(|p| !p.is_empty()) {
                    inv.packages.push(p.to_owned());
                } else if let Some(m) = arg.strip_prefix("--manifest-path=") {
                    inv.manifest_path = Some(PathBuf::from(m));
                } else if arg.starts_with("--message-format") {
                    inv.machine_output = true;
                } else if [
                    "--target-dir=",
                    "--timings=",
                    "--artifact-dir=",
                    "--out-dir=",
                ]
                .iter()
                .any(|flag| arg.starts_with(flag))
                {
                    inv.writes_here = true;
                } else if arg.starts_with("--jobs=")
                    || (arg.starts_with("-j") && arg[2..].bytes().all(|b| b.is_ascii_digit()))
                {
                    inv.jobs_flag = true;
                }
            }
        }
    }
    inv
}

/// What the environment asks of the shim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    /// Subcommands submitted to the fleet (`BORG_CARGO_FLEET`, comma separated).
    pub fleet: Vec<String>,
    /// Packages sized as heavy (`BORG_CARGO_HEAVY_PACKAGES`).
    pub heavy_packages: Vec<String>,
    /// `BORG_CARGO_CLASS`: size every build as this class.
    pub class: Option<Class>,
    /// `CARGO_ALLOW_WORKSPACE`: skip the whole-workspace refusals.
    pub allow_workspace: bool,
    /// `BORG_CARGO_LOCAL`, or the caller exports a variable that changes what
    /// a compile means (`RUSTFLAGS`, ...): never submit to the fleet.
    pub local_only: bool,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            fleet: vec!["check".to_owned(), "clippy".to_owned()],
            heavy_packages: vec!["platform-api".to_owned(), "platform-api-legacy".to_owned()],
            class: None,
            allow_workspace: false,
            local_only: false,
        }
    }
}

fn list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| canonical(s).to_owned())
        .collect()
}

fn class_named(name: &str) -> Option<Class> {
    Class::ALL.into_iter().find(|c| c.as_str() == name.trim())
}

impl Policy {
    /// The policy `var` describes; `var` looks an environment variable up.
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut policy = Self::default();
        let set = |name: &str| var(name).is_some_and(|v| !v.is_empty() && v != "0");
        if let Some(fleet) = var("BORG_CARGO_FLEET") {
            policy.fleet = list(&fleet);
        }
        if let Some(heavy) = var("BORG_CARGO_HEAVY_PACKAGES") {
            policy.heavy_packages = list(&heavy);
        }
        if let Some(class) = var("BORG_CARGO_CLASS").filter(|c| !c.is_empty()) {
            policy.class =
                Some(class_named(&class).ok_or_else(|| {
                    format!("BORG_CARGO_CLASS={class}: use light, medium or heavy")
                })?);
        }
        policy.allow_workspace = set("CARGO_ALLOW_WORKSPACE");
        policy.local_only =
            set("BORG_CARGO_LOCAL") || VERDICT_ENV.iter().any(|name| var(name).is_some());
        Ok(policy)
    }

    /// The class that sizes a build: heavy when it names a heavy package or
    /// the whole workspace, medium otherwise.
    pub fn class_for(&self, inv: &Invocation) -> Class {
        if let Some(class) = self.class {
            return class;
        }
        let heavy = inv.workspace
            || inv
                .packages
                .iter()
                .any(|p| self.heavy_packages.iter().any(|h| h == p));
        if heavy { Class::Heavy } else { Class::Medium }
    }
}

/// Where a gated build runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// As a work unit; here under a token if the fleet does not finish it.
    Fleet,
    /// Here, under a local token.
    Local,
    /// `cargo run`: build here under a token, then run without one, so a
    /// long-lived program does not hold build capacity.
    BuildThenRun,
}

/// What to do with one invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    Passthrough,
    /// Refused, with the message for standard error.
    Refuse(String),
    Gated {
        route: Route,
        class: Class,
    },
}

/// Decide. `virtual_workspace` says whether the manifest an unqualified
/// `cargo test` would use (the given `--manifest-path`, else `./Cargo.toml`)
/// is a workspace root without a package.
pub fn plan(
    inv: &Invocation,
    policy: &Policy,
    virtual_workspace: impl FnOnce(Option<&Path>) -> bool,
) -> Plan {
    let Some((_, sub)) = &inv.subcommand else {
        return Plan::Passthrough;
    };
    let sub = sub.as_str();
    if inv.prints_only || !GATED.contains(&sub) {
        return Plan::Passthrough;
    }
    if !policy.allow_workspace && WORKSPACE_REFUSED.contains(&sub) {
        if inv.workspace {
            return Plan::Refuse(
                "refused --workspace: it compiles every crate in the repository. Name the crate: cargo clippy -p <crate> --all-targets, cargo test -p <crate> --lib <module>:: (docs/development.md, Rust builds for agents). Override: CARGO_ALLOW_WORKSPACE=1".to_owned(),
            );
        }
        if matches!(sub, "test" | "nextest")
            && inv.packages.is_empty()
            && virtual_workspace(inv.manifest_path.as_deref())
        {
            return Plan::Refuse(format!(
                "refused cargo {sub} with no -p on a virtual workspace: it builds every member. Name the crate: cargo test -p <crate> --lib <module>:: (docs/development.md, Rust builds for agents). Override: CARGO_ALLOW_WORKSPACE=1"
            ));
        }
    }
    let class = policy.class_for(inv);
    let route = if sub == "run" {
        Route::BuildThenRun
    } else if !policy.local_only
        && !inv.machine_output
        && !inv.writes_here
        && policy.fleet.iter().any(|f| f == sub)
    {
        Route::Fleet
    } else {
        Route::Local
    };
    Plan::Gated { route, class }
}

/// Whether `manifest` is a workspace root with no package of its own.
pub fn is_virtual_workspace(manifest: &Path) -> bool {
    std::fs::read_to_string(manifest).is_ok_and(|text| {
        let has = |table: &str| text.lines().any(|l| l.trim_end() == table);
        has("[workspace]") && !has("[package]")
    })
}

/// `cargo run` options that take a value in the next word.
const RUN_VALUE_FLAGS: [&str; 16] = [
    "-p",
    "--package",
    "--bin",
    "--example",
    "-F",
    "--features",
    "-j",
    "--jobs",
    "--profile",
    "--target",
    "--target-dir",
    "--manifest-path",
    "--lockfile-path",
    "--message-format",
    "--color",
    "--config",
];
/// `cargo run` options that stand alone.
const RUN_SWITCHES: [&str; 16] = [
    "-r",
    "--release",
    "--all-features",
    "--no-default-features",
    "--locked",
    "--frozen",
    "--offline",
    "--ignore-rust-version",
    "--keep-going",
    "--unit-graph",
    "--timings",
    "-q",
    "--quiet",
    "-v",
    "-vv",
    "--verbose",
];

/// The `cargo build` that compiles what `cargo run <args>` would run: the
/// same cargo options, without the program's arguments. Cargo takes those
/// after `--` and also as bare words (`cargo run -p borg status`), so the
/// options are read by `cargo run`'s own grammar up to the first word that
/// is not one. `None` when an option is not one this knows: guessing where
/// the program's arguments start would build the wrong thing or fail a
/// command cargo accepts, so the caller runs the invocation whole instead.
pub fn build_args_for_run(args: &[String], sub_index: usize) -> Option<Vec<String>> {
    let mut out: Vec<String> = args.iter().take(sub_index).cloned().collect();
    out.push("build".to_owned());
    let mut rest = args.iter().skip(sub_index + 1);
    while let Some(arg) = rest.next() {
        let word = arg.as_str();
        if word == "--" || !word.starts_with('-') {
            // The program's arguments start here.
            break;
        }
        if RUN_VALUE_FLAGS.contains(&word) || word == "-Z" {
            out.push(arg.clone());
            out.push(rest.next()?.clone());
        } else if RUN_SWITCHES.contains(&word)
            || word.strip_prefix('-').is_some_and(|flags| {
                flags.len() > 1 && flags.bytes().all(|flag| matches!(flag, b'r' | b'q' | b'v'))
            })
            || RUN_VALUE_FLAGS
                .iter()
                .any(|flag| flag.starts_with("--") && word.starts_with(&format!("{flag}=")))
            || word.starts_with("--timings=")
            || ["-p", "-F", "-j", "-Z"]
                .iter()
                .any(|short| word.len() > 2 && word.starts_with(short))
        {
            out.push(arg.clone());
        } else {
            return None;
        }
    }
    Some(out)
}

/// The work unit's command for `cargo <args>` run from `prefix` (the
/// caller's directory relative to the repository root, `""` at the root):
/// the gated profile, then cargo in the same directory of the checkout.
/// Fleet test commands fail closed on missing database URLs. Fleet nextest
/// also provisions PostgreSQL around the invocation because it does not use
/// Cargo's configured target runner. These words and the tree identify a unit.
pub fn unit_argv(
    real_cargo: &Path,
    prefix: &str,
    profile: &[(String, String)],
    args: &[String],
) -> Vec<String> {
    let subcommand = parse(args).subcommand.map(|(_, subcommand)| subcommand);
    let nextest = subcommand.as_deref() == Some("nextest");
    let database_test = matches!(subcommand.as_deref(), Some("test" | "nextest"));
    let mut argv = vec!["/usr/bin/env".to_owned()];
    argv.extend(profile.iter().map(|(k, v)| format!("{k}={v}")));
    if database_test {
        argv.extend([
            "BORG_FLEET_TESTS_REQUIRE_DATABASE=1".to_owned(),
            "PLATFORM_WORKER_TESTS_REQUIRE_POSTGRES=1".to_owned(),
        ]);
    }
    argv.extend([
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "cd \"$1\" && shift && exec \"$@\"".to_owned(),
        "borg-cargo".to_owned(),
        if prefix.is_empty() {
            ".".to_owned()
        } else {
            prefix.trim_end_matches('/').to_owned()
        },
    ]);
    if nextest {
        let root_from_prefix = "../".repeat(Path::new(prefix).components().count());
        argv.extend([
            format!("{root_from_prefix}scripts/ci/run-with-postgres"),
            "--prefer-native".to_owned(),
        ]);
    }
    argv.push(real_cargo.to_string_lossy().into_owned());
    argv.extend(args.iter().cloned());
    argv
}

/// The gated profile: each default the caller did not export, and the
/// caller's own value where it did.
pub fn profile_env(var: impl Fn(&str) -> Option<String>) -> Vec<(String, String)> {
    PROFILE_ENV
        .iter()
        .map(|(key, default)| {
            (
                (*key).to_owned(),
                var(key).unwrap_or_else(|| (*default).to_owned()),
            )
        })
        .collect()
}

/// The first `cargo` on `path` that is not this binary (`own`, resolved).
/// `BORG_CARGO_REAL` overrides the search.
pub fn real_cargo(
    path: Option<OsString>,
    own: Option<&Path>,
    forced: Option<String>,
) -> Option<PathBuf> {
    if let Some(forced) = forced.filter(|f| !f.is_empty()) {
        return Some(PathBuf::from(forced));
    }
    std::env::split_paths(&path?)
        .map(|dir| dir.join("cargo"))
        .find(|candidate| {
            let Ok(resolved) = candidate.canonicalize() else {
                return false;
            };
            resolved.is_file() && own.is_none_or(|own| resolved != own)
        })
}

fn git(dir: &Path, args: &[&str], index: Option<&Path>) -> Result<String, String> {
    #[allow(
        clippy::disallowed_methods,
        reason = "fixed git subcommands that snapshot the caller's own checkout; no argument comes from remote input"
    )]
    let mut command = StdCommand::new("git");
    command.args(args).current_dir(dir);
    if let Some(index) = index {
        command.env("GIT_INDEX_FILE", index);
    }
    let out = command.output().map_err(|e| format!("git: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim_end().to_owned())
    } else {
        Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// The checkout as it is now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// The repository root.
    pub root: PathBuf,
    /// The caller's directory relative to the root (`rust/`, or empty).
    pub prefix: String,
    /// The tree of the tracked files as they are on disk.
    pub tree: String,
    /// The first untracked file that is not ignored, if any. The tree does
    /// not hold it, so a build of the tree is not a build of this directory.
    pub untracked: Option<String>,
}

/// Write the tracked files of `dir`'s repository, as they are on disk, as a
/// tree object, through a copy of the index so the caller's staging is
/// untouched. The copy keeps git's stat cache, so only changed files are
/// read again.
///
/// Untracked files are reported, never added: a tree that is uploaded to
/// the queen holds only what the caller already gave to git, not whatever
/// else lies in the directory (notes, credentials, local env files).
pub fn snapshot(dir: &Path) -> Result<Snapshot, String> {
    let root = PathBuf::from(git(dir, &["rev-parse", "--show-toplevel"], None)?);
    let prefix = git(dir, &["rev-parse", "--show-prefix"], None)?;
    let index = PathBuf::from(git(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-path", "index"],
        None,
    )?);
    let scratch = index.with_file_name(format!("index.borg-cargo-{}", std::process::id()));
    if index.exists() {
        std::fs::copy(&index, &scratch).map_err(|e| format!("copy the git index: {e}"))?;
    }
    let tree = git(&root, &["add", "--update"], Some(&scratch))
        .and_then(|_| git(&root, &["write-tree"], Some(&scratch)));
    // Never leave the scratch index behind, whatever git did.
    let _ = std::fs::remove_file(&scratch);
    let untracked = git(
        &root,
        &["ls-files", "--others", "--exclude-standard", "--directory"],
        None,
    )?
    .lines()
    .next()
    .map(str::to_owned);
    Ok(Snapshot {
        root,
        prefix,
        tree: tree?,
        untracked,
    })
}

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn scope_from_env() -> Result<Scope, String> {
    match env_var("BORG_RUN_SCOPE").as_deref().map(str::trim) {
        None | Some("" | "pr") => Ok(Scope::Pr),
        Some("main") => Ok(Scope::Main),
        Some("deploy") => Ok(Scope::Deploy),
        Some(other) => Err(format!("BORG_RUN_SCOPE={other}: use pr, main or deploy")),
    }
}

fn seconds(name: &str, default: u64) -> u64 {
    env_var(name)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn client_token() -> Option<Secret> {
    let text = match env_var("BORG_CLIENT_TOKEN") {
        Some(token) => token,
        None => {
            let path = std::env::var_os("BORG_CLIENT_TOKEN_FILE")
                .map(PathBuf::from)
                .or_else(|| {
                    std::env::var_os("HOME")
                        .map(|h| PathBuf::from(h).join(".config/borg/client-token"))
                })?;
            std::fs::read_to_string(path).ok()?
        }
    };
    Some(text.trim().to_owned())
        .filter(|t| !t.is_empty())
        .map(Secret::new)
}

/// Replace this process with the real cargo. Returns only on failure.
fn exec_real(real: &Path, args: &[String], env: &[(String, String)]) -> i32 {
    #[allow(
        clippy::disallowed_methods,
        reason = "the shim's purpose: run the real cargo with the arguments the user typed, on their own machine"
    )]
    let mut command = StdCommand::new(real);
    command.args(args).envs(env.iter().map(|(k, v)| (k, v)));
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = command.exec();
        eprintln!("borg cargo: cannot start {}: {error}", real.display());
        127
    }
    #[cfg(not(unix))]
    match command.status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(error) => {
            eprintln!("borg cargo: cannot start {}: {error}", real.display());
            127
        }
    }
}

/// Whether `Cargo.lock` already matches the manifests, asked of cargo itself
/// (`cargo metadata --locked`, which resolves and writes nothing). A compile
/// that would rewrite the lockfile has a result in the caller's checkout, so
/// it is not sent to another one: the fleet would pass on a lockfile the
/// caller never gets, and the caller's next `--locked` build would fail.
fn lockfile_is_current(real: &Path, dir: &Path, inv: &Invocation) -> bool {
    #[allow(
        clippy::disallowed_methods,
        reason = "the real cargo with fixed read-only arguments, on the caller's own checkout"
    )]
    let mut command = StdCommand::new(real);
    command
        .args(["metadata", "--locked", "--format-version", "1"])
        .current_dir(dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if inv.offline {
        command.arg("--offline");
    }
    if let Some(manifest) = &inv.manifest_path {
        command.arg("--manifest-path").arg(manifest);
    }
    command.status().is_ok_and(|status| status.success())
}

/// Everything one gated build needs to run here.
struct LocalBuild<'a> {
    real: &'a Path,
    args: &'a [String],
    class: Class,
    scope: Scope,
    jobs_flag: bool,
}

/// A signal that asks this process to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopSignal {
    Interrupt,
    Terminate,
}

/// Resolves when this process is asked to stop: SIGINT (a terminal's Ctrl-C
/// reaches only this process, because cargo runs in a group of its own),
/// SIGTERM or SIGHUP.
async fn asked_to_stop() -> StopSignal {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut int), Ok(mut term), Ok(mut hup)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
            signal(SignalKind::hangup()),
        ) else {
            return std::future::pending().await;
        };
        tokio::select! {
            _ = int.recv() => StopSignal::Interrupt,
            _ = term.recv() => StopSignal::Terminate,
            _ = hup.recv() => StopSignal::Terminate,
        }
    }
    #[cfg(not(unix))]
    std::future::pending().await
}

/// How long a build's process group gets to exit after it is asked to.
const STOP_GRACE: Duration = Duration::from_secs(10);

/// Send `signal` (`-INT`, `-TERM`, `-KILL`, or `-0` to only ask whether any
/// member is left) to every process of group `pgid`. True when the group
/// still had a member to signal.
async fn signal_group(signal: &'static str, pgid: u32) -> bool {
    let target = format!("-{pgid}");
    tokio::task::spawn_blocking(move || {
        use crate::drone::exec::Exec;
        crate::drone::exec::SystemExec
            .run("kill", &[signal, "--", &target])
            .is_ok_and(|out| out.success)
    })
    .await
    .unwrap_or(false)
}

/// Stop the whole build: cargo and every compiler and linker it started,
/// which share its process group. Returns once no member is left, so the
/// token is not released while one of them still holds memory.
async fn stop_group(
    child: &mut tokio::process::Child,
    pgid: Option<u32>,
    signal: StopSignal,
    grace: Duration,
) {
    let Some(pgid) = pgid else {
        // Cargo already exited and was reaped; there is no group to name.
        return;
    };
    signal_group(
        match signal {
            StopSignal::Interrupt => "-INT",
            StopSignal::Terminate => "-TERM",
        },
        pgid,
    )
    .await;
    let gone = async {
        let _ = child.wait().await;
        while signal_group("-0", pgid).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    if tokio::time::timeout(grace, gone).await.is_err() {
        signal_group("-KILL", pgid).await;
        let _ = child.wait().await;
        // A killed process is gone as soon as the kernel delivers the
        // signal; give it a moment, bounded, and then release regardless.
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while signal_group("-0", pgid).await {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
    }
}

/// Take a local token, then run the real cargo here with its job share.
/// The token is this process's open connection to the drone, so it is
/// released when the build ends, and also if this process is killed.
///
/// Cargo runs in a process group of its own, so that a time limit or a
/// signal stops the compilers and linkers with it and the token is released
/// only when they are gone. The cost: a build cannot read the terminal (its
/// standard input is still the caller's when that is a pipe or a file).
async fn run_local(build: LocalBuild<'_>) -> i32 {
    let socket = admission::default_socket();
    let label = format!("cargo {}", build.args.join(" "));
    let wait = Duration::from_secs(seconds("BORG_CARGO_WAIT_SECS", 3 * 3600));
    let grant = admission::acquire(&socket, build.class, build.scope, &label, wait, |why| {
        eprintln!("borg cargo: waiting for a local build token: {why}");
    })
    .await;
    let grant = match grant {
        Ok(grant) => grant,
        Err(error @ AcquireError::Unavailable { .. }) => {
            eprintln!(
                "borg cargo: not building: {error}. {}",
                unavailable_fix(&error)
            );
            return INFRASTRUCTURE_EXIT;
        }
        Err(error) => {
            eprintln!("borg cargo: not building: {error}");
            return INFRASTRUCTURE_EXIT;
        }
    };
    if grant.waited >= Duration::from_secs(2) {
        eprintln!(
            "borg cargo: local token {} after {}s; {} compiler jobs",
            grant.id,
            grant.waited.as_secs(),
            grant.jobs
        );
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "the shim's purpose: run the real cargo with the arguments the user typed, on their own machine, once admitted"
    )]
    let mut command = tokio::process::Command::new(build.real);
    command.args(build.args).env(HELD_ENV, "1");
    #[cfg(unix)]
    command.process_group(0);
    for (key, value) in profile_env(env_var) {
        command.env(key, value);
    }
    if !build.jobs_flag {
        // The caller's own lower limit is kept; a higher one is not.
        let own = env_var("CARGO_BUILD_JOBS").and_then(|v| v.trim().parse::<u32>().ok());
        let jobs = own.map_or(grant.jobs, |own| own.clamp(1, grant.jobs));
        command.env("CARGO_BUILD_JOBS", jobs.to_string());
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            eprintln!("borg cargo: cannot start {}: {error}", build.real.display());
            return 127;
        }
    };
    // The group id is cargo's pid; read it before cargo can be reaped.
    let pgid = child.id();
    let limit = seconds("BORG_CARGO_TIMEOUT", 45 * 60);
    let deadline = async {
        match limit {
            0 => std::future::pending::<()>().await,
            secs => tokio::time::sleep(Duration::from_secs(secs)).await,
        }
    };
    // `Child::wait` is cancel-safe; the other arms hold nothing.
    let code = tokio::select! {
        status = child.wait() => match status {
            Ok(status) => exit_code(status),
            Err(error) => {
                eprintln!("borg cargo: lost track of cargo: {error}");
                INFRASTRUCTURE_EXIT
            }
        },
        () = deadline => {
            eprintln!("borg cargo: stopped after {limit}s (BORG_CARGO_TIMEOUT; 0 disables)");
            stop_group(&mut child, pgid, StopSignal::Terminate, STOP_GRACE).await;
            TIMEOUT_EXIT
        }
        signal = asked_to_stop() => {
            stop_group(&mut child, pgid, signal, STOP_GRACE).await;
            match signal {
                StopSignal::Interrupt => 130,
                StopSignal::Terminate => 143,
            }
        }
    };
    drop(grant);
    code
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
    }
    #[cfg(not(unix))]
    status.code().unwrap_or(1)
}

/// Names the binary answers to as the cargo shim, by the file it was started
/// as: `cargo`, installed ahead of the real one on `PATH`, and `bargo`, the
/// same shim under a name of its own that never shadows anything.
pub const SHIM_NAMES: [&str; 2] = ["cargo", "bargo"];

/// Whether a binary started as `argv0` is the cargo shim.
pub fn answers_as_cargo(argv0: &Path) -> bool {
    argv0
        .file_stem()
        .is_some_and(|stem| SHIM_NAMES.iter().any(|name| stem == *name))
}

/// What to do when no drone answers on the admission socket.
pub fn unavailable_fix(error: &AcquireError) -> String {
    let denied = matches!(
        error,
        AcquireError::Unavailable { source, .. } if source.kind() == std::io::ErrorKind::PermissionDenied
    );
    let bypass = "BORG_CARGO_BYPASS=1 builds without admission, for repairing the drone only.";
    if denied {
        // The socket is the drone user's and its group's (0660).
        return format!(
            "The drone answers only its own group: add this user to it (Linux: sudo usermod -aG borg \"$USER\"), then open a new login session, since a running one keeps the groups it started with. {bypass}"
        );
    }
    let start = if cfg!(target_os = "macos") {
        "sudo launchctl kickstart -k system/org.borg.drone"
    } else {
        "sudo systemctl restart borg-drone"
    };
    format!(
        "Builds on this host are admitted by its borg drone; start it ({start}) and run this again. {bypass}"
    )
}

/// Submit the build as a work unit. `Err` says why the fleet did not finish
/// it; nothing ran to completion there.
async fn run_fleet(
    real: &Path,
    args: &[String],
    inv: &Invocation,
    class: Class,
    scope: Scope,
    dir: &Path,
) -> Result<i32, String> {
    let queen = env_var("BORG_QUEEN").filter(|q| !q.is_empty());
    let token = queen.as_ref().and_then(|_| client_token());
    if queen.is_none() || token.is_none() {
        return Err("no queen or client token is configured".to_owned());
    }
    // A unit runs on this host's drone when it takes fleet work and has a
    // slot for the class. When it does not (a shared workstation whose
    // drone only admits local builds, or lends the fleet light slots only),
    // another drone of this platform may; with neither, a unit would only
    // wait out its pickup limit, so the fleet is asked only for a running
    // unit to join or a receipt to reuse.
    let socket = admission::default_socket();
    let placement = match (admission::status(&socket).await, queen.as_deref()) {
        (Ok(drone), Some(queen)) if drone.fleet_ready() => {
            crate::unit_status::placeable_here_or_elsewhere(
                queen,
                drone.hostname.as_deref(),
                &crate::run::local_platform(),
                class,
                scope,
            )
            .await
        }
        (Ok(drone), Some(queen)) => crate::unit_status::placeable_elsewhere(
            queen,
            drone.hostname.as_deref(),
            &crate::run::local_platform(),
            class,
            scope,
        )
        .await
        .map_err(|why| format!("this host's drone is not taking fleet work now, and {why}")),
        (Ok(_), None) => Err("this host's drone is not taking fleet work now".to_owned()),
        (Err(error), _) => Err(error.to_string()),
    };
    if !inv.locked {
        let (real, owned, inv) = (real.to_path_buf(), dir.to_path_buf(), inv.clone());
        let current = tokio::task::spawn_blocking(move || lockfile_is_current(&real, &owned, &inv))
            .await
            .map_err(|e| format!("lockfile check task: {e}"))?;
        if !current {
            return Err(
                "Cargo.lock does not match the manifests, so this build writes it; that has to happen in this checkout"
                    .to_owned(),
            );
        }
    }
    let owned = dir.to_path_buf();
    let snap = tokio::task::spawn_blocking(move || snapshot(&owned))
        .await
        .map_err(|e| format!("snapshot task: {e}"))??;
    if let Some(file) = &snap.untracked {
        return Err(format!(
            "{file} is untracked, so the tracked tree is not this directory (git add it to share the check)"
        ));
    }
    let profile = profile_env(env_var);
    let queen_urls = env_var("BORG_QUEEN_URLS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(str::to_owned)
        .collect();
    let opts = RunOptions {
        queen,
        queen_urls,
        token,
        dir: snap.root.clone(),
        tree: TreeSource::Explicit(snap.tree.clone()),
        repo: None,
        platform: crate::run::local_platform(),
        class: class.as_str().to_owned(),
        toolchain: env_var("BORG_TOOLCHAIN").unwrap_or_default(),
        timeout_secs: Some(seconds("BORG_CARGO_TIMEOUT", 45 * 60)).filter(|t| *t > 0),
        force: false,
        scope: scope.as_str().to_owned(),
        wait_secs: seconds("BORG_CARGO_PICKUP_SECS", 15 * 60),
        publish: true,
        remote_only: false,
        result_file: None,
        give_up_unplaceable: true,
        // `cargo` as the drone's PATH resolves it: the path of this host's
        // cargo means nothing on another drone, and a unit keyed by it would
        // never match the same check submitted from another host.
        argv: unit_argv(Path::new("cargo"), &snap.prefix, &profile, args),
    };
    // Cargo writes its progress and diagnostics to standard error, and a
    // unit's log is both streams in order, so that is where it goes.
    let result = crate::run::fleet_only(&opts, &mut std::io::stderr(), placement.is_err())
        .await
        .map_err(|error| match placement {
            Ok(()) => error,
            Err(why) => format!("{why}: {error}"),
        })?;
    // The shell's "command not found": the drone has no cargo on its PATH,
    // which says nothing about this build.
    if result.exit_code == COMMAND_NOT_FOUND_EXIT {
        return Err(format!(
            "unit {} found no cargo on the drone (exit {COMMAND_NOT_FOUND_EXIT})",
            result.unit_id.as_deref().unwrap_or("?")
        ));
    }
    if let (Some(provenance), Some(unit)) = (&result.provenance, &result.unit_id) {
        eprintln!(
            "borg cargo: unit {unit} ({provenance}) for tree {} exited {}",
            &snap.tree[..snap.tree.len().min(12)],
            result.exit_code
        );
    }
    Ok(result.exit_code)
}

/// `borg cargo <args>`, or `cargo <args>` through the installed shim.
/// Returns the exit code.
pub async fn main(args: Vec<String>) -> i32 {
    let own = std::env::current_exe()
        .ok()
        .and_then(|p| p.canonicalize().ok());
    let Some(real) = real_cargo(
        std::env::var_os("PATH"),
        own.as_deref(),
        env_var("BORG_CARGO_REAL"),
    ) else {
        eprintln!("borg cargo: no other cargo on PATH (set BORG_CARGO_REAL to the real one)");
        return 127;
    };
    // A cargo started by an admitted build, or by a work unit on the drone,
    // is already paid for.
    if env_var(HELD_ENV).is_some() || env_var("BORG_UNIT_ID").is_some() {
        return exec_real(&real, &args, &[]);
    }
    let inv = parse(&args);
    let policy = match Policy::from_env(env_var) {
        Ok(policy) => policy,
        Err(why) => {
            eprintln!("borg cargo: {why}");
            return REFUSED_EXIT;
        }
    };
    let planned = plan(&inv, &policy, |manifest| {
        is_virtual_workspace(manifest.unwrap_or(Path::new("Cargo.toml")))
    });
    let (route, class) = match planned {
        Plan::Passthrough => return exec_real(&real, &args, &[]),
        Plan::Refuse(why) => {
            eprintln!("borg cargo: {why}");
            return REFUSED_EXIT;
        }
        Plan::Gated { route, class } => (route, class),
    };
    if env_var("BORG_CARGO_BYPASS").is_some_and(|v| !v.is_empty() && v != "0") {
        eprintln!("borg cargo: BORG_CARGO_BYPASS is set; building without admission");
        return exec_real(&real, &args, &[]);
    }
    let scope = match scope_from_env() {
        Ok(scope) => scope,
        Err(why) => {
            eprintln!("borg cargo: {why}");
            return REFUSED_EXIT;
        }
    };
    let local = |args| LocalBuild {
        real: &real,
        args,
        class,
        scope,
        jobs_flag: inv.jobs_flag,
    };
    match route {
        Route::Local => run_local(local(&args)).await,
        Route::BuildThenRun => {
            let sub_index = inv.subcommand.as_ref().map_or(0, |(i, _)| *i);
            let Some(build) = build_args_for_run(&args, sub_index) else {
                // An option this does not know: run cargo's own command
                // unchanged, admitted for as long as it runs.
                return run_local(local(&args)).await;
            };
            match run_local(local(&build)).await {
                // Built: the run compiles nothing more and needs no token. It
                // gets the profile the build had, or cargo would rebuild, and
                // not the held mark: a cargo the program starts is admitted
                // like any other.
                0 => exec_real(&real, &args, &profile_env(env_var)),
                code => code,
            }
        }
        Route::Fleet => {
            let dir = match std::env::current_dir() {
                Ok(dir) => dir,
                Err(error) => {
                    eprintln!("borg cargo: {error}");
                    return REFUSED_EXIT;
                }
            };
            match run_fleet(&real, &args, &inv, class, scope, &dir).await {
                Ok(code) => code,
                Err(why) => {
                    eprintln!(
                        "borg cargo: the fleet did not run it ({why}); building here under a local token"
                    );
                    run_local(local(&args)).await
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
