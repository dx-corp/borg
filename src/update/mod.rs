//! Self-update for the drone and the queen: `borg update`.
//!
//! The binary comes from a release [`manifest`] whose SHA-256 pins are
//! mandatory. The update drains the service (the service manager's stop is the
//! drain), swaps the binary atomically keeping `borg.prev`, restarts it, waits
//! for health evidence from the new version and rolls back to `borg.prev` if it
//! does not appear. The same machinery installs a newer pinned actions-runner,
//! on its own with `--runner-only` or together with a binary update.

pub mod cli;
pub mod config;
pub mod health;
pub mod manifest;
pub mod runner;
pub mod service;
pub mod swap;

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::drone::exec::Exec;
use health::HealthProbe;
use manifest::Manifest;
use service::ServiceManager;

#[derive(Debug, thiserror::Error)]
pub enum UpdateError {
    #[error(transparent)]
    Manifest(#[from] manifest::ManifestError),
    #[error(transparent)]
    Swap(#[from] swap::SwapError),
    #[error(transparent)]
    Runner(#[from] runner::RunnerError),
    #[error("the manifest is version {manifest}, not the requested {requested}")]
    VersionMismatch { manifest: String, requested: String },
    #[error("the manifest has no binary for {0}")]
    NoTarget(String),
    #[error("this platform ({0}) has no released borg binary")]
    UnsupportedHost(String),
    #[error("could not drain and stop the service; nothing was changed: {0}")]
    Drain(String),
    #[error("could not restart the service and could not roll back: {0}")]
    Unrecoverable(String),
    #[error("the new binary rejects the service config; nothing was changed: {0}")]
    ConfigCheck(String),
}

/// What an update run did (or, with `check`, would do).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum Outcome {
    UpToDate {
        version: String,
    },
    Available {
        current: String,
        target: String,
        runner: Option<String>,
    },
    Updated {
        from: String,
        to: String,
        runner_updated: bool,
    },
    RunnerUpdated {
        version: String,
    },
    RolledBack {
        from: String,
        to: String,
        reason: String,
    },
}

pub struct Options<'a> {
    pub bin: &'a Path,
    /// The version of the installed binary (the one running this update).
    pub current_version: &'a str,
    pub requested_version: Option<&'a str>,
    pub check: bool,
    pub runner_only: bool,
    pub allow_insecure: bool,
    pub health_timeout: Duration,
    pub poll: Duration,
    pub host_os: &'a str,
    pub host_arch: &'a str,
    /// Where the pinned runner lives and who owns it; `None` skips runner updates.
    pub runner_dir: Option<&'a Path>,
    pub runner_owner: Option<&'a str>,
    /// The service's config (the queen's `queen.json`, or the drone's
    /// `drone.json` with `config_check_drone`): the downloaded binary must pass
    /// `config check` on it before the service is stopped.
    pub config_check: Option<&'a Path>,
    /// Check `config_check` as a drone config (`config check --drone`).
    pub config_check_drone: bool,
}

/// Run an update against an already fetched manifest.
pub async fn run(
    opts: &Options<'_>,
    manifest: &Manifest,
    service: &dyn ServiceManager,
    health: &dyn HealthProbe,
    exec: &dyn Exec,
) -> Result<Outcome, UpdateError> {
    if let Some(requested) = opts.requested_version
        && requested != manifest.version
    {
        return Err(UpdateError::VersionMismatch {
            manifest: manifest.version.clone(),
            requested: requested.to_owned(),
        });
    }
    let runner_pin = match opts.runner_dir {
        Some(dir) => manifest
            .runner_pin_for(opts.host_os, opts.host_arch)
            .filter(|pin| !runner::is_installed(dir, pin)),
        None => None,
    };
    let binary_needed = !opts.runner_only && manifest.version != opts.current_version;

    if opts.check {
        return Ok(if binary_needed || runner_pin.is_some() {
            Outcome::Available {
                current: opts.current_version.to_owned(),
                target: manifest.version.clone(),
                runner: runner_pin.map(|p| p.version),
            }
        } else {
            Outcome::UpToDate {
                version: opts.current_version.to_owned(),
            }
        });
    }
    if !binary_needed && runner_pin.is_none() {
        return Ok(Outcome::UpToDate {
            version: opts.current_version.to_owned(),
        });
    }

    // Everything that can fail without touching the running service comes first.
    let new_bin = swap::new_path(opts.bin);
    if binary_needed {
        let target = manifest::host_target(opts.host_os, opts.host_arch).ok_or_else(|| {
            UpdateError::UnsupportedHost(format!("{}-{}", opts.host_os, opts.host_arch))
        })?;
        let artifact = manifest
            .artifact_for(target)
            .ok_or_else(|| UpdateError::NoTarget(target.to_owned()))?;
        swap::download_verified(
            &artifact.url,
            &artifact.sha256,
            &new_bin,
            opts.allow_insecure,
        )
        .await?;
        if let Some(config) = opts.config_check
            && let Err(reason) = config_check(exec, &new_bin, config, opts.config_check_drone)
        {
            let _ = std::fs::remove_file(&new_bin);
            return Err(UpdateError::ConfigCheck(reason));
        }
    }
    let mut runner_updated = false;
    if let (Some(pin), Some(dir)) = (&runner_pin, opts.runner_dir) {
        if let Err(e) = runner::install(exec, pin, dir, opts.runner_owner) {
            let _ = std::fs::remove_file(&new_bin);
            return Err(e.into());
        }
        runner_updated = true;
    }
    if !binary_needed {
        return Ok(Outcome::RunnerUpdated {
            version: runner_pin.map(|p| p.version).unwrap_or_default(),
        });
    }

    // Drain: no new leases, in-flight jobs finish, then the service exits.
    if let Err(e) = service.stop() {
        let _ = std::fs::remove_file(&new_bin);
        return Err(UpdateError::Drain(e));
    }
    swap::install(opts.bin, &new_bin)?;
    let started = service.start();
    let healthy = started.is_ok()
        && wait_healthy(
            health,
            &manifest.version,
            opts.health_timeout,
            STARTUP_GRACE,
            opts.poll,
        )
        .await;
    if healthy {
        return Ok(Outcome::Updated {
            from: opts.current_version.to_owned(),
            to: manifest.version.clone(),
            runner_updated,
        });
    }

    let reason = match started {
        Err(e) => format!("the new version did not start: {e}"),
        Ok(()) => format!(
            "no health evidence from {} within {}s",
            manifest.version,
            opts.health_timeout.as_secs()
        ),
    };
    // Roll back: stop the failed version, restore the previous binary, restart.
    let _ = service.stop();
    swap::rollback(opts.bin).map_err(|e| UpdateError::Unrecoverable(e.to_string()))?;
    service.start().map_err(UpdateError::Unrecoverable)?;
    Ok(Outcome::RolledBack {
        from: opts.current_version.to_owned(),
        to: manifest.version.clone(),
        reason,
    })
}

/// `<bin> config check <config>`: the new binary must accept the config the
/// service will start with.
fn config_check(exec: &dyn Exec, bin: &Path, config: &Path, drone: bool) -> Result<(), String> {
    let (bin, config) = (bin.to_string_lossy(), config.to_string_lossy());
    let args: &[&str] = if drone {
        &["config", "check", "--drone", &config]
    } else {
        &["config", "check", &config]
    };
    match exec.run(&bin, args) {
        Ok(out) if out.success => Ok(()),
        Ok(out) => Err(format!("{config}: {}", out.stdout.trim())),
        Err(e) => Err(format!("run {bin}: {e}")),
    }
}

/// Wait until the daemon reports `version` as healthy, or the timeout passes.
/// How long a new build that reports it is starting may take to its first
/// heartbeat. On a loaded host the startup sweep and the docker probes took
/// longer than the health timeout, and dev-desktop rolled back a working
/// build, which halted the fleet's rollout.
pub const STARTUP_GRACE: Duration = Duration::from_secs(600);

/// Whether `version` reports health within `timeout`, or within `grace` once
/// it has reported that it is starting. A starting record is never health.
async fn wait_healthy(
    health: &dyn HealthProbe,
    version: &str,
    timeout: Duration,
    grace: Duration,
    poll: Duration,
) -> bool {
    let start = tokio::time::Instant::now();
    let mut deadline = start + timeout;
    loop {
        match health.current() {
            Some(r) if r.version == version && !r.starting => return true,
            Some(r) if r.version == version => deadline = deadline.max(start + grace),
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(poll).await;
    }
}

#[cfg(test)]
mod health_wait_tests {
    use super::*;
    use crate::update::health::HealthRecord;
    use std::sync::Mutex;

    /// Health records in order, one per poll; the last repeats.
    struct Seq(Mutex<Vec<Option<HealthRecord>>>);

    impl HealthProbe for Seq {
        fn current(&self) -> Option<HealthRecord> {
            let mut v = self.0.lock().unwrap();
            if v.len() > 1 {
                v.remove(0)
            } else {
                v[0].clone()
            }
        }
    }

    fn rec(version: &str, starting: bool) -> Option<HealthRecord> {
        Some(HealthRecord {
            version: version.into(),
            at: 1,
            pid: 1,
            starting,
        })
    }

    const POLL: Duration = Duration::from_millis(5);

    /// dev-desktop on 2026-12-03: the new build was up but its first
    /// heartbeat came after the health timeout. Reporting that it is starting
    /// keeps the updater waiting, within the grace.
    #[tokio::test]
    async fn a_starting_build_gets_the_grace_before_its_first_heartbeat() {
        let mut seq: Vec<_> = (0..40).map(|_| rec("new", true)).collect();
        seq.push(rec("new", false));
        let h = Seq(Mutex::new(seq));
        let timeout = Duration::from_millis(50);
        assert!(wait_healthy(&h, "new", timeout, Duration::from_secs(5), POLL).await);
    }

    #[tokio::test]
    async fn starting_is_not_health_and_the_grace_still_ends() {
        let h = Seq(Mutex::new(vec![rec("new", true)]));
        let t = Duration::from_millis(30);
        assert!(!wait_healthy(&h, "new", t, Duration::from_millis(120), POLL).await);
    }

    #[tokio::test]
    async fn without_a_starting_record_the_timeout_holds() {
        let h = Seq(Mutex::new(vec![rec("old", false)]));
        let begun = tokio::time::Instant::now();
        let t = Duration::from_millis(30);
        assert!(!wait_healthy(&h, "new", t, Duration::from_secs(60), POLL).await);
        assert!(begun.elapsed() < Duration::from_secs(5));
    }
}

/// The path the drone writes an update request to and the updater reads.
pub fn request_path(state_dir: &Path) -> PathBuf {
    state_dir.join("update-request")
}

/// Where the updater leaves its result for the drone to report.
pub fn result_path(state_dir: &Path) -> PathBuf {
    state_dir.join("update-result.json")
}

/// A request for the privileged updater, written by the drone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub version: String,
}

/// What the updater leaves for the drone to report to the queen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateResult {
    pub target: String,
    /// `installed`, `runner_updated`, `up_to_date`, `rolled_back` or `failed`.
    pub state: String,
    pub detail: String,
    pub at: i64,
}

impl UpdateResult {
    /// The update did not leave the target running.
    pub(crate) fn failed(&self) -> bool {
        matches!(self.state.as_str(), "rolled_back" | "failed")
    }

    pub fn from_outcome(target: &str, outcome: &Result<Outcome, UpdateError>, at: i64) -> Self {
        let (state, detail) = match outcome {
            Ok(Outcome::Updated { to, .. }) => ("installed", format!("updated to {to}")),
            Ok(Outcome::RunnerUpdated { version }) => {
                ("runner_updated", format!("runner {version}"))
            }
            Ok(Outcome::UpToDate { version }) => ("up_to_date", version.clone()),
            Ok(Outcome::Available { target, .. }) => ("up_to_date", format!("available {target}")),
            Ok(Outcome::RolledBack { reason, .. }) => ("rolled_back", reason.clone()),
            Err(e) => ("failed", e.to_string()),
        };
        Self {
            target: target.to_owned(),
            state: state.to_owned(),
            detail,
            at,
        }
    }
}
