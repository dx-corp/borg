use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use borg::admin;
use borg::api;
use borg::config::QueenConfig;
use borg::drone::client::QueenClient;
use borg::drone::config::DroneConfig;
use borg::drone::exec::SystemExec;
use borg::drone::install::{self, InstallOptions, Platform};
use borg::drone::{Drone, pins};
use borg::enroll;
use borg::gce::GceClient;
use borg::gcs_store::{GcsLeaseStore, GcsObjectStore, GcsTokenProvider, MetadataTokenProvider};
use borg::github::{GithubClient, TokenSource};
use borg::janitor::Janitor;
use borg::lead::LeaseStore;
use borg::mirror_auth::MirrorAuth;
use borg::probe::{self, system::SystemHost};
use borg::queen::Queen;
use borg::requeue::Requeuer;
use borg::store::Store;
use borg::update;
use clap::{Args, Parser, Subcommand};

/// `borg --version` names the commit a release was built from
/// (`BORG_BUILD_SHA`, set by the release workflow), the same one `/status`
/// `queen.build_sha` reports.
const LONG_VERSION: &str = match option_env!("BORG_BUILD_SHA") {
    Some(sha) => sha,
    None => "(no BORG_BUILD_SHA: not a release build)",
};

#[derive(Parser)]
#[command(
    name = "borg",
    version,
    long_version = LONG_VERSION,
    about = "Self-organizing CI fleet agent"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
#[allow(
    clippy::large_enum_variant,
    reason = "parsed once at startup; boxing a clap Args payload only adds noise"
)]
enum Command {
    /// Probe this host and print its capacity as JSON.
    Probe {
        /// Emit compact single-line JSON instead of pretty-printed JSON.
        #[arg(long)]
        compact: bool,
    },
    /// Run or install the drone (the agent on every machine).
    Drone {
        #[command(subcommand)]
        command: DroneCommand,
    },
    /// Summarize stored job telemetry: time by job and step, queue wait per
    /// class, cancellation share and host-caused failures per drone.
    Report(ReportArgs),
    /// Read a run's retained queue phases and per-lease resource diagnostics.
    History(HistoryArgs),
    /// Explain a retained placement decision for a runner label or work unit.
    Explain(ExplainArgs),
    /// Run a command on the fleet when capacity is free, otherwise here.
    /// Everything after `--` is the command.
    Run(RunArgs),
    /// Run cargo with every build admitted first: checks and lints run once
    /// per tree on the fleet, other builds here under a local token. Install
    /// it as `cargo` ahead of the real one (the binary answers to that name).
    Cargo {
        /// The cargo arguments, as you would type them after `cargo`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Show what is queued and running, how long it has waited, and why a
    /// unit is not admitted.
    Status(StatusArgs),
    /// What other agents are working on, testing or already know is broken.
    /// Advice only: nothing waits for it.
    Board(borg::board::cli::Args),
    /// Plan the pull-request checks a tree declares, or run them on the
    /// fleet and show each result.
    Checks(borg::checks::cli::Args),
    /// Prepare a hash-only registration request; does not grant fleet access.
    RegisterClient {
        #[arg(long)]
        name: String,
        #[arg(long)]
        token_file: PathBuf,
        #[arg(long)]
        request_file: PathBuf,
    },
    /// Update this host's borg (and, with --runner-only, just its actions-runner).
    /// Downloads and verifies the release, drains the service, swaps the binary
    /// (keeping borg.prev), restarts it, and rolls back if it does not come up.
    Update(UpdateArgs),
    /// Read and change burst capacity on a running queen through its
    /// authenticated control API. Every change needs a reason and is audited.
    QueenCtl(QueenCtlArgs),
    /// Run or administer the queen (the coordinator).
    Queen {
        #[command(subcommand)]
        command: QueenCommand,
    },
    /// Work with configuration files.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Parse and validate a queen (default) or drone config, TOML or JSON, and
    /// print the effective configuration with every default filled in.
    Check {
        /// The config file.
        path: PathBuf,
        /// Read it as a drone config instead of a queen config.
        #[arg(long)]
        drone: bool,
    },
    /// Write one file of a private repository at a git ref to `--out`, read
    /// with the queen config's contents-read App (`mirror_auth`, else
    /// `supersede_janitor.compare_auth`). Delivers the queen config privately.
    Fetch {
        /// The queen config whose App credentials to use.
        #[arg(long, default_value = "/etc/borg/queen.json")]
        config: PathBuf,
        /// Bare repository name in `github.org`.
        #[arg(long, default_value = "mono")]
        repo: String,
        #[arg(long, default_value = "main")]
        git_ref: String,
        #[arg(long, default_value = "config/borg/queen.json")]
        path: String,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Args)]
struct UpdateArgs {
    /// Updater configuration (root-owned).
    #[arg(long, default_value = borg::update::config::DEFAULT_DRONE_CONFIG)]
    config: PathBuf,
    /// Install exactly this version (default: the newest release).
    #[arg(long)]
    version: Option<String>,
    /// Only report what would change.
    #[arg(long)]
    check: bool,
    /// Update only the pinned actions-runner; no restart.
    #[arg(long, conflicts_with = "version")]
    runner_only: bool,
    /// Read the target version from the drone's update request and leave a
    /// result for it (how the update path unit runs this).
    #[arg(long)]
    from_request: bool,
    /// Print the outcome as JSON.
    #[arg(long)]
    json: bool,
}

/// A unit scope on the command line.
#[derive(Clone, Copy, clap::ValueEnum)]
enum ScopeArg {
    Deploy,
    Main,
    Pr,
}

impl From<ScopeArg> for borg::classes::Scope {
    fn from(s: ScopeArg) -> Self {
        match s {
            ScopeArg::Deploy => Self::Deploy,
            ScopeArg::Main => Self::Main,
            ScopeArg::Pr => Self::Pr,
        }
    }
}

#[derive(Args)]
struct RunArgs {
    /// Queen base URL. Without it the command simply runs here.
    #[arg(long, env = "BORG_QUEEN")]
    queen: Option<String>,
    /// Additional configured Queen endpoints allowed as 307 redirect targets.
    #[arg(long = "queen-url", env = "BORG_QUEEN_URLS", value_delimiter = ',')]
    queen_urls: Vec<String>,
    /// File holding the client token (from `borg queen enroll-client`).
    /// Default: BORG_CLIENT_TOKEN, else ~/.config/borg/client-token.
    #[arg(long, env = "BORG_CLIENT_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Run against the staged content (`git write-tree`), for pre-commit hooks.
    /// Default is HEAD's tree.
    #[arg(long, conflicts_with = "tree")]
    index: bool,
    /// Run against this tree or commit instead.
    #[arg(long)]
    tree: Option<String>,
    /// Repository as owner/name (default: from the origin remote).
    #[arg(long)]
    repo: Option<String>,
    /// Platform the command needs (default: this machine's, e.g. linux-x86_64).
    #[arg(long)]
    platform: Option<String>,
    /// Runner class that sizes the unit.
    #[arg(long, default_value = "medium")]
    class: String,
    /// Digest of the toolchain the result depends on (part of the cache key).
    #[arg(long, env = "BORG_TOOLCHAIN", default_value = "")]
    toolchain: String,
    /// Time limit for the command on the fleet, in seconds.
    #[arg(long)]
    timeout: Option<u64>,
    /// Run even if an identical command already passed for this tree.
    #[arg(long)]
    force: bool,
    /// Priority scope of the unit; the client token's maximum applies.
    #[arg(long, env = "BORG_RUN_SCOPE", value_enum, default_value = "pr")]
    scope: ScopeArg,
    /// Require fleet execution; infrastructure failures exit 125 without running here.
    #[arg(long, env = "BORG_RUN_REMOTE_ONLY")]
    remote_only: bool,
    /// Write a JSON execution result to this file, separately from command stdout.
    #[arg(long)]
    result_file: Option<PathBuf>,
    /// Seconds to wait for a drone before fallback (or failure with --remote-only).
    #[arg(long, env = "BORG_RUN_WAIT_SECS", default_value_t = 60)]
    wait_secs: u64,
    /// Upload a git bundle of the tree (since the merge base with origin/main)
    /// to the queen when no remote has it, so a drone can get it. Nothing is
    /// pushed anywhere.
    #[arg(long, env = "BORG_PUBLISH")]
    publish: bool,
    /// The command and its arguments.
    #[arg(last = true, required = true)]
    argv: Vec<String>,
}

#[derive(Args)]
struct StatusArgs {
    /// Show work units and local builds (the only view; accepted so the
    /// command reads as what it shows).
    #[arg(long)]
    units: bool,
    /// Queen base URL. Without it only this host's admission is shown.
    #[arg(long, env = "BORG_QUEEN")]
    queen: Option<String>,
    /// Client token file, for the placement record of your own queued units
    /// (same defaults as `borg run`).
    #[arg(long, env = "BORG_CLIENT_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// The local drone's admission socket.
    #[arg(long, env = "BORG_ADMISSION_SOCKET")]
    socket: Option<PathBuf>,
    /// Print the report as JSON instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct ReportArgs {
    /// Fetch from a running queen, e.g. http://queen.internal:8080
    #[arg(long, conflicts_with = "config", required_unless_present = "config")]
    queen: Option<String>,
    /// Read the queen's SQLite file directly (run on the queen host).
    #[arg(long)]
    config: Option<PathBuf>,
    /// Look back this many hours (capped by the queen's retention).
    #[arg(long, default_value_t = 24)]
    since_hours: u32,
    /// Rows in the by-job and by-step lists.
    #[arg(long, default_value_t = 20)]
    limit: usize,
    /// Print the JSON report instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct HistoryArgs {
    /// Fetch from a running queen, e.g. http://queen.internal:8080.
    #[arg(long, env = "BORG_QUEEN")]
    queen: String,
    /// GitHub workflow run id to inspect.
    #[arg(long)]
    run_id: u64,
    /// Print the complete response as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct ExplainArgs {
    /// Work-unit id or configured runner label.
    key: String,
    /// Read queue timings for a GitHub job ID, with KEY set to owner/repo.
    #[arg(long, requires = "config", conflicts_with = "queen")]
    job: Option<u64>,
    /// Fetch from a running queen.
    #[arg(long, conflicts_with = "config", required_unless_present = "config")]
    queen: Option<String>,
    /// Read the queen's SQLite file directly as a local operator.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Client token file for a remote unit query (same defaults as `borg run`).
    #[arg(long, env = "BORG_CLIENT_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Print the typed JSON history instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct QueenCtlArgs {
    /// Queen base URL. Default: `http://<listen>` from --config.
    #[arg(long, env = "BORG_QUEEN")]
    queen: Option<String>,
    /// Additional configured Queen endpoints allowed as 307 redirect targets.
    #[arg(long = "queen-url", env = "BORG_QUEEN_URLS", value_delimiter = ',')]
    queen_urls: Vec<String>,
    /// The queen's config, for its URL and `control.token_path` when --queen
    /// or --token-file are not given (on the queen host).
    #[arg(
        long,
        env = "BORG_QUEEN_CONFIG",
        default_value = "/etc/borg/queen.json"
    )]
    config: PathBuf,
    /// File holding the control token. Default: BORG_CONTROL_TOKEN, else
    /// `control.token_path` from --config.
    #[arg(long, env = "BORG_CONTROL_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Who is making the change, recorded in the audit log. Default:
    /// BORG_ACTOR, else `$USER@<hostname>`.
    #[arg(long, env = "BORG_ACTOR")]
    actor: Option<String>,
    /// Print JSON instead of text.
    #[arg(long)]
    json: bool,
    #[command(subcommand)]
    command: QueenCtlCommand,
}

#[derive(Subcommand)]
enum QueenCtlCommand {
    /// Burst state, effective settings with their source, spend against the
    /// budget, capacity per class, and the newest audit entries.
    Status,
    /// Change burst settings (within the ceilings in the queen config).
    Burst {
        #[command(subcommand)]
        command: BurstCtlCommand,
    },
    /// Control writes, newest first.
    Audit {
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
}

#[derive(Subcommand)]
enum BurstCtlCommand {
    /// Let burst create drones.
    On {
        #[arg(long)]
        reason: String,
    },
    /// Stop creating drones; the queen drains and deletes the ones it made
    /// once they hold no lease.
    Off {
        #[arg(long)]
        reason: String,
    },
    /// Set max_drones and/or the drone-hour budgets.
    Set {
        #[arg(long)]
        max_drones: Option<u32>,
        #[arg(long)]
        drone_hours_per_day: Option<f64>,
        #[arg(long)]
        drone_hours_per_month: Option<f64>,
        #[arg(long)]
        reason: String,
    },
    /// Close the enrollment circuit breaker after fixing why burst VMs did
    /// not enroll; the queen creates burst VMs again.
    ResetBreaker {
        #[arg(long)]
        reason: String,
    },
    /// Drop overrides so the configured values apply again.
    Clear {
        /// enabled, max-drones, drone-hours-per-day, drone-hours-per-month.
        #[arg(required = true, value_enum)]
        knobs: Vec<KnobArg>,
        #[arg(long)]
        reason: String,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum KnobArg {
    Enabled,
    MaxDrones,
    DroneHoursPerDay,
    DroneHoursPerMonth,
}

impl From<KnobArg> for borg::control::Knob {
    fn from(k: KnobArg) -> Self {
        match k {
            KnobArg::Enabled => Self::Enabled,
            KnobArg::MaxDrones => Self::MaxDrones,
            KnobArg::DroneHoursPerDay => Self::DroneHoursPerDay,
            KnobArg::DroneHoursPerMonth => Self::DroneHoursPerMonth,
        }
    }
}

/// `borg queen-ctl`: resolve the URL, token and actor, then call the API.
async fn queen_ctl(a: QueenCtlArgs) -> Result<()> {
    let cfg = if a.queen.is_none()
        || (a.token_file.is_none() && std::env::var_os("BORG_CONTROL_TOKEN").is_none())
    {
        Some(QueenConfig::load(&a.config).with_context(|| {
            format!(
                "read {} (or give --queen and --token-file)",
                a.config.display()
            )
        })?)
    } else {
        None
    };
    let base = match (&a.queen, &cfg) {
        (Some(u), _) => u.trim_end_matches('/').to_owned(),
        (None, Some(c)) => format!("http://{}", c.listen),
        (None, None) => bail!("give --queen"),
    };
    let mut queen_urls = vec![base.clone()];
    if let Some(advertise_url) = cfg
        .as_ref()
        .and_then(|config| config.leadership.as_ref())
        .and_then(|leadership| leadership.advertise_url.as_ref())
        && !queen_urls.contains(advertise_url)
    {
        queen_urls.push(advertise_url.clone());
    }
    for url in &a.queen_urls {
        if !queen_urls.contains(url) {
            queen_urls.push(url.clone());
        }
    }
    let token = if let Some(p) = &a.token_file {
        borg::control::load_token(p).map_err(|e| anyhow::anyhow!(e))?
    } else if let Ok(t) = std::env::var("BORG_CONTROL_TOKEN") {
        t.trim().to_owned()
    } else {
        let path = cfg
            .as_ref()
            .and_then(|c| c.control.as_ref())
            .map(|c| c.token_path.clone())
            .context("the queen config has no control block; give --token-file")?;
        borg::control::load_token(&path).map_err(|e| anyhow::anyhow!(e))?
    };
    let actor = a.actor.clone().unwrap_or_else(|| {
        let user = std::env::var("USER").unwrap_or_else(|_| "unknown".to_owned());
        let host = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
            .map(|h| h.trim().to_owned())
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "unknown-host".to_owned());
        format!("{user}@{host}")
    });
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let send = |req: reqwest::RequestBuilder| {
        let http = &http;
        let token = &token;
        let queen_urls = &queen_urls;
        async move {
            let resp =
                borg::queen_redirect::send_to_queen(http, req.bearer_auth(token), queen_urls)
                    .await
                    .map_err(anyhow::Error::msg)?;
            let status = resp.status();
            let body = resp.text().await?;
            if !status.is_success() {
                bail!("queen answered {status}: {body}");
            }
            serde_json::from_str::<serde_json::Value>(&body).context("decode queen response")
        }
    };
    let write =
        |w: borg::control::BurstWrite| http.post(format!("{base}/v1/control/burst")).json(&w);
    let body = |reason: String| borg::control::BurstWrite {
        actor: actor.clone(),
        reason,
        ..borg::control::BurstWrite::default()
    };
    let (out, audit_only) = match a.command {
        QueenCtlCommand::Status => (
            send(http.get(format!("{base}/v1/control/burst"))).await?,
            false,
        ),
        QueenCtlCommand::Audit { limit } => (
            send(http.get(format!("{base}/v1/control/audit?limit={limit}"))).await?,
            true,
        ),
        QueenCtlCommand::Burst {
            command: BurstCtlCommand::ResetBreaker { reason },
        } => (
            send(
                http.post(format!("{base}/v1/control/burst/reset-breaker"))
                    .json(&borg::control::BreakerReset {
                        actor: actor.clone(),
                        reason,
                    }),
            )
            .await?,
            false,
        ),
        QueenCtlCommand::Burst { command } => {
            let w = match command {
                BurstCtlCommand::On { reason } => borg::control::BurstWrite {
                    enabled: Some(true),
                    ..body(reason)
                },
                BurstCtlCommand::Off { reason } => borg::control::BurstWrite {
                    enabled: Some(false),
                    ..body(reason)
                },
                BurstCtlCommand::Set {
                    max_drones,
                    drone_hours_per_day,
                    drone_hours_per_month,
                    reason,
                } => borg::control::BurstWrite {
                    max_drones,
                    drone_hours_per_day,
                    drone_hours_per_month,
                    ..body(reason)
                },
                BurstCtlCommand::Clear { knobs, reason } => borg::control::BurstWrite {
                    clear: knobs.into_iter().map(Into::into).collect(),
                    ..body(reason)
                },
                BurstCtlCommand::ResetBreaker { .. } => {
                    bail!("reset-breaker is handled above")
                }
            };
            (send(write(w)).await?, false)
        }
    };
    if a.json {
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else if audit_only {
        for line in borg::control::render_audit(&out) {
            println!("{line}");
        }
    } else {
        for line in borg::control::render_status(&out) {
            println!("{line}");
        }
    }
    Ok(())
}

#[derive(Args)]
struct ConfigArg {
    /// Path to the queen's config file (TOML or JSON).
    #[arg(long, env = "BORG_QUEEN_CONFIG")]
    config: PathBuf,
}

#[derive(Subcommand)]
enum QueenCommand {
    /// Poll the queue, mint runners and serve the drone API.
    Run(ConfigArg),
    /// Initialize the hash-only shared authority object exactly once from this
    /// Queen's existing SQLite authority records.
    Authority {
        #[command(subcommand)]
        command: QueenAuthorityCommand,
    },
    /// Enroll a drone. Prints only the one-time token on stdout (messages go
    /// to stderr), so `TOKEN=$(borg queen enroll ...)` is safe.
    Enroll {
        #[command(flatten)]
        config: ConfigArg,
        /// Drone name: lowercase letters, digits and dashes.
        name: String,
    },
    /// Revoke a temporary client without removing its replay tombstone.
    RevokeClient {
        #[command(flatten)]
        config: ConfigArg,
        name: String,
    },
    /// Approve a reviewed hash-only request as a temporary PR client.
    ApproveClient {
        #[command(flatten)]
        config: ConfigArg,
        #[arg(long)]
        request_file: PathBuf,
        #[arg(long, default_value_t = 3600)]
        lifetime_secs: u32,
    },
    /// Enroll a client locally and print its one-time token.
    EnrollClient {
        #[command(flatten)]
        config: ConfigArg,
        /// Client name: lowercase letters, digits and dashes.
        name: String,
        /// Highest unit scope this client may submit.
        #[arg(long, value_enum, default_value = "pr")]
        max_scope: ScopeArg,
    },
    /// Stop granting a drone new leases (running jobs finish).
    Quarantine {
        #[command(flatten)]
        config: ConfigArg,
        /// Why the drone is quarantined; shown in `/status`.
        #[arg(long, default_value = "operator")]
        reason: String,
        /// Drone name.
        name: String,
    },
    /// Administer the quorum rollout gate.
    Rollout {
        #[command(subcommand)]
        command: RolloutCommand,
    },
    /// Lift a quarantine.
    Release {
        #[command(flatten)]
        config: ConfigArg,
        /// Drone name.
        name: String,
    },
    /// List or remove enrolled drones.
    Drone {
        #[command(subcommand)]
        command: QueenDroneCommand,
    },
}

#[derive(Subcommand)]
enum QueenAuthorityCommand {
    /// Create the shared authority object only if it is still absent.
    Bootstrap(ConfigArg),
}

#[derive(Subcommand)]
enum QueenDroneCommand {
    /// Show every enrolled drone: state, last heartbeat, host and size.
    List(ConfigArg),
    /// Remove a drone: revokes its token and drops its unfinished leases.
    Remove {
        #[command(flatten)]
        config: ConfigArg,
        name: String,
    },
}

#[derive(Subcommand)]
enum RolloutCommand {
    /// Halt the current rollout now and tell every drone the previous version.
    Halt {
        #[command(flatten)]
        config: ConfigArg,
        #[arg(long, default_value = "operator")]
        reason: String,
    },
    /// Forget the current rollout so the next pass starts it over (use after
    /// fixing the cause of a halt, to retry the same target).
    Reset(ConfigArg),
}

#[derive(Args)]
struct DroneConfigArg {
    /// Path to the drone's config file (TOML or JSON).
    #[arg(long, env = "BORG_DRONE_CONFIG")]
    config: PathBuf,
    /// File holding the enrollment token (overrides `token_file` in the config).
    #[arg(long)]
    token_file: Option<PathBuf>,
}

#[derive(Subcommand)]
#[allow(
    clippy::large_enum_variant,
    reason = "parsed once at startup; boxing a clap Args payload only adds noise"
)]
enum DroneCommand {
    /// Heartbeat to the queen and run the leases it grants.
    Run(DroneConfigArg),
    /// Install this host as a drone (systemd unit or LaunchDaemon).
    Install(InstallArgs),
    /// Print the actions-runner this build pins, as the `runner` block of a
    /// release manifest.
    RunnerPins,
    /// Internal helper: reap detached processes bearing an exact lease mark.
    #[command(hide = true)]
    ReapLeaseProcesses {
        #[arg(long)]
        mark: String,
    },
}

#[derive(Args)]
struct InstallArgs {
    /// Queen base URL, e.g. https://queen.example.test:8443
    #[arg(long)]
    queen: String,
    /// Additional queen base URLs, tried after `--queen` fails repeatedly.
    #[arg(long = "queen-url", action = clap::ArgAction::Append)]
    queen_urls: Vec<String>,
    /// Consecutive heartbeat failures before trying the next queen URL.
    #[arg(long, default_value_t = 3)]
    heartbeat_failures: u32,
    /// Enrollment token from `borg queen enroll`. Prefer `--token-file`: a
    /// token on the command line is visible in `ps`.
    #[arg(long, env = "BORG_DRONE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// File holding the enrollment token.
    #[arg(long, conflicts_with = "token")]
    token_file: Option<PathBuf>,
    /// PEM CA certificate that signs the queen's certificate (pins the CA).
    #[arg(long)]
    ca_cert: Option<PathBuf>,
    /// Allow a plain http:// queen URL (trusted network only).
    #[arg(long)]
    allow_insecure: bool,
    /// Owner cap: most vCPUs this host lends.
    #[arg(long)]
    max_vcpu: Option<u32>,
    /// Owner cap: most memory (MiB) this host lends.
    #[arg(long)]
    max_mem_mib: Option<u64>,
    /// Owner cap: most concurrent leases.
    #[arg(long)]
    max_leases: Option<u32>,
    /// Account the drone daemon runs as (Linux: created if missing; macOS: must
    /// exist). It owns the config and the enrollment token.
    #[arg(long, default_value = "borg")]
    run_as: String,
    /// Linux: the separate unprivileged account leases run as, so job code
    /// cannot read the drone's token (created if missing).
    #[arg(long, default_value = "borg-job")]
    job_user: String,
    /// Run leases as the daemon's own account (they can then read its token).
    #[arg(long)]
    no_job_user: bool,
    /// Where host caches live (default: under the job user's home).
    #[arg(long)]
    cache_root: Option<PathBuf>,
    /// Take ownership of an existing --cache-root, keeping its contents (for
    /// example a host's warm compile cache).
    #[arg(long, requires = "cache_root")]
    adopt_cache: bool,
    /// Add this label to every runner the drone registers; repeatable.
    #[arg(long = "extra-label")]
    extra_labels: Vec<String>,
    /// `shared` (default), `deploy`, `deploy-only` or `pr-only`: a deploy
    /// drone runs only deploy and main jobs, a deploy-only drone only deploy
    /// jobs, a pr-only drone only pull-request jobs, a shared drone never runs
    /// deploy jobs.
    #[arg(long, value_parser = parse_trust, default_value = "shared")]
    trust: borg::classes::Trust,
    /// Start standby deploy runners after this many seconds without a queen
    /// answer; 0 turns fail-open off.
    #[arg(long, default_value_t = 120)]
    fail_open_after_secs: u64,
    /// KEY=VALUE injected into every lease's environment; repeatable.
    #[arg(long = "runner-env", value_parser = parse_env_pair)]
    runner_env: Vec<(String, String)>,
    /// Absolute path of a .sh script run when a job starts.
    #[arg(long)]
    job_started_hook: Option<PathBuf>,
    /// Absolute path of a .sh script run when a job completes.
    #[arg(long)]
    job_completed_hook: Option<PathBuf>,
    /// Install under this root instead of / (staging and tests).
    #[arg(long, default_value = "/")]
    root: PathBuf,
    /// Keep a host-local bare git mirror of this repository (owner/name);
    /// repeatable. Jobs get its path in BORG_GIT_MIRROR_<OWNER>_<NAME>.
    #[arg(long = "git-mirror")]
    git_mirrors: Vec<String>,
    /// Where mirrors fetch from (default https://github.com). Use an ssh base
    /// such as git@host: with a read-only deploy key for private repositories.
    #[arg(long)]
    git_remote_base: Option<String>,
    /// Release manifest `borg update` reads (default: the public release).
    #[arg(long)]
    update_manifest_url: Option<String>,
    /// Do not install the self-update units.
    #[arg(long)]
    no_self_update: bool,
    /// Reclaim-only drone: heartbeats, self-updates, reclaims disk and
    /// reports it, never takes a lease (shared hosts where people build by hand).
    #[arg(long)]
    reclaim_only: bool,
    /// Print what would change without changing anything.
    #[arg(long)]
    dry_run: bool,
}

fn parse_trust(s: &str) -> Result<borg::classes::Trust, String> {
    serde_json::from_value(serde_json::Value::from(s))
        .map_err(|_| "expected shared, deploy, deploy-only or pr-only".to_owned())
}

fn parse_env_pair(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .ok_or_else(|| "expected KEY=VALUE".to_owned())
}

async fn private_key(cfg: &QueenConfig) -> Result<Vec<u8>> {
    if let Some(resource) = &cfg.github.private_key_secret {
        let credentials_path = cfg
            .leadership
            .as_ref()
            .and_then(|settings| settings.credentials_path.as_deref());
        let token = gcp_token_provider(credentials_path)?;
        return borg::gcp_secret_manager::SecretManagerClient::new(token)?
            .fetch(resource)
            .await
            .with_context(|| format!("read GitHub App key from Secret Manager resource {resource}"))
            .map(String::into_bytes);
    }
    match &cfg.github.private_key_path {
        Some(path) => {
            std::fs::read(path).with_context(|| format!("read private key {}", path.display()))
        }
        None => std::env::var("BORG_APP_PRIVATE_KEY")
            .map(String::into_bytes)
            .context(
                "set github.private_key_path, github.private_key_secret, or BORG_APP_PRIVATE_KEY",
            ),
    }
}

/// What the janitor's read credential (`compare_auth`) may do: ancestry
/// compares and pull-request lookups by branch.
static JANITOR_READ_PERMISSIONS: std::sync::LazyLock<serde_json::Value> =
    std::sync::LazyLock::new(|| serde_json::json!({"contents": "read", "pull_requests": "read"}));

/// The token that cancels and re-runs: the janitor's `token_path`, else
/// `BORG_JANITOR_TOKEN`, else the queen's own App installation token (the
/// App then needs Actions: write). Host-lost reruns use it with or without a
/// janitor.
fn janitor_token(
    token_path: Option<&std::path::Path>,
    cfg: &QueenConfig,
    app_private_key: &[u8],
    rate_limit: borg::github::RateLimit,
) -> Result<TokenSource> {
    let raw = match token_path {
        Some(path) => Some(
            std::fs::read_to_string(path)
                .with_context(|| format!("read janitor token {}", path.display()))?,
        ),
        None => std::env::var("BORG_JANITOR_TOKEN").ok(),
    };
    match raw {
        Some(raw) => {
            let token = raw.trim();
            if token.is_empty() {
                bail!("the janitor token is empty");
            }
            Ok(TokenSource::Static(borg::secret::Secret::new(token)))
        }
        None => Ok(TokenSource::App(Arc::new(
            GithubClient::new(
                &cfg.github.api_base,
                &cfg.github.org,
                &cfg.github.app_id,
                app_private_key,
            )?
            .with_rate_limit(rate_limit),
        ))),
    }
}

fn shared_leadership(cfg: &QueenConfig) -> bool {
    cfg.leadership
        .as_ref()
        .is_some_and(|settings| settings.enabled)
}

/// With shared leadership only the active Queen daemon can publish a
/// credential change, so the command is sent to the daemon on this host.
async fn admin_request(
    cfg: &QueenConfig,
    request: &borg::admin_socket::AdminRequest,
) -> Result<borg::admin_socket::AdminReply> {
    borg::admin_socket::request(&borg::admin_socket::socket_path(&cfg.db_path), request).await
}

async fn open_store(cfg: &QueenConfig) -> Result<Store> {
    let store = Store::open(&cfg.db_path)
        .await
        .with_context(|| format!("open {}", cfg.db_path.display()))?;
    if cfg
        .leadership
        .as_ref()
        .is_some_and(|settings| settings.enabled)
    {
        store.set_authority_ready(false);
    }
    Ok(store)
}

fn gcp_token_provider(credentials_path: Option<&Path>) -> Result<Arc<dyn GcsTokenProvider>> {
    let metadata_auth = std::env::var("BORG_GCS_USE_METADATA")
        .is_ok_and(|value| matches!(value.as_str(), "1" | "true" | "yes"));
    let env_path = std::env::var_os("BORG_GCS_CREDENTIALS_PATH").map(PathBuf::from);
    let credentials_path = env_path.as_deref().or(credentials_path);
    let token: Arc<dyn GcsTokenProvider> = match credentials_path {
        Some(path) if !metadata_auth => {
            Arc::new(borg::gce::GoogleAccessTokenProvider::from_key_file(
                path,
                borg::gce::CLOUD_PLATFORM_SCOPE,
            )?)
        }
        _ => Arc::new(MetadataTokenProvider::new()?),
    };
    Ok(token)
}

fn gcs_object_store(settings: &borg::config::LeadershipSettings) -> Result<Arc<GcsObjectStore>> {
    let token = gcp_token_provider(settings.credentials_path.as_deref())?;
    Ok(Arc::new(
        GcsObjectStore::new(settings.bucket.clone(), token)
            .context("configure shared Queen GCS store")?,
    ))
}

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = term.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn bootstrap_shared_authority(path: &Path) -> Result<()> {
    let cfg = QueenConfig::load(path)?;
    let settings = cfg
        .leadership
        .as_ref()
        .context("leadership config is required to bootstrap shared authority")?;
    let store = Store::open_bootstrap_source(&cfg.db_path)
        .await
        .with_context(|| format!("open existing Queen database {}", cfg.db_path.display()))?;
    let objects = gcs_object_store(settings)?;
    let authority = borg::authority::GcsAuthorityObjectStore::new(objects);
    let generation = borg::authority::bootstrap(&authority, &store)
        .await
        .context("create shared Queen authority object")?;
    println!("Created shared authority object at generation {generation:?}");
    Ok(())
}

async fn run_queen(path: &Path) -> Result<()> {
    let cfg = QueenConfig::load(path)?;
    let app_private_key = private_key(&cfg).await?;
    let github = GithubClient::new(
        &cfg.github.api_base,
        &cfg.github.org,
        &cfg.github.app_id,
        &app_private_key,
    )?;
    let store = open_store(&cfg).await?;
    let shared_leadership =
        if let Some(settings) = cfg.leadership.as_ref().filter(|settings| settings.enabled) {
            store.set_authority_ready(false);
            let objects = gcs_object_store(settings)?;
            let lease_store: Arc<dyn LeaseStore> = Arc::new(GcsLeaseStore::new(objects.clone()));
            let authority_store: Arc<dyn borg::authority::AuthorityObjectStore> =
                Arc::new(borg::authority::GcsAuthorityObjectStore::new(objects));
            let advertise_url = settings
                .advertise_url
                .clone()
                .context("leadership.advertise_url")?;
            Some((
                settings.lease_settings(),
                advertise_url,
                lease_store,
                authority_store,
            ))
        } else {
            None
        };
    let mut gce = None;
    if let Some(b) = cfg.burst.as_ref() {
        if b.provisions() {
            // Validation guarantees the paths are set (the OAuth client only
            // while burst is configured on; a create without it is refused);
            // they must also be readable now, so a misconfigured queen fails
            // at start and not at the first create.
            let g = b.gce();
            for (name, path, required) in [
                (
                    "tailscale_oauth_path",
                    g.tailscale_oauth_path.as_ref(),
                    b.enabled,
                ),
                (
                    "toolchain_script_path",
                    g.toolchain_script_path.as_ref(),
                    true,
                ),
            ] {
                let Some(path) = path else {
                    if required {
                        anyhow::bail!("burst live path missing: burst.gce.{name}");
                    }
                    continue;
                };
                std::fs::metadata(path)
                    .with_context(|| format!("burst.gce.{name}: {}", path.display()))?;
            }
            let key = g.credentials_path.as_ref().context("credentials_path")?;
            let client = GceClient::from_key_file(key, &g.project, &g.api_base)
                .with_context(|| format!("burst.gce.credentials_path: {}", key.display()))?;
            tracing::info!(
                "burst capacity LIVE (configured enabled={}; control overrides may change it): up to {} VMs from instance template {} in {} ({}), {} drone-hours/day, {} /month",
                b.enabled,
                b.max_drones,
                g.instance_template
                    .as_deref()
                    .unwrap_or("<none: nothing will be created>"),
                g.project,
                g.zones.join(","),
                b.budget.drone_hours_per_day,
                b.budget.drone_hours_per_month,
            );
            gce = Some(client);
        } else {
            tracing::info!(
                "burst capacity enabled (dry-run: decisions are logged as burst_would_* health events; no VM is created), max {} drones, {} drone-hours/day, {} /month",
                b.max_drones,
                b.budget.drone_hours_per_day,
                b.budget.drone_hours_per_month,
            );
        }
    }
    // Host-lost reruns use the janitor's credential when one is configured,
    // else the queen's own App token (which then needs Actions: write).
    let actions_token = janitor_token(
        cfg.supersede_janitor
            .as_ref()
            .and_then(|j| j.token_path.as_deref()),
        &cfg,
        &app_private_key,
        github.rate_limit(),
    )?;
    let host_lost = {
        let token = actions_token.clone();
        let rate_limit = token.rate_limit();
        tracing::info!(
            rerun = cfg.host_lost.rerun,
            dry_run = cfg.host_lost.dry_run,
            "host-lost reruns enabled"
        );
        borg::hostlost::HostLostRerunner::new(&cfg.github.api_base, token, cfg.host_lost.clone())?
            .with_rate_limit(rate_limit)
    };
    let mut requeuer = None;
    let janitor = match &cfg.supersede_janitor {
        Some(settings) => {
            let token = actions_token.clone();
            let rate_limit = token.rate_limit();
            let mode = if settings.dry_run {
                "dry-run"
            } else {
                "cancelling"
            };
            let credential_kind = match token {
                TokenSource::Static(_) => "static",
                TokenSource::App(_) => "App installation",
            };
            tracing::info!("supersede janitor enabled ({mode}, {credential_kind} credential)");
            if cfg.preemption.is_some() {
                requeuer = Some(
                    Requeuer::with_token_source(&cfg.github.api_base, token.clone(), settings)?
                        .with_rate_limit(rate_limit.clone()),
                );
            }
            let janitor =
                Janitor::with_token_source(&cfg.github.api_base, token, settings.clone())?
                    .with_rate_limit(rate_limit);
            Some(match &settings.compare_auth {
                Some(c) => {
                    let pem = c.private_key(std::env::var("BORG_MIRROR_APP_PRIVATE_KEY").ok())?;
                    let client =
                        GithubClient::new(&cfg.github.api_base, &cfg.github.org, &c.app_id, &pem)?;
                    tracing::info!(
                        "janitor compares read {} repositories with app {}",
                        c.repositories.len(),
                        c.app_id
                    );
                    janitor.with_compare_auth(
                        MirrorAuth::new(client, &cfg.github.org, &c.repositories)
                            .with_permissions(JANITOR_READ_PERMISSIONS.clone()),
                    )
                }
                None => janitor,
            })
        }
        None => None,
    };
    let control_token = match &cfg.control {
        Some(c) => Some(
            borg::control::load_token(&c.token_path)
                .map_err(|e| anyhow::anyhow!("control.token_path: {e}"))?,
        ),
        None => None,
    };
    let started_at = time::OffsetDateTime::now_utc().unix_timestamp();
    let build = tokio::task::spawn_blocking(move || borg::queen::QueenBuild::current(started_at))
        .await
        .context("hash the running queen binary")?;
    tracing::info!(?build, "queen build");
    let mut queen = Queen::new(cfg, store, github).with_build(build);
    if let Some(token) = control_token {
        tracing::info!("control API enabled");
        queen = queen.with_control_token(&token);
    }
    if let Some(client) = gce {
        queen = queen.with_gce(client);
    }
    if let Some(j) = janitor {
        queen = queen.with_janitor(j);
    }
    if let Some(r) = requeuer {
        queen = queen.with_requeuer(r);
    }
    queen = queen.with_host_lost(host_lost);
    if let Some(settings) = &queen.config().mirror_auth {
        let pem = settings.private_key(std::env::var("BORG_MIRROR_APP_PRIVATE_KEY").ok())?;
        let client = GithubClient::new(
            &queen.config().github.api_base,
            &queen.config().github.org,
            &settings.app_id,
            &pem,
        )?;
        let mirror = MirrorAuth::new(client, &queen.config().github.org, &settings.repositories);
        tracing::info!(
            "git mirror credentials enabled for {} repositories",
            settings.repositories.len()
        );
        queen = queen.with_mirror_auth(mirror);
    }
    if let Some(settings) = queen.config().git_copy.clone() {
        let root = settings.root.clone();
        let copy = borg::git_copy::GitCopy::open(settings)
            .with_context(|| format!("open git copy at {}", root.display()))?;
        tracing::info!("git copy enabled at {}", root.display());
        queen = queen.with_git_copy(copy);
    }
    let mut shutdown = Box::pin(wait_for_shutdown());
    let mut shared_runtime = None;
    let leadership = if let Some((settings, advertise_url, lease_store, authority_store)) =
        shared_leadership
    {
        queen = queen.with_shared_leadership(advertise_url.clone());
        shared_runtime = Some((settings, advertise_url, lease_store, authority_store));
        None
    } else if let Some(settings) = &queen.config().local_leader {
        let db_path = &queen.config().db_path;
        let lease_store: Arc<dyn LeaseStore> = Arc::new(queen.store().clone());
        let (guard, leader) = tokio::select! {
            () = &mut shutdown => return Ok(()),
            result = borg::local_lead::LocalLeader::acquire(db_path, lease_store.as_ref(), settings) =>
                result.context("acquire local Queen leadership")?,
        };
        let monitor = guard.monitor();
        queen = queen.with_local_leader(guard);
        Some((lease_store, leader, monitor))
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind(queen.config().listen)
        .await
        .with_context(|| format!("bind {}", queen.config().listen))?;
    // The address bound, not the one configured: with port 0 the kernel
    // picks the port, and this line is how a caller learns it.
    let bound = listener.local_addr().context("read the bound address")?;
    tracing::info!("queen listening on {bound}");
    let queen = Arc::new(queen);
    let store = queen.store().clone();
    let admin_socket = shared_runtime.as_ref().map(|_| {
        let path = borg::admin_socket::socket_path(&queen.config().db_path);
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(error) = borg::admin_socket::serve(store, path).await {
                tracing::error!(%error, "queen administration socket stopped");
            }
        })
    });
    let (failed, mut failure) = tokio::sync::oneshot::channel();
    let served = api::serve(Arc::clone(&queen), listener, async move {
        if let Some((settings, advertise_url, lease_store, authority_store)) = shared_runtime {
            let reason = tokio::select! {
                () = &mut shutdown => return,
                reason = borg::leadership::run_shared(
                    Arc::clone(&queen),
                    settings,
                    advertise_url,
                    lease_store,
                    authority_store,
                ) => reason,
            };
            store.set_authority_ready(false);
            let _ = failed.send(reason);
        } else if let Some((lease_store, leader, monitor)) = leadership {
            let reason = tokio::select! {
                () = &mut shutdown => return,
                () = monitor.leadership_lost(lease_store, leader) => "Queen leadership lost",
                () = store.authority_failed() => "Queen authority publication failed",
            };
            store.set_authority_ready(false);
            let _ = failed.send(reason);
        } else {
            shutdown.await;
        }
    })
    .await;
    if let Some(task) = admin_socket {
        task.abort();
    }
    served?;
    // Preserve graceful draining, but let restart-on-failure supervisors
    // distinguish lost authority from an operator-requested shutdown.
    if let Ok(reason) = failure.try_recv() {
        bail!("{reason}");
    }
    Ok(())
}

async fn enroll_drone(path: &Path, name: &str) -> Result<()> {
    let cfg = QueenConfig::load(path)?;
    let one_time_code = if shared_leadership(&cfg) {
        let request = borg::admin_socket::AdminRequest::EnrollDrone {
            name: name.to_owned(),
        };
        match admin_request(&cfg, &request).await? {
            borg::admin_socket::AdminReply::Token(token) => token,
            reply => bail!("unexpected reply from the Queen: {reply:?}"),
        }
    } else {
        let store = open_store(&cfg).await?;
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        admin::enroll_drone(&store, name, now).await?
    };
    eprintln!("Enrolled drone {name}. The token is shown once; the queen stores only its hash.");
    // stdout carries the token and nothing else.
    println!("{one_time_code}");
    Ok(())
}

async fn report(a: ReportArgs) -> Result<()> {
    let window = i64::from(a.since_hours.max(1)) * 3600;
    let report = match (&a.queen, &a.config) {
        (Some(url), _) => {
            let url = format!(
                "{}/report?since_secs={window}&limit={}",
                url.trim_end_matches('/'),
                a.limit
            );
            reqwest::get(&url)
                .await
                .and_then(reqwest::Response::error_for_status)
                .with_context(|| format!("GET {url}"))?
                .json::<borg::telemetry::Report>()
                .await
                .context("decode report")?
        }
        (None, Some(path)) => {
            let cfg = QueenConfig::load(path)?;
            let store = open_store(&cfg).await?;
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            let rows = store
                .telemetry_since(now - window, borg::telemetry::MAX_REPORT_ROWS)
                .await?;
            let lost = store
                .host_lost_since(now - window, borg::telemetry::MAX_REPORT_ROWS)
                .await?;
            borg::telemetry::build_report(&rows, &lost, now, window, a.limit)
        }
        (None, None) => bail!("give --queen or --config"),
    };
    if a.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", borg::telemetry::render_text(&report));
    }
    Ok(())
}

async fn history(a: HistoryArgs) -> Result<()> {
    let endpoint = format!("{}/runs/{}", a.queen.trim_end_matches('/'), a.run_id);
    let response = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?
        .get(&endpoint)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .with_context(|| format!("GET {endpoint}"))?
        .json::<borg::api::RunHosts>()
        .await
        .context("decode run history")?;
    if a.json {
        println!("{}", serde_json::to_string_pretty(&response)?);
    } else {
        print!("{}", render_run_history(&response));
    }
    Ok(())
}

fn render_run_history(response: &borg::api::RunHosts) -> String {
    use std::fmt::Write as _;

    let mut output = String::new();
    let _ = writeln!(
        output,
        "Run {}: queue retention={}d, per-lease resource retention={}s",
        response.run_id, response.queue_retention_days, response.resource_retention_secs
    );
    let _ = writeln!(
        output,
        "Queue phase records: {}",
        response.queue_phases.len()
    );
    if response.queue_phases_truncated {
        let _ = writeln!(output, "  result is truncated by the API row cap");
    }
    if response.queue_phases.is_empty() {
        let _ = writeln!(
            output,
            "  none retained; this does not prove zero queue wait"
        );
    }
    for job in &response.queue_phases {
        let _ = write!(
            output,
            "  {} job {:?} {} ({}/{})",
            job.repo,
            job.job_id,
            job.job_name,
            job.class,
            job.scope.as_str()
        );
        if let Some(phases) = &job.phases {
            let _ = writeln!(
                output,
                ": total={:?}s discovery={:?}s placement={:?}s runner_pickup={:?}s burst_enrollment={:?}s",
                phases.total_secs,
                phases.discovery_secs,
                phases.placement_secs,
                phases.runner_pickup_secs,
                phases.burst_enrollment_secs
            );
        } else {
            let _ = writeln!(output, ": queue timings unavailable");
        }
    }
    let _ = writeln!(
        output,
        "Job fit evidence: {} direct repo/run/job rows",
        response.job_fit_evidence.len()
    );
    if response.job_fit_evidence_truncated {
        let _ = writeln!(output, "  result is truncated by the API row cap");
    }
    if let Some(at) = response.job_fit_pass_at {
        let _ = writeln!(output, "  latest shadow probe pass at={at}");
    }
    if response.job_fit_pass_truncated {
        let _ = writeln!(output, "  latest pass did not probe every queued job");
    }
    if response.job_fit_evidence.is_empty() {
        let _ = writeln!(
            output,
            "  unknown; no direct job-fit observations were retained"
        );
    }
    for fit in &response.job_fit_evidence {
        let job_id = fit
            .job_id
            .map_or_else(|| "unknown".to_owned(), |id| id.to_string());
        let _ = write!(
            output,
            "  {} job {} ({:?}/{:?}): status={:?}",
            fit.repo, job_id, fit.class, fit.scope, fit.status
        );
        if let Some(at) = fit.observed_at {
            let _ = write!(output, " at={at}");
        }
        if let Some(requested) = fit.requested {
            let _ = write!(output, " requested_mem={}MiB", requested.mem_mib);
        }
        if let Some(requested_disk_mib) = fit.requested_disk_mib {
            let _ = write!(output, " requested_disk={}MiB", requested_disk_mib);
        }
        if let Some(reason) = fit.unknown_reason {
            let _ = write!(output, " unknown_reason={reason:?}");
        }
        if let Some(complete) = fit.candidate_search_complete {
            let _ = write!(
                output,
                " candidates={}/{} complete={complete}",
                fit.retained_candidates.unwrap_or_default(),
                fit.total_candidates.unwrap_or_default()
            );
        }
        if !fit.rejection_reasons.is_empty() {
            let _ = write!(output, " blockers={:?}", fit.rejection_reasons);
        }
        let _ = writeln!(output);
    }
    let _ = writeln!(
        output,
        "Placement evidence: {} class/scope groups",
        response.placement_evidence.len()
    );
    if response.placement_evidence.is_empty() {
        let _ = writeln!(
            output,
            "  unknown; no retained decision evidence returned (not proof of no compatible runner)"
        );
    } else {
        let _ = writeln!(
            output,
            "  placement rows remain class/scope window-only; job fit rows above use direct job identity"
        );
        for evidence in &response.placement_evidence {
            let _ = write!(
                output,
                "  {}/{}: history_status={:?} job_specific_attribution={:?} window={:?}..{:?}",
                evidence.class,
                evidence.scope.as_str(),
                evidence.history_status,
                evidence.job_specific_attribution,
                evidence.window_start_at,
                evidence.window_end_at
            );
            if let Some(reason) = evidence.history_unknown_reason {
                let _ = write!(
                    output,
                    " reason={}",
                    match reason {
                        borg::api::RunPlacementUnknownReason::QueueWindowUnavailable =>
                            "queue_window_unavailable",
                        borg::api::RunPlacementUnknownReason::NoRetainedDecision =>
                            "no_retained_decision",
                        borg::api::RunPlacementUnknownReason::DecisionHistoryTruncated =>
                            "decision_history_truncated",
                    }
                );
            }
            if evidence.decisions_truncated {
                let _ = write!(output, " decision_history_truncated=true");
            }
            let _ = writeln!(output);
            for decision in &evidence.decisions {
                let compatible_runner = match decision.compatible_runner {
                    borg::api::RunPlacementCompatibility::WinnerSelected => "winner_selected",
                    borg::api::RunPlacementCompatibility::NoEligibleCandidateInCompleteSet => {
                        "none_in_complete_candidate_set"
                    }
                    borg::api::RunPlacementCompatibility::Unknown => "unknown",
                };
                let _ = writeln!(
                    output,
                    "    decision#{} at={} outcome={:?} compatible_runner={} requested={:?} candidates={}/{} complete={} winner={:?}",
                    decision.history_id,
                    decision.at,
                    decision.outcome,
                    compatible_runner,
                    decision.requested,
                    decision.retained_candidates,
                    decision.total_candidates,
                    decision.candidate_search_complete,
                    decision.winner
                );
            }
        }
    }
    let _ = writeln!(
        output,
        "Per-lease resource records: {}",
        response.jobs.len()
    );
    if response.resource_rows_truncated {
        let _ = writeln!(output, "  result is truncated by the API row cap");
    }
    if response.jobs.is_empty() {
        let _ = writeln!(
            output,
            "  none retained; this does not prove there were no Borg jobs"
        );
    }
    for job in &response.jobs {
        let _ = writeln!(
            output,
            "  {} job {:?} {} on {}: peak_rss={:?}MiB requested_label_floor={:?}MiB reservation_override={:?}MiB oom_killed={:?} outcome={:?}",
            job.repo.as_deref().unwrap_or("unknown repo"),
            job.job_id,
            job.job_name.as_deref().unwrap_or("unknown job"),
            job.drone,
            job.peak_rss_mib,
            job.requested_memory_mib,
            job.reservation_override_mib,
            job.oom_killed,
            job.outcome,
        );
        let _ = writeln!(
            output,
            "    start={:?} end={:?} during={:?} slow_host_reasons={:?}",
            job.start, job.end, job.during, job.slow_host_reasons
        );
    }
    let _ = writeln!(output, "Readout limitations:");
    for limitation in &response.limitations {
        let _ = writeln!(output, "  {}", limitation.replace('_', " "));
    }
    output
}

async fn explain(a: ExplainArgs) -> Result<()> {
    use borg::explain::{Explanation, PlacementKind};
    if let (Some(path), Some(job_id)) = (&a.config, a.job) {
        let cfg = QueenConfig::load(path)?;
        let store = open_store(&cfg).await?;
        let timing = store.github_job_queue(&a.key, job_id).await?;
        if a.json {
            println!("{}", serde_json::to_string_pretty(&timing)?);
        } else if let Some(timing) = timing {
            println!("{} job {job_id}", a.key);
            for (stage, seconds) in timing.intervals() {
                match seconds {
                    Some(seconds) => println!("  {stage}: {seconds}s"),
                    None => println!("  {stage}: unavailable"),
                }
            }
        } else {
            println!("{} job {job_id}: no retained queue timings", a.key);
        }
        return Ok(());
    }
    let report = match (&a.queen, &a.config) {
        (Some(url), _) => {
            let token = client_token(a.token_file.as_deref()).map(borg::secret::Secret::new);
            borg::explain::fetch(url, &a.key, token.as_ref())
                .await
                .context("fetch placement history")?
        }
        (None, Some(path)) => {
            let cfg = QueenConfig::load(path)?;
            let store = open_store(&cfg).await?;
            let (kind, key) = match cfg.classes.parse_label(&a.key) {
                Some((class, scope)) => {
                    (PlacementKind::Runner, cfg.classes.job_label(class, scope))
                }
                None => (PlacementKind::Unit, a.key.clone()),
            };
            Explanation::new(a.key, store.placement_history(kind, &key, None).await?)
        }
        (None, None) => bail!("give --queen or --config"),
    };
    if a.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", borg::explain::render_text(&report));
    }
    Ok(())
}

async fn enroll_client(path: &Path, name: &str, max_scope: borg::classes::Scope) -> Result<()> {
    if !enroll::valid_drone_name(name) {
        bail!(
            "client name must be 1-40 lowercase letters, digits or dashes, not starting with a dash"
        );
    }
    let cfg = QueenConfig::load(path)?;
    let token = if shared_leadership(&cfg) {
        let request = borg::admin_socket::AdminRequest::EnrollClient {
            name: name.to_owned(),
            max_scope,
        };
        match admin_request(&cfg, &request).await? {
            borg::admin_socket::AdminReply::Token(token) => token,
            reply => bail!("unexpected reply from the Queen: {reply:?}"),
        }
    } else {
        let store = open_store(&cfg).await?;
        let token = enroll::new_token();
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        store
            .enroll_client_scoped(name, &enroll::hash_token(&token), max_scope, now)
            .await?;
        token
    };
    eprintln!("Enrolled client {name}. The token is shown once; the queen stores only its hash.");
    println!("{token}");
    Ok(())
}

async fn set_quarantine(path: &Path, name: &str, reason: Option<&str>) -> Result<()> {
    let cfg = QueenConfig::load(path)?;
    let store = open_store(&cfg).await?;
    if !store.set_quarantine(name, reason).await? {
        bail!("no enrolled drone named {name}");
    }
    match reason {
        Some(r) => eprintln!("Quarantined drone {name} ({r}); it gets no new leases."),
        None => eprintln!("Released drone {name}."),
    }
    Ok(())
}

async fn rollout_admin(path: &Path, halt: Option<&str>) -> Result<()> {
    let cfg = QueenConfig::load(path)?;
    let store = open_store(&cfg).await?;
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    match halt {
        Some(reason) => {
            let Some(mut st) = store.rollout_state().await? else {
                bail!("no rollout is in progress");
            };
            st.phase = borg::rollout::Phase::Halted;
            st.halted_reason = Some(format!("operator: {reason}"));
            store.save_rollout_state(&st, now).await?;
            store
                .log_rollout(
                    now,
                    &format!("rollout of {} HALTED by an operator: {reason}", st.target),
                )
                .await?;
            eprintln!(
                "Halted the rollout of {}; drones are told {}.",
                st.target, st.previous
            );
        }
        None => {
            store.clear_rollout_state().await?;
            store
                .log_rollout(now, "rollout state reset by an operator")
                .await?;
            eprintln!("Rollout state cleared; the next pass starts over.");
        }
    }
    Ok(())
}

async fn run_update(args: update::cli::Args) -> Result<()> {
    match update::cli::run(args).await? {
        0 => Ok(()),
        _ => bail!("the update was rolled back; see the line above"),
    }
}

async fn run_drone(path: &Path, token_file: Option<PathBuf>) -> Result<()> {
    let mut cfg = DroneConfig::load(path)?;
    if token_file.is_some() {
        cfg.token_file = token_file;
    }
    let token = cfg.load_token()?;
    let client = QueenClient::new(&cfg, token)?;
    let drone =
        Drone::new(cfg, client, Arc::new(SystemHost), Arc::new(SystemExec)).with_lease_cgroups();
    drone.run(wait_for_shutdown()).await;
    Ok(())
}

fn install_drone(a: InstallArgs) -> Result<()> {
    let platform =
        Platform::current().context("borg drone install supports Linux, WSL and macOS")?;
    let pin = pins::pin_for(std::env::consts::OS, std::env::consts::ARCH).with_context(|| {
        format!(
            "no pinned actions-runner for {} {}",
            std::env::consts::OS,
            std::env::consts::ARCH
        )
    })?;
    let token = match (&a.token, &a.token_file) {
        (Some(t), _) => t.clone(),
        (None, Some(path)) => std::fs::read_to_string(path)
            .with_context(|| format!("read {}", path.display()))?
            .trim()
            .to_owned(),
        (None, None) => bail!("pass --token-file (preferred) or --token"),
    };
    let job_user = (platform == Platform::Linux && !a.no_job_user).then(|| a.job_user.clone());
    let queen_urls = std::iter::once(a.queen.clone())
        .chain(a.queen_urls)
        .collect();
    if platform == Platform::MacOs {
        eprintln!("note: macOS runs jobs as the same account as the drone (no separate job user)");
    }
    let opts = InstallOptions {
        queen_url: a.queen,
        queen_urls,
        heartbeat_failures: a.heartbeat_failures,
        token: borg::secret::Secret::new(token),
        ca_cert: a.ca_cert,
        allow_insecure: a.allow_insecure,
        max_vcpu: a.max_vcpu,
        max_mem_mib: a.max_mem_mib,
        max_leases: a.max_leases,
        run_as: a.run_as,
        job_user,
        cache_root: a.cache_root,
        adopt_cache: a.adopt_cache,
        extra_labels: a.extra_labels,
        trust: a.trust,
        fail_open_after_secs: a.fail_open_after_secs,
        runner_env: a.runner_env.into_iter().collect(),
        job_started_hook: a.job_started_hook,
        job_completed_hook: a.job_completed_hook,
        skip_root_check: a.root != Path::new("/"),
        root: a.root,
        platform,
        pin,
        binary: std::env::current_exe().context("locate this binary")?,
        dry_run: a.dry_run,
        drain_timeout_secs: 3600,
        reclaim_only: a.reclaim_only,
        git_mirrors: a.git_mirrors,
        git_remote_base: a.git_remote_base,
        update_manifest_url: a.update_manifest_url,
        no_self_update: a.no_self_update,
    };
    for line in install::install(&opts, &SystemExec)? {
        println!("{line}");
    }
    Ok(())
}

async fn queen_drone_admin(command: QueenDroneCommand) -> Result<()> {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    match command {
        QueenDroneCommand::List(c) => {
            let cfg = QueenConfig::load(&c.config)?;
            let store = open_store(&cfg).await?;
            for line in admin::list_lines(&store.drones().await?, now, cfg.drone_stale_secs) {
                println!("{line}");
            }
        }
        QueenDroneCommand::Remove { config, name } => {
            let cfg = QueenConfig::load(&config.config)?;
            let expired = if shared_leadership(&cfg) {
                let request = borg::admin_socket::AdminRequest::RemoveDrone { name: name.clone() };
                match admin_request(&cfg, &request).await? {
                    borg::admin_socket::AdminReply::Removed(expired) => expired,
                    reply => bail!("unexpected reply from the Queen: {reply:?}"),
                }
            } else {
                let store = open_store(&cfg).await?;
                admin::remove_drone(&store, &name).await?
            };
            println!(
                "removed drone {name}; its token no longer works; {expired} unfinished lease(s) dropped"
            );
        }
    }
    Ok(())
}

async fn status(a: StatusArgs) -> Result<()> {
    let _ = a.units;
    let token = client_token(a.token_file.as_deref()).map(borg::secret::Secret::new);
    let socket = a
        .socket
        .unwrap_or_else(borg::drone::admission::default_socket);
    // An empty BORG_QUEEN is "no queen", as it is for `borg cargo`.
    let queen = a.queen.as_deref().filter(|q| !q.trim().is_empty());
    let report = borg::unit_status::collect(queen, token.as_ref(), &socket).await;
    if a.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", borg::unit_status::render_text(&report));
    }
    Ok(())
}

fn exit_byte(code: i32) -> u8 {
    u8::try_from(code).unwrap_or(if code < 0 { 1 } else { u8::MAX })
}

fn client_token(file: Option<&Path>) -> Option<String> {
    if let Ok(t) = std::env::var("BORG_CLIENT_TOKEN") {
        return Some(t.trim().to_owned()).filter(|t| !t.is_empty());
    }
    let path = file.map(Path::to_path_buf).or_else(|| {
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config/borg/client-token"))
    })?;
    let text = std::fs::read_to_string(path).ok()?;
    Some(text.trim().to_owned()).filter(|t| !t.is_empty())
}

async fn run_command(a: RunArgs) -> u8 {
    let dir = match std::env::current_dir() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("borg run: {e}");
            return 2;
        }
    };
    let opts = borg::run::RunOptions {
        token: a
            .queen
            .as_ref()
            .and_then(|_| client_token(a.token_file.as_deref()))
            .map(borg::secret::Secret::new),
        queen: a.queen,
        queen_urls: a.queen_urls,
        dir,
        tree: match (a.index, a.tree) {
            (_, Some(t)) => borg::run::TreeSource::Explicit(t),
            (true, None) => borg::run::TreeSource::Index,
            (false, None) => borg::run::TreeSource::Head,
        },
        repo: a.repo,
        platform: a.platform.unwrap_or_else(borg::run::local_platform),
        class: a.class,
        toolchain: a.toolchain,
        timeout_secs: a.timeout,
        force: a.force,
        scope: borg::classes::Scope::from(a.scope).as_str().to_owned(),
        wait_secs: a.wait_secs,
        publish: a.publish,
        remote_only: a.remote_only,
        give_up_unplaceable: false,
        result_file: a.result_file,
        argv: a.argv,
    };
    exit_byte(borg::run::run(&opts, &mut std::io::stdout()).await)
}

fn main() -> Result<std::process::ExitCode> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the async runtime")?;
    borg::api::block_on_bounded(runtime, borg_main())
}

async fn borg_main() -> Result<std::process::ExitCode> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // Installed as `cargo` (or `bargo`), the binary is the cargo shim: every
    // argument is cargo's, so none of them is parsed as a borg option.
    let mut argv = std::env::args_os();
    let called_as_cargo = argv
        .next()
        .is_some_and(|name| borg::cargo_shim::answers_as_cargo(Path::new(&name)));
    if called_as_cargo {
        let args: Vec<String> = argv.map(|a| a.to_string_lossy().into_owned()).collect();
        return Ok(std::process::ExitCode::from(exit_byte(
            borg::cargo_shim::main(args).await,
        )));
    }
    let cli = Cli::parse();
    match cli.command {
        Command::Run(a) => return Ok(std::process::ExitCode::from(run_command(a).await)),
        Command::Cargo { args } => {
            return Ok(std::process::ExitCode::from(exit_byte(
                borg::cargo_shim::main(args).await,
            )));
        }
        Command::Board(a) => {
            let token = client_token(a.token_file());
            return Ok(std::process::ExitCode::from(
                borg::board::cli::main(a, token).await,
            ));
        }
        Command::Checks(a) => {
            let token = client_token(a.token_file());
            return Ok(std::process::ExitCode::from(
                borg::checks::cli::main(a, token).await,
            ));
        }
        command => dispatch(command).await?,
    }
    Ok(std::process::ExitCode::SUCCESS)
}

async fn dispatch(command: Command) -> Result<()> {
    match command {
        Command::Explain(a) => explain(a).await,
        Command::Run(_) | Command::Cargo { .. } | Command::Board(_) | Command::Checks(_) => Ok(()),
        Command::Status(a) => status(a).await,
        Command::RegisterClient {
            name,
            token_file,
            request_file,
        } => {
            borg::client_registration::prepare(&name, &token_file, &request_file)?;
            eprintln!(
                "Registration request written; fleet access requires administrator approval."
            );
            Ok(())
        }
        Command::Update(a) => {
            run_update(update::cli::Args {
                config: a.config,
                version: a.version,
                check: a.check,
                runner_only: a.runner_only,
                from_request: a.from_request,
                json: a.json,
            })
            .await
        }
        Command::Probe { compact } => {
            let capacity = probe::probe(&SystemHost);
            let json = if compact {
                serde_json::to_string(&capacity)
            } else {
                serde_json::to_string_pretty(&capacity)
            }
            .context("serialize capacity")?;
            println!("{json}");
            Ok(())
        }
        Command::Report(a) => report(a).await,
        Command::History(a) => history(a).await,
        Command::QueenCtl(a) => queen_ctl(a).await,
        Command::Config {
            command: ConfigCommand::Check { path, drone },
        } => {
            // Debug output redacts secrets (see `borg::secret::Secret`).
            if drone {
                let cfg = DroneConfig::load(&path)?;
                println!("{cfg:#?}");
            } else {
                let cfg = QueenConfig::load(&path)?;
                println!("{cfg:#?}");
            }
            eprintln!("{}: ok", path.display());
            Ok(())
        }
        Command::Config {
            command:
                ConfigCommand::Fetch {
                    config,
                    repo,
                    git_ref,
                    path,
                    out,
                },
        } => {
            let cfg = QueenConfig::load(&config)?;
            let bytes = borg::configfetch::fetch(&cfg, &repo, &git_ref, &path).await?;
            borg::configfetch::write_validated(&out, &path, &git_ref, &bytes)?;
            eprintln!(
                "{repo}/{path}@{git_ref} -> {} ({} bytes)",
                out.display(),
                bytes.len()
            );
            Ok(())
        }
        Command::Drone { command } => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "info".into()),
                )
                .init();
            match command {
                DroneCommand::Run(c) => run_drone(&c.config, c.token_file).await,
                DroneCommand::Install(a) => install_drone(a),
                DroneCommand::ReapLeaseProcesses { mark } => {
                    println!("{}", borg::drone::lease_reap::reap_marked_processes(&mark)?);
                    Ok(())
                }
                DroneCommand::RunnerPins => {
                    let release = update::manifest::RunnerRelease::pinned();
                    println!("{}", serde_json::to_string(&release)?);
                    Ok(())
                }
            }
        }
        Command::Queen { command } => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "info".into()),
                )
                .init();
            match command {
                QueenCommand::Run(c) => run_queen(&c.config).await,
                QueenCommand::Authority {
                    command: QueenAuthorityCommand::Bootstrap(config),
                } => bootstrap_shared_authority(&config.config).await,
                QueenCommand::Enroll { config, name } => enroll_drone(&config.config, &name).await,
                QueenCommand::Quarantine {
                    config,
                    reason,
                    name,
                } => set_quarantine(&config.config, &name, Some(&reason)).await,
                QueenCommand::RevokeClient { config, name } => {
                    let cfg = QueenConfig::load(&config.config)?;
                    let revoked = if shared_leadership(&cfg) {
                        let request =
                            borg::admin_socket::AdminRequest::RevokeClient { name: name.clone() };
                        match admin_request(&cfg, &request).await? {
                            borg::admin_socket::AdminReply::Revoked(revoked) => revoked,
                            reply => bail!("unexpected reply from the Queen: {reply:?}"),
                        }
                    } else {
                        let store = open_store(&cfg).await?;
                        borg::client_registration::revoke(&store, &name).await?
                    };
                    if !revoked {
                        bail!("temporary client not found; legacy clients are unchanged");
                    }
                    eprintln!("Revoked temporary client {name}; accepted work is not cancelled");
                    Ok(())
                }
                QueenCommand::ApproveClient {
                    config,
                    request_file,
                    lifetime_secs,
                } => {
                    let request = borg::client_registration::read_request(&request_file)?;
                    let cfg = QueenConfig::load(&config.config)?;
                    let name = request.name.clone();
                    let expires = if shared_leadership(&cfg) {
                        let request = borg::admin_socket::AdminRequest::ApproveClient {
                            request,
                            lifetime_secs,
                        };
                        match admin_request(&cfg, &request).await? {
                            borg::admin_socket::AdminReply::Approved(expires) => expires,
                            reply => bail!("unexpected reply from the Queen: {reply:?}"),
                        }
                    } else {
                        let store = open_store(&cfg).await?;
                        let now = time::OffsetDateTime::now_utc().unix_timestamp();
                        borg::client_registration::approve(&store, &request, lifetime_secs, now)
                            .await?
                    };
                    eprintln!("Approved PR client {name} until Unix timestamp {expires}");
                    Ok(())
                }
                QueenCommand::EnrollClient {
                    config,
                    name,
                    max_scope,
                } => enroll_client(&config.config, &name, max_scope.into()).await,
                QueenCommand::Rollout { command } => match command {
                    RolloutCommand::Halt { config, reason } => {
                        rollout_admin(&config.config, Some(&reason)).await
                    }
                    RolloutCommand::Reset(config) => rollout_admin(&config.config, None).await,
                },
                QueenCommand::Release { config, name } => {
                    set_quarantine(&config.config, &name, None).await
                }
                QueenCommand::Drone { command } => queen_drone_admin(command).await,
            }
        }
    }
}
