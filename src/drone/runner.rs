//! Run one lease as an ephemeral GitHub Actions runner in a private directory.
//!
//! The pinned runner install is cloned into the lease's slot directory (hard
//! links where the filesystem allows, copies otherwise), `run.sh` is started in
//! its own process group with the JIT config in the environment (never argv),
//! and the group is killed on timeout or abort. This module never cleans up;
//! the caller does, unconditionally.
//!
//! Unix only: borg drones run on Linux (including WSL) and macOS.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::process::Command;

use crate::drone::cleanup::{docker_prefix, valid_lease_id};
use crate::drone::exec::Exec;
use crate::drone::fsops::FsOps;
use crate::drone::jobuser::JobUser;
use crate::drone::lease_reap::{LEASE_MARK, kill_lease_leftovers, lease_mark};
use crate::drone::memlimit::LeaseCgroup;
use crate::secret::Secret;

const RSS_SAMPLE_EVERY: Duration = Duration::from_secs(2);
const DISK_SAMPLE_EVERY: Duration = Duration::from_secs(30);

/// The lease's private HOME, a child of the lease directory (removed with it).
pub(crate) const LEASE_HOME: &str = "_home";

/// Files from the job user's own home that every lease HOME starts with. Only
/// drone-written configuration belongs here (the Bazel cache rc), never
/// anything a job could have written.
const SEEDED_HOME_FILES: [&str; 1] = [".bazelrc"];

/// Create a lease HOME and copy the drone-managed seed files into it.
pub(crate) fn seed_lease_home(
    fs_ops: &dyn FsOps,
    user_home: &Path,
    lease_home: &Path,
) -> io::Result<()> {
    fs_ops.mkdir_p(lease_home)?;
    for name in SEEDED_HOME_FILES {
        if let Ok(content) = fs::read_to_string(user_home.join(name)) {
            fs_ops.write_file(&lease_home.join(name), &content)?;
        }
    }
    Ok(())
}

pub struct RunSpec<'a> {
    pub lease_id: &'a str,
    pub jit_config: &'a Secret,
    pub runner_dir: &'a Path,
    /// The lease's private directory, `<work_root>/slot-<N>`; it never
    /// contains the lease id, so a reused slot has an identical path.
    pub lease_dir: &'a Path,
    pub cache_root: &'a Path,
    /// Extra job environment (cache directories, git mirrors).
    pub extra_env: &'a [(String, String)],
    pub max_job: Duration,
    /// After a preempt signal the runner gets SIGINT, then this long before
    /// the process group is killed.
    pub preempt_grace: Duration,
    /// Run the job as this user (see [`crate::drone::jobuser`]); `None` runs it
    /// as the drone's own user.
    pub job_user: Option<&'a JobUser>,
    /// `/proc` (a different root is used by tests).
    pub proc_root: &'a Path,
    /// The lease's memory-limited cgroup, when the drone made one; the job
    /// runs in its `job` leaf with the cgroup's OOM score. The caller removes
    /// it after the lease's Docker resources, which may live under it.
    pub cgroup: Option<&'a LeaseCgroup>,
    /// The lease's `oom_score_adj` from [`crate::drone::memlimit::OomOrder`]
    /// for a lease without a cgroup, so a job never inherits a protective
    /// score from the drone's unit.
    pub oom_score: Option<i32>,
    /// The lease's own Docker endpoint, exported as `DOCKER_HOST`.
    pub docker_host: Option<&'a Path>,
    /// Where the lease's sampled work disk is published while it runs.
    pub work_disk: Option<&'a WorkDisk>,
}

/// Work disk each running lease has written, MiB, by lease id, as last
/// sampled; the heartbeat reports it.
pub type WorkDisk = Arc<Mutex<BTreeMap<String, u64>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOutcome {
    pub exit_code: i32,
    pub duration_secs: u64,
    /// Highest sampled job RSS or cgroup working set, MiB.
    pub peak_rss_mib: Option<u64>,
    /// Highest sampled memory the job held outside the droppable page cache,
    /// MiB; `None` for a lease without a cgroup.
    pub peak_held_mib: Option<u64>,
    /// Highest sampled allocation in the lease's `_work`, home and `_diag`.
    pub peak_work_disk_mib: Option<u64>,
    /// Highest sampled allocation in this runner slot's retained cache paths.
    pub peak_cache_slot_disk_mib: Option<u64>,
    pub timed_out: bool,
    pub aborted: bool,
    /// The queen preempted the lease; the runner was interrupted.
    pub preempted: bool,
    /// The kernel OOM-killed a process of the job at its memory limit.
    pub oom_killed: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct DiskSample {
    work_mib: Option<u64>,
    cache_slot_mib: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default)]
struct DiskPeaks(DiskSample);

impl DiskPeaks {
    fn observe(&mut self, sample: DiskSample) {
        if let Some(next) = sample.work_mib {
            self.0.work_mib = Some(self.0.work_mib.unwrap_or_default().max(next));
        }
        if let Some(next) = sample.cache_slot_mib {
            self.0.cache_slot_mib = Some(self.0.cache_slot_mib.unwrap_or_default().max(next));
        }
    }
}

async fn disk_usage_peaks(
    lease_dir: PathBuf,
    cache_root: PathBuf,
    exec: Arc<dyn Exec>,
    live: Option<(WorkDisk, String)>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> DiskPeaks {
    let mut interval = tokio::time::interval(DISK_SAMPLE_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut peaks = DiskPeaks::default();
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    break;
                }
                continue;
            }
        }
        if *stop.borrow() {
            break;
        }
        let sample =
            sample_disk_usage(lease_dir.clone(), cache_root.clone(), Arc::clone(&exec)).await;
        if let (Some((work_disk, lease_id)), Some(mib)) = (&live, sample.work_mib)
            && let Ok(mut work_disk) = work_disk.lock()
        {
            work_disk.insert(lease_id.clone(), mib);
        }
        peaks.observe(sample);
    }
    peaks.observe(sample_disk_usage(lease_dir, cache_root, exec).await);
    peaks
}

async fn sample_disk_usage(
    lease_dir: PathBuf,
    cache_root: PathBuf,
    exec: Arc<dyn Exec>,
) -> DiskSample {
    tokio::task::spawn_blocking(move || {
        let work_roots = ["_work", LEASE_HOME, "_diag"].map(|name| lease_dir.join(name));
        let key = crate::drone::reclaim::cache_slot_key_for_lease(&lease_dir);
        let cache_roots = crate::drone::reclaim::cache_slot_paths(&cache_root, &key);
        DiskSample {
            work_mib: allocated_mib(exec.as_ref(), &work_roots),
            cache_slot_mib: allocated_mib(exec.as_ref(), &cache_roots),
        }
    })
    .await
    .unwrap_or_default()
}

fn allocated_mib(exec: &dyn Exec, roots: &[PathBuf]) -> Option<u64> {
    let mut paths = Vec::new();
    for root in roots {
        match fs::symlink_metadata(root) {
            Ok(_) => paths.push(root.to_string_lossy().into_owned()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    if paths.is_empty() {
        return None;
    }
    let mut args = vec!["-skx".to_owned()];
    args.extend(paths);
    let refs = args.iter().map(String::as_str).collect::<Vec<_>>();
    let output = exec.run("du", &refs).ok().filter(|output| output.success)?;
    let kib = output.stdout.lines().try_fold(0u64, |sum, line| {
        let size = line.split_whitespace().next()?.parse::<u64>().ok()?;
        Some(sum.saturating_add(size))
    })?;
    Some(kib.div_ceil(1024))
}

/// Exit code reported when a job was killed (128 + SIGKILL).
pub const KILLED_EXIT_CODE: i32 = crate::telemetry::KILLED_EXIT_CODE;

/// Recreate `src` under `dst`: directories are created, files are hard-linked
/// (falling back to a copy across filesystems or when links are refused),
/// symlinks are recreated.
pub fn clone_tree(src: &Path, dst: &Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let (from, to) = (entry.path(), dst.join(entry.file_name()));
        let kind = entry.file_type()?;
        if kind.is_dir() {
            clone_tree(&from, &to)?;
        } else if kind.is_symlink() {
            symlink(fs::read_link(&from)?, &to)?;
        } else if fs::hard_link(&from, &to).is_err() {
            fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

/// Sum of resident memory (KiB) of every process in process group `pgid`.
pub fn group_rss_kib(proc_root: &Path, pgid: u32) -> Option<u64> {
    let mut total = 0;
    let mut seen = false;
    for entry in fs::read_dir(proc_root).ok()?.flatten() {
        let name = entry.file_name();
        if !name.to_string_lossy().bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        // Fields after the parenthesised command: state ppid pgrp ...
        let Some(after) = stat.rsplit_once(')').map(|(_, rest)| rest) else {
            continue;
        };
        if after
            .split_whitespace()
            .nth(2)
            .and_then(|f| f.parse::<u32>().ok())
            != Some(pgid)
        {
            continue;
        }
        let Ok(status) = fs::read_to_string(entry.path().join("status")) else {
            continue;
        };
        let rss = status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.split_whitespace().next())
            .and_then(|v| v.parse::<u64>().ok());
        if let Some(kib) = rss {
            total += kib;
            seen = true;
        }
    }
    seen.then_some(total)
}

/// Memory a lease holds now, KiB: its cgroup's working set when it has one,
/// which also covers the job's containers and charges a page once. Only a
/// lease without a cgroup is read as its group's summed resident memory: that
/// counts a page once for every process that maps it, so a job running many
/// test binaries at once reads as several times what it uses.
fn used_kib(working_set_bytes: Option<u64>, group_rss: impl FnOnce() -> Option<u64>) -> u64 {
    working_set_bytes
        .map(|bytes| bytes / 1024)
        .or_else(group_rss)
        .unwrap_or(0)
}

/// `spawn`, retrying briefly on ETXTBSY: the script was hard-linked from an
/// install another thread may still hold open for writing.
pub(crate) async fn spawn_retrying(command: &mut Command) -> io::Result<tokio::process::Child> {
    const ETXTBSY: i32 = 26;
    let mut attempts = 0;
    loop {
        match command.spawn() {
            Err(e) if e.raw_os_error() == Some(ETXTBSY) && attempts < 10 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            other => return other,
        }
    }
}

fn interrupt_group(exec: &dyn Exec, pgid: u32) {
    let target = format!("-{pgid}");
    let _ = exec.run("kill", &["-INT", "--", &target]);
}

fn kill_group(exec: &dyn Exec, pgid: u32) {
    // Negative pid addresses the whole process group.
    let target = format!("-{pgid}");
    let _ = exec.run("kill", &["-KILL", "--", &target]);
}

/// Run the lease to completion, timeout or abort.
pub async fn run_lease(
    spec: &RunSpec<'_>,
    exec: Arc<dyn Exec>,
    fs_ops: Arc<dyn FsOps>,
    abort: tokio::sync::watch::Receiver<bool>,
    preempt: tokio::sync::watch::Receiver<bool>,
) -> io::Result<RunOutcome> {
    if !valid_lease_id(spec.lease_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsafe lease id",
        ));
    }
    let lease_dir: PathBuf = spec.lease_dir.to_owned();
    let lease_home = lease_dir.join(LEASE_HOME);
    let (src, dst) = (spec.runner_dir.to_owned(), lease_dir.clone());
    let (home_dst, user_home) = (lease_home.clone(), spec.job_user.map(|u| u.home.clone()));
    tokio::task::spawn_blocking(move || {
        // A slot is reused, so make sure nothing of an earlier lease remains.
        if dst.symlink_metadata().is_ok() {
            fs_ops.remove_all(&dst)?;
        }
        fs_ops.clone_tree(&src, &dst)?;
        if let Some(user_home) = user_home {
            seed_lease_home(fs_ops.as_ref(), &user_home, &home_dst)?;
        }
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(io::Error::other)??;

    let prefix = docker_prefix(spec.lease_id);
    let run_sh = lease_dir.join("run.sh");
    // With a job user the drone starts `setpriv ... run.sh`, which becomes the
    // runner under the job user's uid with no capabilities.
    let (mut program, mut leading): (PathBuf, Vec<String>) = match spec.job_user {
        Some(user) => {
            let mut args = user.setpriv_args();
            args.push(run_sh.to_string_lossy().into_owned());
            (PathBuf::from(&user.priv_bin), args)
        }
        None => (run_sh, Vec::new()),
    };
    // The job runs inside its own memory-limited cgroup when the drone made
    // one; otherwise without a limit, as before, but still with its score.
    (program, leading) = match spec.cgroup {
        Some(cgroup) => cgroup.wrap(&program, &leading),
        None => crate::drone::memlimit::score_wrap(
            &program,
            &leading,
            spec.oom_score
                .unwrap_or(crate::drone::memlimit::LEASE_OOM_BASE),
            &spec.proc_root.join("self/oom_score_adj"),
        ),
    };
    #[allow(
        clippy::disallowed_methods,
        reason = "starts the pinned actions-runner run.sh (directly, or through setpriv as the job user) from the drone-owned per-lease directory; its only secret input is the queen-issued JIT config, passed in the environment"
    )]
    let mut command = Command::new(&program);
    command.args(&leading);
    if let Some(user) = spec.job_user {
        // Each lease gets its own HOME inside the lease directory, so files a
        // job writes there (`~/.netrc`, `~/.docker/config.json`, `~/.kube`,
        // `~/.config/gh`, gcloud and git credentials) are deleted with the
        // lease and never reach the next job.
        command
            .env("HOME", &lease_home)
            .env("USER", &user.name)
            .env("LOGNAME", &user.name);
    }
    command
        // The runner reads `ACTIONS_RUNNER_INPUT_<ARG>` as a fallback for each
        // command-line argument (Runner.Listener `CommandSettings`, v2.339.1),
        // masks `jitconfig` as a secret and removes the variable from its own
        // environment. Passing it here keeps it out of argv, which any local
        // user can read from `ps` or `/proc/<pid>/cmdline`.
        .env("ACTIONS_RUNNER_INPUT_JITCONFIG", spec.jit_config.expose())
        .current_dir(&lease_dir)
        .envs(spec.extra_env.iter().map(|(k, v)| (k, v)))
        .env("BORG_LEASE_ID", spec.lease_id)
        .env(LEASE_MARK, lease_mark(spec.lease_id, &lease_dir))
        .env("BORG_DOCKER_PREFIX", &prefix)
        .env("COMPOSE_PROJECT_NAME", &prefix)
        .env("BORG_CACHE_ROOT", spec.cache_root)
        // The shared install is hard-linked into every lease; never let a
        // runner rewrite it in place.
        .env("DISABLE_RUNNER_UPDATE", "1")
        .envs(
            spec.docker_host
                .map(|socket| ("DOCKER_HOST", format!("unix://{}", socket.display()))),
        )
        .stdin(Stdio::null())
        .process_group(0)
        // With a job user the drone cannot signal the job directly; its group
        // is killed through `exec` instead.
        .kill_on_drop(spec.job_user.is_none());
    let mut child = spawn_retrying(&mut command).await?;
    let (disk_stop, disk_stop_rx) = tokio::sync::watch::channel(false);
    let disk_task = tokio::spawn(disk_usage_peaks(
        lease_dir.clone(),
        spec.cache_root.to_owned(),
        Arc::clone(&exec),
        spec.work_disk
            .map(|work_disk| (Arc::clone(work_disk), spec.lease_id.to_owned())),
        disk_stop_rx,
    ));
    let mut outcome = supervise(
        &mut child,
        exec.as_ref(),
        Limits {
            max_job: spec.max_job,
            preempt_grace: spec.preempt_grace,
            proc_root: spec.proc_root,
            cgroup: spec.cgroup,
        },
        abort,
        preempt,
    )
    .await;
    // The group kill in `supervise` misses a process that started a group of
    // its own, which `cargo nextest` does for every test. Without a lease
    // cgroup nothing else ends it, so it keeps its memory until a reboot.
    let mark = lease_mark(spec.lease_id, &lease_dir);
    let reap_exec = Arc::clone(&exec);
    let proc_root = spec.proc_root.to_owned();
    let separate_user = spec.job_user.is_some();
    let escaped = match tokio::task::spawn_blocking(move || {
        kill_lease_leftovers(reap_exec.as_ref(), &proc_root, &mark, separate_user)
    })
    .await
    {
        Ok(Ok(count)) => count,
        Ok(Err(error)) => {
            tracing::warn!(%error, "lease process reaper could not complete");
            0
        }
        Err(error) => {
            tracing::warn!(%error, "lease process reaper task failed");
            0
        }
    };
    if escaped > 0 {
        tracing::warn!(
            "lease {}: killed {escaped} processes that outlived the job",
            spec.lease_id
        );
    }
    let _ = disk_stop.send(true);
    let disk_peaks = disk_task.await.unwrap_or_default().0;
    if let Ok(outcome) = &mut outcome {
        outcome.peak_work_disk_mib = disk_peaks.work_mib;
        outcome.peak_cache_slot_disk_mib = disk_peaks.cache_slot_mib;
    }
    if let (Some(cgroup), Ok(o)) = (spec.cgroup, &mut outcome) {
        o.oom_killed = cgroup.oom_killed();
        if o.oom_killed {
            tracing::warn!(
                "lease {}: a job process was OOM-killed at its memory limit",
                spec.lease_id
            );
        }
    }
    outcome
}

/// How long a supervised process may run and how it is stopped.
pub(crate) struct Limits<'a> {
    pub max_job: Duration,
    /// After a preempt signal the group gets SIGINT, then this long before it
    /// is killed.
    pub preempt_grace: Duration,
    /// `/proc` (a different root is used by tests).
    pub proc_root: &'a Path,
    /// The lease cgroup, whose working set (the job and its containers)
    /// is the reported peak.
    pub cgroup: Option<&'a LeaseCgroup>,
}

/// Wait for `child`, started in its own process group, to exit; kill the
/// group on timeout or abort, interrupt it then kill it after the grace
/// period on preempt, and reap whatever it left in the group. Signals go
/// through `exec`, so a job running as the job user can be signalled.
pub(crate) async fn supervise(
    child: &mut tokio::process::Child,
    exec: &dyn Exec,
    spec: Limits<'_>,
    mut abort: tokio::sync::watch::Receiver<bool>,
    mut preempt: tokio::sync::watch::Receiver<bool>,
) -> io::Result<RunOutcome> {
    let pgid = child.id();
    let started = Instant::now();
    let deadline = tokio::time::sleep(spec.max_job);
    tokio::pin!(deadline);
    let mut sample = tokio::time::interval(RSS_SAMPLE_EVERY);
    let (mut peak_kib, mut timed_out, mut aborted) = (0u64, false, false);
    let mut peak_held_bytes = 0u64;
    let mut preempted = false;
    let grace = tokio::time::sleep(spec.preempt_grace);
    tokio::pin!(grace);

    // Every arm is cancel-safe: `Child::wait`, `Sleep`, `Interval::tick` and
    // `watch::Receiver::changed` keep no partially consumed state.
    let status = loop {
        tokio::select! {
            status = child.wait() => break status?,
            () = &mut deadline => {
                timed_out = true;
                if let Some(pgid) = pgid { kill_group(exec, pgid); }
                break child.wait().await?;
            }
            changed = preempt.changed(), if !preempted => {
                if changed.is_ok() && *preempt.borrow() {
                    preempted = true;
                    grace.as_mut().reset(tokio::time::Instant::now() + spec.preempt_grace);
                    if let Some(pgid) = pgid { interrupt_group(exec, pgid); }
                }
            }
            () = &mut grace, if preempted => {
                if let Some(pgid) = pgid { kill_group(exec, pgid); }
                break child.wait().await?;
            }
            changed = abort.changed() => {
                if changed.is_ok() && *abort.borrow() {
                    aborted = true;
                    if let Some(pgid) = pgid { kill_group(exec, pgid); }
                    break child.wait().await?;
                }
            }
            _ = sample.tick() => {
                let memory = spec.cgroup.and_then(LeaseCgroup::memory_use);
                peak_held_bytes = peak_held_bytes.max(memory.map_or(0, |m| m.held_bytes));
                // A cgroup that cannot be read says nothing this time.
                let working_set = spec
                    .cgroup
                    .map(|_| memory.map_or(0, |m| m.working_set_bytes));
                let used = used_kib(working_set, || {
                    pgid.and_then(|pgid| group_rss_kib(spec.proc_root, pgid))
                });
                peak_kib = peak_kib.max(used);
            }
        }
    };
    // Reap anything the runner left in its group.
    if let Some(pgid) = pgid {
        kill_group(exec, pgid);
    }
    Ok(RunOutcome {
        exit_code: if timed_out || aborted {
            KILLED_EXIT_CODE
        } else {
            status.code().unwrap_or(KILLED_EXIT_CODE)
        },
        duration_secs: started.elapsed().as_secs(),
        peak_rss_mib: (peak_kib > 0).then_some(peak_kib / 1024),
        peak_held_mib: (peak_held_bytes > 0).then_some(peak_held_bytes >> 20),
        peak_work_disk_mib: None,
        peak_cache_slot_disk_mib: None,
        timed_out,
        aborted,
        preempted,
        oom_killed: false,
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::drone::exec::SystemExec;
    use crate::telemetry::JobOutcome;

    fn runner_with_script(dir: &Path, body: &str) -> PathBuf {
        let runner = dir.join("runner");
        fs::create_dir_all(runner.join("bin")).unwrap();
        fs::write(runner.join("bin/marker"), "pinned").unwrap();
        let script = runner.join("run.sh");
        fs::write(&script, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        runner
    }

    async fn run(dir: &Path, body: &str, max_job: Duration) -> (RunOutcome, PathBuf) {
        let runner = runner_with_script(dir, body);
        let work = dir.join("work");
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let secret = Secret::new("jit-secret-value");
        let spec = RunSpec {
            lease_id: "lease1",
            jit_config: &secret,
            runner_dir: &runner,
            lease_dir: &work.join("slot-0"),
            cache_root: &dir.join("cache"),
            extra_env: &[],
            job_user: None,
            max_job,
            preempt_grace: Duration::from_secs(5),
            proc_root: Path::new("/proc"),
            cgroup: None,
            oom_score: None,
            docker_host: None,
            work_disk: None,
        };
        let (_ptx, prx) = tokio::sync::watch::channel(false);
        let out = run_lease(
            &spec,
            Arc::new(SystemExec),
            Arc::new(crate::drone::fsops::LocalFs),
            rx,
            prx,
        )
        .await
        .unwrap();
        (out, work.join("slot-0"))
    }

    #[tokio::test]
    async fn runs_run_sh_in_a_private_clone_with_the_jit_config_and_lease_env() {
        let dir = tempfile::tempdir().unwrap();
        let (out, lease_dir) = run(
            dir.path(),
            "mkdir -p _work; printf x > _work/success; echo \"$@\" > args.txt; printf '%s' \"$ACTIONS_RUNNER_INPUT_JITCONFIG\" > jit.txt; echo \"$BORG_LEASE_ID $BORG_DOCKER_PREFIX $COMPOSE_PROJECT_NAME $DISABLE_RUNNER_UPDATE\" > env.txt; pwd > cwd.txt; tr '\\0' ' ' < /proc/$$/cmdline > cmdline.txt 2>/dev/null || true",
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(
            (out.exit_code, out.timed_out, out.aborted),
            (0, false, false)
        );
        assert_eq!(
            JobOutcome::from_result(out.exit_code, out.preempted),
            JobOutcome::Success
        );
        assert!(out.peak_work_disk_mib.is_some());
        // The JIT config travels in the environment and never in argv.
        assert_eq!(
            fs::read_to_string(lease_dir.join("jit.txt")).unwrap(),
            "jit-secret-value"
        );
        assert_eq!(
            fs::read_to_string(lease_dir.join("args.txt"))
                .unwrap()
                .trim(),
            "",
            "run.sh gets no arguments"
        );
        let cmdline = fs::read_to_string(lease_dir.join("cmdline.txt")).unwrap_or_default();
        assert!(
            !cmdline.contains("jit-secret-value"),
            "secret visible in the process command line: {cmdline}"
        );
        assert_eq!(
            fs::read_to_string(lease_dir.join("env.txt"))
                .unwrap()
                .trim(),
            "lease1 borg-lease1 borg-lease1 1"
        );
        assert!(
            fs::read_to_string(lease_dir.join("cwd.txt"))
                .unwrap()
                .trim()
                .ends_with("work/slot-0")
        );
        assert_eq!(
            fs::read_to_string(lease_dir.join("bin/marker")).unwrap(),
            "pinned",
            "install was cloned"
        );
        assert!(
            !dir.path().join("runner/args.txt").exists(),
            "the shared install is not written to"
        );
    }

    #[tokio::test]
    async fn reports_the_runner_exit_code() {
        let dir = tempfile::tempdir().unwrap();
        let (out, _) = run(
            dir.path(),
            "mkdir -p _work; printf x > _work/failure; exit 7",
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(out.exit_code, 7);
        assert_eq!(
            JobOutcome::from_result(out.exit_code, out.preempted),
            JobOutcome::Failure
        );
        assert!(out.peak_work_disk_mib.is_some());
    }

    #[tokio::test]
    async fn kills_the_whole_process_group_on_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let (out, lease_dir) = run(
            dir.path(),
            "mkdir -p _work; printf x > _work/killed; sleep 300 &\necho $! > child.pid\nwait",
            Duration::from_millis(500),
        )
        .await;
        assert!(out.timed_out);
        assert_eq!(out.exit_code, KILLED_EXIT_CODE);
        assert_eq!(
            JobOutcome::from_result(out.exit_code, out.preempted),
            JobOutcome::Killed
        );
        assert!(out.peak_work_disk_mib.is_some());
        let pid = fs::read_to_string(lease_dir.join("child.pid"))
            .unwrap()
            .trim()
            .to_owned();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let alive = fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.rsplit_once(')')
                .is_some_and(|(_, rest)| !rest.trim_start().starts_with('Z'))
        });
        assert!(
            !alive || cfg!(not(target_os = "linux")),
            "background child {pid} survived"
        );
    }

    /// 2026-12-27, wsl-desktop: four test processes of a lost job held 33 GB
    /// for 37 hours. `cargo nextest` gives each test its own process group, so
    /// killing the runner's group left them running.
    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn a_process_that_left_the_group_does_not_outlive_its_lease() {
        let alive = |pid: &str| {
            fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                stat.rsplit_once(')')
                    .is_some_and(|(_, rest)| !rest.trim_start().starts_with('Z'))
            })
        };
        let dir = tempfile::tempdir().unwrap();
        // A lease whose mark only starts the same must be left alone.
        let mark = lease_mark("lease1", &dir.path().join("work/slot-0"));
        #[allow(
            clippy::disallowed_methods,
            reason = "private detached-process fixture: fixed sleep command and unique adjacent lease marker"
        )]
        let mut neighbour = std::process::Command::new("sleep")
            .arg("30")
            .env(LEASE_MARK, format!("{mark}0"))
            .spawn()
            .unwrap();
        let (out, lease_dir) = run(
            dir.path(),
            "setsid sleep 30 >/dev/null 2>&1 &\necho $! > child.pid\nsleep 1",
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(out.exit_code, 0);
        let pid = fs::read_to_string(lease_dir.join("child.pid"))
            .unwrap()
            .trim()
            .to_owned();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!alive(&pid), "detached child {pid} survived its lease");
        assert!(neighbour.try_wait().unwrap().is_none());
        neighbour.kill().unwrap();
        neighbour.wait().unwrap();
    }

    #[tokio::test]
    async fn disk_measurement_counts_the_lease_and_its_cache_slot_only() {
        let dir = tempfile::tempdir().unwrap();
        let work_root = dir.path().join("work");
        let lease_dir = work_root.join("slot-0");
        let work_file = lease_dir.join("_work/checkout/output");
        fs::create_dir_all(work_file.parent().unwrap()).unwrap();
        fs::write(&work_file, vec![b'w'; 1 << 20]).unwrap();

        let cache_root = dir.path().join("cache");
        let slot_key = crate::drone::reclaim::cache_slot_key(&work_root, 0);
        let slot_file = cache_root
            .join("mono-ci/slots")
            .join(slot_key)
            .join("cargo-target/output");
        fs::create_dir_all(slot_file.parent().unwrap()).unwrap();
        fs::write(&slot_file, vec![b'c'; 1 << 20]).unwrap();

        let other_file = cache_root.join("mono-ci/slots/another-slot/cargo-target/output");
        fs::create_dir_all(other_file.parent().unwrap()).unwrap();
        fs::write(&other_file, vec![b'o'; 8 << 20]).unwrap();

        let sample = sample_disk_usage(lease_dir, cache_root, Arc::new(SystemExec)).await;
        assert!(sample.work_mib.is_some_and(|mib| mib >= 1));
        assert!(
            sample
                .cache_slot_mib
                .is_some_and(|mib| (1..8).contains(&mib))
        );
    }

    #[test]
    fn disk_measurement_runs_as_the_job_user() {
        use std::sync::Mutex;

        #[derive(Default)]
        struct RecordingExec(Mutex<Vec<(String, Vec<String>)>>);

        impl Exec for RecordingExec {
            fn run(&self, program: &str, args: &[&str]) -> io::Result<crate::drone::exec::Output> {
                self.0.lock().unwrap().push((
                    program.to_owned(),
                    args.iter().map(|arg| (*arg).to_owned()).collect(),
                ));
                Ok(crate::drone::exec::Output {
                    success: true,
                    stdout: "2048 /private/work/_work\n".to_owned(),
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let base = Arc::new(RecordingExec::default());
        let job_exec = crate::drone::jobuser::JobExec::new(
            base.clone(),
            JobUser {
                name: "borg-job".into(),
                home: dir.path().join("home"),
                priv_bin: "setpriv".into(),
                groups: None,
            },
        );
        assert_eq!(allocated_mib(&job_exec, &[dir.path().to_owned()]), Some(2));
        let expected_path = dir.path().to_string_lossy().into_owned();
        let calls = base.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "setpriv");
        assert_eq!(calls[0].1.last(), Some(&expected_path));
        assert!(calls[0].1.iter().any(|arg| arg == "du"));
        assert!(calls[0].1.iter().any(|arg| arg == "-skx"));
    }

    #[tokio::test]
    async fn abort_signal_stops_a_running_job() {
        let dir = tempfile::tempdir().unwrap();
        let runner = runner_with_script(dir.path(), "sleep 300");
        let work = dir.path().join("work");
        let (tx, rx) = tokio::sync::watch::channel(false);
        let secret = Secret::new("x");
        let cache = dir.path().join("cache");
        let spec = RunSpec {
            lease_id: "lease2",
            jit_config: &secret,
            runner_dir: &runner,
            lease_dir: &work.join("slot-0"),
            cache_root: &cache,
            extra_env: &[],
            job_user: None,
            max_job: Duration::from_secs(60),
            preempt_grace: Duration::from_secs(5),
            proc_root: Path::new("/proc"),
            cgroup: None,
            oom_score: None,
            docker_host: None,
            work_disk: None,
        };
        let (_ptx, prx) = tokio::sync::watch::channel(false);
        let abort = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = tx.send(true);
            tx
        });
        let out = run_lease(
            &spec,
            Arc::new(SystemExec),
            Arc::new(crate::drone::fsops::LocalFs),
            rx,
            prx,
        )
        .await
        .unwrap();
        let _tx = abort.await.unwrap();
        assert!(out.aborted && !out.timed_out);
    }

    #[tokio::test]
    async fn preempt_interrupts_the_runner_then_kills_it_after_the_grace_period() {
        let dir = tempfile::tempdir().unwrap();
        // Ignores SIGINT, so only the grace-period kill can end it.
        let runner = runner_with_script(dir.path(), "trap '' INT\necho up > up.txt\nsleep 300");
        let work = dir.path().join("work");
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let (ptx, prx) = tokio::sync::watch::channel(false);
        let secret = Secret::new("x");
        let cache = dir.path().join("cache");
        let spec = RunSpec {
            lease_id: "lease3",
            jit_config: &secret,
            runner_dir: &runner,
            lease_dir: &work.join("slot-0"),
            cache_root: &cache,
            extra_env: &[],
            job_user: None,
            max_job: Duration::from_secs(60),
            preempt_grace: Duration::from_millis(500),
            proc_root: Path::new("/proc"),
            cgroup: None,
            oom_score: None,
            docker_host: None,
            work_disk: None,
        };
        let stop = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = ptx.send(true);
            ptx
        });
        let started = Instant::now();
        let out = run_lease(
            &spec,
            Arc::new(SystemExec),
            Arc::new(crate::drone::fsops::LocalFs),
            rx,
            prx,
        )
        .await
        .unwrap();
        let _ptx = stop.await.unwrap();
        assert!(out.preempted && !out.timed_out && !out.aborted);
        assert_eq!(out.exit_code, KILLED_EXIT_CODE);
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[tokio::test]
    async fn unsafe_lease_ids_never_touch_the_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let runner = runner_with_script(dir.path(), "true");
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let secret = Secret::new("x");
        let spec = RunSpec {
            lease_id: "../escape",
            jit_config: &secret,
            runner_dir: &runner,
            lease_dir: &dir.path().join("work/slot-0"),
            cache_root: dir.path(),
            extra_env: &[],
            job_user: None,
            max_job: Duration::from_secs(1),
            preempt_grace: Duration::from_secs(1),
            proc_root: Path::new("/proc"),
            cgroup: None,
            oom_score: None,
            docker_host: None,
            work_disk: None,
        };
        let (_ptx, prx) = tokio::sync::watch::channel(false);
        assert!(
            run_lease(
                &spec,
                Arc::new(SystemExec),
                Arc::new(crate::drone::fsops::LocalFs),
                rx,
                prx
            )
            .await
            .is_err()
        );
        assert!(!dir.path().join("work").exists());
    }

    #[test]
    fn clone_hard_links_files_and_recreates_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        fs::create_dir_all(src.join("a/b")).unwrap();
        fs::write(src.join("a/b/f"), "data").unwrap();
        symlink("a/b/f", src.join("link")).unwrap();
        let dst = dir.path().join("dst");
        clone_tree(&src, &dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a/b/f")).unwrap(), "data");
        assert_eq!(fs::read_link(dst.join("link")).unwrap(), Path::new("a/b/f"));
        // Deleting the clone leaves the source intact.
        fs::remove_dir_all(&dst).unwrap();
        assert_eq!(fs::read_to_string(src.join("a/b/f")).unwrap(), "data");
    }

    #[test]
    fn group_rss_sums_members_of_the_group_only() {
        let dir = tempfile::tempdir().unwrap();
        let add = |pid: &str, comm: &str, pgrp: u32, rss: &str| {
            let p = dir.path().join(pid);
            fs::create_dir_all(&p).unwrap();
            fs::write(
                p.join("stat"),
                format!("{pid} ({comm}) S 1 {pgrp} {pgrp} 0 -1\n"),
            )
            .unwrap();
            fs::write(
                p.join("status"),
                format!("Name:\t{comm}\nVmRSS:\t{rss} kB\n"),
            )
            .unwrap();
        };
        add("100", "run.sh", 100, "1000");
        add("101", "weird) name", 100, "3000");
        add("200", "other", 200, "9999");
        fs::create_dir_all(dir.path().join("self")).unwrap();
        assert_eq!(group_rss_kib(dir.path(), 100), Some(4000));
        assert_eq!(group_rss_kib(dir.path(), 999), None);
    }

    #[test]
    fn a_lease_with_a_cgroup_is_never_sized_by_summed_rss() {
        let gib = 1u64 << 20;
        assert_eq!(used_kib(Some(12 << 30), || Some(181 * gib)), 12 * gib);
        assert_eq!(used_kib(None, || Some(4 * gib)), 4 * gib);
        assert_eq!(used_kib(None, || None), 0);
    }

    #[tokio::test]
    async fn a_lease_runs_in_its_memory_cgroup_and_reports_an_oom_kill() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cgroup");
        let service = root.join("borg-drone.service");
        fs::create_dir_all(&service).unwrap();
        fs::write(service.join("cgroup.controllers"), "memory\n").unwrap();
        let cgroups =
            crate::drone::memlimit::LeaseCgroups::detect(&root, "0::/borg-drone.service\n")
                .unwrap();
        let cgroup = cgroups
            .create(
                "lease9",
                crate::drone::memlimit::LeaseMemory {
                    max_bytes: 30 << 30,
                    high_bytes: 27 << 30,
                },
                125,
            )
            .unwrap();
        let lease_cg = service.join("lease-lease9");
        // The job stands in for the kernel: it records an OOM kill.
        let runner = runner_with_script(
            dir.path(),
            &format!("echo 'oom_kill 1' > {}/memory.events", lease_cg.display()),
        );
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let (_ptx, prx) = tokio::sync::watch::channel(false);
        let secret = Secret::new("jit");
        let spec = RunSpec {
            lease_id: "lease9",
            jit_config: &secret,
            runner_dir: &runner,
            lease_dir: &dir.path().join("work/slot-0"),
            cache_root: &dir.path().join("cache"),
            extra_env: &[],
            job_user: None,
            max_job: Duration::from_secs(30),
            preempt_grace: Duration::from_secs(5),
            proc_root: Path::new("/proc"),
            cgroup: Some(&cgroup),
            oom_score: None,
            docker_host: Some(Path::new("/srv/borg/docker-endpoints/slot-0.sock")),
            work_disk: None,
        };
        let out = run_lease(
            &spec,
            Arc::new(SystemExec),
            Arc::new(crate::drone::fsops::LocalFs),
            rx,
            prx,
        )
        .await
        .unwrap();
        assert_eq!(out.exit_code, 0);
        assert!(out.oom_killed);
        // The limit was set and the job's shell joined the cgroup first.
        assert_eq!(
            fs::read_to_string(lease_cg.join("memory.max")).unwrap(),
            (30u64 << 30).to_string()
        );
        assert_eq!(
            fs::read_to_string(lease_cg.join("job/cgroup.procs")).unwrap(),
            "0\n"
        );
    }
}
