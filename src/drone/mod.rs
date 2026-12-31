//! The drone: runs on every machine that joins the fleet.
//!
//! It probes the host, heartbeats to the queen with its capacity and owner
//! caps, and runs every lease the queen grants as an ephemeral runner in a
//! private directory, and every work unit it grants as a command (see
//! [`units`]). Leases and units share the slots, the local lease cap and
//! cleanup, which after each job is unconditional. On shutdown it stops
//! accepting work and lets in-flight jobs finish, up to a timeout.

pub mod admission;
pub mod caches;
pub mod capabilities;
pub mod cleanup;
pub mod client;
pub mod config;
pub mod credwipe;
pub mod docker_reclaim;
pub mod dockerproxy;
pub mod exec;
pub mod fsops;
pub(crate) mod hostview;
pub mod install;
pub mod invariants;
pub mod jobuser;
pub mod lease_reap;
pub mod memlimit;
pub mod pins;
pub mod reclaim;
pub(crate) mod registry_fault;
pub mod runner;
pub mod selfupdate;
pub mod slots;
pub mod standby;
mod unit_memory;
pub mod units;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinSet;

use crate::api::{HeartbeatRequest, LeaseGrant, ResultRequest};
use crate::classes::Class;
use crate::probe::{self, Host};
use caches::Caches;
use cleanup::{
    RootRemover, Scope, cleanup_docker, remove_lease_dir, sweep_work_root, valid_lease_id,
};
use client::{ClientError, QueenClient};
use config::DroneConfig;
use exec::Exec;
use fsops::{ExecFs, FsOps, LocalFs};
use jobuser::JobExec;
use runner::{RunSpec, run_lease};
use selfupdate::{Handled, Plan, SelfUpdate};
use slots::{SlotGuard, Slots, slot_dir, slot_name};
use standby::{Standbys, should_fail_open};

/// Attempts to deliver a lease result before giving up (the lease then
/// expires on the queen's side). The waits grow to a minute, so a queen that
/// is down for a few minutes does not lose results.
const RESULT_ATTEMPTS: u32 = 20;

type Held = Arc<Mutex<HashSet<String>>>;

/// Per running lease or unit, the switch the queen's `cancel_leases` or
/// `cancel_units` flips. Unit ids (`u-<hex>`) never collide with lease ids.
type Preempts = Arc<Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>;

/// Removes a lease or unit id from the held sets when its task ends, even by
/// panic.
struct HeldGuard {
    held: Held,
    preempts: Preempts,
    work_disk: runner::WorkDisk,
    /// The drone's unit ids, for a unit.
    units: Option<Held>,
    id: String,
}

impl Drop for HeldGuard {
    fn drop(&mut self) {
        // `held` first: an id briefly in `units` but not `held` is still
        // reported as a unit, never as a lease.
        if let Ok(mut held) = self.held.lock() {
            held.remove(&self.id);
        }
        if let Some(units) = &self.units
            && let Ok(mut units) = units.lock()
        {
            units.remove(&self.id);
        }
        if let Ok(mut preempts) = self.preempts.lock() {
            preempts.remove(&self.id);
        }
        if let Ok(mut work_disk) = self.work_disk.lock() {
            work_disk.remove(&self.id);
        }
    }
}

pub struct Drone {
    cfg: Arc<DroneConfig>,
    client: Arc<QueenClient>,
    host: Arc<dyn Host + Send + Sync>,
    exec: Arc<dyn Exec>,
    /// Runs commands as the job user (or as the drone when none is configured).
    job_exec: Arc<dyn Exec>,
    /// File operations on job-owned directories.
    fs_ops: Arc<dyn FsOps>,
    /// Every lease and unit holding a slot: the local cap, reclaim, the
    /// credential wipe and self-update all count both.
    held: Held,
    /// The unit ids among `held`, reported as `active_units` from the moment
    /// a unit is admitted until its result is delivered.
    units: Held,
    /// Standby deploy runners held unstarted.
    standbys: Standbys,
    preempts: Preempts,
    /// What each running lease has written so far; see [`runner::WorkDisk`].
    work_disk: runner::WorkDisk,
    abort: tokio::sync::watch::Sender<bool>,
    proc_root: Arc<Path>,
    caches: Arc<Caches>,
    slots: Arc<Slots>,
    /// Self-update hand-off; present when `state_dir` is configured.
    selfupdate: Option<SelfUpdate>,
    /// The node's own figures, for a drone in a container; see [`hostview`].
    host_view: Option<Arc<hostview::HostView>>,
    /// The queen wants another version: stop taking leases until idle.
    update_wanted: AtomicBool,
    /// Consecutive heartbeats whose `docker info` probe missed.
    docker_misses: invariants::DockerMisses,
    /// Removes fouled slots as root, beside the heartbeats.
    fouled_retry: Arc<FouledRetry>,
    /// The last tools probe, reused for a minute.
    tools_cache: probe::ToolsCache,
    /// Host invariants the last heartbeat found broken; logged on change.
    invariant_failures: Mutex<Vec<crate::envcontract::InvariantFailure>>,
    /// The last container network probe (`None`: passed or not run yet).
    network_probe: Arc<Mutex<Option<crate::envcontract::InvariantFailure>>>,
    /// Last Queen floor, retained while the Queen is unreachable.
    disk_floor: Arc<AtomicU64>,
    /// The free space reclaim keeps (shared with reclaim, which treats free
    /// space below it as critical): the Queen's floor for the largest class
    /// this drone hosts, never under `disk_floor`.
    reclaim_floor: Arc<AtomicU64>,
    /// The free work disk the next job needs, as the queen last said (shared
    /// with reclaim); 0 when unknown.
    next_job_free: Arc<AtomicU64>,
    capability_cache: capabilities::CapabilityCache,
    /// Busy-cores rate of the host, fed by heartbeats and lease samples.
    cpu_meter: Arc<crate::hostdiag::CpuMeter>,
    /// Build-box reclaim; `None` when off or unsupported here.
    reclaimer: Option<Arc<reclaim::Reclaimer>>,
    /// Job-credential wipe; `None` when off or unsupported here.
    credwipe: Option<Arc<credwipe::CredWiper>>,
    /// Per-lease memory cgroups; `None` without a delegated cgroup v2 tree.
    cgroups: Option<Arc<memlimit::LeaseCgroups>>,
    /// Launch order and OOM scores of the running leases.
    oom_order: Arc<memlimit::OomOrder>,
    /// Leases the host memory guard killed, reported as OOM-killed.
    guard_killed: Arc<Mutex<HashSet<String>>>,
    /// The job user's groups without `docker` (see `docker_proxy`).
    groups_without_docker: Option<Vec<u32>>,
    /// The version reported to the queen, with the binary's hash once
    /// measured (see `selfupdate::running_build_version`).
    reported_version: Arc<std::sync::OnceLock<String>>,
    /// Memory reservations and job shares of everything running here, when
    /// `local_admission` is on; see [`admission`].
    ledger: Option<Arc<admission::Ledger>>,
}

impl Drone {
    pub fn new(
        cfg: DroneConfig,
        client: QueenClient,
        host: Arc<dyn Host + Send + Sync>,
        exec: Arc<dyn Exec>,
    ) -> Self {
        let (abort, _) = tokio::sync::watch::channel(false);
        let slot_count = cfg.slot_count();
        // The job user's groups without `docker`, for leases that must reach
        // dockerd only through their endpoint. The capability probe and work
        // units keep the account's own groups.
        let groups_without_docker = cfg
            .job_user
            .as_ref()
            .filter(|_| cfg.docker_proxy.enabled)
            .and_then(|user| {
                let groups = user.groups_without_docker(exec.as_ref());
                if groups.is_none() {
                    tracing::warn!(
                        "docker_proxy: could not read {}'s groups; leases without host access get no Docker",
                        user.name
                    );
                }
                groups
            });
        let cfg = Arc::new(cfg);
        let (job_exec, fs_ops): (Arc<dyn Exec>, Arc<dyn FsOps>) = match &cfg.job_user {
            Some(user) => {
                let job_exec: Arc<dyn Exec> =
                    Arc::new(JobExec::new(Arc::clone(&exec), user.clone()));
                let fs_ops: Arc<dyn FsOps> = Arc::new(ExecFs::new(Arc::clone(&job_exec)));
                (job_exec, fs_ops)
            }
            None => {
                tracing::warn!(
                    "no job_user configured: jobs run as the drone's own user and can read its token"
                );
                (Arc::clone(&exec), Arc::new(LocalFs))
            }
        };
        let caches = Arc::new(Caches::new(
            Arc::clone(&cfg),
            Arc::clone(&job_exec),
            Arc::clone(&fs_ops),
            Arc::clone(&host),
        ));
        let selfupdate = cfg.state_dir.clone().map(SelfUpdate::new);
        let held = Held::default();
        let disk_floor = Arc::new(AtomicU64::new(
            crate::envcontract::DEFAULT_MIN_DISK_FREE_BYTES,
        ));
        let reclaim_floor = Arc::new(AtomicU64::new(
            crate::envcontract::DEFAULT_MIN_DISK_FREE_BYTES,
        ));
        let next_job_free = Arc::new(AtomicU64::new(0));
        let slots = Slots::new(slot_count);
        let reclaimer = reclaim::Reclaimer::new(
            &cfg,
            Arc::clone(&exec),
            Arc::clone(&held),
            Arc::clone(&slots),
            reclaim::Floors {
                docker: Arc::clone(&disk_floor),
                build: Arc::clone(&reclaim_floor),
                next_job: Arc::clone(&next_job_free),
            },
        );
        let setpriv = cfg
            .job_user
            .as_ref()
            .map_or_else(|| "setpriv".to_owned(), |u| u.priv_bin.clone());
        let credwipe = credwipe::CredWiper::new(
            &cfg.credential_wipe,
            cfg.job_user.as_ref().map(|u| u.home.clone()),
            reclaim::Commands::new(Arc::clone(&exec), setpriv),
        );
        let standbys = Standbys::load(cfg.state_dir.clone());
        let ledger = cfg.local_admission.enabled.then(|| {
            let host_mem_mib = probe::mem_mib(host.as_ref()).unwrap_or(0);
            let budget = cfg
                .local_admission
                .resolve(host_mem_mib, host.available_parallelism().unwrap_or(1));
            tracing::info!(
                "local admission: {} MiB memory budget, {} compiler jobs",
                budget.mem_budget_mib,
                budget.jobs_budget
            );
            for class in budget.unsatisfiable(host_mem_mib) {
                tracing::error!(
                    "local admission: a {class} build can never be admitted: local_admission.classes.{class}.mem_mib plus min_free_mem_mib ({} MiB) is more than this host's {host_mem_mib} MiB; lower them or remove them to use the defaults for this host",
                    budget.min_free_mem_mib
                );
            }
            admission::Ledger::new(budget)
        });
        let host_view = cfg.host_metrics_url.as_deref().and_then(|url| {
            hostview::HostView::new(url)
                .map(Arc::new)
                .map_err(|e| tracing::warn!("host view {url}: {e}"))
                .ok()
        });
        let fouled_retry = Arc::new(FouledRetry {
            slots: Arc::clone(&slots),
            fs_ops: Arc::clone(&fs_ops),
            root: RootRemover::new(
                Arc::clone(&exec),
                &cfg.docker_bin,
                cfg.host_invariants.probe_image(),
            ),
            work_root: cfg.work_root.clone(),
            running: AtomicBool::new(false),
        });
        Self {
            cfg,
            selfupdate,
            host_view,
            update_wanted: AtomicBool::new(false),
            docker_misses: invariants::DockerMisses::default(),
            fouled_retry,
            invariant_failures: Mutex::new(Vec::new()),
            network_probe: Arc::default(),
            tools_cache: probe::ToolsCache::default(),
            disk_floor,
            reclaim_floor,
            next_job_free,
            capability_cache: capabilities::CapabilityCache::default(),
            cpu_meter: Arc::default(),
            reclaimer,
            credwipe,
            cgroups: None,
            oom_order: Arc::default(),
            guard_killed: Arc::default(),
            groups_without_docker,
            reported_version: Arc::default(),
            ledger,
            client: Arc::new(client),
            host,
            exec,
            job_exec,
            fs_ops,
            caches,
            slots,
            held,
            units: Held::default(),
            standbys,
            preempts: Preempts::default(),
            work_disk: runner::WorkDisk::default(),
            abort,
            proc_root: Arc::from(Path::new("/proc")),
        }
    }

    /// The free space build-filesystem reclaim keeps right now, as last learned from the queen.
    pub fn reclaim_floor_bytes(&self) -> u64 {
        self.reclaim_floor.load(Ordering::Relaxed)
    }

    /// `(slot, lease id)` for every lease currently holding a slot.
    pub fn slot_assignments(&self) -> Vec<(usize, String)> {
        self.slots.assignments()
    }

    fn held_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .held
            .lock()
            .map(|h| h.iter().cloned().collect())
            .unwrap_or_default();
        ids.sort();
        ids
    }

    /// Units admitted and not yet reported (`active_units`).
    pub fn unit_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .units
            .lock()
            .map(|h| h.iter().cloned().collect())
            .unwrap_or_default();
        ids.sort();
        ids
    }

    /// Leases held (`active_leases`): the held ids that are not units. Lock
    /// order is `held`, then `units`, as in [`Self::admit`], so a unit being
    /// admitted is never reported as a lease.
    fn lease_ids(&self) -> Vec<String> {
        let Ok(held) = self.held.lock() else {
            return Vec::new();
        };
        let Ok(units) = self.units.lock() else {
            return Vec::new();
        };
        let mut ids: Vec<String> = held.difference(&units).cloned().collect();
        ids.sort();
        ids
    }

    /// Remove leftovers of a previous run: no lease is held yet, so every
    /// lease directory and borg-labelled docker resource is stale.
    pub async fn startup_sweep(&self) {
        let (work_root, exec, docker, fs_ops) = (
            self.cfg.work_root.clone(),
            Arc::clone(&self.exec),
            self.cfg.docker_bin.clone(),
            Arc::clone(&self.fs_ops),
        );
        let wiper = self.credwipe.clone();
        let retry = Arc::clone(&self.fouled_retry);
        let reported = Arc::clone(&self.reported_version);
        let swept = tokio::task::spawn_blocking(move || {
            // Set even when the binary cannot be hashed, so self-update,
            // which waits for this, still runs on the package version.
            let _ = reported.set(
                selfupdate::running_build_version()
                    .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned()),
            );
            // A removal container a previous run left would go on deleting
            // under the next lease: nothing is swept while one may exist.
            let dirs = match retry.root.none_left_under(&work_root) {
                Ok(()) => sweep_work_root(fs_ops.as_ref(), &work_root),
                Err(why) => {
                    tracing::warn!(
                        "startup sweep skipped: a removal container of a previous run could not be confirmed gone: {why}"
                    );
                    Ok(cleanup::Sweep::default())
                }
            };
            let docker = cleanup_docker(exec.as_ref(), &docker, Scope::AnyLease);
            if let Some(w) = wiper {
                w.wipe_job_home();
            }
            (dirs, docker)
        })
        .await;
        match swept {
            Ok((dirs, docker)) => {
                tracing::info!(
                    "startup sweep: {:?} lease dirs, {} docker resources",
                    dirs.as_ref().map(|d| d.removed.len()),
                    docker.removed.len()
                );
                for (name, why) in dirs.iter().flat_map(|d| &d.failed) {
                    tracing::warn!("startup sweep could not remove {name}: {why}");
                }
            }
            Err(e) => tracing::warn!("startup sweep failed: {e}"),
        }
        // A slot directory the sweep could not remove is fouled, so no lease
        // fails on it. It is removed as root after the first heartbeat, not
        // here: an updated drone that is still sweeping when the updater's
        // health deadline passes is rolled back.
        for index in 0..self.slots.capacity() {
            if slot_dir(&self.cfg.work_root, index)
                .symlink_metadata()
                .is_ok()
            {
                self.slots.foul(index);
                tracing::warn!(
                    "startup sweep left slot {index}; fouled until it is removed as root in the background"
                );
            }
        }
    }

    /// One heartbeat: report capacity, start any newly granted leases.
    /// Returns how many leases were started.
    pub async fn heartbeat_once(
        &self,
        accepting: bool,
        tasks: &mut JoinSet<()>,
    ) -> Result<usize, ClientError> {
        // Between jobs the drone obeys `desired_version`: once the queen wants
        // another version it stops accepting and updates when idle.
        let accepting = accepting && !self.update_wanted.load(Ordering::Relaxed);
        let host = Arc::clone(&self.host);
        let cfg = Arc::clone(&self.cfg);
        let (capacity, cache_free) = tokio::task::spawn_blocking(move || {
            let capacity = probe::probe_at(host.as_ref(), &cfg.work_root);
            let cache_free = probe::free_disk_mib_at(host.as_ref(), &cfg.cache_root)
                .map(|mib| mib.saturating_mul(1 << 20));
            (capacity, cache_free)
        })
        .await
        .map_err(|e| ClientError::Status {
            path: format!("probe: {e}"),
            status: 0,
        })?;
        let host = Arc::clone(&self.host);
        let meter = Arc::clone(&self.cpu_meter);
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let mut env_facts = tokio::task::spawn_blocking(move || {
            let now_ms =
                i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
                    .unwrap_or(i64::MAX);
            let busy = crate::hostdiag::observe_cpu(host.as_ref(), &meter, now_ms);
            let mut facts = probe::env_facts(host.as_ref(), now);
            facts.cpu_busy_pm = busy.zip(host.available_parallelism()).map(|(b, cpus)| {
                (b / f64::from(cpus.max(1)) * 1000.0)
                    .round()
                    .clamp(0.0, 1000.0) as u16
            });
            facts
        })
        .await
        .map_err(|e| ClientError::Status {
            path: format!("probe: {e}"),
            status: 0,
        })?;
        env_facts.cache_dir_free_bytes = cache_free;
        if let Some(view) = &self.host_view {
            let now_ms =
                i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
                    .unwrap_or(i64::MAX);
            if let Some(node) = view.read(now_ms).await {
                env_facts.host_mem_available_mib = Some(node.available_mib);
                env_facts.host_key = Some(node.key);
                env_facts.mem_psi_some_avg10_pm =
                    env_facts.mem_psi_some_avg10_pm.max(node.mem_psi_pm);
            }
        }
        // Host invariants (see `invariants`): any broken one means jobs
        // would fail late, so take none and say why.
        let disk_blocked = crate::envcontract::disk_admission(
            self.disk_floor.load(Ordering::Relaxed),
            capacity.free_disk_mib,
            cache_free,
        )
        .blocked();
        if disk_blocked && let Some(r) = &self.reclaimer {
            // Evict the least recently used build-cache slots now, not at
            // the next ten-minute tick: no job is admitted until then.
            r.kick();
        }
        let failures = self.host_invariant_failures(capacity.docker_usable, disk_blocked);
        if let Ok(mut last) = self.invariant_failures.lock() {
            invariants::log_change(&last, &failures);
            last.clone_from(&failures);
        }
        let invariants_hold = failures.iter().all(|f| f.check == "disk");
        env_facts.host_invariant_failures = failures;
        let accepting = accepting
            && invariants_hold
            && !crate::envcontract::disk_admission(
                self.disk_floor.load(Ordering::Relaxed),
                capacity.free_disk_mib,
                cache_free,
            )
            .blocked();
        // The tools probe never fails the heartbeat: no map means not measured.
        let (exec, cache) = (Arc::clone(&self.job_exec), self.tools_cache.clone());
        env_facts.tools = tokio::task::spawn_blocking(move || cache.get(exec.as_ref(), now))
            .await
            .ok()
            .flatten();
        // Slow execution proofs must not make an otherwise healthy drone
        // miss its heartbeat and cause the queen to requeue active work.
        // Refreshes share the existing task set, and drain starts none.
        if accepting {
            self.capability_cache.refresh_if_due(
                Arc::clone(&self.job_exec),
                Arc::clone(&self.cfg),
                now,
                tasks,
            );
        }
        env_facts.capabilities = self.capability_cache.snapshot();
        if let Some(ledger) = &self.ledger {
            ledger.note_hostname(&capacity.hostname);
        }
        let req = HeartbeatRequest {
            capacity,
            caps: self.advertised_caps(),
            accepting,
            takes_leases: Some(self.cfg.accept_leases),
            active_leases: self.lease_ids(),
            work_disk_mib: self.work_disk.lock().ok().map(|w| w.clone()),
            cache_stats: self.caches.stats(),
            version: Some(
                self.reported_version
                    .get()
                    .cloned()
                    .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned()),
            ),
            extra_labels: self.cfg.extra_labels.clone(),
            trust: self.cfg.trust,
            held_standby: self.standbys.ids(),
            reclaim: self.reclaimer.as_ref().and_then(|r| r.heartbeat_stats()),
            update_report: self
                .selfupdate
                .as_ref()
                .and_then(SelfUpdate::pending_report),
            // Lists every admitted unit until its result is delivered: the
            // first listing acknowledges it, and a running unit the queen
            // stops hearing about is re-queued.
            active_units: self.unit_ids(),
            runs_units: true,
            env_facts: Some(env_facts),
        };
        let free_mib = req.capacity.free_disk_mib;
        let resp = self.client.heartbeat(&req).await?;
        self.disk_floor
            .store(resp.min_free_disk_bytes, Ordering::Relaxed);
        self.reclaim_floor.store(
            reclaim_floor(resp.min_free_disk_bytes, resp.reclaim_floor_bytes),
            Ordering::Relaxed,
        );
        let next_job = resp.next_job_free_bytes.unwrap_or(0);
        self.next_job_free.store(next_job, Ordering::Relaxed);
        if let Some(r) = &self.reclaimer
            && free_mib.is_some_and(|mib| mib.saturating_mul(1 << 20) < next_job)
        {
            // The queen refuses the next job over disk: make room now. It
            // places the job on a later pass, from the reading that follows.
            r.kick_for_job();
        }
        let accepting = accepting
            && !crate::envcontract::disk_admission(
                resp.min_free_disk_bytes,
                req.capacity.free_disk_mib,
                cache_free,
            )
            .blocked();
        self.measure_version().await;
        let defer = self.after_heartbeat(&req, resp.desired_version.as_deref());
        if let Some(ledger) = &self.ledger {
            // Local clients submit to the fleet only while this drone could
            // be given the unit.
            ledger.note_heartbeat(accepting && !defer, now);
        }
        if let Some(credential) = resp.mirror_credential {
            self.caches.set_mirror_credential(credential);
        }
        if let Some(token) = &resp.git_copy_token {
            self.caches
                .git()
                .set_copy(self.client.queen_url(), token.expose());
        }
        if let Ok(preempts) = self.preempts.lock() {
            for id in resp.cancel_leases.iter().chain(&resp.cancel_units) {
                if let Some(tx) = preempts.get(id) {
                    let _ = tx.send(true);
                }
            }
        }
        if let Some(ledger) = &self.ledger {
            for r in &resp.lease_reserve {
                if ledger.resize_placed(&r.lease_id, r.mem_mib) {
                    tracing::info!(
                        "lease {} now reserves {} here",
                        r.lease_id,
                        r.mem_mib
                            .map_or("its class's memory".to_owned(), |m| format!("{m} MiB")),
                    );
                }
            }
        }
        for id in &resp.drop_standby {
            self.standbys.remove(id);
        }
        for grant in resp.standby {
            self.standbys.insert(grant);
        }
        let mut started = 0;
        for grant in resp.leases {
            if accepting && !defer && self.start_lease(grant, tasks) {
                started += 1;
            }
        }
        // Grants are resent until acknowledged; one already held is not
        // started twice (`admit`). One left unstarted is re-queued by the
        // queen after `lease_ttl_secs`.
        for grant in resp.units {
            if accepting && !defer && self.start_unit(grant, tasks) {
                started += 1;
            }
        }
        if accepting && !defer {
            started += self.start_standbys(Some(&resp.start_standby), tasks);
        }
        Ok(started)
    }

    /// Start held standby runners: the ones in `only`, or all of them. A
    /// standby that cannot start now (no slot) stays held.
    fn start_standbys(&self, only: Option<&[String]>, tasks: &mut JoinSet<()>) -> usize {
        let ids = match only {
            Some(ids) => ids.to_vec(),
            None => self.standbys.ids(),
        };
        let mut started = 0;
        for id in ids {
            let Some(grant) = self.standbys.get(&id) else {
                continue;
            };
            if self.start_lease(grant, tasks) {
                // The lease now lives in `active_leases`; the JIT config is
                // single use, so a restart must not find it again.
                self.standbys.remove(&id);
                started += 1;
            }
        }
        started
    }

    /// Start every held standby because the queen has been unreachable.
    async fn fail_open(&self, tasks: &mut JoinSet<()>) {
        if self.standbys.ids().is_empty() {
            return;
        }
        let host = Arc::clone(&self.host);
        let cfg = Arc::clone(&self.cfg);
        let Ok((work_free, cache_free)) = tokio::task::spawn_blocking(move || {
            probe::job_disk_space(host.as_ref(), &cfg.work_root, &cfg.cache_root)
        })
        .await
        else {
            return;
        };
        let global = self.disk_floor.load(Ordering::Relaxed);
        let ids = self.standbys.ids();
        let admitted: Vec<String> = ids
            .iter()
            .filter(|id| {
                self.standbys.get(id).is_some_and(|g| {
                    !crate::envcontract::disk_admission(
                        fail_open_floor(&g, global),
                        work_free,
                        cache_free,
                    )
                    .blocked()
                })
            })
            .cloned()
            .collect();
        if admitted.len() < ids.len() {
            tracing::warn!(
                "disk below admission floor: leaving {} standby runner(s) unstarted",
                ids.len() - admitted.len()
            );
        }
        if admitted.is_empty() {
            return;
        }
        let started = self.start_standbys(Some(&admitted), tasks);
        if started > 0 {
            tracing::warn!("queen unreachable: started {started} standby deploy runner(s)");
        }
    }

    /// Claim a slot for `grant` and run it as a lease. Returns whether it
    /// started.
    fn start_lease(&self, grant: LeaseGrant, tasks: &mut JoinSet<()>) -> bool {
        let Some(ctx) = self.claim(&grant.lease_id, grant.class, false) else {
            return false;
        };
        tasks.spawn(handle_lease(ctx, grant));
        true
    }

    /// Claim a slot for a work unit and run it. Returns whether it started.
    fn start_unit(&self, grant: crate::units::UnitGrant, tasks: &mut JoinSet<()>) -> bool {
        let Some(ctx) = self.claim(&grant.unit_id, grant.class, true) else {
            return false;
        };
        tasks.spawn(units::handle_unit(ctx, grant));
        true
    }

    /// The caps sent to the queen. With local admission on, the memory cap is
    /// the local budget (or the owner's cap if lower) less what local tokens
    /// hold: the queen cannot see those builds, so it is shown less room.
    /// The per-class caps are how many of each class the budget holds (or
    /// the owner's cap if lower): the queen charges a class by its own
    /// table, which may be smaller than this host reserves for it.
    ///
    /// Caps only make a grant that does not fit yet rare. What keeps memory
    /// from being promised twice is [`reserve_memory`].
    fn advertised_caps(&self) -> crate::allocator::HostCaps {
        let mut caps = self.cfg.host_caps();
        if let Some(ledger) = &self.ledger {
            let budget = ledger.budget().mem_budget_mib;
            let cap = caps.max_mem_mib.map_or(budget, |owner| owner.min(budget));
            // Never 0: the queen reads that as an invalid cap, not "full".
            caps.max_mem_mib = Some(cap.saturating_sub(ledger.token_reserved_mib()).max(1));
            for (class, fit) in ledger.budget().class_caps() {
                caps.max_class_leases
                    .entry(class)
                    .and_modify(|owner| *owner = (*owner).min(fit))
                    .or_insert(fit);
            }
        }
        caps
    }

    /// Admit `id` and give it a slot for its class, a cancel switch and the
    /// shared job machinery. `None` when it may not start now.
    fn claim(&self, id: &str, class: Class, unit: bool) -> Option<LeaseContext> {
        if !self.admit(id, unit) {
            return None;
        }
        let held = HeldGuard {
            held: Arc::clone(&self.held),
            preempts: Arc::clone(&self.preempts),
            work_disk: Arc::clone(&self.work_disk),
            units: unit.then(|| Arc::clone(&self.units)),
            id: id.to_owned(),
        };
        let (preempt_tx, preempt) = tokio::sync::watch::channel(false);
        if let Ok(mut preempts) = self.preempts.lock() {
            preempts.insert(id.to_owned(), preempt_tx);
        }
        let Some(slot) = self.slots.acquire(id, class) else {
            tracing::warn!("no free slot for {id}; leaving it unstarted");
            return None;
        };
        Some(LeaseContext {
            ledger: self.ledger.clone(),
            class,
            cfg: Arc::clone(&self.cfg),
            host: Arc::clone(&self.host),
            cpu_meter: Arc::clone(&self.cpu_meter),
            client: Arc::clone(&self.client),
            exec: Arc::clone(&self.exec),
            job_exec: Arc::clone(&self.job_exec),
            fs_ops: Arc::clone(&self.fs_ops),
            abort: self.abort.subscribe(),
            preempt,
            proc_root: Arc::clone(&self.proc_root),
            caches: Arc::clone(&self.caches),
            credwipe: self.credwipe.clone(),
            reclaimer: self.reclaimer.clone(),
            cgroups: self.cgroups.clone(),
            oom_order: Arc::clone(&self.oom_order),
            guard_killed: Arc::clone(&self.guard_killed),
            groups_without_docker: self.groups_without_docker.clone(),
            slot,
            held,
        })
    }

    /// The host invariants a heartbeat reports: the cheap checks run now
    /// plus the latest container network probe. Any failure but `disk`
    /// keeps the drone from taking leases.
    fn host_invariant_failures(
        &self,
        docker_usable: bool,
        disk_blocked: bool,
    ) -> Vec<crate::envcontract::InvariantFailure> {
        // The drone's own state, not a probe of the host: reported even
        // when the host checks are off.
        let mut f: Vec<_> = invariants::slots(
            self.slots.fouled_count(),
            self.slots.capacity(),
            &self.cfg.work_root,
        )
        .into_iter()
        .collect();
        if !self.cfg.host_invariants.enabled {
            return f;
        }
        f.extend(invariants::fast_checks(
            self.host.as_ref(),
            self.docker_misses.answers(docker_usable),
            disk_blocked,
        ));
        if let Ok(p) = self.network_probe.lock()
            && let Some(n) = p.as_ref()
        {
            f.push(n.clone());
        }
        f.sort();
        f
    }

    /// Probe container networking end to end now and every
    /// `host_invariants.interval_secs`, or a minute after a probe that failed
    /// (`invariants::next_probe_delay`); heartbeats use the latest result, so
    /// the drone takes no lease from a failed probe until one passes.
    /// With `host_memory_guard_mib`, kill the newest lease's cgroup whenever
    /// the host's available memory falls below it, so an older job with more
    /// work to lose, the drone and the host's services never meet the kernel
    /// OOM killer, which would weigh memory use over age.
    fn spawn_memory_guard(&self) -> Option<tokio::task::JoinHandle<()>> {
        let floor = self.cfg.host_memory_guard_mib?;
        let Some(cgroups) = self.cgroups.clone() else {
            tracing::warn!(
                "host_memory_guard_mib is set but leases have no cgroups; the guard is off"
            );
            return None;
        };
        let (order, killed, meminfo) = (
            Arc::clone(&self.oom_order),
            Arc::clone(&self.guard_killed),
            self.proc_root.join("meminfo"),
        );
        Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(GUARD_EVERY).await;
                let Some(available) = std::fs::read_to_string(&meminfo)
                    .ok()
                    .and_then(|m| memlimit::mem_available_mib(&m))
                else {
                    continue;
                };
                // A lease still setting up has an empty cgroup; skip it.
                let Some(victim) = guard_victims(available, floor, &order)
                    .into_iter()
                    .find(|id| cgroups.kill(id))
                else {
                    continue;
                };
                {
                    tracing::warn!(
                        "host memory guard: {available} MiB available, below {floor} MiB; killed the newest lease {victim}"
                    );
                    if let Ok(mut k) = killed.lock() {
                        k.insert(victim.clone());
                    }
                    // A killed lease frees its memory as it exits; do not
                    // take a second one before that shows.
                    order.release(&victim);
                    tokio::time::sleep(GUARD_COOLDOWN).await;
                }
            }
        }))
    }

    fn spawn_network_probe(&self) -> Option<tokio::task::JoinHandle<()>> {
        let s = self.cfg.host_invariants.clone();
        if !s.enabled || !s.container_network {
            return None;
        }
        let (exec, host, out) = (
            Arc::clone(&self.exec),
            Arc::clone(&self.host),
            Arc::clone(&self.network_probe),
        );
        let docker = self.cfg.docker_bin.clone();
        let (held, state_dir) = (Arc::clone(&self.held), self.cfg.state_dir.clone());
        Some(tokio::spawn(async move {
            let mut heal = invariants::DockerHeal::default();
            loop {
                let wait = network_probe_round(&exec, &host, &docker, &s, &out).await;
                let failing = out.lock().map(|slot| slot.is_some()).unwrap_or(false);
                let busy = held.lock().map_or(1, |h| h.len());
                if heal.observe(failing, busy, std::time::Instant::now())
                    && let Some(dir) = &state_dir
                {
                    request_docker_restart(dir);
                }
                tokio::time::sleep(wait).await;
            }
        }))
    }

    /// Measure the running build once (the startup sweep normally has), so
    /// self-update never waits on the sweep having run first.
    async fn measure_version(&self) {
        if self.reported_version.get().is_some() {
            return;
        }
        let version = tokio::task::spawn_blocking(selfupdate::running_build_version)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
        let _ = self.reported_version.set(version);
    }

    /// Tell the updater this build is up before the startup sweep and the
    /// first heartbeat, which can take minutes on a loaded host
    /// ([`crate::update::health::HealthRecord::starting`]).
    async fn record_starting(&self) {
        let Some(su) = &self.selfupdate else {
            return;
        };
        self.measure_version().await;
        let Some(own) = self.reported_version.get() else {
            return;
        };
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if let Err(e) = su.record_starting(own, now) {
            tracing::warn!("write starting health record: {e}");
        }
    }

    /// What a successful heartbeat means for self-update: the queen has the
    /// updater's report, the running binary is demonstrably working, and the
    /// queen may want another version (older ones included). Returns true when
    /// leases granted in this response must be left unstarted because an update
    /// is being handed to the updater.
    fn after_heartbeat(&self, req: &HeartbeatRequest, desired: Option<&str>) -> bool {
        let Some(su) = &self.selfupdate else {
            return false;
        };
        // The build version (`0.1.0+<hash>`), as reported to the queen: the
        // updater waits for health evidence from exactly the build it
        // installed, and the queen's target names that build.
        // `measure_version` ran just before; without a measurement decide
        // nothing, since the bare package version never matches a build.
        let Some(own) = self.reported_version.get().map(String::as_str) else {
            return false;
        };
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if let Err(e) = su.record_health(own, now) {
            tracing::warn!("write health record: {e}");
        }
        if req.update_report.is_some() {
            su.acknowledge_report();
        }
        let held = self.held_ids().len();
        let desired = match selfupdate::plan(desired, own, held) {
            Plan::Stay => {
                self.update_wanted.store(false, Ordering::Relaxed);
                return false;
            }
            Plan::FinishJobsFirst => {
                // No new jobs meanwhile, unless this target already failed
                // here: it is not retried, so there is nothing to drain for.
                let drains = desired.is_none_or(|d| !su.gave_up_on(d));
                self.update_wanted.store(drains, Ordering::Relaxed);
                return false;
            }
            Plan::UpdateNow => desired.unwrap_or(own),
        };
        match su.handle(desired, own) {
            Ok(Handled::Requested) => {
                tracing::info!("update to {desired} requested");
                self.update_wanted.store(true, Ordering::Relaxed);
                true
            }
            Ok(Handled::InFlight) => {
                self.update_wanted.store(true, Ordering::Relaxed);
                true
            }
            Ok(Handled::Blocked) => {
                tracing::warn!("not retrying the failed update to {desired}");
                self.update_wanted.store(false, Ordering::Relaxed);
                false
            }
            Ok(Handled::UpToDate) => false,
            Err(e) => {
                tracing::warn!("request update to {desired}: {e}");
                self.update_wanted.store(false, Ordering::Relaxed);
                false
            }
        }
    }

    /// Whether a granted lease or unit may start: well-formed, not already
    /// running, and within the slots and local lease cap, which leases and
    /// units share. Claims the id if so.
    fn admit(&self, lease_id: &str, unit: bool) -> bool {
        if !valid_lease_id(lease_id) {
            tracing::warn!("ignoring lease with unsafe id");
            return false;
        }
        let Ok(mut held) = self.held.lock() else {
            return false;
        };
        if held.contains(lease_id) {
            return false;
        }
        if held.len() >= self.cfg.slot_count() {
            tracing::warn!(
                "all {} slots are busy; leaving lease {lease_id} unstarted",
                self.cfg.slot_count()
            );
            return false;
        }
        if self
            .cfg
            .max_leases
            .is_some_and(|cap| held.len() >= usize::try_from(cap).unwrap_or(usize::MAX))
        {
            tracing::warn!("at local lease cap; leaving lease {lease_id} unstarted");
            return false;
        }
        // Lock order `held` then `units` (see `lease_ids`).
        if unit {
            let Ok(mut units) = self.units.lock() else {
                return false;
            };
            units.insert(lease_id.to_owned());
        }
        held.insert(lease_id.to_owned());
        true
    }

    /// Heartbeat until `shutdown` resolves, then drain.
    /// Run each lease in its own memory-limited cgroup when this host
    /// delegates a cgroup v2 tree with the memory controller to the drone
    /// (see [`memlimit`]); otherwise say why and run without limits.
    #[must_use]
    pub fn with_lease_cgroups(self) -> Self {
        match memlimit::LeaseCgroups::system() {
            Ok(c) => self.with_cgroups(c),
            Err(e) => {
                tracing::warn!("leases run without memory limits: {e}");
                self
            }
        }
    }

    /// Run leases and measure units in `cgroups`.
    #[must_use]
    pub fn with_cgroups(mut self, cgroups: memlimit::LeaseCgroups) -> Self {
        self.cgroups = Some(Arc::new(cgroups));
        self
    }

    pub async fn run(self, shutdown: impl std::future::Future<Output = ()>) {
        self.record_starting().await;
        self.startup_sweep().await;
        let mut tasks = JoinSet::new();
        let cache_background = self.caches.spawn_background();
        let reclaim_background = self.reclaimer.as_ref().map(reclaim::Reclaimer::spawn);
        let network_background = self.spawn_network_probe();
        let guard_background = self.spawn_memory_guard();
        let admission_background = self.spawn_local_admission().await;
        let held = Arc::clone(&self.held);
        let credwipe_background = self
            .credwipe
            .as_ref()
            .map(|w| w.spawn(move || held.lock().is_ok_and(|h| h.is_empty())));
        let mut every = tokio::time::interval(Duration::from_secs(self.cfg.heartbeat_secs));
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tokio::pin!(shutdown);
        // `interval.tick`, `shutdown` and `JoinSet::join_next` are cancel-safe.
        // While the queen is unreachable, running leases carry on, no new lease
        // arrives, and heartbeats are retried with backoff.
        let mut failures = 0u32;
        let mut retry_at = tokio::time::Instant::now();
        let mut last_ok_at = time::OffsetDateTime::now_utc().unix_timestamp();
        loop {
            tokio::select! {
                _ = every.tick() => {
                    let now = time::OffsetDateTime::now_utc().unix_timestamp();
                    if should_fail_open(last_ok_at, now, self.cfg.fail_open_after_secs) {
                        self.fail_open(&mut tasks).await;
                    }
                    if tokio::time::Instant::now() < retry_at {
                        // Slots are local: a queen that is away does not
                        // hold their removal back.
                        self.fouled_retry.kick();
                        continue;
                    }
                    // A heartbeat on a loaded host can take minutes (docker
                    // probes that time out). Stopping must not wait for it:
                    // on 2026-12-03 dev-desktop took 2m19s to stop, past
                    // systemd's patience and the updater's health window.
                    // Dropping it starts no lease; the queen requeues a grant.
                    let beat = tokio::select! {
                        r = self.heartbeat_once(self.cfg.accept_leases, &mut tasks) => r,
                        () = &mut shutdown => break,
                    };
                    match beat {
                        Ok(_) => {
                            failures = 0;
                            last_ok_at = time::OffsetDateTime::now_utc().unix_timestamp();
                        }
                        Err(e) => {
                            failures = failures.saturating_add(1);
                            let wait = selfupdate::backoff(self.cfg.heartbeat_secs, failures);
                            retry_at = tokio::time::Instant::now() + Duration::from_secs(wait);
                            tracing::warn!("heartbeat failed ({failures} in a row), retrying in {wait}s: {e}");
                        }
                    }
                    // After the heartbeat, never before the first one, and
                    // not awaited (see `FouledRetry`).
                    self.fouled_retry.kick();
                }
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                () = &mut shutdown => break,
            }
        }

        tracing::info!(
            "draining: no new leases; waiting up to {}s for {} task(s)",
            self.cfg.drain_timeout_secs,
            tasks.len()
        );
        let deadline = tokio::time::sleep(Duration::from_secs(self.cfg.drain_timeout_secs));
        tokio::pin!(deadline);
        while !tasks.is_empty() {
            tokio::select! {
                _ = every.tick() => {
                    if let Err(e) = self.heartbeat_once(false, &mut tasks).await {
                        tracing::warn!("heartbeat failed: {e}");
                    }
                }
                _ = tasks.join_next() => {}
                () = &mut deadline => {
                    tracing::warn!("drain timeout: stopping remaining jobs");
                    let _ = self.abort.send(true);
                    while tasks.join_next().await.is_some() {}
                }
            }
        }
        cache_background.abort();
        if let Some(r) = reclaim_background {
            r.abort();
        }
        if let Some(w) = credwipe_background {
            w.abort();
        }
        if let Some(n) = network_background {
            n.abort();
        }
        if let Some(g) = guard_background {
            g.abort();
        }
        if let Some(a) = admission_background {
            a.abort();
        }
    }

    /// Serve local tokens on `local_admission.socket`, when configured;
    /// [`Self::run`] does this itself. A socket that cannot be served is
    /// logged, not fatal: units still run and are still accounted, and
    /// clients are told no drone answers.
    pub async fn spawn_local_admission(&self) -> Option<tokio::task::JoinHandle<()>> {
        let ledger = self.ledger.as_ref()?;
        let path = self.cfg.local_admission.socket.as_ref()?;
        let served = admission::serve(
            Arc::clone(ledger),
            path,
            Arc::clone(&self.host),
            self.host_view.clone(),
            Duration::from_secs(self.cfg.max_job_secs),
        )
        .await;
        match served {
            Ok(task) => {
                tracing::info!("local admission: serving tokens on {}", path.display());
                Some(task)
            }
            Err(e) => {
                tracing::error!("local admission: cannot serve {}: {e}", path.display());
                None
            }
        }
    }
}

/// How often the host memory guard reads `/proc/meminfo`.
const GUARD_EVERY: Duration = Duration::from_secs(1);
/// After a kill, how long the guard waits for the memory to come back.
const GUARD_COOLDOWN: Duration = Duration::from_secs(15);

/// The lease the host memory guard kills when `available_mib` is below
/// `floor_mib`: the newest running one.
/// The leases the host memory guard may kill when `available_mib` is below
/// `floor_mib`, newest first; it takes the first that has processes.
fn guard_victims(available_mib: u64, floor_mib: u64, order: &memlimit::OomOrder) -> Vec<String> {
    if available_mib < floor_mib {
        order.newest_first()
    } else {
        Vec::new()
    }
}

struct LeaseContext {
    cfg: Arc<DroneConfig>,
    host: Arc<dyn Host + Send + Sync>,
    cpu_meter: Arc<crate::hostdiag::CpuMeter>,
    client: Arc<QueenClient>,
    exec: Arc<dyn Exec>,
    job_exec: Arc<dyn Exec>,
    fs_ops: Arc<dyn FsOps>,
    abort: tokio::sync::watch::Receiver<bool>,
    preempt: tokio::sync::watch::Receiver<bool>,
    proc_root: Arc<Path>,
    caches: Arc<Caches>,
    credwipe: Option<Arc<credwipe::CredWiper>>,
    reclaimer: Option<Arc<reclaim::Reclaimer>>,
    cgroups: Option<Arc<memlimit::LeaseCgroups>>,
    oom_order: Arc<memlimit::OomOrder>,
    guard_killed: Arc<Mutex<HashSet<String>>>,
    /// The job user's groups without `docker` (see `docker_proxy`).
    groups_without_docker: Option<Vec<u32>>,
    /// The host's reservations, with local admission on; the job takes its
    /// own through [`reserve_memory`] before it starts.
    ledger: Option<Arc<admission::Ledger>>,
    /// The class the queen placed this job as.
    class: Class,
    /// Dropped before `held`, so the slot is free whenever the id is.
    slot: SlotGuard,
    held: HeldGuard,
}

/// How a placed job's wait for its memory ended.
enum Memory {
    /// Reserved (or local admission is off): the job may start.
    Held(Option<admission::Reservation>),
    /// The drone is shutting down.
    Aborted,
    /// The queen cancelled or preempted the job while it waited.
    Cancelled,
}

/// Take the job's memory reservation (`queen_mib` when the queen sized the
/// lease by its job, so both hold the same number; else this host's own for
/// the class), waiting for it if a local token or a
/// larger reservation than the queen assumed has the room. The job is
/// already acknowledged (it is in `held`), so the queen sees it as started
/// and counts no failed attempt; it simply has not begun to build. While it
/// waits no local token is granted, and `on_wait` is told why once.
async fn reserve_memory(
    ctx: &LeaseContext,
    id: &str,
    label: &str,
    queen_mib: Option<u64>,
    on_wait: impl FnOnce(&admission::Blocked),
) -> Memory {
    let Some(ledger) = &ctx.ledger else {
        return Memory::Held(None);
    };
    let now = || time::OffsetDateTime::now_utc().unix_timestamp();
    let blocked = match ledger.reserve_placed_sized(id, ctx.class, queen_mib, label, now()) {
        Ok(reservation) => return Memory::Held(Some(reservation)),
        Err(blocked) => blocked,
    };
    tracing::info!("{id} ({}) waits for memory: {blocked}", ctx.class);
    on_wait(&blocked);
    let _waiting = ledger.placed_waiter(id);
    loop {
        // Each arm is cancel-safe: a sleep, and two watch receivers that are
        // cloned per pass and only read.
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
            () = units::raised(ctx.abort.clone()) => return Memory::Aborted,
            () = units::raised(ctx.preempt.clone()) => return Memory::Cancelled,
        }
        if let Ok(reservation) = ledger.reserve_placed_sized(id, ctx.class, queen_mib, label, now())
        {
            return Memory::Held(Some(reservation));
        }
    }
}

/// The OOM kill count of the drone's container, when `watch` says this lease
/// has to go by it; see [`memlimit::container_oom_kills`].
async fn container_ooms(ctx: &LeaseContext, watch: bool) -> Option<u64> {
    if !watch {
        return None;
    }
    let host = Arc::clone(&ctx.host);
    tokio::task::spawn_blocking(move || memlimit::container_oom_kills(host.as_ref()))
        .await
        .ok()
        .flatten()
}

/// Sample the host for this lease's diagnostics. Never fails the lease.
async fn sample_host(ctx: &LeaseContext) -> Option<crate::hostdiag::HostSample> {
    let (host, cfg, meter) = (
        Arc::clone(&ctx.host),
        Arc::clone(&ctx.cfg),
        Arc::clone(&ctx.cpu_meter),
    );
    let active = ctx
        .held
        .held
        .lock()
        .map(|h| u32::try_from(h.len()).unwrap_or(u32::MAX))
        .unwrap_or(0);
    tokio::task::spawn_blocking(move || {
        let now_ms =
            i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
                .unwrap_or(i64::MAX);
        crate::hostdiag::sample(
            host.as_ref(),
            &cfg.work_root,
            &cfg.cache_root,
            active,
            &meter,
            now_ms,
        )
    })
    .await
    .ok()
}

/// The removal of fouled slots as root (see [`RootRemover`]). It runs
/// beside the heartbeats and the leases, never inside them, and one at a
/// time: emptying a slot through Docker can take minutes, a drone that
/// misses heartbeats has its running work requeued, an updated drone that
/// has not heartbeated within the updater's health deadline is rolled back,
/// and a unit whose result waits on it is failed as overdue by the queen
/// while its client reruns the work.
struct FouledRetry {
    slots: Arc<Slots>,
    fs_ops: Arc<dyn FsOps>,
    root: RootRemover,
    work_root: std::path::PathBuf,
    running: AtomicBool,
}

impl FouledRetry {
    /// Start a retry of the fouled slots no lease holds, unless there is
    /// nothing to retry or one is running. Returns at once.
    fn kick(self: &Arc<Self>) {
        if !self.slots.any_fouled() || self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        /// Lets the next kick start a retry, also after a panic.
        struct Done(Arc<FouledRetry>);
        impl Drop for Done {
            fn drop(&mut self) {
                self.0.running.store(false, Ordering::SeqCst);
            }
        }
        let done = Done(Arc::clone(self));
        tokio::task::spawn_blocking(move || {
            let retry = &done.0;
            let cleared = retry.slots.retry_fouled(
                retry.fs_ops.as_ref(),
                Some(&retry.root),
                &retry.work_root,
            );
            for i in cleared {
                tracing::info!("slot {i} removed; leases may use it again");
            }
        });
    }
}

/// Remove what the lease or unit `id` left: its docker resources, its slot
/// directory and, when it is the last job running, the job user's
/// credentials. The result is reported after this, so it does only what the
/// job user can do quickly: a slot it cannot remove is fouled, and the retry
/// beside the next heartbeat removes it as root.
async fn cleanup_slot(ctx: &LeaseContext, id: &str) -> bool {
    let index = ctx.slot.index();
    let slots = Arc::clone(ctx.slot.slots());
    let (work_root, owned_id, slot_name, docker, exec, fs_ops) = (
        ctx.cfg.work_root.clone(),
        id.to_owned(),
        slot_name(index),
        ctx.cfg.docker_bin.clone(),
        Arc::clone(&ctx.exec),
        Arc::clone(&ctx.fs_ops),
    );
    // The job user's home is shared by every lease, so it is wiped only
    // when this is the last lease running.
    let last_lease = ctx.held.held.lock().is_ok_and(|h| h.len() <= 1);
    let wiper = ctx.credwipe.clone().filter(|_| last_lease);
    let cleaned = tokio::task::spawn_blocking(move || {
        let docker = cleanup_docker(exec.as_ref(), &docker, Scope::Lease(&owned_id));
        let dir = remove_lease_dir(fs_ops.as_ref(), None, &work_root, &slot_name);
        let wiped = wiper.is_none_or(|w| w.wipe_job_home());
        (dir, docker, wiped)
    })
    .await;
    match cleaned {
        Ok((dir, docker, wiped)) => {
            let complete =
                dir.is_ok() && docker.errors.is_empty() && docker.skipped.is_empty() && wiped;
            match dir {
                Ok(_) => slots.clear(index),
                Err(e) => {
                    slots.foul(index);
                    tracing::warn!(
                        "lease {id} work dir cleanup failed: {e}; slot {index} fouled, no lease takes it until it is removed as root in the background"
                    );
                }
            }
            for err in docker.errors {
                tracing::warn!("lease {id} docker cleanup: {err}");
            }
            complete
        }
        Err(e) => {
            tracing::warn!("lease {id} cleanup task failed: {e}");
            false
        }
    }
}

/// The lease's memory-limited cgroup, when this host delegates one and the
/// grant carries a limit; otherwise the job runs without a limit, as before.
fn lease_cgroup(
    ctx: &LeaseContext,
    grant: &LeaseGrant,
    oom_score: i32,
) -> Option<memlimit::LeaseCgroup> {
    let (cgroups, limit) = (ctx.cgroups.as_deref()?, grant.memory?);
    cgroups
        .create(&grant.lease_id, limit, oom_score)
        .map_err(|e| tracing::warn!("lease {}: no memory limit: {e}", grant.lease_id))
        .ok()
}

/// Host paths no job without host access may bind into a container: the
/// system ones plus the drone's own config, token and state.
fn protected_paths(cfg: &DroneConfig) -> Vec<std::path::PathBuf> {
    let mut paths: Vec<std::path::PathBuf> = dockerproxy::PROTECTED_ROOTS
        .iter()
        .map(std::path::PathBuf::from)
        .collect();
    paths.extend(cfg.state_dir.iter().cloned());
    paths.extend(
        [&cfg.token_file, &cfg.ca_cert_path]
            .into_iter()
            .flatten()
            .filter_map(|f| f.parent().map(Path::to_path_buf)),
    );
    paths
}

/// Start the lease's own Docker endpoint when `docker_proxy` is on and the
/// lease has a cgroup to put containers in.
async fn start_docker_endpoint(
    ctx: &LeaseContext,
    grant: &LeaseGrant,
    slot: usize,
    cgroup: Option<&memlimit::LeaseCgroup>,
) -> Option<dockerproxy::LeaseEndpoint> {
    let settings = &ctx.cfg.docker_proxy;
    if !settings.enabled {
        return None;
    }
    let id = &grant.lease_id;
    let Some(cgroup) = cgroup else {
        tracing::warn!("lease {id}: no Docker endpoint without a lease cgroup");
        return None;
    };
    let dir = ctx.cfg.docker_endpoint_dir()?;
    let upstream = dockerproxy::default_upstream();
    // Containers can join the lease cgroup only with the cgroupfs driver;
    // with any other (or a dockerd that does not answer) the lease gets no
    // endpoint, and a job without host access then gets no Docker at all.
    let cgroup_parent = match dockerproxy::cgroup_driver(&upstream).await.as_deref() {
        Some("cgroupfs") => cgroup.rel_path().to_owned(),
        other => {
            tracing::warn!(
                "lease {id}: dockerd's cgroup driver is {other:?}, not cgroupfs; no Docker endpoint"
            );
            return None;
        }
    };
    let policy = dockerproxy::LeasePolicy {
        labels: [
            (dockerproxy::LEASE_LABEL, id.as_str()),
            ("borg.scope", grant.scope.as_str()),
            ("borg.class", grant.class.as_str()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect(),
        cgroup_parent: Some(cgroup_parent),
        oom_score_adj: Some(cgroup.oom_score_adj()),
        host_access: settings.host_access(grant.scope),
        socket: dir.join(format!("slot-{slot}.sock")),
        upstream,
        protected: protected_paths(&ctx.cfg),
    };
    let peers = dockerproxy::PeerCheck {
        proc_root: ctx.proc_root.to_path_buf(),
        cgroup: cgroup.rel_path().to_owned(),
    };
    dockerproxy::LeaseEndpoint::start(policy, peers)
        .map_err(|e| tracing::warn!("lease {id}: Docker endpoint did not start: {e}"))
        .ok()
}

/// Run one lease, clean up unconditionally, report the result.
async fn handle_lease(ctx: LeaseContext, grant: LeaseGrant) {
    // Held for the whole lease: cache garbage collection waits for it.
    let lease_guard = ctx.caches.begin_lease().await;
    // The runner starts once the lease's memory is reserved. A shutdown or a
    // preemption while it waits falls through: the runner start below sees
    // the same switches and ends the lease the usual way.
    let reserved = reserve_memory(
        &ctx,
        &grant.lease_id,
        "runner lease",
        grant.reserve_mem_mib,
        |_| {},
    );
    let _memory = match reserved.await {
        Memory::Held(reservation) => reservation,
        Memory::Aborted | Memory::Cancelled => None,
    };
    // Refresh stale git mirrors and learn the shared cache environment. Cache
    // trouble never blocks a job; it just runs without the speedup.
    let slot = ctx.slot.index();
    // The build-cache slot this lease holds is in use from now until the
    // lease ends: reclaim never evicts it meanwhile and orders it last after.
    // Before the job starts, a cargo target the slot's earlier jobs grew past
    // its cap is rotated, since no cycle sees a slot a busy drone keeps
    // handing out idle.
    if let Some(r) = &ctx.reclaimer {
        r.rotate_oversized_slot_targets(slot).await;
        r.note_slot_use(slot).await;
    }
    let lease_dir = slot_dir(&ctx.cfg.work_root, slot);
    let mut extra_env = ctx.cfg.runner_environment();
    extra_env.extend(ctx.caches.prepare_lease(&lease_dir).await);
    extra_env.push(("BORG_SLOT".to_owned(), slot.to_string()));
    let oom_score = ctx.oom_order.assign(&grant.lease_id);
    let cgroup = lease_cgroup(&ctx, &grant, oom_score);
    // Only a lease whose limit a cgroup enforces needs git kept under it.
    if cgroup.is_some() {
        memlimit::add_git_threads(&mut extra_env, grant.memory.as_ref());
    }
    // A lease with no cgroup of its own cannot read whether an OOM kill was
    // its job's; it watches the container's count while it runs instead.
    let watch_container = cgroup.is_none();
    let ooms_before = container_ooms(&ctx, watch_container).await;
    let endpoint = start_docker_endpoint(&ctx, &grant, slot, cgroup.as_ref()).await;
    // With docker_proxy on, a job reaches dockerd only through its endpoint;
    // when the endpoint could not start, only a job whose scope has host
    // access falls back to dockerd's own socket, the rest get no Docker.
    let docker_direct = !ctx.cfg.docker_proxy.enabled
        || (endpoint.is_none() && ctx.cfg.docker_proxy.host_access(grant.scope));
    let job_user = ctx.cfg.job_user.clone().map(|mut u| {
        if !docker_direct {
            u.groups = Some(ctx.groups_without_docker.clone().unwrap_or_default());
        }
        u
    });
    let spec = RunSpec {
        lease_id: &grant.lease_id,
        jit_config: &grant.jit_config,
        runner_dir: &ctx.cfg.runner_dir,
        lease_dir: &lease_dir,
        cache_root: &ctx.cfg.cache_root,
        extra_env: &extra_env,
        max_job: Duration::from_secs(ctx.cfg.max_job_secs),
        preempt_grace: Duration::from_secs(ctx.cfg.preempt_grace_secs),
        job_user: job_user.as_ref(),
        proc_root: &ctx.proc_root,
        cgroup: cgroup.as_ref(),
        oom_score: Some(oom_score),
        docker_host: endpoint.as_ref().map(dockerproxy::LeaseEndpoint::socket),
        work_disk: Some(&ctx.held.work_disk),
    };
    let host_start = sample_host(&ctx).await;
    let outcome = run_lease(
        &spec,
        Arc::clone(&ctx.job_exec),
        Arc::clone(&ctx.fs_ops),
        ctx.abort.clone(),
        ctx.preempt.clone(),
    )
    .await;
    let host_end = sample_host(&ctx).await;
    let host_oom =
        memlimit::container_oom_during(ooms_before, container_ooms(&ctx, watch_container).await);
    if host_oom {
        tracing::warn!(
            "lease {}: a process in this drone's container was OOM-killed while it ran",
            grant.lease_id
        );
    }
    ctx.oom_order.release(&grant.lease_id);
    let guard_killed = ctx
        .guard_killed
        .lock()
        .is_ok_and(|mut k| k.remove(&grant.lease_id));
    if let Some(r) = &ctx.reclaimer {
        r.note_slot_use(slot).await;
    }
    let host = Some(crate::hostdiag::LeaseHostReport {
        start: host_start,
        end: host_end,
    });

    // Runs whether the job passed, failed, timed out, was aborted or never
    // started. The endpoint stops first so the job cannot add containers
    // meanwhile; the cgroup goes last, after the containers under it.
    let mut cleanup_complete = match endpoint {
        Some(endpoint) => endpoint.stop().await,
        None => true,
    };
    cleanup_complete &= cleanup_slot(&ctx, &grant.lease_id).await;
    if let Some(cgroup) = cgroup {
        cleanup_complete &= tokio::task::spawn_blocking(move || cgroup.remove())
            .await
            .unwrap_or(false);
    }

    // Between leases: let the caches re-measure and, if nothing else is
    // running, evict. Skipped by `maintain` itself while another lease holds
    // the gate.
    drop(lease_guard);
    let caches = Arc::clone(&ctx.caches);
    tokio::spawn(async move { caches.maintain().await });

    let result = match outcome {
        Ok(o) => ResultRequest {
            cleanup_complete,
            exit_code: o.exit_code,
            duration_secs: o.duration_secs,
            peak_rss_mib: o.peak_rss_mib,
            peak_held_mib: o.peak_held_mib,
            peak_work_disk_mib: o.peak_work_disk_mib,
            peak_cache_slot_disk_mib: o.peak_cache_slot_disk_mib,
            telemetry: None,
            preempted: o.preempted,
            oom_killed: Some(o.oom_killed || guard_killed),
            host_oom,
            host,
        },
        Err(e) => {
            tracing::warn!("lease {} could not run: {e}", grant.lease_id);
            ResultRequest {
                cleanup_complete,
                exit_code: -1,
                duration_secs: 0,
                peak_rss_mib: None,
                peak_held_mib: None,
                peak_work_disk_mib: None,
                peak_cache_slot_disk_mib: None,
                telemetry: None,
                preempted: false,
                oom_killed: Some(false),
                host_oom,
                host,
            }
        }
    };
    for attempt in 1..=RESULT_ATTEMPTS {
        match ctx.client.report_result(&grant.lease_id, &result).await {
            Ok(()) => return,
            Err(e) => {
                tracing::warn!(
                    "reporting lease {} failed (attempt {attempt}): {e}",
                    grant.lease_id
                );
                tokio::time::sleep(Duration::from_secs((u64::from(attempt) * 5).min(60))).await;
            }
        }
    }
}

/// Run one container network probe, store its result for heartbeats, and
/// return how long to wait before the next. A probe that panicked leaves the
/// last result in force, and a failure still in force is retried sooner.
async fn network_probe_round(
    exec: &Arc<dyn Exec>,
    host: &Arc<dyn Host + Send + Sync>,
    docker: &str,
    s: &invariants::InvariantSettings,
    out: &Mutex<Option<crate::envcontract::InvariantFailure>>,
) -> Duration {
    let (exec, host, docker, s2) = (
        Arc::clone(exec),
        Arc::clone(host),
        docker.to_owned(),
        s.clone(),
    );
    let result = tokio::task::spawn_blocking(move || {
        // No docker here: nothing to probe.
        host.run(&docker, &["--version"])?;
        invariants::container_network(exec.as_ref(), &docker, &s2)
    })
    .await;
    match result {
        Ok(r) => {
            if let Ok(mut slot) = out.lock() {
                *slot = r;
            }
        }
        Err(e) => tracing::warn!("container network probe panicked: {e}"),
    }
    let failing = out.lock().map(|slot| slot.is_some()).unwrap_or(false);
    invariants::next_probe_delay(s, failing)
}

/// Ask the root `borg-docker-heal` unit (installed beside the drone service)
/// to restart Docker, by writing the request file its path unit watches. The
/// drone takes no lease meanwhile: its container network probe still fails
/// until a probe after the restart passes.
fn request_docker_restart(state_dir: &Path) {
    let path = invariants::docker_heal_request_path(state_dir);
    let at = time::OffsetDateTime::now_utc().unix_timestamp();
    match std::fs::write(&path, format!("{at}\n")) {
        Ok(()) => tracing::warn!(
            "container network probe failing for {}s with nothing running; asked for a Docker restart ({})",
            invariants::DOCKER_HEAL_AFTER.as_secs(),
            path.display()
        ),
        Err(e) => tracing::warn!("request a Docker restart at {}: {e}", path.display()),
    }
}

/// The free space reclaim keeps on the build filesystems: the queen's floor
/// for the largest class this drone hosts when it sends one, never below the
/// floor under which the drone takes no lease at all. An older queen sends
/// only that floor.
fn reclaim_floor(admission_floor: u64, class_floor: Option<u64>) -> u64 {
    class_floor.unwrap_or(0).max(admission_floor)
}

/// The free-disk floor a held standby must clear to start while the queen is
/// unreachable: its class's floor as the queen sent it with the standby, never
/// below the last global floor the queen gave.
fn fail_open_floor(grant: &LeaseGrant, global: u64) -> u64 {
    grant.min_free_disk_bytes.unwrap_or(0).max(global)
}

#[cfg(test)]
mod disk_tests {
    use super::*;

    #[test]
    fn the_memory_guard_takes_the_newest_lease_only_below_its_floor() {
        let order = memlimit::OomOrder::default();
        assert!(
            guard_victims(100, 4096, &order).is_empty(),
            "nothing running"
        );
        order.assign("old");
        order.assign("new");
        assert!(
            guard_victims(8192, 4096, &order).is_empty(),
            "above the floor"
        );
        assert_eq!(guard_victims(4000, 4096, &order), ["new", "old"]);
        order.release("new");
        assert_eq!(guard_victims(4000, 4096, &order), ["old"]);
    }
    use crate::classes::{Class, Scope as JobScope};
    use crate::drone::exec::Output;
    use crate::secret::Secret;

    struct DiskHost;
    impl Host for DiskHost {
        fn read_to_string(&self, _: &Path) -> Option<String> {
            None
        }
        fn exists(&self, _: &Path) -> bool {
            false
        }
        fn run(&self, program: &str, args: &[&str]) -> Option<String> {
            if program != "df" {
                return None;
            }
            let available_kib = if args.last() == Some(&"/work") {
                20 * 1024 * 1024
            } else {
                100 * 1024 * 1024
            };
            Some(format!(
                "fs blocks used avail cap mount\ndisk 999999999 0 {available_kib} 0% /"
            ))
        }
        fn os(&self) -> &'static str {
            "linux"
        }
        fn arch(&self) -> &'static str {
            "x86_64"
        }
        fn available_parallelism(&self) -> Option<u32> {
            Some(1)
        }
    }
    struct NoExec;
    impl Exec for NoExec {
        fn run(&self, _: &str, _: &[&str]) -> std::io::Result<Output> {
            panic!("disk-blocked standby must not run commands")
        }
    }

    #[test]
    fn reclaim_keeps_the_class_floor_and_never_less_than_the_admission_floor() {
        assert_eq!(reclaim_floor(10 << 30, Some(32 << 30)), 32 << 30);
        assert_eq!(
            reclaim_floor(10 << 30, None),
            10 << 30,
            "an older queen sends only the admission floor"
        );
        assert_eq!(reclaim_floor(10 << 30, Some(5 << 30)), 10 << 30);
    }

    #[tokio::test]
    async fn fail_open_retains_standby_and_active_lease_below_learned_queen_floor() {
        // This fixture tests disk admission, not reclaim's startup probes.
        let cfg = DroneConfig::from_json(r#"{"queen_url":"http://127.0.0.1:1","allow_insecure":true,"runner_dir":"/runner","work_root":"/work","cache_root":"/cache","reclaim":{"enabled":false}}"#).unwrap();
        let client = QueenClient::new(&cfg, Secret::new("test".to_owned())).unwrap();
        let drone = Drone::new(cfg, client, Arc::new(DiskHost), Arc::new(NoExec));
        drone.disk_floor.store(32 << 30, Ordering::Relaxed);
        drone.held.lock().unwrap().insert("active".into());
        drone.standbys.insert(LeaseGrant {
            lease_id: "standby".into(),
            class: Class::Light,
            scope: JobScope::Deploy,
            labels: vec![],
            runner_name: "standby".into(),
            jit_config: Secret::new("jit".to_owned()),
            expires_at: i64::MAX,
            min_free_disk_bytes: None,
            memory: None,
            reserve_mem_mib: None,
        });
        let mut tasks = JoinSet::new();
        drone.fail_open(&mut tasks).await;
        assert!(tasks.is_empty());
        assert_eq!(drone.standbys.ids(), vec!["standby"]);
        assert_eq!(drone.held_ids(), vec!["active"]);
        assert!(drone.slot_assignments().is_empty());
        assert!(!*drone.abort.subscribe().borrow());
    }

    fn standby(id: &str, class: Class, floor: Option<u64>) -> LeaseGrant {
        LeaseGrant {
            lease_id: id.into(),
            class,
            scope: JobScope::Deploy,
            labels: vec![],
            runner_name: id.into(),
            jit_config: Secret::new("jit".to_owned()),
            expires_at: i64::MAX,
            min_free_disk_bytes: floor,
            memory: None,
            reserve_mem_mib: None,
        }
    }

    #[tokio::test]
    async fn fail_open_leaves_a_heavy_standby_below_its_class_floor_unstarted() {
        // 20 GiB free on /work: above the 10 GiB global floor, below the
        // 32 GiB heavy floor the queen sent with the standby.
        let cfg = DroneConfig::from_json(r#"{"queen_url":"http://127.0.0.1:1","allow_insecure":true,"runner_dir":"/runner","work_root":"/work","cache_root":"/cache","reclaim":{"enabled":false}}"#).unwrap();
        let client = QueenClient::new(&cfg, Secret::new("test".to_owned())).unwrap();
        let drone = Drone::new(cfg, client, Arc::new(DiskHost), Arc::new(NoExec));
        drone.disk_floor.store(10 << 30, Ordering::Relaxed);
        drone
            .standbys
            .insert(standby("heavy", Class::Heavy, Some(32 << 30)));
        let mut tasks = JoinSet::new();
        drone.fail_open(&mut tasks).await;
        assert!(tasks.is_empty());
        assert_eq!(drone.standbys.ids(), vec!["heavy"]);
        assert!(drone.slot_assignments().is_empty());
    }

    #[test]
    fn the_fail_open_floor_is_the_class_floor_and_never_below_the_global_one() {
        let heavy = standby("h", Class::Heavy, Some(32 << 30));
        assert_eq!(fail_open_floor(&heavy, 10 << 30), 32 << 30);
        // An older queen sent no class floor: the global floor alone.
        let old = standby("o", Class::Heavy, None);
        assert_eq!(fail_open_floor(&old, 10 << 30), 10 << 30);
        // A class floor below a raised global floor does not lower it.
        let light = standby("l", Class::Light, Some(10 << 30));
        assert_eq!(fail_open_floor(&light, 16 << 30), 16 << 30);
        // The floor is kept with the persisted standby.
        let json = serde_json::to_value(&heavy).unwrap();
        assert_eq!(json["min_free_disk_bytes"], 32u64 << 30);
        let back: LeaseGrant = serde_json::from_value(json).unwrap();
        assert_eq!(back.min_free_disk_bytes, Some(32 << 30));
    }

    #[test]
    fn older_queen_response_keeps_default_floor_and_new_response_carries_configured_floor() {
        let mut response = serde_json::json!({"leases": []});
        let old: crate::api::HeartbeatResponse = serde_json::from_value(response.clone()).unwrap();
        assert_eq!(old.min_free_disk_bytes, 10 << 30);
        response["min_free_disk_bytes"] = serde_json::json!(32u64 << 30);
        let new: crate::api::HeartbeatResponse = serde_json::from_value(response).unwrap();
        assert_eq!(new.min_free_disk_bytes, 32 << 30);
    }
}

#[cfg(test)]
mod network_probe_tests {
    use super::*;
    use crate::drone::exec::Output;
    use crate::secret::Secret;

    /// A Linux docker host with IPv4 forwarding on.
    struct DockerHost;
    impl Host for DockerHost {
        fn read_to_string(&self, path: &Path) -> Option<String> {
            (path == Path::new("/proc/sys/net/ipv4/ip_forward")).then(|| "1\n".to_owned())
        }
        fn exists(&self, _: &Path) -> bool {
            false
        }
        fn run(&self, program: &str, _: &[&str]) -> Option<String> {
            (program == "docker").then(|| "Docker version 29".to_owned())
        }
        fn os(&self) -> &'static str {
            "linux"
        }
        fn arch(&self) -> &'static str {
            "x86_64"
        }
        fn available_parallelism(&self) -> Option<u32> {
            Some(8)
        }
    }

    /// Answers each probe container run with the next scripted outcome:
    /// `Some(stdout)` is the container's output, `None` panics the probe.
    struct ScriptedProbe(Mutex<std::collections::VecDeque<Option<&'static str>>>);
    impl Exec for ScriptedProbe {
        fn run(&self, program: &str, args: &[&str]) -> std::io::Result<Output> {
            assert_eq!(program, "timeout", "only the probe and its host check run");
            // A failed probe also asks whether the host reaches the target.
            // That is not a probe, so it takes no scripted outcome.
            if args.get(1) == Some(&"bash") {
                return Ok(Output {
                    success: true,
                    stdout: String::new(),
                });
            }
            let next = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("a scripted probe");
            let stdout = next.expect("the probe panics");
            Ok(Output {
                success: true,
                stdout: stdout.to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn a_failed_probe_blocks_leases_survives_a_panic_and_clears_on_the_retry() {
        let cfg = DroneConfig::from_json(r#"{"queen_url":"http://127.0.0.1:1","allow_insecure":true,"runner_dir":"/runner","work_root":"/work","cache_root":"/cache","reclaim":{"enabled":false}}"#).unwrap();
        let client = QueenClient::new(&cfg, Secret::new("test".to_owned())).unwrap();
        let exec: Arc<dyn Exec> = Arc::new(ScriptedProbe(Mutex::new(
            [Some("connect-fail"), None, Some("ok")].into(),
        )));
        let host: Arc<dyn Host + Send + Sync> = Arc::new(DockerHost);
        let drone = Drone::new(cfg, client, Arc::clone(&host), Arc::clone(&exec));
        let s = drone.cfg.host_invariants.clone();
        assert!(s.enabled && s.container_network);
        let docker = drone.cfg.docker_bin.clone();
        let round = || network_probe_round(&exec, &host, &docker, &s, &drone.network_probe);
        let checks = || {
            drone
                .host_invariant_failures(true, false)
                .into_iter()
                .map(|f| f.check)
                .collect::<Vec<_>>()
        };
        assert!(checks().is_empty(), "nothing probed yet");

        // The probe fails: heartbeats report it, so no lease is taken, and
        // the next probe runs in a minute, not a whole interval.
        assert_eq!(round().await, Duration::from_secs(invariants::RETRY_SECS));
        assert_eq!(checks(), ["container_network"]);
        // The retry panics: the failure stays in force and is retried again.
        assert_eq!(round().await, Duration::from_secs(invariants::RETRY_SECS));
        assert_eq!(checks(), ["container_network"]);
        // The next retry passes: leases resume and probes return to the
        // configured interval.
        assert_eq!(round().await, Duration::from_secs(s.interval_secs));
        assert!(checks().is_empty());
    }
}

#[cfg(test)]
mod fouled_slot_tests {
    use super::*;
    use crate::secret::Secret;

    struct NoHost;
    impl Host for NoHost {
        fn read_to_string(&self, _: &Path) -> Option<String> {
            None
        }
        fn exists(&self, _: &Path) -> bool {
            false
        }
        fn run(&self, _: &str, _: &[&str]) -> Option<String> {
            None
        }
        fn os(&self) -> &'static str {
            "linux"
        }
        fn arch(&self) -> &'static str {
            "x86_64"
        }
        fn available_parallelism(&self) -> Option<u32> {
            Some(8)
        }
    }

    fn drone(work_root: &Path, host_invariants: bool) -> Drone {
        let cfg = DroneConfig::from_json(
            &serde_json::json!({
                "queen_url": "http://127.0.0.1:1",
                "allow_insecure": true,
                "runner_dir": "/runner",
                "work_root": work_root,
                "cache_root": "/cache",
                "slots": 2,
                "reclaim": {"enabled": false},
                "host_invariants": {"enabled": host_invariants},
            })
            .to_string(),
        )
        .unwrap();
        let client = QueenClient::new(&cfg, Secret::new("test".to_owned())).unwrap();
        let exec: Arc<dyn Exec> = Arc::new(cleanup::testing::FakeExec::default());
        Drone::new(cfg, client, Arc::new(NoHost), exec)
    }

    #[tokio::test]
    async fn a_drone_with_every_slot_fouled_reports_the_slots_invariant() {
        // build-heavy-1 on 2026-12-01: 16 of 16 slots fouled, and the only
        // sign was "no free slot" in its own log every ten seconds.
        for host_invariants in [true, false] {
            let drone = drone(Path::new("/work"), host_invariants);
            let checks = || {
                drone
                    .host_invariant_failures(false, false)
                    .into_iter()
                    .map(|f| f.check)
                    .collect::<Vec<_>>()
            };
            assert!(checks().is_empty());
            drone.slots.foul(1);
            assert!(checks().is_empty(), "slot 0 still takes leases");
            drone.slots.foul(0);
            assert_eq!(checks(), ["slots"], "host_invariants {host_invariants}");
            drone.slots.clear(1);
            assert!(checks().is_empty());
        }
    }

    #[tokio::test]
    async fn the_retry_frees_fouled_slots_without_being_awaited() {
        let work = tempfile::tempdir().unwrap();
        let drone = drone(work.path(), true);
        for index in 0..2 {
            std::fs::create_dir_all(slot_dir(work.path(), index).join("_work")).unwrap();
            drone.slots.foul(index);
        }
        drone.fouled_retry.kick();
        // A second heartbeat while the first retry runs starts no other.
        drone.fouled_retry.kick();
        wait_for_retry(&drone).await;
        assert_eq!(drone.slots.fouled_count(), 0);
        assert!(!slot_dir(work.path(), 0).exists());
        assert!(!slot_dir(work.path(), 1).exists());
    }

    async fn wait_for_retry(drone: &Drone) {
        for _ in 0..500 {
            if !drone.fouled_retry.running.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the retry never finished");
    }

    /// A drone on a host whose slot 0 holds root-owned files.
    fn fouled_drone(work: &Path) -> (Drone, Arc<cleanup::root_owned::Host>) {
        let host = cleanup::root_owned::Host::fouled();
        let mut drone = drone(work, true);
        std::fs::create_dir_all(slot_dir(work, 0).join("_work/_tool/node")).unwrap();
        drone.exec = Arc::clone(&host) as Arc<dyn Exec>;
        drone.fs_ops = Arc::clone(&host) as Arc<dyn FsOps>;
        drone.fouled_retry = Arc::new(FouledRetry {
            slots: Arc::clone(&drone.slots),
            fs_ops: Arc::clone(&drone.fs_ops),
            root: host.remover(),
            work_root: work.to_owned(),
            running: AtomicBool::new(false),
        });
        (drone, host)
    }

    #[tokio::test]
    async fn the_startup_sweep_starts_no_container_and_the_retry_after_it_does() {
        // An updated drone has two minutes to heartbeat before the updater
        // rolls it back, and one removal as root may take five: the sweep
        // only fouls the slot, and the removal runs beside the heartbeats.
        let work = tempfile::tempdir().unwrap();
        let (drone, host) = fouled_drone(work.path());
        drone.startup_sweep().await;
        assert!(host.runs().is_empty(), "no container before a heartbeat");
        assert_eq!(drone.slots.fouled_idle(), [0]);
        assert!(slot_dir(work.path(), 0).exists());

        drone.fouled_retry.kick();
        wait_for_retry(&drone).await;
        assert_eq!(host.runs().len(), 1);
        assert_eq!(drone.slots.fouled_count(), 0);
        assert!(!slot_dir(work.path(), 0).exists());
    }

    #[tokio::test]
    async fn slot_cleanup_confirms_removal_only_after_successful_docker_listing() {
        let work = tempfile::tempdir().unwrap();
        let mut drone = drone(work.path(), false);
        let exec = Arc::new(cleanup::testing::FakeExec::default());
        drone.exec = Arc::clone(&exec) as Arc<dyn Exec>;
        let id = "0123456789ab";
        let ctx = drone.claim(id, Class::Heavy, false).unwrap();
        std::fs::create_dir_all(slot_dir(work.path(), 0)).unwrap();
        assert!(cleanup_slot(&ctx, id).await);
        assert!(!slot_dir(work.path(), 0).exists());
        exec.fail(&format!(
            "{} ps -aq --filter label=borg.lease={id}",
            ctx.cfg.docker_bin
        ));
        assert!(!cleanup_slot(&ctx, id).await);
    }

    #[tokio::test]
    async fn a_lease_cleanup_fouls_the_slot_and_leaves_root_removal_to_the_retry() {
        // A unit's result is reported after its cleanup, and the queen
        // fails a unit whose result is overdue: no container in the cleanup.
        let work = tempfile::tempdir().unwrap();
        let (drone, host) = fouled_drone(work.path());
        // Another slot fouled earlier is not retried inside the cleanup.
        std::fs::create_dir_all(slot_dir(work.path(), 1)).unwrap();
        drone.slots.foul(1);
        let ctx = drone.claim("0123456789ab", Class::Heavy, false).unwrap();
        assert_eq!(ctx.slot.index(), 0);
        assert!(!cleanup_slot(&ctx, "0123456789ab").await);
        assert!(host.runs().is_empty(), "no container in a lease's cleanup");
        assert!(slot_dir(work.path(), 1).exists());
        drop(ctx);
        assert_eq!(drone.slots.fouled_idle(), [0, 1]);

        drone.fouled_retry.kick();
        wait_for_retry(&drone).await;
        assert_eq!(drone.slots.fouled_count(), 0);
        assert_eq!(host.runs().len(), 1, "slot 1 needed no root");
    }
}
