use crate::support;

use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use borg::drone::Drone;
use borg::drone::client::QueenClient;
use borg::drone::config::DroneConfig;
use borg::drone::exec::{Exec, Output, SystemExec};
use borg::probe::Host;
use borg::secret::Secret;
use serde_json::{Value, json};
use support::Harness;
use tokio::task::JoinSet;

/// A 30 GiB, 16 vCPU Linux host with a working docker.
struct FixedHost;

impl Host for FixedHost {
    fn read_to_string(&self, path: &Path) -> Option<String> {
        (path == Path::new("/proc/meminfo")).then(|| "MemTotal:       31457280 kB\n".to_owned())
    }
    fn exists(&self, _path: &Path) -> bool {
        false
    }
    fn run(&self, program: &str, _args: &[&str]) -> Option<String> {
        (program == "docker").then(|| "27.0".to_owned())
    }
    fn os(&self) -> &'static str {
        "linux"
    }
    fn arch(&self) -> &'static str {
        "x86_64"
    }
    fn available_parallelism(&self) -> Option<u32> {
        Some(16)
    }
}

/// [`FixedHost`] whose IPv4 forwarding switch the test flips.
struct ForwardingHost(Arc<Mutex<&'static str>>);

impl Host for ForwardingHost {
    fn read_to_string(&self, path: &Path) -> Option<String> {
        if path == Path::new("/proc/sys/net/ipv4/ip_forward") {
            return Some((*self.0.lock().unwrap()).to_owned());
        }
        FixedHost.read_to_string(path)
    }
    fn exists(&self, path: &Path) -> bool {
        FixedHost.exists(path)
    }
    fn run(&self, program: &str, args: &[&str]) -> Option<String> {
        FixedHost.run(program, args)
    }
    fn os(&self) -> &'static str {
        FixedHost.os()
    }
    fn arch(&self) -> &'static str {
        FixedHost.arch()
    }
    fn available_parallelism(&self) -> Option<u32> {
        FixedHost.available_parallelism()
    }
}

/// Records host commands instead of running them.
#[derive(Default)]
struct RecordingExec(Mutex<Vec<String>>);

impl Exec for RecordingExec {
    fn run_grouped(&self, program: &str, args: &[&str]) -> io::Result<Output> {
        self.run(program, args)
    }

    fn run(&self, program: &str, args: &[&str]) -> io::Result<Output> {
        self.0
            .lock()
            .unwrap()
            .push(format!("{program} {}", args.join(" ")));
        Ok(Output {
            success: true,
            stdout: String::new(),
        })
    }
}

struct Rig {
    h: Harness,
    dir: tempfile::TempDir,
    token: String,
    exec: Arc<RecordingExec>,
}

impl Rig {
    async fn new() -> Self {
        Self::with_queen(json!({})).await
    }

    async fn with_queen(queen: Value) -> Self {
        let h = Harness::start(queen).await;
        let token = h.enroll("d1").await;
        Self {
            h,
            dir: tempfile::tempdir().unwrap(),
            token,
            exec: Arc::default(),
        }
    }

    fn path(&self, p: &str) -> PathBuf {
        self.dir.path().join(p)
    }

    /// A fake pinned runner install whose run.sh executes `body`.
    fn install_runner(&self, body: &str) {
        let runner = self.path("runner");
        fs::create_dir_all(runner.join("bin")).unwrap();
        let script = runner.join("run.sh");
        fs::write(
            &script,
            format!("#!/bin/sh\nOUT={}\n{body}\n", self.path("out").display()),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(self.path("out")).unwrap();
    }

    fn drone(&self, extra: Value) -> Drone {
        self.drone_with(extra, Arc::clone(&self.exec) as Arc<dyn Exec>)
    }

    fn drone_with(&self, extra: Value, exec: Arc<dyn Exec>) -> Drone {
        self.drone_on(extra, exec, Arc::new(FixedHost))
    }

    fn drone_on(
        &self,
        extra: Value,
        exec: Arc<dyn Exec>,
        host: Arc<dyn Host + Send + Sync>,
    ) -> Drone {
        let mut cfg = json!({
            "queen_url": self.h.url,
            "allow_insecure": true,
            "runner_dir": self.path("runner"),
            "work_root": self.path("work"),
            "cache_root": self.path("cache"),
            "heartbeat_secs": 1,
            "drain_timeout_secs": 30,
        });
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            cfg[k] = v;
        }
        // Never let a test write the real user's ~/.bazelrc.
        if cfg["caches"].is_null() {
            cfg["caches"] = json!({});
        }
        if cfg["caches"]["bazel"].is_null() {
            cfg["caches"]["bazel"] = json!({});
        }
        cfg["caches"]["bazel"]["bazelrc"] = json!(self.path("bazelrc"));
        // Never let a test reclaim the real host's build directories.
        if cfg["reclaim"].is_null() {
            cfg["reclaim"] = json!({"enabled": false});
        }
        // Never let a test start probe containers on the real host.
        if cfg["host_invariants"].is_null() {
            cfg["host_invariants"] = json!({"container_network": false});
        }
        let cfg = DroneConfig::from_json(&cfg.to_string()).unwrap();
        let client = QueenClient::new(&cfg, Secret::new(self.token.clone())).unwrap();
        Drone::new(cfg, client, host, exec)
    }

    async fn lease_state(&self) -> Vec<String> {
        let s = self.h.status().await;
        let c = &s["classes"]["light"];
        vec![format!(
            "pending={} running={}",
            c["leases_pending"], c["leases_running"]
        )]
    }
}

async fn drain(tasks: &mut JoinSet<()>) {
    while tasks.join_next().await.is_some() {}
}

#[tokio::test]
async fn a_docker_host_without_ipv4_forwarding_takes_no_leases_until_it_is_back() {
    let rig = Rig::new().await;
    rig.install_runner("exit 0");
    let forwarding = Arc::new(Mutex::new("0\n"));
    let drone = rig.drone_on(
        json!({}),
        Arc::clone(&rig.exec) as Arc<dyn Exec>,
        Arc::new(ForwardingHost(Arc::clone(&forwarding))),
    );
    let mut tasks = JoinSet::new();
    let accepting = |s: &Value| s["drones"][0]["accepting"].as_bool();

    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 0);
    rig.h.queue_job(1, "borg-ci-light-pr", 3);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 0);
    assert_eq!(accepting(&rig.h.status().await), Some(false));

    *forwarding.lock().unwrap() = "1\n";
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(accepting(&rig.h.status().await), Some(true));
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    drain(&mut tasks).await;
}

#[tokio::test]
async fn runs_a_granted_lease_cleans_up_and_reports_the_result() {
    let rig = Rig::new().await;
    rig.install_runner(
        "echo \"$@\" > $OUT/args.txt\nprintf '%s' \"$ACTIONS_RUNNER_INPUT_JITCONFIG\" > $OUT/jit.txt\ntouch junk _diag.log\nexit 0",
    );
    fs::create_dir_all(rig.path("cache/sccache")).unwrap();
    fs::write(rig.path("cache/sccache/entry"), "cached").unwrap();
    let drone = rig.drone(json!({}));
    let mut tasks = JoinSet::new();

    assert_eq!(
        drone.heartbeat_once(true, &mut tasks).await.unwrap(),
        0,
        "registers capacity, nothing granted yet"
    );
    rig.h.queue_job(1, "borg-ci-light-pr", 3);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    drain(&mut tasks).await;

    let name = rig.h.state().mints[0]["name"].as_str().unwrap().to_owned();
    assert_eq!(
        fs::read_to_string(rig.path("out/jit.txt")).unwrap(),
        format!("jit-{name}")
    );
    assert_eq!(
        fs::read_to_string(rig.path("out/args.txt")).unwrap().trim(),
        "",
        "the JIT config is never an argument"
    );
    let lease_id = name.rsplit('-').next().unwrap().to_owned();
    assert!(
        !rig.path("work/slot-15").exists(),
        "slot dir removed after the job"
    );
    assert_eq!(
        fs::read_to_string(rig.path("cache/sccache/entry")).unwrap(),
        "cached",
        "caches survive cleanup"
    );
    assert!(
        rig.h
            .queen
            .store()
            .active_leases()
            .await
            .unwrap()
            .is_empty(),
        "result reported, lease done"
    );
    let diag = rig
        .h
        .queen
        .store()
        .lease_host(&lease_id, 30.0)
        .await
        .unwrap()
        .expect("host samples stored with the result");
    assert_eq!(diag.drone, "d1");
    assert_eq!(diag.exit_code, Some(0));
    let (start, end) = (diag.start.unwrap(), diag.end.unwrap());
    assert_eq!((start.cpus, start.active_leases), (Some(16), 1));
    assert!(end.at >= start.at);
    let calls = rig.exec.0.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|c| c.contains(&format!("--filter name=borg-{lease_id}"))),
        "{calls:?}"
    );
    assert!(calls.iter().all(|c| !c.contains("prune")));
    assert_eq!(
        drone.heartbeat_once(true, &mut tasks).await.unwrap(),
        0,
        "nothing new to start"
    );
}

#[tokio::test]
async fn a_failing_job_is_still_cleaned_up_and_finished() {
    let rig = Rig::new().await;
    rig.install_runner("exit 3");
    let drone = rig.drone(json!({}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.tick().await;
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    drain(&mut tasks).await;
    assert!(
        rig.h
            .queen
            .store()
            .active_leases()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fs::read_dir(rig.path("work")).unwrap().count(), 0);
}

#[tokio::test]
async fn owner_lease_cap_is_advertised_and_respected() {
    let rig = Rig::new().await;
    rig.install_runner("sleep 1");
    let drone = rig.drone(json!({"max_leases": 1}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.queue_job(2, "borg-ci-light", 1);
    rig.h.tick().await;
    // The drone advertised max_leases = 1, so the queen only granted one.
    assert_eq!(rig.h.state().mints.len(), 1);
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    assert_eq!(
        drone.heartbeat_once(true, &mut tasks).await.unwrap(),
        0,
        "already held: not started twice"
    );
    drain(&mut tasks).await;
    assert_eq!(rig.lease_state().await, ["pending=0 running=0"]);
}

/// Review finding on #24485: a heavy host that stopped accepting leases was sent no class floor, so
/// its reclaim fell back to the 10 GiB admission floor exactly while it needed heavy headroom back.
#[tokio::test]
async fn a_heavy_host_that_cannot_take_leases_right_now_keeps_reclaiming_to_the_heavy_floor() {
    let heavy_floor = 32u64 << 30;
    let rig = Rig::with_queen(json!({"env_contract": {
        "enabled": false,
        "classes": {"heavy": {"min_cache_dir_free_bytes": heavy_floor}}
    }}))
    .await;
    rig.install_runner("exit 0");
    let forwarding = Arc::new(Mutex::new("1\n"));
    let drone = rig.drone_on(
        json!({}),
        Arc::clone(&rig.exec) as Arc<dyn Exec>,
        Arc::new(ForwardingHost(Arc::clone(&forwarding))),
    );
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(drone.reclaim_floor_bytes(), heavy_floor);

    // The host fails an invariant and reports that it is not accepting.
    *forwarding.lock().unwrap() = "0\n";
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(rig.h.status().await["drones"][0]["accepting"], false);
    assert_eq!(
        drone.reclaim_floor_bytes(),
        heavy_floor,
        "not accepting is not the same as hosting nothing"
    );
    // So does a drain.
    drone.heartbeat_once(false, &mut tasks).await.unwrap();
    assert_eq!(drone.reclaim_floor_bytes(), heavy_floor);

    // A reclaim-only host takes no lease of any class and keeps the admission floor.
    let reclaim_only = rig.drone(json!({"accept_leases": false}));
    reclaim_only
        .heartbeat_once(false, &mut tasks)
        .await
        .unwrap();
    assert_eq!(reclaim_only.reclaim_floor_bytes(), 10u64 << 30);
    drain(&mut tasks).await;
}

#[tokio::test]
async fn a_reclaim_only_drone_heartbeats_but_never_takes_a_lease() {
    let rig = Rig::new().await;
    rig.install_runner("touch $OUT/started");
    let drone = rig.drone(json!({"accept_leases": false}));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(drone.run(async move {
        let _ = stop_rx.await;
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while rig
        .h
        .queen
        .store()
        .drones()
        .await
        .unwrap()
        .iter()
        .all(|d| d.capacity.is_none())
    {
        assert!(tokio::time::Instant::now() < deadline, "drone registered");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rig.h.queue_job(1, "borg-ci-light", 1);
    // Several queen passes and heartbeats: still no lease.
    for _ in 0..3 {
        rig.h.tick().await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
    }
    let status = rig.h.status().await;
    assert_eq!(status["drones"][0]["accepting"], false);
    assert!(!rig.path("out/started").exists(), "no job ran");
    assert_eq!(rig.lease_state().await, ["pending=0 running=0"]);
    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn shutdown_stops_taking_leases_and_lets_the_running_job_finish() {
    let rig = Rig::new().await;
    rig.install_runner("touch $OUT/started\nsleep 2\ntouch $OUT/finished");
    fs::create_dir_all(rig.path("work/stale-lease")).unwrap();
    let drone = rig.drone(json!({}));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(drone.run(async move {
        let _ = stop_rx.await;
    }));

    // Wait on conditions, not wall time: under load the first heartbeat and
    // the lease start can each take seconds. A queen tick before the drone
    // registered its capacity grants nothing, so wait for that first.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while rig
        .h
        .queen
        .store()
        .drones()
        .await
        .unwrap()
        .iter()
        .all(|d| d.capacity.is_none())
    {
        assert!(tokio::time::Instant::now() < deadline, "drone registered");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.tick().await;
    while !rig.path("out/started").exists() {
        assert!(tokio::time::Instant::now() < deadline, "lease started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !rig.path("work/stale-lease").exists(),
        "startup sweep removed stale lease dirs"
    );

    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .unwrap()
        .unwrap();
    assert!(
        rig.path("out/finished").exists(),
        "in-flight job ran to completion"
    );
    assert!(
        rig.h
            .queen
            .store()
            .active_leases()
            .await
            .unwrap()
            .is_empty()
    );
}

/// Real `git` for mirror work; everything else is recorded, not executed.
struct GitOnlyExec(RecordingExec);

impl Exec for GitOnlyExec {
    fn run(&self, program: &str, args: &[&str]) -> io::Result<Output> {
        if program == "git" {
            SystemExec.run(program, args)
        } else {
            self.0.run(program, args)
        }
    }
}

/// Runs everything except docker, which is only recorded.
struct AllButDocker(RecordingExec);

impl Exec for AllButDocker {
    fn run(&self, program: &str, args: &[&str]) -> io::Result<Output> {
        if program == "docker" {
            self.0.run(program, args)
        } else {
            SystemExec.run(program, args)
        }
    }

    fn run_input(&self, program: &str, args: &[&str], input: &[u8]) -> io::Result<Output> {
        SystemExec.run_input(program, args, input)
    }
}

fn git(args: &[&str]) -> String {
    let out = SystemExec.run("git", args).unwrap();
    assert!(out.success, "git {args:?} failed");
    out.stdout
}

/// A bare origin at `<base>/example-org/app.git` with one commit on `main`;
/// returns (base, work clone dir).
fn origin(root: &Path) -> (PathBuf, PathBuf) {
    let base = root.join("origin");
    let bare = base.join("example-org/app.git");
    let work = root.join("work-clone");
    fs::create_dir_all(bare.parent().unwrap()).unwrap();
    git(&[
        "init",
        "--bare",
        "--quiet",
        "-b",
        "main",
        bare.to_str().unwrap(),
    ]);
    git(&["init", "--quiet", "-b", "main", work.to_str().unwrap()]);
    git(&[
        "-C",
        work.to_str().unwrap(),
        "remote",
        "add",
        "origin",
        bare.to_str().unwrap(),
    ]);
    commit(&work, "one");
    (base, work)
}

fn commit(work: &Path, msg: &str) -> String {
    let w = work.to_str().unwrap();
    git(&[
        "-C",
        w,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.test",
        "commit",
        "--quiet",
        "--allow-empty",
        "-m",
        msg,
    ]);
    git(&["-C", w, "push", "--quiet", "origin", "main"]);
    git(&["-C", w, "rev-parse", "HEAD"])
}

#[tokio::test]
async fn jobs_share_cache_dirs_and_a_git_mirror_that_survive_cleanup() {
    let rig = Rig::new().await;
    let (base, _work) = origin(rig.dir.path());
    rig.install_runner(
        "printf '%s' \"$BORG_GIT_MIRROR_EXAMPLE_ORG_APP\" > $OUT/mirror-$BORG_LEASE_ID.txt\n\
         git --git-dir \"$BORG_GIT_MIRROR_EXAMPLE_ORG_APP\" rev-parse main > $OUT/head-$BORG_LEASE_ID.txt\n\
         echo \"$SCCACHE_DIR|$CARGO_HOME|$SCCACHE_CACHE_SIZE\" > $OUT/caches-$BORG_LEASE_ID.txt\n\
         echo \"$UV_CACHE_DIR|$GOCACHE|$GOMODCACHE|$MISE_DATA_DIR|$PNPM_STORE_DIR|$BAZELISK_HOME\" > $OUT/more-$BORG_LEASE_ID.txt\n\
         echo \"$CARGO_INSTALL_ROOT\" > $OUT/install-$BORG_LEASE_ID.txt\n\
         touch \"$SCCACHE_DIR/entry-$BORG_LEASE_ID\"",
    );
    let exec = Arc::new(GitOnlyExec(RecordingExec::default()));
    let drone = rig.drone_with(
        json!({"caches": {
            "git": {"mirrors": ["example-org/app"], "remote_base": base.to_str().unwrap()},
            "sccache": {"max_size": "7G"},
        }}),
        exec,
    );
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();

    for job in [1, 2] {
        rig.h.state().jobs.clear();
        rig.h.queue_job(job, "borg-ci-light", 1);
        rig.h.tick().await;
        assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
        drain(&mut tasks).await;
    }

    let read = |prefix: &str| -> Vec<String> {
        let mut found: Vec<String> = fs::read_dir(rig.path("out"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with(prefix))
            .map(|e| fs::read_to_string(e.path()).unwrap().trim().to_owned())
            .collect();
        found.sort();
        found
    };
    let cache = rig.path("cache");
    let mirror = cache.join("git/example-org/app.git").display().to_string();
    assert_eq!(
        read("mirror-"),
        [mirror.clone(), mirror],
        "both leases see the mirror"
    );
    let caches = read("caches-");
    assert_eq!(caches.len(), 2);
    assert_eq!(
        caches[0], caches[1],
        "same cache paths and size for every lease"
    );
    assert_eq!(
        caches[0],
        format!("{0}/sccache|{0}/cargo|7G", cache.display())
    );
    let more = read("more-");
    assert_eq!(more[0], more[1]);
    assert_eq!(
        more[0],
        format!(
            "{0}/uv|{0}/go/build|{0}/go/mod|{0}/mise|{0}/pnpm|{0}/bazel/bazelisk",
            cache.display()
        )
    );
    let installs = read("install-");
    let slot_install = format!("{}/slot-15/cargo-install", rig.path("work").display());
    assert_eq!(
        installs,
        [slot_install.clone(), slot_install],
        "cargo install roots live in the lease's slot, never in the shared CARGO_HOME"
    );
    let bazelrc = fs::read_to_string(rig.path("bazelrc")).unwrap();
    assert!(bazelrc.contains(&format!("--disk_cache={}/bazel/disk", cache.display())));
    let heads = read("head-");
    assert_eq!(heads[0], heads[1]);
    assert_eq!(heads[0].len(), 40, "mirror serves the origin commit");

    assert!(
        cache.join("git/example-org/app.git/HEAD").exists(),
        "mirror survives cleanup"
    );
    let entries = fs::read_dir(cache.join("sccache")).unwrap().count();
    assert_eq!(
        entries, 2,
        "compile cache entries from both leases survive cleanup"
    );
    assert_eq!(fs::read_dir(rig.path("work")).unwrap().count(), 0);
}

#[tokio::test]
async fn the_mirror_timer_picks_up_new_commits() {
    let rig = Rig::new().await;
    let (base, work) = origin(rig.dir.path());
    let json_cfg = json!({
        "queen_url": "http://127.0.0.1:1", "allow_insecure": true,
        "runner_dir": rig.path("runner"), "work_root": rig.path("work"), "cache_root": rig.path("cache"),
        "caches": {
            "git": {"mirrors": ["example-org/app"], "remote_base": base.to_str().unwrap(), "interval_secs": 1},
            "bazel": {"enabled": false},
        },
    });
    let cfg = Arc::new(DroneConfig::from_json(&json_cfg.to_string()).unwrap());
    let caches = Arc::new(borg::drone::caches::Caches::new(
        cfg,
        Arc::new(SystemExec),
        Arc::new(borg::drone::fsops::LocalFs),
        Arc::new(FixedHost),
    ));
    let timer = caches.spawn_background();
    let mirror = rig.path("cache/git/example-org/app.git");
    let head = |expected: &str| {
        let m = mirror.to_str().unwrap().to_owned();
        let expected = expected.to_owned();
        async move {
            for _ in 0..100 {
                let out = SystemExec.run("git", &["--git-dir", &m, "rev-parse", "main"]);
                if out.is_ok_and(|o| o.success && o.stdout == expected) {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            false
        }
    };
    let first = git(&["-C", work.to_str().unwrap(), "rev-parse", "HEAD"]);
    assert!(head(&first).await, "initial clone");
    let second = commit(&work, "two");
    assert!(head(&second).await, "timer refresh fetched the new commit");
    timer.abort();

    // A job can borrow the mirror's objects.
    let clone = rig.path("job-clone");
    git(&[
        "clone",
        "--quiet",
        "--reference",
        mirror.to_str().unwrap(),
        base.join("example-org/app.git").to_str().unwrap(),
        clone.to_str().unwrap(),
    ]);
    assert!(clone.join(".git/objects/info/alternates").exists());
}

#[tokio::test]
async fn leases_get_distinct_slots_while_concurrent_and_the_same_path_when_a_slot_is_reused() {
    let rig = Rig::new().await;
    rig.install_runner(
        "pwd > $OUT/pwd-$BORG_LEASE_ID.txt\necho $BORG_SLOT > $OUT/slot-$BORG_LEASE_ID.txt\nsleep 1",
    );
    let drone = rig.drone(json!({}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();

    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.queue_job(2, "borg-ci-light", 1);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 2);
    let during = drone.slot_assignments();
    assert_eq!(
        during.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
        [14, 15],
        "distinct slots while concurrent, from the top for a light lease"
    );
    drain(&mut tasks).await;
    assert!(
        drone.slot_assignments().is_empty(),
        "slots are released after cleanup"
    );

    let read_all = |prefix: &str| -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> = fs::read_dir(rig.path("out"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with(prefix))
            .map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (
                    name,
                    fs::read_to_string(e.path()).unwrap().trim().to_owned(),
                )
            })
            .collect();
        v.sort();
        v
    };
    let first_pwds: Vec<String> = read_all("pwd-").into_iter().map(|(_, p)| p).collect();
    let work = fs::canonicalize(rig.path("work")).unwrap();
    let mut want = vec![
        work.join("slot-15").display().to_string(),
        work.join("slot-14").display().to_string(),
    ];
    let mut got = first_pwds.clone();
    got.sort();
    want.sort();
    assert_eq!(got, want);

    // A later lease alone takes slot 15 again, at exactly the same path.
    rig.h.state().jobs.clear();
    rig.h.queue_job(3, "borg-ci-light", 1);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    drain(&mut tasks).await;
    let all = read_all("pwd-");
    assert_eq!(all.len(), 3);
    let slot_files = read_all("slot-");
    assert_eq!(
        slot_files.iter().filter(|(_, s)| s == "15").count(),
        2,
        "slot 15 was used twice"
    );
    assert_eq!(fs::read_dir(rig.path("work")).unwrap().count(), 0);
}

/// A stand-in for `setpriv` that records its arguments, then runs the command
/// after `--` as the current user.
fn fake_setpriv(dir: &Path, log: &Path) -> PathBuf {
    let path = dir.join("fake-setpriv");
    fs::write(
        &path,
        format!(
            "#!/bin/sh\necho \"$@\" >> {}\nwhile [ \"$1\" != \"--\" ]; do shift; done\nshift\nexec \"$@\"\n",
            log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[tokio::test]
async fn with_a_job_user_the_runner_and_its_file_operations_go_through_setpriv() {
    let rig = Rig::new().await;
    let log = rig.path("setpriv.log");
    let setpriv = fake_setpriv(rig.dir.path(), &log);
    rig.install_runner(
        "printf '%s' \"$ACTIONS_RUNNER_INPUT_JITCONFIG\" > $OUT/jit.txt\necho \"$HOME|$USER\" > $OUT/who.txt\necho \"$@\" > $OUT/args.txt",
    );
    let drone = rig.drone_with(
        json!({"job_user": {
            "name": "borg-job",
            "home": rig.path("job-home"),
            "priv_bin": setpriv,
        }}),
        Arc::new(AllButDocker(RecordingExec::default())),
    );
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    drain(&mut tasks).await;

    let calls = fs::read_to_string(&log).unwrap();
    let prefix = "--reuid borg-job --regid borg-job --init-groups --inh-caps=-all --ambient-caps=-all --bounding-set=-all --";
    // File contents passed as arguments can span lines; only count call starts.
    let lines: Vec<&str> = calls.lines().collect();
    let starts: Vec<&&str> = lines.iter().filter(|l| l.starts_with("--reuid")).collect();
    assert!(starts.len() >= 5, "{calls}");
    assert!(
        starts.iter().all(|l| l.starts_with(prefix)),
        "every call drops to the job user: {calls}"
    );
    let has = |needle: &str| lines.iter().any(|l| l.contains(needle));
    assert!(
        has("cp -al"),
        "the runner install is cloned as the job user: {calls}"
    );
    assert!(
        has("/work/slot-15/run.sh"),
        "run.sh is started through setpriv: {calls}"
    );
    assert!(
        (has("rm -rf --one-file-system -- ") || has("rm -rf -x -- ")) && has("/work/slot-15"),
        "cleanup removes the slot as the job user: {calls}"
    );

    let name = rig.h.state().mints[0]["name"].as_str().unwrap().to_owned();
    assert_eq!(
        fs::read_to_string(rig.path("out/jit.txt")).unwrap(),
        format!("jit-{name}")
    );
    assert_eq!(
        fs::read_to_string(rig.path("out/args.txt")).unwrap().trim(),
        ""
    );
    assert_eq!(
        fs::read_to_string(rig.path("out/who.txt")).unwrap().trim(),
        format!("{}|borg-job", rig.path("work/slot-15/_home").display()),
        "the job gets a private HOME inside its lease directory"
    );
    assert!(!rig.path("work/slot-15").exists());
}

#[tokio::test]
async fn files_a_job_writes_to_home_never_reach_the_next_job() {
    let rig = Rig::new().await;
    let log = rig.path("setpriv.log");
    let setpriv = fake_setpriv(rig.dir.path(), &log);
    let job_home = rig.path("job-home");
    fs::create_dir_all(&job_home).unwrap();
    fs::write(job_home.join(".bazelrc"), "build --disk_cache=/c\n").unwrap();
    // The first job writes credentials into HOME; every job records what it found.
    rig.install_runner(
        "ls -A \"$HOME\" | tr '\\n' ' ' > $OUT/home-$BORG_LEASE_ID.txt\n\
         mkdir -p \"$HOME/.docker\" \"$HOME/.kube\" \"$HOME/.config/gh\"\n\
         echo secret > \"$HOME/.netrc\"\n\
         echo '{}' > \"$HOME/.docker/config.json\"\n\
         echo k > \"$HOME/.kube/config\"\n\
         echo t > \"$HOME/.config/gh/hosts.yml\"",
    );
    let drone = rig.drone_with(
        json!({"job_user": {"name": "borg-job", "home": job_home, "priv_bin": setpriv}}),
        Arc::new(AllButDocker(RecordingExec::default())),
    );
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    for run in 1..=2 {
        rig.h.queue_job(run, "borg-ci-light", 1);
        rig.h.tick().await;
        assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
        drain(&mut tasks).await;
        rig.h.state().jobs.clear();
    }
    let seen = read_dir_prefixed(&rig.path("out"), "home-");
    assert_eq!(seen.len(), 2, "{seen:?}");
    for listing in &seen {
        assert_eq!(
            listing.trim(),
            ".bazelrc",
            "each job starts with only the seeded rc: {seen:?}"
        );
    }
    for leaked in [".netrc", ".docker", ".kube", ".config"] {
        assert!(
            !job_home.join(leaked).exists(),
            "{leaked} must not land in the shared home"
        );
    }
    assert!(!rig.path("work/slot-15").exists());
}

#[tokio::test]
async fn extra_labels_reach_the_minted_runner_but_class_labels_are_dropped() {
    let rig = Rig::new().await;
    rig.install_runner("true");
    let drone = rig.drone(json!({"extra_labels": ["on-prem", "legacy-lane"]}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    rig.h.queue_job(1, "borg-ci-light-pr", 1);
    rig.h.tick().await;
    let labels: Vec<String> = rig.h.state().mints[0]["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        labels,
        [
            "self-hosted",
            "Linux",
            "X64",
            "on-prem",
            "legacy-lane",
            "borg-ci-light",
            "borg-ci-light-pr"
        ]
    );
    drain(&mut tasks).await;

    // A drone cannot smuggle a class label past the queen: a PR runner stays PR-scoped.
    let req = json!({"capacity": support::capacity(), "extra_labels": ["borg-ci-light", "borg-ci-heavy-pr", "ok-label"]});
    let r = rig
        .h
        .http
        .post(format!("{}/v1/heartbeat", rig.h.url))
        .bearer_auth(&rig.token)
        .json(&req)
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    rig.h.state().jobs.clear();
    rig.h.state().mints.clear();
    rig.h.queue_job(2, "borg-ci-medium-pr", 1);
    rig.h.tick().await;
    let labels: Vec<String> = rig.h.state().mints[0]["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        labels,
        [
            "self-hosted",
            "Linux",
            "X64",
            "ok-label",
            "borg-ci-medium",
            "borg-ci-medium-pr"
        ]
    );
}

#[tokio::test]
async fn runner_env_and_hooks_are_exported_to_every_lease() {
    let rig = Rig::new().await;
    rig.install_runner(
        "echo \"$HTTP_PROXY|$ACTIONS_RUNNER_HOOK_JOB_STARTED|$ACTIONS_RUNNER_HOOK_JOB_COMPLETED\" > $OUT/env.txt",
    );
    let drone = rig.drone(json!({
        "runner_env": {"HTTP_PROXY": "http://proxy.example.test:3128"},
        "job_started_hook": "/etc/borg/hooks/start.sh",
        "job_completed_hook": "/etc/borg/hooks/done.sh",
    }));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    rig.h.queue_job(1, "borg-ci-light", 1);
    rig.h.tick().await;
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    drain(&mut tasks).await;
    assert_eq!(
        fs::read_to_string(rig.path("out/env.txt")).unwrap().trim(),
        "http://proxy.example.test:3128|/etc/borg/hooks/start.sh|/etc/borg/hooks/done.sh"
    );
}

fn request_version(dir: &Path) -> Option<String> {
    let v: Value = serde_json::from_slice(&fs::read(dir.join("update-request")).ok()?).ok()?;
    v["version"].as_str().map(str::to_owned)
}

#[tokio::test]
async fn an_idle_drone_asks_for_the_version_the_queen_wants_and_takes_no_lease() {
    let rig = Rig::with_queen(json!({"rollout_target_version": "9.9.9"})).await;
    rig.install_runner("exit 0");
    let state = rig.path("state");
    fs::create_dir_all(&state).unwrap();
    let drone = rig.drone(json!({"state_dir": state}));
    let mut tasks = JoinSet::new();

    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(request_version(&state).as_deref(), Some("9.9.9"));
    assert!(
        state.join("health.json").exists(),
        "health evidence is written"
    );

    rig.h.queue_job(1, "borg-ci-light-pr", 3);
    rig.h.tick().await;
    assert_eq!(
        drone.heartbeat_once(true, &mut tasks).await.unwrap(),
        0,
        "no new lease while an update is pending"
    );
}

/// 2026-12-29: borg-deploy-pve50 failed its update to the fleet's target.
/// The drone never retries a failed target, yet it stopped taking work
/// whenever it held a job "to update after", so it ran one batch at a time.
#[tokio::test]
async fn a_drone_whose_update_failed_keeps_taking_leases_while_it_holds_jobs() {
    let rig = Rig::with_queen(json!({"rollout_target_version": "9.9.9"})).await;
    rig.install_runner("while [ ! -e $OUT/go ]; do sleep 0.1; done");
    let state = rig.path("state");
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("update-failed"), "9.9.9").unwrap();
    let drone = rig.drone(json!({"state_dir": state}));
    let mut tasks = JoinSet::new();
    let accepting = |s: &Value| s["drones"][0]["accepting"].as_bool();

    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(
        request_version(&state),
        None,
        "the failed target is not asked for again"
    );
    rig.h.queue_job(1, "borg-ci-light-pr", 3);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);

    // Holding the first job, it still reports that it takes work and starts
    // the next one.
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(accepting(&rig.h.status().await), Some(true));
    rig.h.queue_job(2, "borg-ci-light-pr", 3);
    rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);

    fs::write(rig.path("out/go"), "").unwrap();
    drain(&mut tasks).await;
}

#[tokio::test]
async fn capability_heartbeat_proves_job_user_execution_and_reuses_probe_timestamps() {
    let rig = Rig::new().await;
    let drone = rig.drone(json!({
        "job_user": {"name": "borg-job", "home": "/var/lib/borg-job"},
        "capability_probe": {"docker_image": "busybox:local"}
    }));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    drain(&mut tasks).await;
    // The next heartbeat publishes the asynchronously completed proof.
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    let first = rig.h.queen.store().drones().await.unwrap();
    let facts = &first[0].env_facts.as_ref().unwrap().capabilities;
    for name in borg::envcontract::Capability::ALL {
        assert_eq!(facts[&name].state, borg::envcontract::CheckState::Pass);
        assert!(facts[&name].observed_at > 0);
    }
    let calls = rig.exec.0.lock().unwrap().clone();
    let probes: Vec<_> = calls
        .iter()
        .filter(|c| c.contains("--kill-after=2s"))
        .collect();
    assert_eq!(probes.len(), 7);
    assert!(probes.iter().all(
        |c| c.starts_with("setpriv --reuid borg-job --regid borg-job")
            && c.contains("--bounding-set=-all -- timeout")
    ));
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    let second = rig.h.queen.store().drones().await.unwrap();
    assert_eq!(facts, &second[0].env_facts.as_ref().unwrap().capabilities);
    assert_eq!(
        rig.exec
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.contains("--kill-after=2s"))
            .count(),
        7
    );
}

/// Deliberately blocks only capability commands; inventory/tool probes stay
/// fast. Releasing the gate lets the full smoke and cleanup sequence finish.
#[derive(Default)]
struct GatedCapabilityExec {
    released: (Mutex<bool>, std::sync::Condvar),
    started: tokio::sync::Notify,
    commands: std::sync::atomic::AtomicUsize,
}

impl GatedCapabilityExec {
    fn release(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
    }
}

impl Exec for GatedCapabilityExec {
    fn run_grouped(&self, program: &str, args: &[&str]) -> io::Result<Output> {
        self.run(program, args)
    }

    fn run(&self, _program: &str, args: &[&str]) -> io::Result<Output> {
        if args.contains(&"--kill-after=2s") {
            self.commands
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.started.notify_one();
            let mut released = self.released.0.lock().unwrap();
            while !*released {
                released = self.released.1.wait(released).unwrap();
            }
        }
        Ok(Output {
            success: true,
            stdout: String::new(),
        })
    }
}

/// A failing assertion must also release the blocking thread, so a regression
/// fails promptly instead of hanging the Tokio runtime's shutdown.
struct ReleaseCapabilityGate(Arc<GatedCapabilityExec>);
impl Drop for ReleaseCapabilityGate {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[tokio::test]
async fn blocked_capability_refresh_does_not_block_heartbeats_or_duplicate_probes() {
    let rig = Rig::with_queen(json!({
        "env_contract": {
            "enabled": true,
            "checks": {"capabilities": "required"},
            "required_capabilities": ["sandbox"]
        }
    }))
    .await;
    let exec = Arc::new(GatedCapabilityExec::default());
    let release = ReleaseCapabilityGate(Arc::clone(&exec));
    let drone = rig.drone_with(
        json!({
            "capability_probe": {"timeout_secs": 10, "docker_image": "busybox:local"}
        }),
        exec.clone(),
    );
    let mut tasks = JoinSet::new();
    tokio::time::timeout(
        Duration::from_secs(30),
        drone.heartbeat_once(true, &mut tasks),
    )
    .await
    .expect("heartbeat must not wait for smoke completion")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(30), exec.started.notified())
        .await
        .expect("smoke should start in background");
    assert_eq!(exec.commands.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        tasks.len(),
        1,
        "unfinished refresh belongs to the drain task set"
    );
    let stored = rig.h.queen.store().drones().await.unwrap();
    assert!(
        stored[0].last_heartbeat.is_some(),
        "heartbeat reached the queen while the smoke was blocked"
    );
    assert!(
        stored[0]
            .env_facts
            .as_ref()
            .unwrap()
            .capabilities
            .is_empty()
    );
    assert_eq!(
        rig.h.status().await["drones"][0]["contract"]["admission"]["light"]["admit"],
        false
    );
    tokio::time::timeout(
        Duration::from_secs(30),
        drone.heartbeat_once(true, &mut tasks),
    )
    .await
    .expect("later heartbeat must also remain independent of the refresh")
    .unwrap();
    assert_eq!(exec.commands.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(tasks.len(), 1, "refresh is single-flight");
    tokio::time::timeout(
        Duration::from_secs(30),
        drone.heartbeat_once(false, &mut tasks),
    )
    .await
    .expect("draining heartbeat must not wait for the refresh")
    .unwrap();
    assert_eq!(tasks.len(), 1);
    drop(release);
    tokio::time::timeout(Duration::from_secs(30), drain(&mut tasks))
        .await
        .expect("drain joins refresh and its cleanup");
    assert_eq!(exec.commands.load(std::sync::atomic::Ordering::SeqCst), 7);
    drone.heartbeat_once(false, &mut tasks).await.unwrap();
    let stored = rig.h.queen.store().drones().await.unwrap();
    assert_eq!(
        stored[0].env_facts.as_ref().unwrap().capabilities[&borg::envcontract::Capability::Sandbox]
            .state,
        borg::envcontract::CheckState::Pass
    );
}

#[tokio::test]
async fn draining_drones_do_not_start_capability_refreshes() {
    let rig = Rig::new().await;
    let drone = rig.drone(json!({}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(false, &mut tasks).await.unwrap();
    assert!(tasks.is_empty());
    assert!(
        !rig.exec
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.contains("--kill-after=2s"))
    );
}

/// Contents of every file in `dir` whose name starts with `prefix`, sorted by name.
fn read_dir_prefixed(dir: &Path, prefix: &str) -> Vec<String> {
    let mut v: Vec<(String, String)> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(prefix))
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read_to_string(e.path()).unwrap(),
            )
        })
        .collect();
    v.sort();
    v.into_iter().map(|(_, s)| s).collect()
}

/// A queen with work units on, a client token, an origin repository at
/// `example-org/app` holding `hello.txt`, and the tree of its `main`.
struct UnitRig {
    rig: Rig,
    client: String,
    base: PathBuf,
    work: PathBuf,
    tree: String,
}

impl UnitRig {
    async fn new() -> Self {
        let rig = Rig::with_queen(json!({"units": {"enabled": true}})).await;
        let client = borg::enroll::new_token();
        rig.h
            .queen
            .store()
            .enroll_client("agent", &borg::enroll::hash_token(&client), 0)
            .await
            .unwrap();
        fs::create_dir_all(rig.path("out")).unwrap();
        let (base, work) = origin(rig.dir.path());
        fs::write(work.join("hello.txt"), "hello from the tree\n").unwrap();
        git(&["-C", work.to_str().unwrap(), "add", "hello.txt"]);
        commit(&work, "two");
        let tree = git(&["-C", work.to_str().unwrap(), "rev-parse", "HEAD^{tree}"]);
        Self {
            rig,
            client,
            base,
            work,
            tree,
        }
    }

    /// A drone that really runs git and the unit's command (docker is only
    /// recorded), with no configured mirror: the unit's repository gets one
    /// on demand from the origin.
    fn drone(&self, extra: Value) -> Drone {
        let mut cfg = json!({
            "caches": {"git": {"remote_base": self.base.to_str().unwrap()}},
            "preempt_grace_secs": 1,
        });
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            cfg[k] = v;
        }
        self.rig
            .drone_with(cfg, Arc::new(AllButDocker(RecordingExec::default())))
    }

    async fn submit(&self, script: &str, extra: Value) -> String {
        let mut body = json!({
            "repo": "example-org/app", "tree_sha": self.tree, "argv": ["sh", "-c", script],
            "platform": "linux-x86_64", "class": "light",
        });
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            body[k] = v;
        }
        let r = self
            .rig
            .h
            .http
            .post(format!("{}/v1/units", self.rig.h.url))
            .bearer_auth(&self.client)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 201);
        let v: Value = r.json().await.unwrap();
        v["unit_id"].as_str().unwrap().to_owned()
    }

    async fn unit(&self, id: &str) -> borg::units::Unit {
        self.rig.h.queen.store().unit(id).await.unwrap().unwrap()
    }

    async fn log(&self, id: &str) -> String {
        let bytes = self
            .rig
            .h
            .queen
            .store()
            .read_unit_log(id, 0, 1 << 20)
            .await
            .unwrap();
        String::from_utf8(bytes).unwrap()
    }

    /// Register the drone, submit, place, and start the unit on the drone.
    async fn start(
        &self,
        drone: &Drone,
        tasks: &mut JoinSet<()>,
        script: &str,
        extra: Value,
    ) -> String {
        drone.heartbeat_once(true, tasks).await.unwrap();
        let id = self.submit(script, extra).await;
        self.rig.h.tick().await;
        assert_eq!(
            drone.heartbeat_once(true, tasks).await.unwrap(),
            1,
            "the unit starts"
        );
        assert_eq!(
            drone.unit_ids(),
            std::slice::from_ref(&id),
            "listed from admission on"
        );
        id
    }

    /// Wait for a file the unit's command writes.
    async fn wait_for(&self, path: &Path) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !path.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} never appeared",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The unit's command stands in for the kernel: it writes the memory files of
/// the cgroup the drone made for it.
#[tokio::test]
async fn a_units_peak_memory_reaches_the_queen_and_sets_no_limit() {
    let u = UnitRig::new().await;
    let root = u.rig.path("cgroup");
    let service = root.join("borg-drone.service");
    fs::create_dir_all(service.join("drone")).unwrap();
    fs::write(service.join("cgroup.controllers"), "memory\n").unwrap();
    let cgroups =
        borg::drone::memlimit::LeaseCgroups::detect(&root, "0::/borg-drone.service\n").unwrap();
    let drone = u.drone(json!({})).with_cgroups(cgroups);
    let mut tasks = JoinSet::new();
    let script = format!(
        "cd {}/lease-$BORG_UNIT_ID; \
         printf 'active_file 1073741824\ninactive_file 1073741824\nfile_mapped 0\n' > memory.stat; \
         echo 5368709120 > memory.current; sleep 5; exit 3",
        service.display()
    );
    let id = u.start(&drone, &mut tasks, &script, json!({})).await;
    drain(&mut tasks).await;

    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code),
        (borg::units::UnitState::Done, Some(3))
    );
    assert_eq!(
        (unit.peak_rss_mib, unit.peak_held_mib),
        (Some(4096), Some(3072)),
        "with and without the active page cache, as for a lease"
    );
    let cgroup = service.join(format!("lease-{id}"));
    for limit in ["memory.max", "memory.high"] {
        assert!(!cgroup.join(limit).exists(), "{limit} is never written");
    }
}

#[tokio::test]
async fn a_unit_runs_from_the_mirror_streams_its_log_and_finishes_with_a_receipt() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let (up, go) = (u.rig.path("out/up"), u.rig.path("out/go"));
    let script = format!(
        "cat hello.txt; echo \"unit=$BORG_UNIT_ID slot=$BORG_SLOT\"; git rev-parse HEAD^{{tree}}; pwd; \
         echo \"target=$CARGO_TARGET_DIR home=$HOME\"; echo to-stderr >&2; touch {up}; \
         while [ ! -f {go} ]; do sleep 0.05; done; echo done",
        up = up.display(),
        go = go.display()
    );
    let id = u.start(&drone, &mut tasks, &script, json!({})).await;

    u.wait_for(&up).await;
    // While it runs: the next heartbeat acknowledges it, and it holds slot 15 (a unit is not a heavy lease).
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(u.unit(&id).await.state, borg::units::UnitState::Running);
    assert_eq!(drone.slot_assignments(), [(15, id.clone())]);
    fs::write(&go, "").unwrap();
    drain(&mut tasks).await;

    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code, unit.drone.as_deref()),
        (borg::units::UnitState::Done, Some(0), Some("d1"))
    );
    assert!(unit.receipt().unwrap().verifies());
    let log = u.log(&id).await;
    assert!(log.starts_with("hello from the tree\n"), "{log}");
    assert!(log.contains(&format!("unit={id} slot=15")), "{log}");
    assert!(
        log.contains(&u.tree),
        "HEAD is a commit of the unit's tree: {log}"
    );
    let checkout = u.rig.path("work/slot-15/_work/app/app");
    assert!(
        log.contains(&checkout.display().to_string()),
        "checked out where a CI job's checkout is: {log}"
    );
    assert!(
        log.contains("to-stderr") && log.ends_with("done\n"),
        "{log}"
    );
    let target = log
        .lines()
        .find_map(|l| l.strip_prefix("target="))
        .and_then(|l| l.split(' ').next())
        .unwrap()
        .to_owned();
    assert!(
        target.starts_with(&u.rig.path("cache/app-ci/slots/").display().to_string())
            && target.contains("/cargo-target/"),
        "{target}"
    );
    assert!(
        Path::new(&target).is_dir(),
        "the retained target outlives the unit"
    );
    assert!(
        log.contains(&format!(
            "home={}",
            u.rig.path("work/slot-15/_home").display()
        )),
        "{log}"
    );
    assert!(
        u.rig.path("cache/git/example-org/app.git/HEAD").exists(),
        "the mirror was made on demand and survives the unit"
    );
    assert!(!u.rig.path("work/slot-15").exists(), "slot cleaned up");
    assert!(drone.unit_ids().is_empty() && drone.slot_assignments().is_empty());
}

#[tokio::test]
async fn a_failing_command_is_the_verdict_and_gets_no_receipt() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let id = u
        .start(&drone, &mut tasks, "echo boom; exit 3", json!({}))
        .await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code),
        (borg::units::UnitState::Done, Some(3))
    );
    assert!(unit.receipt().is_none());
    assert_eq!(u.log(&id).await, "boom\n");
}

#[tokio::test]
async fn a_cancelled_unit_is_stopped_and_fails_without_an_exit_code_verdict() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let up = u.rig.path("out/up");
    // Ignores SIGINT, so only the kill after the grace period ends it.
    let script = format!("trap '' INT; touch {}; sleep 300", up.display());
    let id = u.start(&drone, &mut tasks, &script, json!({})).await;
    u.wait_for(&up).await;
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(u.unit(&id).await.state, borg::units::UnitState::Running);

    let r = u
        .rig
        .h
        .http
        .post(format!("{}/v1/units/{id}/cancel", u.rig.h.url))
        .bearer_auth(&u.client)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 204);
    // The next heartbeat carries `cancel_units`.
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), drain(&mut tasks))
        .await
        .expect("the cancelled unit stops");
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.failure.as_deref(), unit.exit_code),
        (borg::units::UnitState::Failed, Some("cancelled"), None)
    );
    assert!(drone.unit_ids().is_empty());
}

#[tokio::test]
async fn a_unit_over_its_timeout_is_killed_and_fails() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let id = u
        .start(
            &drone,
            &mut tasks,
            "echo started; sleep 300",
            json!({"timeout_secs": 1}),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(60), drain(&mut tasks))
        .await
        .expect("the timeout ends it");
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.failure.as_deref()),
        (borg::units::UnitState::Failed, Some("timed out after 1s"))
    );
    let log = u.log(&id).await;
    assert!(
        log.starts_with("started\n") && log.contains("timed out after 1s"),
        "{log}"
    );
}

#[tokio::test]
async fn an_unpublished_tree_arrives_in_the_clients_bundle() {
    let u = UnitRig::new().await;
    let w = u.work.to_str().unwrap();
    fs::write(u.work.join("hello.txt"), "only in the bundle\n").unwrap();
    git(&["-C", w, "add", "hello.txt"]);
    git(&[
        "-C",
        w,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.test",
        "commit",
        "--quiet",
        "-m",
        "local",
    ]);
    let tree = git(&["-C", w, "rev-parse", "HEAD^{tree}"]);
    let bundle = borg::run::build_bundle(&u.work, &tree).unwrap();

    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    let id = u
        .submit("cat hello.txt", json!({"tree_sha": tree, "bundle": true}))
        .await;
    let r = u
        .rig
        .h
        .http
        .put(format!("{}/v1/units/{id}/bundle", u.rig.h.url))
        .bearer_auth(&u.client)
        .body(bundle)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 204);
    u.rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code, unit.failure),
        (borg::units::UnitState::Done, Some(0), None)
    );
    assert!(u.log(&id).await.ends_with("only in the bundle\n"));
}

#[tokio::test]
async fn a_tree_the_drone_cannot_get_fails_the_unit_so_the_client_falls_back() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let missing = "0123456789abcdef0123456789abcdef01234567";
    let id = u
        .start(
            &drone,
            &mut tasks,
            "echo never",
            json!({"tree_sha": missing}),
        )
        .await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(unit.state, borg::units::UnitState::Failed);
    let why = unit.failure.unwrap();
    assert!(
        why.starts_with("could not get tree 0123456789ab of example-org/app"),
        "{why}"
    );
    assert!(u.log(&id).await.contains(&why));
    assert!(!u.rig.path("work/slot-15").exists());
}

#[tokio::test]
async fn units_share_the_local_lease_cap_with_ci_leases() {
    let u = UnitRig::new().await;
    u.rig.install_runner("touch $OUT/lease-ran");
    let drone = u.drone(json!({"max_leases": 1}));
    let mut tasks = JoinSet::new();
    let (up, go) = (u.rig.path("out/up"), u.rig.path("out/go"));
    let script = format!(
        "touch {}; while [ ! -f {} ]; do sleep 0.05; done",
        up.display(),
        go.display()
    );
    let id = u.start(&drone, &mut tasks, &script, json!({})).await;
    u.wait_for(&up).await;
    // The queen counts the unit against the drone, and the drone refuses a
    // second job past its cap even if one were granted.
    u.rig.h.queue_job(1, "borg-ci-light", 1);
    u.rig.h.tick().await;
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 0);
    // `max_leases: 1` leaves one slot, which every class shares.
    assert_eq!(drone.slot_assignments(), [(0, id.clone())]);
    fs::write(&go, "").unwrap();
    drain(&mut tasks).await;
    assert_eq!(u.unit(&id).await.exit_code, Some(0));
    assert!(!u.rig.path("out/lease-ran").exists());
}

#[tokio::test]
async fn an_unreadable_crate_in_the_drones_registry_cache_is_evicted_and_the_unit_runs_again() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let bad = u.rig.path("cache/cargo/registry/cache/idx/bad-1.0.0.crate");
    fs::create_dir_all(bad.parent().unwrap()).unwrap();
    fs::write(&bad, "truncated").unwrap();
    fs::create_dir_all(u.rig.path("cache/cargo/registry/src/idx/bad-1.0.0")).unwrap();
    // Cargo's own error form, as long as the entry is there.
    let script = "c=\"$CARGO_HOME/registry/cache/idx/bad-1.0.0.crate\"; \
        if [ -f \"$c\" ]; then printf 'error: failed to open `%s`\\n\\nCaused by:\\n  unexpected end of file\\n' \"$c\" >&2; exit 101; fi; echo built";
    let id = u.start(&drone, &mut tasks, script, json!({})).await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code, unit.failure),
        (borg::units::UnitState::Done, Some(0), None)
    );
    let log = u.log(&id).await;
    assert!(
        log.contains("evicted it, running again") && log.ends_with("built\n"),
        "{log}"
    );
    assert!(!bad.exists());
    assert!(
        !u.rig
            .path("cache/cargo/registry/src/idx/bad-1.0.0")
            .exists()
    );
}

#[tokio::test]
async fn a_registry_fault_outside_the_drones_cache_fails_the_unit_instead_of_a_false_red() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let script = "printf 'error: failed to open `/opt/toolchain/cargo/registry/cache/idx/bit-set-0.8.0.crate`\\n\\nCaused by:\\n  Permission denied (os error 13)\\n' >&2; exit 101";
    let id = u.start(&drone, &mut tasks, script, json!({})).await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(unit.state, borg::units::UnitState::Failed);
    assert_eq!(
        unit.exit_code, None,
        "no exit code verdict for an infrastructure fault"
    );
    let why = unit.failure.unwrap();
    assert!(why.contains("outside the drone's cargo cache"), "{why}");
}

#[tokio::test]
async fn a_fault_the_eviction_does_not_cure_is_run_once_more_with_a_private_cargo_home() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let script = "case \"$CARGO_HOME\" in */cargo-home) echo built; exit 0;; esac; \
        printf 'error: failed to verify the checksum of `stuck v1.0.0 (registry `crates-io`)`\\n' >&2; exit 101";
    let id = u.start(&drone, &mut tasks, script, json!({})).await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code),
        (borg::units::UnitState::Done, Some(0))
    );
    let log = u.log(&id).await;
    assert!(
        log.contains("private CARGO_HOME") && log.ends_with("built\n"),
        "{log}"
    );
}

#[tokio::test]
async fn a_real_build_failure_is_still_the_commands_verdict() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    let script = "echo 'error[E0308]: mismatched types' >&2; echo 'error: could not compile `x`' >&2; exit 101";
    let id = u.start(&drone, &mut tasks, script, json!({})).await;
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(
        (unit.state, unit.exit_code, unit.failure),
        (borg::units::UnitState::Done, Some(101), None)
    );
}

/// The memory budget the queen is shown for `d1`.
async fn shown_budget_mib(u: &UnitRig) -> u64 {
    let status = u.rig.h.status().await;
    status["drones"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "d1")
        .and_then(|d| d["budget_mem_mib"].as_u64())
        .unwrap()
}

#[tokio::test]
async fn local_admission_accounts_a_unit_shares_jobs_and_keeps_token_room_from_the_queen() {
    use borg::classes::{Class, Scope};
    use borg::drone::admission::{self, AcquireError, HolderKind};

    let u = UnitRig::new().await;
    let socket = u.rig.path("admission.sock");
    let drone = u.drone(json!({"local_admission": {
        "enabled": true, "socket": socket, "mem_budget_mib": 20000, "jobs_budget": 16,
        "classes": {
            "light": {"mem_mib": 4096, "min_jobs": 2, "max_jobs": 4},
            "medium": {"mem_mib": 12288, "min_jobs": 2, "max_jobs": 6},
        },
    }}));
    let server = drone
        .spawn_local_admission()
        .await
        .expect("the socket is served");
    let mut tasks = JoinSet::new();
    let (up, go) = (u.rig.path("out/up"), u.rig.path("out/go"));
    let script = format!(
        "echo \"jobs=$CARGO_BUILD_JOBS\"; touch {}; while [ ! -f {} ]; do sleep 0.05; done",
        up.display(),
        go.display()
    );
    let id = u.start(&drone, &mut tasks, &script, json!({})).await;
    u.wait_for(&up).await;
    // The queen placed it; the drone's ledger holds its class's memory.
    let ledger = admission::status(&socket).await.unwrap();
    assert_eq!(ledger.running.len(), 1);
    assert_eq!(
        (
            ledger.running[0].id.as_str(),
            ledger.running[0].kind,
            ledger.running[0].mem_mib
        ),
        (id.as_str(), HolderKind::Placed, 4096)
    );
    // The cap the queen sees is the local budget while no token is held.
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(shown_budget_mib(&u).await, 20000);

    // The queen is also told how many of each class the budget holds.
    let status = u.rig.h.status().await;
    let d1 = status["drones"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "d1")
        .unwrap();
    assert_eq!(
        d1["theoretical_slots"]["light"], 4,
        "four 4096 MiB light jobs fit 20000 MiB, whatever the queen's own light size: {d1}"
    );

    // A local build beside the unit: 4096 + 12288 fits the 20000 MiB budget,
    // and it gets what the unit left of the 16 jobs, within medium's range.
    let wait = Duration::from_secs(20);
    let token = admission::acquire(
        &socket,
        Class::Medium,
        Scope::Pr,
        "cargo test",
        wait,
        |_| {},
    )
    .await
    .unwrap();
    assert_eq!(token.jobs, 6);

    // Before the next heartbeat tells the queen, it places a medium unit
    // against the room it was last shown. The drone acknowledges it, so the
    // queen counts no failed attempt, and holds it: the token and the unit
    // would otherwise both have the same memory.
    let (second_ran, second_go) = (u.rig.path("out/second"), u.rig.path("out/second-go"));
    let second_script = format!(
        "touch {}; while [ ! -f {} ]; do sleep 0.05; done; echo second",
        second_ran.display(),
        second_go.display()
    );
    let second = u.submit(&second_script, json!({"class": "medium"})).await;
    u.rig.h.tick().await;
    assert_eq!(
        u.unit(&second).await.state,
        borg::units::UnitState::Leased,
        "the queen placed it from the stale report"
    );
    assert_eq!(drone.heartbeat_once(true, &mut tasks).await.unwrap(), 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while admission::status(&socket)
        .await
        .unwrap()
        .placed_waiting
        .is_empty()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the unit never waited"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ledger = admission::status(&socket).await.unwrap();
    assert_eq!(ledger.placed_waiting, std::slice::from_ref(&second));
    assert_eq!(ledger.reserved_mem_mib, 4096 + 12288, "not reserved twice");
    assert!(!second_ran.exists(), "it has not begun to build");
    // The next heartbeat lists it, so to the queen it is running, not lost.
    drone.heartbeat_once(true, &mut tasks).await.unwrap();
    assert_eq!(u.unit(&second).await.state, borg::units::UnitState::Running);
    // That heartbeat also showed the queen the room the token holds.
    assert_eq!(shown_budget_mib(&u).await, 20000 - 12288);
    // A second local build waits behind the unit the queen placed.
    let refused = admission::acquire(
        &socket,
        Class::Light,
        Scope::Pr,
        "cargo build",
        Duration::from_millis(1200),
        |_| {},
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&refused, AcquireError::TimedOut { reason, .. } if reason.starts_with("1 fleet job(s) placed on this host")),
        "{refused}"
    );

    // The local build ends; the waiting unit takes the room and builds.
    drop(token);
    u.wait_for(&second_ran).await;
    let ledger = admission::status(&socket).await.unwrap();
    assert!(ledger.placed_waiting.is_empty());
    assert_eq!(ledger.reserved_mem_mib, 4096 + 12288);
    fs::write(&second_go, "").unwrap();

    fs::write(&go, "").unwrap();
    drain(&mut tasks).await;
    let unit = u.unit(&id).await;
    assert_eq!(unit.exit_code, Some(0));
    // A light unit alone: the whole remainder, capped at light's 4 jobs.
    assert!(
        u.log(&id).await.contains("jobs=4\n"),
        "{}",
        u.log(&id).await
    );
    let second_unit = u.unit(&second).await;
    assert_eq!((second_unit.exit_code, second_unit.attempt), (Some(0), 1));
    let second_log = u.log(&second).await;
    assert!(
        second_log
            .starts_with("[borg] waiting for memory on this host: memory budget: 16384 of 20000")
            && second_log.ends_with("second\n"),
        "{second_log}"
    );
    // Every reservation went with its job.
    let ledger = admission::status(&socket).await.unwrap();
    assert!(ledger.running.is_empty(), "{:?}", ledger.running);
    assert_eq!(ledger.hostname.as_deref(), Some("unknown"));
    server.abort();
}

#[tokio::test]
async fn six_identical_cargo_checks_of_one_working_tree_compile_once() {
    let u = UnitRig::new().await;
    let drone = u.drone(json!({}));
    let mut tasks = JoinSet::new();
    drone.heartbeat_once(true, &mut tasks).await.unwrap();

    // A stand-in for the real cargo: it records each time it is started.
    let (ran, go) = (u.rig.path("out/ran"), u.rig.path("out/go"));
    let cargo = u.rig.path("cargo");
    fs::write(
        &cargo,
        format!(
            "#!/bin/sh\necho \"$PWD $*\" >> {ran}\nwhile [ ! -f {go} ]; do sleep 0.05; done\necho \"Finished $CARGO_INCREMENTAL\" >&2\n",
            ran = ran.display(),
            go = go.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).unwrap();

    // Six agents at one commit with the same uncommitted edit to a tracked
    // file: the tree is on no remote, so the first submission uploads it.
    fs::create_dir_all(u.work.join("rust")).unwrap();
    fs::write(u.work.join("rust/lib.rs"), "pub fn first() {}\n").unwrap();
    git(&["-C", u.work.to_str().unwrap(), "add", "rust/lib.rs"]);
    commit(&u.work, "three");
    fs::write(u.work.join("rust/lib.rs"), "pub fn edited() {}\n").unwrap();
    let snap = borg::cargo_shim::snapshot(&u.work.join("rust")).unwrap();
    assert_ne!(snap.tree, u.tree);
    assert_eq!(snap.untracked, None);
    let args: Vec<String> = ["clippy", "-p", "app", "--all-targets"]
        .map(str::to_owned)
        .to_vec();
    let profile = borg::cargo_shim::profile_env(|_| None);
    let opts = borg::run::RunOptions {
        queen: Some(u.rig.h.url.clone()),
        queen_urls: Vec::new(),
        token: Some(Secret::new(u.client.clone())),
        dir: snap.root.clone(),
        tree: borg::run::TreeSource::Explicit(snap.tree.clone()),
        repo: None,
        platform: "linux-x86_64".into(),
        class: "medium".into(),
        toolchain: String::new(),
        timeout_secs: Some(120),
        force: false,
        scope: "pr".into(),
        wait_secs: 120,
        publish: true,
        remote_only: false,
        result_file: None,
        give_up_unplaceable: false,
        argv: borg::cargo_shim::unit_argv(&cargo, &snap.prefix, &profile, &args),
    };
    let call = || async {
        let mut log = Vec::new();
        let result = borg::run::fleet_only(&opts, &mut log, false).await;
        (result, String::from_utf8_lossy(&log).into_owned())
    };
    // Drive the queen and the drone until every caller has its answer; let
    // the one build finish only after all six have submitted.
    let finished = std::cell::Cell::new(false);
    let callers = async {
        let answers = tokio::join!(call(), call(), call(), call(), call(), call());
        finished.set(true);
        answers
    };
    let drive = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        while !finished.get() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "callers never finished"
            );
            u.rig.h.tick().await;
            drone.heartbeat_once(true, &mut tasks).await.unwrap();
            if u.rig.h.status().await["units"]["joins"] == 5 && ran.exists() {
                fs::write(&go, "").unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let ((a, b, c, d, e, f), ()) = tokio::join!(callers, drive);
    let answers = [a, b, c, d, e, f];
    drain(&mut tasks).await;

    let mut provenance: Vec<String> = Vec::new();
    for (result, log) in &answers {
        let result = result.as_ref().expect("the fleet ran it");
        assert_eq!(result.exit_code, 0);
        // Every caller, the five that joined too, reads the build's output.
        assert!(log.contains("Finished 0"), "{log}");
        provenance.push(result.provenance.clone().unwrap());
    }
    provenance.sort();
    assert_eq!(
        provenance,
        ["joined", "joined", "joined", "joined", "joined", "new"]
    );
    // One build, in the caller's directory of the drone's own checkout, with
    // the caller's words.
    let ran = fs::read_to_string(&ran).unwrap();
    assert_eq!(ran.lines().count(), 1, "{ran}");
    assert!(
        ran.trim_end()
            .ends_with("/_work/app/app/rust clippy -p app --all-targets"),
        "{ran}"
    );
}
