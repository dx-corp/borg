use crate::support;

use borg::classes::{Class, Scope};
use borg::drone::selfupdate::{Plan, plan};
use borg::rollout::{Phase, RolloutState};
use borg::store::{LeaseRow, LeaseStatus};
use borg::telemetry::{Conclusion, FailureClass, JobTelemetry};
use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;

struct Rig {
    h: Harness,
    tokens: Vec<(String, String)>,
    base: i64,
    n: u64,
}

fn gated() -> Value {
    json!({
        "drone_stale_secs": 1_000_000_000,
        "rollout_target_version": "2.0.0",
        "rollout": {
            "previous_version": "1.0.0", "canary_jobs": 2, "waves_pct": [50, 100],
            "wave_jobs": 2, "soak_secs": 60, "update_timeout_secs": 300,
            "min_baseline_jobs": 100
        }
    })
}

impl Rig {
    async fn new(cfg: Value) -> Self {
        let h = Harness::start(cfg).await;
        let mut tokens = Vec::new();
        for d in ["l1", "l2", "m1"] {
            tokens.push((d.to_owned(), h.enroll(d).await));
        }
        let rig = Self {
            h,
            tokens,
            base: OffsetDateTime::now_utc().unix_timestamp(),
            n: 0,
        };
        for d in ["l1", "l2", "m1"] {
            rig.beat(d, "1.0.0").await;
        }
        rig
    }

    fn token(&self, d: &str) -> &str {
        &self.tokens.iter().find(|(n, _)| n == d).unwrap().1
    }

    /// Heartbeat as `d` running `version`; returns the response.
    async fn beat(&self, d: &str, version: &str) -> Value {
        self.beat_as(d, version, true).await
    }

    /// Heartbeat as `d` running `version`, taking new work or not (a drone
    /// told another version reports that it takes none while it holds jobs).
    async fn beat_as(&self, d: &str, version: &str, accepting: bool) -> Value {
        let mut cap = serde_json::to_value(support::capacity()).unwrap();
        if d.starts_with('m') {
            cap["os"] = json!("macos");
        }
        let body = json!({"capacity": cap, "version": version, "accepting": accepting});
        self.h.heartbeat_with(self.token(d), body).await
    }

    async fn desired(&self, d: &str, running: &str) -> Option<String> {
        self.beat(d, running).await["desired_version"]
            .as_str()
            .map(str::to_owned)
    }

    async fn job(&mut self, d: &str, offset: i64, ok: bool) {
        self.n += 1;
        let lease = LeaseRow {
            id: format!("lease-{}", self.n),
            drone: d.to_owned(),
            class: Class::Light,
            scope: Scope::Pr,
            labels: vec![],
            runner_name: "r".into(),
            runner_id: 1,
            jit_config: None,
            state: LeaseStatus::Done,
            created_at: 0,
            expires_at: 0,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        };
        let t = JobTelemetry {
            job_name: "job".into(),
            repo: "example-org/app".into(),
            run_id: 9000 + self.n,
            conclusion: if ok {
                Conclusion::Success
            } else {
                Conclusion::Failure
            },
            failure_class: if ok {
                FailureClass::Unknown
            } else {
                FailureClass::Host
            },
            queue_wait_secs: None,
            steps: vec![],
        };
        self.h
            .queen
            .store()
            .record_telemetry(&lease, &t, 10, self.base + offset)
            .await
            .unwrap();
    }

    async fn tick(&self, offset: i64) {
        self.h
            .queen
            .tick(OffsetDateTime::from_unix_timestamp(self.base + offset).unwrap())
            .await
            .unwrap();
    }

    async fn phase(&self) -> String {
        self.h.status().await["rollout"]["gate"]["state"]["phase"]
            .as_str()
            .unwrap_or("none")
            .to_owned()
    }
}

#[tokio::test]
async fn a_rollout_goes_canary_then_waves_then_complete_with_the_right_drones_told() {
    let mut r = Rig::new(gated()).await;
    // Before the first pass the queen gives no instruction.
    assert_eq!(r.desired("l1", "1.0.0").await, None);

    r.tick(0).await;
    assert_eq!(r.phase().await, "canary");
    assert_eq!(r.desired("l1", "1.0.0").await.as_deref(), Some("2.0.0"));
    assert_eq!(r.desired("m1", "1.0.0").await.as_deref(), Some("2.0.0"));
    assert_eq!(r.desired("l2", "1.0.0").await.as_deref(), Some("1.0.0"));

    // The canaries update and each completes two jobs.
    r.beat("l1", "2.0.0").await;
    r.beat("m1", "2.0.0").await;
    for d in ["l1", "m1"] {
        r.job(d, 10, true).await;
        r.job(d, 11, true).await;
    }
    r.tick(20).await;
    assert_eq!(r.phase().await, "wave");

    // Soak not over: still wave 1.
    r.job("l1", 30, true).await;
    r.job("m1", 31, true).await;
    r.tick(50).await;
    let st = r.h.status().await;
    assert_eq!(st["rollout"]["gate"]["state"]["wave"], 0);
    assert!(
        st["rollout"]["gate"]["waiting"]
            .as_str()
            .unwrap()
            .contains("soaking")
    );

    // Soaked, enough jobs: wave 2 tells everyone.
    r.tick(100).await;
    assert_eq!(r.desired("l2", "1.0.0").await.as_deref(), Some("2.0.0"));
    r.beat("l2", "2.0.0").await;
    r.job("l2", 110, true).await;
    r.job("l2", 111, true).await;
    r.tick(200).await;
    assert_eq!(r.phase().await, "complete");
    let log = r.h.status().await["rollout"]["log"].clone();
    assert!(log[0][1].as_str().unwrap().contains("complete"), "{log}");
    let metrics = r.h.metrics().await;
    assert!(
        metrics.contains("borg_rollout_phase{phase=\"complete\"} 1"),
        "{metrics}"
    );

    // The state survives a restart: a fresh pass keeps it complete.
    r.tick(300).await;
    assert_eq!(r.phase().await, "complete");
}

#[tokio::test]
async fn host_failures_on_a_canary_halt_the_rollout_and_roll_every_drone_back() {
    let mut r = Rig::new(gated()).await;
    r.tick(0).await;
    r.beat("l1", "2.0.0").await;
    r.beat("m1", "2.0.0").await;
    for i in 0..3 {
        r.job("l1", 10 + i, true).await;
        r.job("m1", 10 + i, false).await;
    }
    r.tick(30).await;
    assert_eq!(r.phase().await, "halted");
    for d in ["l1", "m1", "l2"] {
        assert_eq!(r.desired(d, "2.0.0").await.as_deref(), Some("1.0.0"), "{d}");
    }
    let st = r.h.status().await;
    assert!(
        st["rollout"]["gate"]["state"]["halted_reason"]
            .as_str()
            .unwrap()
            .contains("m1")
    );
    assert!(
        r.h.metrics()
            .await
            .contains("borg_rollout_phase{phase=\"halted\"} 1")
    );

    // Halted stays halted, even with a clean later history.
    r.job("m1", 40, true).await;
    r.tick(100).await;
    assert_eq!(r.phase().await, "halted");
}

#[tokio::test]
async fn a_rollout_reset_clears_the_halt_when_the_fleet_is_already_on_target() {
    let r = Rig::new(json!({
        "drone_stale_secs": 1_000_000_000,
        "rollout": {"follow_queen": true, "canary_oses": ["linux"], "update_timeout_secs": 300}
    }))
    .await;
    let target = r.h.status().await["queen"]["version"]
        .as_str()
        .unwrap()
        .to_owned();
    r.tick(0).await;
    r.tick(301).await;
    assert_eq!(r.phase().await, "halted");

    for drone in ["l1", "l2", "m1"] {
        r.beat(drone, &target).await;
    }
    r.h.queen.store().clear_rollout_state().await.unwrap();
    r.tick(302).await;

    assert_eq!(r.phase().await, "none");
    assert_eq!(r.desired("l1", &target).await, None);
    assert!(
        !r.h.metrics()
            .await
            .contains("borg_rollout_phase{phase=\"halted\"} 1")
    );

    r.beat("l1", "1.0.0").await;
    r.tick(303).await;
    assert_eq!(r.phase().await, "canary");
    assert_eq!(r.desired("l1", "1.0.0").await, Some(target));
}

#[tokio::test]
async fn a_rollout_gives_the_canary_its_full_update_window_after_the_lease_drains() {
    let mut cfg = gated();
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    let r = Rig::new(cfg).await;
    // l1 is chosen while idle, then picks up a job before it hears.
    r.tick(0).await;
    let runner = "borg-l1-draining";
    r.h.state().runners.push(json!({
        "id": 91, "name": runner, "status": "online", "busy": true, "labels": []
    }));
    r.h.queen
        .store()
        .insert_lease(&LeaseRow {
            id: "draining".into(),
            drone: "l1".into(),
            class: Class::Light,
            scope: Scope::Pr,
            labels: vec![],
            runner_name: runner.into(),
            runner_id: 91,
            jit_config: None,
            state: LeaseStatus::Running,
            created_at: r.base,
            expires_at: r.base + 900,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        })
        .await
        .unwrap();

    r.tick(0).await;
    assert_eq!(r.desired("l1", "1.0.0").await.as_deref(), Some("2.0.0"));
    r.tick(301).await;
    assert_eq!(r.phase().await, "canary");
    assert!(
        r.h.status().await["rollout"]["gate"]["waiting"]
            .as_str()
            .unwrap()
            .contains("drain")
    );

    r.h.state().runners = vec![json!({
        "id": 92, "name": "borg-l1-standby", "status": "online", "busy": false, "labels": []
    })];
    r.h.queen
        .store()
        .insert_lease(&LeaseRow {
            id: "standby".into(),
            drone: "l1".into(),
            class: Class::Light,
            scope: Scope::Deploy,
            labels: vec![],
            runner_name: "borg-l1-standby".into(),
            runner_id: 92,
            jit_config: None,
            state: LeaseStatus::Standby,
            created_at: r.base + 302,
            expires_at: r.base + 900,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        })
        .await
        .unwrap();
    r.tick(302).await;
    r.tick(602).await;
    assert_eq!(r.phase().await, "canary");
    r.tick(603).await;
    assert_eq!(r.phase().await, "halted");
}

#[tokio::test]
async fn a_canary_running_a_work_unit_is_busy_until_the_unit_finishes() {
    // A drone updates only once its held jobs finish, work units included: the
    // update clock must not start while a unit runs, or a long remote build
    // halts the rollout and rolls the fleet back.
    let mut cfg = gated();
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    let r = Rig::new(cfg).await;
    let submit: borg::units::SubmitUnit = serde_json::from_value(json!({
        "repo": "example-org/app",
        "tree_sha": "0123456789abcdef0123456789abcdef01234567",
        "argv": ["cargo", "build"],
        "platform": "linux-x86_64",
        "class": "light"
    }))
    .unwrap();
    let store = r.h.queen.store();
    // l1 is chosen while idle, then is leased the unit before it hears.
    r.tick(0).await;
    store
        .submit_unit(&submit, "agent", "u-build", 3600, 0, r.base)
        .await
        .unwrap();
    assert!(store.lease_unit("u-build", "l1", r.base).await.unwrap());
    store
        .ack_units("l1", &["u-build".to_owned()], r.base)
        .await
        .unwrap();
    let mut cap = serde_json::to_value(support::capacity()).unwrap();
    cap["os"] = json!("linux");
    let beat_l1 = || {
        r.h.heartbeat_with(
            r.token("l1"),
            json!({"capacity": cap.clone(), "version": "1.0.0", "active_units": ["u-build"]}),
        )
    };

    r.tick(0).await;
    assert_eq!(beat_l1().await["desired_version"], "2.0.0");
    r.tick(301).await;
    assert_eq!(r.phase().await, "canary", "the unit is still running");
    assert!(
        r.h.status().await["rollout"]["gate"]["waiting"]
            .as_str()
            .unwrap()
            .contains("drain")
    );

    // The unit finishes; only now does the update window start.
    store
        .finish_unit("u-build", "l1", 0, 30, r.base + 302)
        .await
        .unwrap();
    r.tick(302).await;
    r.tick(602).await;
    assert_eq!(r.phase().await, "canary");
    r.tick(603).await;
    assert_eq!(r.phase().await, "halted");
}

#[tokio::test]
async fn without_a_previous_version_the_target_is_only_reported_and_everyone_is_told_it() {
    let r = Rig::new(json!({
        "drone_stale_secs": 1_000_000_000,
        "rollout_target_version": "2.0.0"
    }))
    .await;
    r.tick(0).await;
    assert_eq!(r.desired("l2", "1.0.0").await.as_deref(), Some("2.0.0"));
    assert_eq!(r.phase().await, "none");

    let none = Rig::new(json!({"drone_stale_secs": 1_000_000_000})).await;
    none.tick(0).await;
    assert_eq!(none.desired("l1", "1.0.0").await, None);
}

#[tokio::test]
async fn a_queen_that_follows_its_own_build_rolls_drones_to_it_through_the_gate() {
    let rig = Rig::new(json!({
        "drone_stale_secs": 1_000_000_000,
        "rollout": {"follow_queen": true, "canary_jobs": 2, "waves_pct": [50, 100],
                    "wave_jobs": 2, "soak_secs": 60, "update_timeout_secs": 300,
                    "min_baseline_jobs": 100}
    }))
    .await;
    let queen = rig.h.status().await["queen"]["version"]
        .as_str()
        .unwrap()
        .to_owned();
    // Before a gate pass nobody is told anything.
    assert_eq!(rig.desired("l1", "1.0.0").await, None);
    rig.h.tick().await;
    let s = rig.h.status().await;
    assert_eq!(s["rollout"]["target_version"], queen.as_str());
    let gate = &s["rollout"]["gate"]["state"];
    assert_eq!(gate["target"], queen.as_str());
    assert_eq!(
        gate["previous"], "1.0.0",
        "what the fleet ran when it started"
    );
    assert_eq!(gate["phase"], "canary");
    // The Linux canary is told the queen's build; the rest stay put.
    let canaries: Vec<String> = gate["canaries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap().to_owned())
        .collect();
    for d in ["l1", "l2", "m1"] {
        let want = if canaries.iter().any(|c| c == d) {
            queen.as_str()
        } else {
            "1.0.0"
        };
        assert_eq!(rig.desired(d, "1.0.0").await.as_deref(), Some(want), "{d}");
    }
}

#[tokio::test]
async fn a_new_queen_finishes_the_persisted_rollout_before_starting_its_own() {
    let mut r = Rig::new(json!({
        "drone_stale_secs": 1_000_000_000,
        "rollout": {"follow_queen": true, "canary_oses": ["linux"],
                    "canary_jobs": 2, "waves_pct": [50, 100], "wave_jobs": 2,
                    "soak_secs": 7200, "min_baseline_jobs": 100}
    }))
    .await;
    let queen = r.h.status().await["queen"]["version"]
        .as_str()
        .unwrap()
        .to_owned();
    // A newer queen has restarted while the previous build is in its final wave.
    let observing = RolloutState {
        target: "2.0.0".into(),
        previous: "1.0.0".into(),
        phase: Phase::Wave,
        canaries: vec!["l1".into()],
        members: r.tokens.iter().map(|(name, _)| name.clone()).collect(),
        wave: 1,
        started_at: r.base - 100,
        stage_started_at: r.base,
        update_started_at: Default::default(),
        drain_started_at: Default::default(),
        cordoned: Vec::new(),
        canary_replacements: Default::default(),
        canary_idle_tried: Vec::new(),
        released: Default::default(),
        deferred: Default::default(),
        halted_reason: None,
    };
    r.h.queen
        .store()
        .save_rollout_state(&observing, r.base)
        .await
        .unwrap();
    for d in ["l1", "l2", "m1"] {
        r.beat(d, "2.0.0").await;
    }
    r.job("l1", 10, true).await;
    r.job("l2", 11, true).await;

    for offset in [3600, 7199] {
        r.tick(offset).await;
        assert_eq!(r.phase().await, "wave");
        assert_eq!(
            r.h.queen.store().rollout_state().await.unwrap(),
            Some(observing.clone())
        );
        for d in ["l1", "l2", "m1"] {
            assert_eq!(r.desired(d, "2.0.0").await.as_deref(), Some("2.0.0"));
        }
    }
    r.tick(7200).await;
    assert_eq!(r.phase().await, "complete");
    assert_eq!(
        r.h.status().await["rollout"]["gate"]["state"]["target"],
        "2.0.0"
    );
    assert!(
        r.h.status().await["rollout"]["log"][0][1]
            .as_str()
            .unwrap()
            .contains("2.0.0 complete")
    );

    r.tick(7201).await;
    let state = r.h.queen.store().rollout_state().await.unwrap().unwrap();
    assert_eq!(state.phase, Phase::Canary);
    assert_eq!(state.target, queen);
    assert_eq!(state.previous, "2.0.0");
    assert_eq!(r.desired("l1", "2.0.0").await, Some(queen));
    assert_eq!(r.desired("l2", "2.0.0").await.as_deref(), Some("2.0.0"));
}

#[tokio::test]
async fn a_queen_that_just_started_does_not_halt_a_rollout_for_drones_it_could_not_hear() {
    let mut cfg = gated();
    // A drone may heartbeat as slowly as every 120s and still read fresh, so
    // after a restart the queen gives it 120s of retry wait plus 120s for the
    // next tick of its interval before its silence counts.
    cfg["drone_stale_secs"] = json!(120);
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    let r = Rig::new(cfg).await;
    // A previous queen told the canary long enough ago that the stage is past
    // its update timeout; then this queen restarted.
    let canary = RolloutState {
        target: "2.0.0".into(),
        previous: "1.0.0".into(),
        phase: Phase::Canary,
        canaries: vec!["l1".into()],
        members: vec!["l1".into()],
        wave: 0,
        started_at: r.base - 400,
        stage_started_at: r.base - 400,
        update_started_at: Default::default(),
        drain_started_at: Default::default(),
        cordoned: Vec::new(),
        canary_replacements: Default::default(),
        canary_idle_tried: Vec::new(),
        released: Default::default(),
        deferred: Default::default(),
        halted_reason: None,
    };
    r.h.queen
        .store()
        .save_rollout_state(&canary, r.base - 400)
        .await
        .unwrap();
    r.beat("l1", "2.0.0").await;
    let peers_report = |at: i64| {
        let r = &r;
        async move {
            for d in ["l2", "m1"] {
                let mut cap = support::capacity();
                if d == "m1" {
                    cap.os = "macos".into();
                }
                r.h.queen
                    .store()
                    .record_heartbeat(d, &cap, &Default::default(), true, &[], r.base + at)
                    .await
                    .unwrap();
            }
        }
    };
    let waits_for_the_canary = |st: serde_json::Value| {
        assert_eq!(
            st["rollout"]["gate"]["state"]["phase"], "canary",
            "{}",
            st["rollout"]
        );
        let waiting = st["rollout"]["gate"]["waiting"].as_str().unwrap_or("");
        assert!(
            waiting.contains("waiting for l1 to heartbeat"),
            "{}",
            st["rollout"]
        );
    };

    // Nobody has reached the new queen yet.
    r.tick(130).await;
    waits_for_the_canary(r.h.status().await);

    // A peer on a shorter interval reports while the canary is still inside
    // its restart grace: the canary's silence is not evidence yet.
    peers_report(200).await;
    r.tick(200).await;
    waits_for_the_canary(r.h.status().await);

    // Past the grace, with the rest of the fleet heard, the canary's silence
    // counts.
    peers_report(300).await;
    r.tick(300).await;
    assert_eq!(r.phase().await, "halted");
    assert!(
        r.h.status().await["rollout"]["gate"]["state"]["halted_reason"]
            .as_str()
            .unwrap()
            .contains("l1 stopped heartbeating on 2.0.0")
    );
}

#[tokio::test]
async fn an_explicit_target_still_replaces_an_active_rollout_immediately() {
    let mut cfg = gated();
    cfg["rollout"]["follow_queen"] = json!(true);
    let r = Rig::new(cfg).await;
    r.tick(0).await;
    let mut previous = r.h.queen.store().rollout_state().await.unwrap().unwrap();
    previous.target = "1.5.0".into();
    r.h.queen
        .store()
        .save_rollout_state(&previous, r.base)
        .await
        .unwrap();

    r.tick(1).await;
    let state = r.h.queen.store().rollout_state().await.unwrap().unwrap();
    assert_eq!(state.target, "2.0.0");
    assert_eq!(state.phase, Phase::Canary);
    assert_eq!(r.desired("l1", "1.0.0").await.as_deref(), Some("2.0.0"));
}

#[tokio::test]
async fn a_told_drone_still_busy_after_the_drain_timeout_is_granted_nothing_new() {
    let mut cfg = gated();
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    cfg["rollout"]["drain_timeout_secs"] = json!(120);
    let r = Rig::new(cfg).await;
    // l1 is chosen while idle, then picks up a job before it hears.
    r.tick(0).await;
    let runner = "borg-l1-busy";
    r.h.state().runners.push(json!({
        "id": 93, "name": runner, "status": "online", "busy": true, "labels": []
    }));
    let lease = |id: &str, drone: &str, state, jit: Option<&str>, at: i64| LeaseRow {
        id: id.into(),
        drone: drone.into(),
        class: Class::Light,
        scope: Scope::Pr,
        labels: vec![],
        runner_name: format!("runner-{id}"),
        runner_id: 93,
        jit_config: jit.map(borg::secret::Secret::new),
        state,
        created_at: at,
        expires_at: at + 900,
        reserve_mib: None,
        work_disk_mib: None,
        job_disk_mib: None,
    };
    let mut running = lease("busy", "l1", LeaseStatus::Running, None, r.base);
    running.runner_name = runner.into();
    r.h.queen.store().insert_lease(&running).await.unwrap();

    r.tick(0).await;
    r.tick(120).await;
    let gate = &r.h.status().await["rollout"]["gate"];
    assert!(gate["state"].get("cordoned").is_none(), "{gate}");
    r.tick(121).await;
    let gate = r.h.status().await["rollout"]["gate"].clone();
    assert_eq!(gate["state"]["cordoned"], json!(["l1"]), "{gate}");
    assert_eq!(gate["state"]["phase"], "canary");
    assert!(gate["waiting"].as_str().unwrap().contains("l1 (cordoned)"));

    // Leases already minted are held back from the cordoned drone only; its
    // running job is left alone.
    for (id, drone) in [("for-l1", "l1"), ("for-l2", "l2")] {
        let pending = lease(id, drone, LeaseStatus::Pending, Some("jit"), r.base + 121);
        r.h.queen.store().insert_lease(&pending).await.unwrap();
    }
    let l1 = r.beat("l1", "1.0.0").await;
    assert_eq!(l1["leases"], json!([]), "{l1}");
    assert!(l1["cancel_leases"].as_array().unwrap().is_empty());
    let l2 = r.beat("l2", "1.0.0").await;
    assert_eq!(l2["leases"].as_array().unwrap().len(), 1, "{l2}");
}

/// A running light PR lease `id` on `drone`, started at `at`, its runner
/// online and busy.
async fn hold_lease(r: &Rig, id: &str, drone: &str, runner_id: u64, at: i64) -> String {
    let runner = format!("borg-{drone}-{id}");
    r.h.state().runners.push(json!({
        "id": runner_id, "name": runner, "status": "online", "busy": true, "labels": []
    }));
    let lease = LeaseRow {
        runner_name: runner.clone(),
        runner_id,
        state: LeaseStatus::Running,
        created_at: at,
        expires_at: at + 900,
        ..LeaseRow::new(id, drone, Class::Light, Scope::Pr)
    };
    r.h.queen.store().insert_lease(&lease).await.unwrap();
    runner
}

fn lease_states(leases: &[LeaseRow]) -> Vec<(&str, LeaseStatus)> {
    leases.iter().map(|l| (l.id.as_str(), l.state)).collect()
}

#[tokio::test]
async fn a_canary_stuck_on_a_long_lease_is_released_and_takes_work_again() {
    // 2026-12-01: the Linux canary held a six-hour mutation-testing lease.
    // The rollout waited 80 minutes on it, cordoned, with its other slots
    // idle and a hundred light jobs queued.
    let mut cfg = gated();
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    cfg["rollout"]["drain_timeout_secs"] = json!(120);
    cfg["rollout"]["canary_stuck_secs"] = json!(300);
    let mut r = Rig::new(cfg).await;
    // l1 runs a build that a superseded rollout left it on: neither the
    // target nor the version a halt rolls back to.
    const OWN: &str = "1.5.0";
    r.beat("l1", OWN).await;
    r.tick(0).await;
    hold_lease(&r, "mutants", "l1", 94, r.base).await;
    r.tick(1).await;
    // Told the target while it holds a job, it drains: it takes no new work.
    let told = r.beat_as("l1", OWN, true).await;
    assert_eq!(told["desired_version"], "2.0.0", "{told}");
    assert_eq!(plan(Some("2.0.0"), OWN, 1), Plan::FinishJobsFirst);
    r.beat_as("l1", OWN, false).await;

    // Cordoned after the drain timeout, and still the canary at the bound.
    r.tick(301).await;
    let gate = r.h.status().await["rollout"]["gate"].clone();
    assert_eq!(gate["state"]["canaries"], json!(["l1"]), "{gate}");
    assert_eq!(gate["state"]["cordoned"], json!(["l1"]), "{gate}");
    assert!(
        r.h.metrics()
            .await
            .contains("borg_rollout_canary_replacements{reason=\"stuck\"} 0")
    );

    // Past it l2, which holds nothing, is the canary and l1 is released.
    r.tick(302).await;
    let status = r.h.status().await;
    let gate = &status["rollout"]["gate"];
    assert_eq!(gate["state"]["phase"], "canary", "{gate}");
    assert_eq!(gate["state"]["canaries"], json!(["l2"]), "{gate}");
    assert_eq!(gate["state"]["members"], json!(["l2"]), "{gate}");
    assert!(gate["state"].get("cordoned").is_none(), "{gate}");
    assert_eq!(gate["state"]["canary_replacements"], json!({"stuck": 1}));
    let log = status["rollout"]["log"].to_string();
    assert!(
        log.contains("canary l1 still holds work 300s") && log.contains("reason stuck"),
        "{log}"
    );
    let metrics = r.h.metrics().await;
    assert!(
        metrics.contains("borg_rollout_canary_replacements{reason=\"stuck\"} 1"),
        "{metrics}"
    );

    // l1 is told to keep the version it runs, not the rollback version, so
    // it stops draining; its running job was never cancelled.
    let pending = LeaseRow {
        jit_config: Some(borg::secret::Secret::new("jit")),
        created_at: r.base + 302,
        expires_at: r.base + 1200,
        ..LeaseRow::new("next", "l1", Class::Light, Scope::Pr)
    };
    r.h.queen.store().insert_lease(&pending).await.unwrap();
    assert_eq!(gate["state"]["released"], json!({"l1": OWN}), "{gate}");
    // The heartbeat that tells it so is still a draining drone's: it said it
    // takes nothing, and is granted nothing.
    let hears = r.beat_as("l1", OWN, false).await;
    assert_eq!(hears["desired_version"], OWN, "{hears}");
    assert_eq!(hears["leases"], json!([]), "{hears}");
    assert!(hears["cancel_leases"].as_array().unwrap().is_empty());
    // With that answer the drone, still holding its job, leaves drain mode
    // (told the rollback version it would not), and its next heartbeat is
    // granted the waiting lease.
    let desired = hears["desired_version"].as_str();
    assert_eq!(plan(desired, OWN, 1), Plan::Stay);
    assert_eq!(plan(Some("1.0.0"), OWN, 1), Plan::FinishJobsFirst);
    let l1 = r.beat_as("l1", OWN, true).await;
    assert_eq!(l1["desired_version"], OWN, "{l1}");
    assert_eq!(l1["leases"].as_array().unwrap().len(), 1, "{l1}");
    assert!(l1["cancel_leases"].as_array().unwrap().is_empty(), "{l1}");
    let active = r.h.queen.store().active_leases().await.unwrap();
    assert!(
        lease_states(&active).contains(&("mutants", LeaseStatus::Running)),
        "{:?}",
        lease_states(&active)
    );
    assert!(r.h.state().cancelled.is_empty());
    assert!(r.h.state().deleted.is_empty());

    // The rollout moves on with l2 while l1's job is still running.
    assert_eq!(r.desired("l2", "1.0.0").await.as_deref(), Some("2.0.0"));
    r.beat("l2", "2.0.0").await;
    r.job("l2", 310, true).await;
    r.job("l2", 311, true).await;
    r.tick(320).await;
    assert_eq!(r.phase().await, "wave");
    let active = r.h.queen.store().active_leases().await.unwrap();
    assert!(lease_states(&active).contains(&("mutants", LeaseStatus::Running)));
}

/// The workflow of run 1, as the runs listing reports it.
const WORKFLOW: u64 = 4100;

#[tokio::test]
async fn the_canary_is_the_drone_whose_job_usually_ends_soonest() {
    let mut cfg = gated();
    cfg["rollout"]["canary_oses"] = json!(["linux"]);
    let r = Rig::new(cfg).await;
    let store = r.h.queen.store();
    // What the queen has seen these jobs take: hours, and a minute.
    for (n, (job, secs)) in [("mutants", 20_000), ("lint", 60)].into_iter().enumerate() {
        for i in 0..3 {
            let done = LeaseRow {
                state: LeaseStatus::Running,
                ..LeaseRow::new(&format!("{job}-{i}"), "m1", Class::Light, Scope::Pr)
            };
            let t = JobTelemetry {
                job_name: job.into(),
                repo: "example-org/app".into(),
                run_id: 100 + (n as u64) * 10 + i,
                conclusion: Conclusion::Success,
                failure_class: FailureClass::Unknown,
                queue_wait_secs: None,
                steps: vec![],
            };
            store
                .record_telemetry(&done, &t, secs, r.base - 3600)
                .await
                .unwrap();
            // The finished lease itself, with the job the queen recorded on
            // it: a job is told from another by its workflow, not its name.
            store.insert_lease(&done).await.unwrap();
            let result = borg::store::LeaseResult {
                exit_code: 0,
                duration_secs: secs,
                peak_rss_mib: Some(500),
                peak_held_mib: None,
                peak_work_disk_mib: None,
                peak_cache_slot_disk_mib: None,
                outcome: borg::telemetry::JobOutcome::Success,
                oom_killed: false,
                oom_killed_reported: true,
            };
            store
                .finish_lease(&done.id, "m1", &result, r.base - 3600)
                .await
                .unwrap();
            store
                .set_lease_job(&done.id, "example-org/app", (Some(WORKFLOW), None), job)
                .await
                .unwrap();
        }
    }
    r.h.state().run_workflows.insert(1, WORKFLOW);
    // Both Linux drones are busy: l1 half an hour into the long job, l2 just
    // starting the short one.
    let started = OffsetDateTime::from_unix_timestamp(r.base)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    r.h.state().queued_runs.push(1);
    for (id, drone, runner_id, job, at) in [
        ("long", "l1", 95, "mutants", r.base - 1800),
        ("short", "l2", 96, "lint", r.base),
    ] {
        let runner = hold_lease(&r, id, drone, runner_id, at).await;
        r.h.state().jobs.push(json!({
            "id": runner_id, "run_id": 1, "name": job, "status": "in_progress",
            "labels": ["borg-ci-light-pr"], "created_at": started, "started_at": started,
            "runner_id": runner_id, "runner_name": runner
        }));
    }
    r.tick(0).await;
    let gate = r.h.status().await["rollout"]["gate"].clone();
    assert_eq!(gate["state"]["canaries"], json!(["l2"]), "{gate}");
    assert_eq!(r.desired("l1", "1.0.0").await.as_deref(), Some("1.0.0"));
    assert_eq!(r.desired("l2", "1.0.0").await.as_deref(), Some("2.0.0"));
    let active = store.active_leases().await.unwrap();
    assert_eq!(
        lease_states(&active),
        [
            ("long", LeaseStatus::Running),
            ("short", LeaseStatus::Running)
        ]
    );
}
