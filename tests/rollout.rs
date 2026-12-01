use crate::support;

use borg::classes::{Class, Scope};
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
        let mut cap = serde_json::to_value(support::capacity()).unwrap();
        if d.starts_with('m') {
            cap["os"] = json!("macos");
        }
        self.h
            .heartbeat_with(self.token(d), json!({"capacity": cap, "version": version}))
            .await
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
