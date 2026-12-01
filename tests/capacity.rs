use crate::support;

use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;

fn add_static(h: &Harness, id: u64, label: &str, busy: bool) {
    h.state().runners.push(json!({
        "id": id, "name": format!("static-{id}"), "status": "online", "busy": busy,
        "labels": [{"name": "self-hosted"}, {"name": label}]
    }));
}

fn drone<'a>(status: &'a Value, name: &str) -> &'a Value {
    status["drones"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn status_reports_free_capacity_next_to_theoretical_capacity() {
    let h = Harness::start(json!({})).await;
    let t = h.enroll("d1").await;
    h.heartbeat(&t, &[]).await;

    // An empty fleet: free equals theoretical (28 GiB budget, 16 vCPU).
    let s = h.status().await;
    let d = drone(&s, "d1");
    assert_eq!(d["budget_mem_mib"], 28 * 1024);
    assert_eq!(d["free_mem_mib"], 28 * 1024);
    assert_eq!(d["free_slots"]["heavy"], d["theoretical_slots"]["heavy"]);
    assert_eq!(d["free_slots"]["heavy"], 1);
    assert_eq!(s["classes"]["heavy"]["free_slots"], 1);

    // One heavy lease (24 GiB, 8 vCPU) eats the budget: the theoretical heavy
    // slot is still 1, but nothing heavy is free and the memory shows it.
    h.queue_job(1, "borg-ci-heavy-pr", 5);
    h.tick().await;
    let s = h.status().await;
    let d = drone(&s, "d1");
    assert_eq!(d["theoretical_slots"]["heavy"], 1);
    assert_eq!(d["free_slots"]["heavy"], 0);
    assert_eq!(d["free_mem_mib"], 4 * 1024);
    assert_eq!(d["free_vcpu"], 8);
    assert_eq!(d["free_slots"]["light"], 1);
    assert_eq!(s["classes"]["heavy"]["slots"], 1);
    assert_eq!(s["classes"]["heavy"]["free_slots"], 0);
    assert_eq!(s["classes"]["heavy"]["leases_pending"], 1);

    let m = h.metrics().await;
    for line in [
        "borg_drone_free_mem_mib{drone=\"d1\"} 4096",
        "borg_drone_free_slots{drone=\"d1\",class=\"heavy\"} 0",
        "borg_drone_class_slots{drone=\"d1\",class=\"heavy\"} 1",
        "borg_class_free_slots{class=\"heavy\"} 0",
    ] {
        assert!(m.contains(line), "missing {line}\n{m}");
    }
}

#[tokio::test]
async fn free_slots_by_scope_leave_out_drones_whose_trust_refuses_the_scope() {
    let h = Harness::start(json!({})).await;
    let shared = h.enroll("shared").await;
    h.heartbeat(&shared, &[]).await;
    let deploy = h.enroll("dep").await;
    h.heartbeat_with(&deploy, json!({"trust": "deploy-only"}))
        .await;

    let s = h.status().await;
    let heavy = &s["classes"]["heavy"];
    assert_eq!(heavy["free_slots"], 2);
    // A shared drone never takes deploy jobs; a deploy-only one takes nothing else.
    assert_eq!(heavy["free_slots_by_scope"]["deploy"], 1);
    assert_eq!(heavy["free_slots_by_scope"]["main"], 1);
    assert_eq!(heavy["free_slots_by_scope"]["pr"], 1);
    let m = h.metrics().await;
    assert!(
        m.contains("borg_class_free_slots_usable{class=\"heavy\",scope=\"main\"} 1"),
        "{m}"
    );
}

#[tokio::test]
async fn demand_is_split_into_what_non_borg_runners_will_take_and_what_borg_must_place() {
    let h = Harness::start(json!({})).await;
    // No drones at all: every queued job is unmet.
    for i in 0..5 {
        h.queue_job(i, "borg-ci-light-pr", 10);
    }
    for id in 901..904 {
        add_static(&h, id, "borg-ci-light-pr", false);
    }
    add_static(&h, 904, "borg-ci-light-pr", true); // busy: online, not idle
    add_static(&h, 905, "borg-ci-light", false); // main label: not for these jobs
    h.tick().await;

    let s = h.status().await;
    let pr = &s["classes"]["light"]["demand_pr"];
    assert_eq!(pr["queued"], 5);
    assert_eq!(pr["static_online"], 4);
    assert_eq!(pr["static_idle"], 3);
    assert_eq!(pr["claimable_by_static_estimate"], 3);
    assert_eq!(pr["borg_placeable"], 2);
    assert_eq!(s["classes"]["light"]["demand_main"]["static_idle"], 1);
    // The allocator's own unmet still says 5; the placeable view says 2.
    assert_eq!(s["unmet"][0]["count"], 5);
    assert_eq!(s["unmet_placeable"][0]["count"], 2);
    let m = h.metrics().await;
    assert!(
        m.contains("borg_queued_borg_placeable{class=\"light\",scope=\"pr\"} 2"),
        "{m}"
    );
    assert!(m.contains("borg_queued_claimable_by_static{class=\"light\",scope=\"pr\"} 3"));
}

#[tokio::test]
async fn wake_on_lan_ignores_demand_that_non_borg_runners_will_take() {
    let cfg = json!({
        "drone_stale_secs": 1_000_000,
        "wake": {"enabled": true, "after_secs": 300, "hosts": [
            {"name": "sleeper", "mac": "aa:bb:cc:00:00:01"}]}
    });
    let base = OffsetDateTime::now_utc();
    let at = |s: i64| base + time::Duration::seconds(s);

    // Three queued jobs, three idle static runners: nothing for borg to wake for.
    let h = Harness::start(cfg.clone()).await;
    for i in 0..3 {
        h.queue_job(i, "borg-ci-light-pr", 10);
        add_static(&h, 900 + i, "borg-ci-light-pr", false);
    }
    for s in [0, 310, 700] {
        h.queen.tick(at(s)).await.unwrap();
    }
    assert!(h.wakes.0.lock().unwrap().is_empty());

    // Two static runners for three jobs: one is borg's, and it wakes the host.
    let h = Harness::start(cfg).await;
    for i in 0..3 {
        h.queue_job(i, "borg-ci-light-pr", 10);
    }
    for i in 0..2 {
        add_static(&h, 900 + i, "borg-ci-light-pr", false);
    }
    for s in [0, 310] {
        h.queen.tick(at(s)).await.unwrap();
    }
    assert_eq!(h.wakes.0.lock().unwrap().len(), 1);
}

fn events(s: &Value) -> Vec<(String, String)> {
    s["health_events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["drone"].as_str().unwrap().to_owned(),
                e["event"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

async fn status_at(h: &Harness, at: OffsetDateTime) -> Value {
    let s = borg::api::build_status(&h.queen, at.unix_timestamp())
        .await
        .unwrap();
    serde_json::to_value(s).unwrap()
}

#[tokio::test]
async fn silent_drones_are_stale_then_expired_burst_drones_first() {
    let h = Harness::start(json!({
        "drone_expiry": {"after_secs": 3600, "burst_prefixes": ["gcp-burst-"], "burst_after_secs": 600},
        "capacity_alarm": {"enabled": false}
    }))
    .await;
    let burst = h.enroll("gcp-burst-1").await;
    let onprem = h.enroll("pve-1").await;
    h.heartbeat(&burst, &[]).await;
    h.heartbeat(&onprem, &[]).await;
    let t0 = OffsetDateTime::now_utc();
    h.queen.tick(t0).await.unwrap();

    let s = status_at(&h, t0).await;
    assert_eq!(drone(&s, "gcp-burst-1")["availability"], "alive");
    assert_eq!(s["capacity"]["heavy"]["schedulable_slots"], 2);
    assert_eq!(s["stale_drones"], json!([]));

    // Silent past drone_stale_secs: stale, no schedulable capacity, health
    // untouched, and one drone_stale event each.
    let t1 = t0 + time::Duration::seconds(120);
    h.queen.tick(t1).await.unwrap();
    let s = status_at(&h, t1).await;
    let d = drone(&s, "gcp-burst-1");
    assert_eq!(d["availability"], "stale");
    assert!(d["last_seen_age_secs"].as_i64().unwrap() >= 120);
    assert!(d["expires_in_secs"].as_i64().unwrap() <= 480);
    assert_eq!(s["capacity"]["heavy"]["schedulable_slots"], 0);
    assert_eq!(s["stale_drones"], json!(["gcp-burst-1", "pve-1"]));
    // `/metrics` renders at wall time, when both drones are still fresh.
    let metrics = h.metrics().await;
    assert!(!metrics.contains("borg_drone_stale{"), "{metrics}");
    // No disk facts reported: admission is unknown, not failed.
    assert!(
        metrics.contains("borg_drone_disk_admission{drone=\"pve-1\",state=\"unknown\"} 1"),
        "{metrics}"
    );
    let ev = events(&s);
    assert!(
        ev.contains(&("gcp-burst-1".into(), "drone_stale".into())),
        "{ev:?}"
    );
    assert!(
        ev.contains(&("pve-1".into(), "drone_stale".into())),
        "{ev:?}"
    );

    // Past the burst expiry only the burst drone is removed.
    let t2 = t0 + time::Duration::seconds(700);
    h.queen.tick(t2).await.unwrap();
    let s = status_at(&h, t2).await;
    let names: Vec<&str> = s["drones"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["pve-1"]);
    assert!(events(&s).contains(&("gcp-burst-1".into(), "drone_expired".into())));
    assert!(h.heartbeat(&burst, &[]).await.status().is_client_error());

    let t3 = t0 + time::Duration::seconds(3700);
    h.queen.tick(t3).await.unwrap();
    assert_eq!(status_at(&h, t3).await["drones"], json!([]));
}

#[tokio::test]
async fn unmet_main_demand_without_capacity_raises_and_clears_the_alarm() {
    let h = Harness::start(json!({
        "capacity_alarm": {"after_secs": 60, "max_slots": 0}
    }))
    .await;
    h.queue_job(1, "borg-ci-heavy", 5);
    let t0 = OffsetDateTime::now_utc();
    h.queen.tick(t0).await.unwrap();
    let s = status_at(&h, t0).await;
    assert_eq!(s["capacity"]["heavy"]["unmet_main"], 1);
    assert_eq!(s["capacity"]["heavy"]["schedulable_slots"], 0);
    assert_eq!(s["capacity"]["heavy"]["alarm"], false);
    assert!(s["capacity"]["heavy"]["starved_since"].is_i64());

    let t1 = t0 + time::Duration::seconds(61);
    h.queen.tick(t1).await.unwrap();
    let s = status_at(&h, t1).await;
    assert_eq!(s["capacity"]["heavy"]["alarm"], true);
    assert!(events(&s).contains(&("fleet".into(), "capacity_starved".into())));
    assert!(
        h.metrics()
            .await
            .contains("borg_capacity_starved{class=\"heavy\"} 1")
    );

    // A drone that can take the job arrives: the alarm clears.
    let t = h.enroll("d1").await;
    h.heartbeat(&t, &[]).await;
    h.tick().await;
    let s = h.status().await;
    assert_eq!(s["capacity"]["heavy"]["alarm"], false);
    assert!(events(&s).contains(&("fleet".into(), "capacity_restored".into())));
}

#[tokio::test]
async fn a_drone_shedding_under_pressure_has_no_free_slot_for_the_alarm() {
    let h = Harness::start(json!({
        "capacity_alarm": {"after_secs": 60, "max_slots": 0},
        "admission": {"psi_soft_pm": 300, "psi_light_only_pm": 500, "psi_hard_pm": 600,
                      "facts_max_age_secs": 100_000}
    }))
    .await;
    let t0 = OffsetDateTime::now_utc();
    let token = h.enroll("hot").await;
    // PSI 540: light-only. The drone has room for a heavy lease it will not take.
    h.heartbeat_with(
        &token,
        json!({"env_facts": {"observed_at": t0.unix_timestamp(), "cpu_psi_some_avg10_pm": 540}}),
    )
    .await;
    h.queue_job(1, "borg-ci-heavy", 5);
    h.queue_job(2, "borg-ci-heavy", 5);
    // The queue fixture and tick must use the same clock: wall time after
    // t0 would make these jobs less than five whole seconds old at the tick.
    let created = (t0 - time::Duration::seconds(5))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    for job in &mut h.state().jobs {
        job["created_at"] = json!(created);
    }
    h.queen.tick(t0).await.unwrap();
    let s = status_at(&h, t0).await;
    assert_eq!(s["drones"][0]["admission"]["state"], "light_only");
    assert_eq!(s["capacity"]["heavy"]["schedulable_slots"], 1, "nominal");
    // The class shows the nominal free slot; by scope, no main or
    // pull-request heavy job can use it, while light work still can.
    assert_eq!(s["classes"]["heavy"]["free_slots"], 1);
    assert_eq!(s["classes"]["heavy"]["free_slots_by_scope"]["main"], 0);
    assert_eq!(s["classes"]["heavy"]["free_slots_by_scope"]["pr"], 0);
    assert!(s["classes"]["light"]["free_slots_by_scope"]["main"].as_u64() > Some(0));
    assert_eq!(s["capacity"]["heavy"]["unmet_main"], 2);
    assert_eq!(s["capacity"]["heavy"]["alarm"], false, "not for 60s yet");
    // The clock starts at the oldest queued job, not at this pass.
    let since = s["capacity"]["heavy"]["starved_since"].as_i64().unwrap();
    assert!(since <= t0.unix_timestamp() - 5, "{since}");
    assert!(h.state().mints.is_empty());

    let t1 = t0 + time::Duration::seconds(61);
    h.queen.tick(t1).await.unwrap();
    let s = status_at(&h, t1).await;
    assert_eq!(s["capacity"]["heavy"]["alarm"], true, "{}", s["capacity"]);
    assert!(events(&s).contains(&("fleet".into(), "capacity_starved".into())));
    let metrics = h.metrics().await;
    assert!(metrics.contains("borg_capacity_starved{class=\"heavy\"} 1"));
    // Nominal room is 1, but the shedding drone admits no heavy lease: the
    // alert reads the admitting room and how long the class has starved.
    assert_eq!(s["capacity"]["heavy"]["admitting_free_slots"], 0);
    assert!(
        metrics.contains("borg_capacity_admitting_free_slots{class=\"heavy\"} 0"),
        "{metrics}"
    );
    assert!(
        metrics.contains("borg_capacity_starved_seconds{class=\"heavy\"} "),
        "{metrics}"
    );
    assert!(!metrics.contains("borg_capacity_starved_seconds{class=\"light\"}"));

    // The queue drains: the alarm clears.
    h.state().jobs.clear();
    let t2 = t1 + time::Duration::seconds(10);
    h.queen.tick(t2).await.unwrap();
    let s = status_at(&h, t2).await;
    assert_eq!(s["capacity"]["heavy"]["alarm"], false);
    assert!(events(&s).contains(&("fleet".into(), "capacity_restored".into())));
}

#[tokio::test]
async fn status_free_slots_follow_the_drones_live_memory() {
    // 2026-11-27: `/status` counted free light slots on drones whose live
    // memory had no room for a 2 GiB light job. The heartbeat's readings are
    // what the allocation pass sizes the drone by, so status reads them too.
    let h = Harness::start(json!({
        "admission": {"psi_soft_pm": 300, "psi_light_only_pm": 500, "psi_hard_pm": 600,
                      "facts_max_age_secs": 100_000}
    }))
    .await;
    let t0 = OffsetDateTime::now_utc();
    let token = h.enroll("full").await;
    h.heartbeat_with(
        &token,
        json!({"env_facts": {"observed_at": t0.unix_timestamp(),
                             "cpu_psi_some_avg10_pm": 50, "mem_available_mib": 1000}}),
    )
    .await;
    h.queen.tick(t0).await.unwrap();
    let s = status_at(&h, t0).await;
    let d = drone(&s, "full");
    // The empty drone has room for light jobs by its budget, but none in the
    // memory it reports available.
    assert!(
        d["theoretical_slots"]["light"].as_u64() > Some(0),
        "28 GiB budget, empty: {d}"
    );
    assert_eq!(d["free_slots"]["light"], 0, "1000 MiB available");
    assert_eq!(s["classes"]["light"]["free_slots"], 0);

    // The same drone reporting its memory free again offers its slots.
    h.heartbeat_with(
        &token,
        json!({"env_facts": {"observed_at": t0.unix_timestamp(),
                             "cpu_psi_some_avg10_pm": 50, "mem_available_mib": 30_000}}),
    )
    .await;
    h.queen.tick(t0).await.unwrap();
    let s = status_at(&h, t0).await;
    assert!(
        drone(&s, "full")["free_slots"]["light"].as_u64() > Some(0),
        "{s}"
    );
}

/// Heartbeats from `token` reporting CPU PSI `psi`, each observed one second
/// after the last, in the past: the queen keeps a rolling mean of the
/// samples, and drops one not newer than the last.
async fn psi_beats(h: &Harness, token: &str, seq: &mut i64, base: i64, psi: u32, n: u32) {
    for _ in 0..n {
        *seq += 1;
        h.heartbeat_with(
            token,
            json!({"trust": "deploy-only",
                   "env_facts": {"observed_at": base + *seq, "cpu_psi_some_avg10_pm": psi}}),
        )
        .await;
    }
}

fn admission_cfg() -> Value {
    json!({"psi_soft_pm": 300, "psi_light_only_pm": 500, "psi_hard_pm": 600,
           "facts_max_age_secs": 100_000})
}

/// The queen pass feeds each drone's CPU-pressure admission to the deploy
/// coverage watch: a heartbeating deploy-only drone whose admission is closed
/// takes no deploy job, so it is not live, the alarm names it as fresh (not
/// stale), and the alarm clears when the pressure falls.
#[tokio::test]
async fn a_pressure_closed_deploy_drone_is_not_live_and_raises_deploy_uncovered() {
    let h = Harness::start(json!({
        "capacity_alarm": {"after_secs": 60},
        "drone_stale_secs": 1_000_000,
        "admission": admission_cfg()
    }))
    .await;
    let t0 = OffsetDateTime::now_utc();
    let base = t0.unix_timestamp() - 1_000;
    let mut seq = 0;
    let token = h.enroll("dep").await;
    psi_beats(&h, &token, &mut seq, base, 50, 1).await;
    h.queen.tick(t0).await.unwrap();
    let s = status_at(&h, t0).await;
    assert_eq!(
        s["deploy_coverage"]["live_drones"],
        json!(["dep"]),
        "{}",
        s["deploy_coverage"]
    );
    assert!(h.metrics().await.contains("borg_deploy_live_drones 1"));

    // Sustained pressure past psi_hard_pm closes admission.
    psi_beats(&h, &token, &mut seq, base, 900, 3).await;
    let t1 = t0 + time::Duration::seconds(10);
    h.queen.tick(t1).await.unwrap();
    let s = status_at(&h, t1).await;
    assert_eq!(
        drone(&s, "dep")["admission"]["state"],
        "closed",
        "{}",
        drone(&s, "dep")
    );
    assert_eq!(s["deploy_coverage"]["live_drones"], json!([]));
    assert_eq!(s["deploy_coverage"]["alarm"], false, "not for 60s yet");

    psi_beats(&h, &token, &mut seq, base, 900, 1).await;
    let t2 = t1 + time::Duration::seconds(61);
    h.queen.tick(t2).await.unwrap();
    let s = status_at(&h, t2).await;
    assert_eq!(
        s["deploy_coverage"]["alarm"], true,
        "{}",
        s["deploy_coverage"]
    );
    let reason = s["health_events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["event"] == "deploy_uncovered")
        .expect("deploy_uncovered recorded")["reason"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(reason.contains("stale deploy drones: []"), "{reason}");
    assert!(reason.ends_with("CPU pressure): [dep]"), "{reason}");
    assert!(h.metrics().await.contains("borg_deploy_uncovered 1"));

    // The pressure falls: the drone is live again and the alarm clears.
    psi_beats(&h, &token, &mut seq, base, 50, 4).await;
    let t3 = t2 + time::Duration::seconds(10);
    h.queen.tick(t3).await.unwrap();
    let s = status_at(&h, t3).await;
    assert_eq!(
        s["deploy_coverage"]["live_drones"],
        json!(["dep"]),
        "{}",
        drone(&s, "dep")
    );
    assert_eq!(s["deploy_coverage"]["alarm"], false);
    assert!(events(&s).contains(&("fleet".into(), "deploy_covered".into())));
}

/// A deploy drone holding a deploy standby still covers deploy work while
/// its admission is closed: promotion starts the standby without asking CPU
/// admission, so the drone stays live and nothing is raised.
#[tokio::test]
async fn a_pressure_closed_deploy_drone_with_a_standby_stays_live() {
    let h = Harness::start(json!({
        "capacity_alarm": {"after_secs": 60},
        "drone_stale_secs": 1_000_000,
        "standby": {"classes": ["medium"], "per_drone": 1},
        "admission": admission_cfg()
    }))
    .await;
    let t0 = OffsetDateTime::now_utc();
    let base = t0.unix_timestamp() - 1_000;
    let mut seq = 0;
    let token = h.enroll("dep").await;
    psi_beats(&h, &token, &mut seq, base, 50, 1).await;
    h.queen.tick(t0).await.unwrap();
    assert_eq!(h.state().mints.len(), 1, "one standby minted");

    psi_beats(&h, &token, &mut seq, base, 900, 3).await;
    let t1 = t0 + time::Duration::seconds(10);
    h.queen.tick(t1).await.unwrap();
    psi_beats(&h, &token, &mut seq, base, 900, 1).await;
    let t2 = t1 + time::Duration::seconds(61);
    h.queen.tick(t2).await.unwrap();
    let s = status_at(&h, t2).await;
    assert_eq!(
        drone(&s, "dep")["admission"]["state"],
        "closed",
        "{}",
        drone(&s, "dep")
    );
    assert_eq!(
        s["deploy_coverage"]["live_drones"],
        json!(["dep"]),
        "{}",
        s["deploy_coverage"]
    );
    assert_eq!(s["deploy_coverage"]["alarm"], false);
    assert!(!events(&s).contains(&("fleet".into(), "deploy_uncovered".into())));
}
