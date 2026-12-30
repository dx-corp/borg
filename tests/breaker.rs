//! The burst enrollment circuit breaker: two consecutive burst VMs that
//! never enroll stop all creates until a probe VM enrolls (one per
//! `breaker_retry_secs`) or an operator resets the breaker through the
//! audited control API; an enrollment in between resets the count.

use crate::support;

use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;

const TOKEN: &str = "borg_control_token_for_breaker_tests_0123456789";
const GRACE: i64 = 1500;
/// `burst.breaker_retry_secs` default: the breaker below trips at t=3600, so
/// its first probe is due at t=7200.
const RETRY: i64 = 3600;

fn config(token_path: &std::path::Path) -> Value {
    json!({
        "drone_expiry": {"burst_prefixes": ["gcp-burst-"]},
        "capacity_alarm": {"enabled": false},
        // Heartbeats happen at wall-clock time while ticks use a fixed clock.
        "drone_stale_secs": 1_000_000,
        "control": {"token_path": token_path},
        "burst": {
            "enabled": true, "dry_run": false, "max_drones": 3,
            "allowance": {"approved_by": "founder", "approval": "test", "expires_at": "2099-01-01T00:00:00Z"},
            "budget": {"drone_hours_per_day": 100, "drone_hours_per_month": 500},
            "scale_up": {"classes": ["heavy"], "weights": {"main": 3, "pr": 1},
                         "min_weighted_unmet": 6, "sustained_secs": 600},
            "scale_down": {"idle_secs": 900, "provision_grace_secs": GRACE},
            "gce": {"project": "p", "network": "borg-burst", "subnet": "borg-burst-usc1",
                    "zones": ["us-central1-b", "us-central1-a"], "machine_type": "c2d-highcpu-56"}
        }
    })
}

fn token_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.path().join("control.token");
    std::fs::write(&p, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    p
}

fn clock() -> impl Fn(i64) -> OffsetDateTime {
    let t0 = OffsetDateTime::now_utc().replace_time(time::Time::from_hms(12, 0, 0).unwrap());
    move |s| t0 + time::Duration::seconds(s)
}

async fn status_at(h: &Harness, at: OffsetDateTime) -> Value {
    serde_json::to_value(
        borg::api::build_status(&h.queen, at.unix_timestamp())
            .await
            .unwrap(),
    )
    .unwrap()
}

/// VMs the fake Compute Engine was asked to create so far.
fn creates(h: &Harness) -> usize {
    let st = h.state();
    st.gce_instances.len() + st.gce_deleted.len()
}

/// The enrollment token in the newest live VM's metadata.
fn newest_token(h: &Harness) -> String {
    let st = h.state();
    let inst = st.gce_instances.last().unwrap();
    inst["body"]["metadata"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["key"] == "borg-enroll-token")
        .and_then(|i| i["value"].as_str())
        .unwrap()
        .to_owned()
}

/// The second on the test clock at which the newest VM's grace period ends.
///
/// The queen stamps a VM when its create request is sent: the tick's `now`
/// plus the time the tick had taken by then. On a busy host that is a second
/// or more after `now`, and a pass exactly `GRACE` after that `now` finds
/// the VM still within its grace: it deletes nothing and counts no failure.
async fn grace_ends(h: &Harness, at: &impl Fn(i64) -> OffsetDateTime) -> i64 {
    let s = status_at(h, at(0)).await;
    let requested = s["burst"]["vms"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|vm| vm["created_at"].as_i64())
        .max()
        .expect("a burst VM was requested");
    requested - at(0).unix_timestamp() + GRACE
}

/// Start with sustained demand and run until the first VM is created (t=600).
async fn first_create(h: &Harness, at: &impl Fn(i64) -> OffsetDateTime) {
    h.queue_job(1, "borg-ci-heavy", 5);
    h.queue_job(2, "borg-ci-heavy", 5);
    h.queen.tick(at(0)).await.unwrap();
    h.queen.tick(at(600)).await.unwrap();
    assert_eq!(creates(h), 1);
}

async fn reset(h: &Harness, body: Value) -> reqwest::Response {
    h.http
        .post(format!("{}/v1/control/burst/reset-breaker", h.url))
        .bearer_auth(TOKEN)
        .json(&body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn two_vms_that_never_enroll_trip_the_breaker_and_it_holds_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&token_file(&dir));
    let db = dir.path().join("queen.db");
    let h = Harness::start_file(cfg.clone(), &db).await;
    let at = clock();
    first_create(&h, &at).await;

    // VM 1 never heartbeats: deleted at the grace period, one failure; demand
    // still holds, so the same pass creates VM 2.
    let first = grace_ends(&h, &at).await;
    h.queen.tick(at(first)).await.unwrap();
    let s = status_at(&h, at(first)).await;
    assert_eq!(s["burst_breaker"]["failures"], 1, "{}", s["burst_breaker"]);
    assert_eq!(s["burst_breaker"]["tripped"], false);
    assert_eq!(creates(&h), 2);

    // VM 2 never heartbeats either: two in a row trips the breaker.
    let tripped = grace_ends(&h, &at).await;
    h.queen.tick(at(tripped)).await.unwrap();
    let s = status_at(&h, at(tripped)).await;
    let b = &s["burst_breaker"];
    assert_eq!(b["tripped"], true, "{b}");
    assert_eq!(b["failures"], 2);
    assert_eq!(b["pools"]["default"]["failures"], 2);
    assert_eq!(b["threshold"], 2);
    assert_eq!(b["tripped_at"], at(tripped).unix_timestamp());
    assert!(
        b["reason"]
            .as_str()
            .unwrap()
            .contains("2 consecutive burst VMs never enrolled"),
        "{b}"
    );
    assert_eq!(creates(&h), 2, "the tripping pass creates nothing");
    assert!(
        s["health_events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event"] == "burst_breaker_tripped"),
        "{}",
        s["health_events"]
    );
    let m = h.metrics().await;
    assert!(m.contains("borg_burst_breaker_tripped 1"), "{m}");
    assert!(m.contains("borg_burst_breaker_failures 2"), "{m}");

    assert_eq!(b["next_probe_at"], at(tripped + RETRY).unix_timestamp());

    // Held until the probe is due: demand persists and nothing is created.
    for t in [4000, 5000, 7000] {
        h.queen.tick(at(t)).await.unwrap();
    }
    let s = status_at(&h, at(7000)).await;
    assert_eq!(s["burst"]["outcome"], "breaker_tripped", "{}", s["burst"]);
    assert_eq!(creates(&h), 2);
    drop(h);

    // A restart keeps it tripped.
    let again = Harness::start_file(cfg, &db).await;
    again.queue_job(1, "borg-ci-heavy", 5);
    again.queue_job(2, "borg-ci-heavy", 5);
    again.queen.tick(at(7100)).await.unwrap();
    let s = status_at(&again, at(7100)).await;
    assert_eq!(s["burst_breaker"]["tripped"], true);
    assert_eq!(s["burst_breaker"]["pools"]["default"]["tripped"], true);
    assert_eq!(s["burst"]["outcome"], "breaker_tripped");
    assert!(again.state().gce_instances.is_empty());
}

#[tokio::test]
async fn an_operator_reset_is_audited_and_burst_creates_again() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::start(config(&token_file(&dir))).await;
    let at = clock();
    first_create(&h, &at).await;
    let first = grace_ends(&h, &at).await;
    h.queen.tick(at(first)).await.unwrap();
    let tripped = grace_ends(&h, &at).await;
    h.queen.tick(at(tripped)).await.unwrap();
    assert_eq!(
        status_at(&h, at(tripped)).await["burst_breaker"]["tripped"],
        true
    );

    // Unauthenticated and reasonless resets are refused and change nothing.
    let r = h
        .http
        .post(format!("{}/v1/control/burst/reset-breaker", h.url))
        .json(&json!({"actor": "ops", "reason": "fixed it"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = reset(&h, json!({"actor": "ops", "reason": ""})).await;
    assert_eq!(r.status(), 400);
    assert_eq!(
        status_at(&h, at(3700)).await["burst_breaker"]["tripped"],
        true
    );

    let r = reset(
        &h,
        json!({"actor": "ops@example", "reason": "queen rebuilt on glibc 2.35"}),
    )
    .await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["burst_breaker"]["tripped"], false, "{v}");
    assert_eq!(v["burst_breaker"]["failures"], 0);
    let row = &v["recent_audit"][0];
    assert_eq!(row["key"], "burst.breaker");
    assert_eq!(row["actor"], "ops@example");
    assert_eq!(row["reason"], "queen rebuilt on glibc 2.35");
    assert_eq!(row["old_value"]["tripped"], true);
    assert_eq!(row["old_value"]["failures"], 2);
    assert_eq!(row["new_value"]["tripped"], false);

    // Demand still holds: the next pass creates a VM again.
    h.queen.tick(at(4000)).await.unwrap();
    let s = status_at(&h, at(4000)).await;
    assert_eq!(s["burst"]["outcome"], "create", "{}", s["burst"]);
    assert_eq!(creates(&h), 3);
    assert!(h.metrics().await.contains("borg_burst_breaker_tripped 0"));
}

#[tokio::test]
async fn an_enrollment_between_failures_resets_the_count() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::start(config(&token_file(&dir))).await;
    let at = clock();
    first_create(&h, &at).await;

    // VM 1 never enrolls: one failure, and VM 2 is created.
    let first = grace_ends(&h, &at).await;
    h.queen.tick(at(first)).await.unwrap();
    assert_eq!(
        status_at(&h, at(first)).await["burst_breaker"]["failures"],
        1
    );
    assert_eq!(creates(&h), 2);

    // VM 2 enrolls: its first heartbeat (the queen scrubs it) is a success.
    // It takes some of the heavy jobs, so queue enough that demand holds.
    for id in 3..=10 {
        h.queue_job(id, "borg-ci-heavy", 5);
    }
    let token = newest_token(&h);
    assert!(h.heartbeat(&token, &[]).await.status().is_success());
    h.queen.tick(at(first + 60)).await.unwrap();
    let s = status_at(&h, at(first + 60)).await;
    assert_eq!(s["burst_breaker"]["failures"], 0, "{}", s["burst_breaker"]);
    assert_eq!(s["burst_breaker"]["tripped"], false);

    // The next sustained window creates VM 3, which never enrolls: one
    // failure since the success, so the breaker stays closed.
    h.queen.tick(at(first + 700)).await.unwrap();
    assert_eq!(
        creates(&h),
        3,
        "{}",
        status_at(&h, at(first + 700)).await["burst"]
    );
    let third = grace_ends(&h, &at).await;
    h.queen.tick(at(third)).await.unwrap();
    let s = status_at(&h, at(third)).await;
    assert_eq!(s["burst_breaker"]["failures"], 1, "{}", s["burst_breaker"]);
    assert_eq!(s["burst_breaker"]["tripped"], false);
}

async fn explain_heavy(h: &Harness) -> Value {
    h.http
        .get(format!("{}/explain?key=borg-ci-heavy", h.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_tripped_breaker_probes_one_vm_per_retry_and_an_enrollment_closes_it() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::start(config(&token_file(&dir))).await;
    let at = clock();
    first_create(&h, &at).await;
    let first = grace_ends(&h, &at).await;
    h.queen.tick(at(first)).await.unwrap();
    let tripped = grace_ends(&h, &at).await;
    h.queen.tick(at(tripped)).await.unwrap();
    assert_eq!(creates(&h), 2);

    // Tripped, /explain for the starved label says so and when it probes.
    let e = explain_heavy(&h).await;
    let line = e["burst_breaker"].as_str().unwrap_or_default();
    assert!(line.contains("TRIPPED"), "{e}");
    assert!(line.contains("probe"), "{e}");

    // The probe is due: exactly one VM, then nothing while it provisions.
    h.queen.tick(at(tripped + RETRY)).await.unwrap();
    assert_eq!(
        creates(&h),
        3,
        "{}",
        status_at(&h, at(tripped + RETRY)).await["burst"]
    );
    h.queen.tick(at(tripped + RETRY + 60)).await.unwrap();
    let s = status_at(&h, at(tripped + RETRY + 60)).await;
    assert_eq!(s["burst"]["outcome"], "breaker_probing", "{}", s["burst"]);
    assert_eq!(creates(&h), 3);

    // The probe never enrolls: the wait restarts and the event fires again.
    let failed = grace_ends(&h, &at).await;
    h.queen.tick(at(failed)).await.unwrap();
    let s = status_at(&h, at(failed)).await;
    assert_eq!(s["burst_breaker"]["tripped"], true);
    assert_eq!(
        s["burst_breaker"]["tripped_at"],
        at(failed).unix_timestamp()
    );
    assert_eq!(
        s["health_events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["event"] == "burst_breaker_tripped")
            .count(),
        2,
        "{}",
        s["health_events"]
    );
    h.queen.tick(at(failed + 600)).await.unwrap();
    assert_eq!(creates(&h), 3);

    // The next probe enrolls: its first heartbeat closes the breaker.
    for id in 3..=10 {
        h.queue_job(id, "borg-ci-heavy", 5);
    }
    h.queen.tick(at(failed + RETRY)).await.unwrap();
    assert_eq!(creates(&h), 4);
    let token = newest_token(&h);
    assert!(h.heartbeat(&token, &[]).await.status().is_success());
    h.queen.tick(at(failed + RETRY + 60)).await.unwrap();
    let s = status_at(&h, at(failed + RETRY + 60)).await;
    assert_eq!(
        s["burst_breaker"]["tripped"], false,
        "{}",
        s["burst_breaker"]
    );
    assert_eq!(s["burst_breaker"]["failures"], 0);
    assert!(explain_heavy(&h).await.get("burst_breaker").is_none());
}

#[tokio::test]
async fn a_vm_requested_seconds_into_a_slow_pass_is_counted_when_its_own_grace_ends() {
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::start(config(&token_file(&dir))).await;
    let at = clock();
    // The tailnet takes over a second to mint the join key, so the create
    // request leaves a second or more after the pass began, and the VM is
    // stamped then.
    h.state().ts_mint_delay_ms = 1100;
    first_create(&h, &at).await;
    h.state().ts_mint_delay_ms = 0;
    let first = grace_ends(&h, &at).await;
    assert!(first > 600 + GRACE, "requested at {}", first - GRACE);

    // A pass `GRACE` after the creating pass began is within the VM's grace:
    // it is neither deleted nor counted, and nothing replaces it.
    h.queen.tick(at(600 + GRACE)).await.unwrap();
    let s = status_at(&h, at(600 + GRACE)).await;
    assert_eq!(s["burst_breaker"]["failures"], 0, "{}", s["burst_breaker"]);
    assert_eq!(creates(&h), 1);

    // The pass at the end of its grace deletes it and counts the failure.
    h.queen.tick(at(first)).await.unwrap();
    let s = status_at(&h, at(first)).await;
    assert_eq!(s["burst_breaker"]["failures"], 1, "{}", s["burst_breaker"]);
    assert_eq!(creates(&h), 2);
}
