//! Learned per-job memory reservations through the queen: a runner is minted
//! at what the queued jobs need, its lease follows the job it takes, the
//! drone is told the same number, and an OOM kill sends the retry back to
//! its class size.

use crate::support;

use borg::classes::{Class, Classes, Scope};
use borg::store::{LeaseResult, LeaseRow, LeaseStatus};
use borg::telemetry::{Conclusion, FailureClass, JobTelemetry};
use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

const REPO: &str = "example-org/app";
const DRONE: &str = "d1";
/// Six runs that peaked at 1000 MiB reserve 1000 * 1.25, rounded to 64 MiB.
const LEARNED_MIB: u64 = 1280;

fn medium_mib() -> u64 {
    Classes::default().medium.mem_mib
}

/// A queen with one drone (16 vCPU, 28 GiB budget: two medium leases by
/// class size, four by vCPU) that has run `job` six times at 1000 MiB.
async fn fleet(extra: Value, job: &str) -> (Harness, String) {
    let h = Harness::start(extra).await;
    let token = h.enroll(DRONE).await;
    h.heartbeat(&token, &[]).await;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    for i in 0..6u64 {
        let lease = LeaseRow {
            runner_id: 9000 + i,
            state: LeaseStatus::Running,
            created_at: now - 600,
            ..LeaseRow::new(&format!("past-{i}"), DRONE, Class::Medium, Scope::Main)
        };
        let store = h.queen.store();
        store.insert_lease(&lease).await.unwrap();
        let result = LeaseResult {
            exit_code: 0,
            duration_secs: 300,
            peak_rss_mib: Some(1000),
            oom_killed: false,
        };
        store
            .finish_lease(&lease.id, DRONE, &result, now - 60)
            .await
            .unwrap();
        let telemetry = JobTelemetry {
            job_name: job.to_owned(),
            repo: REPO.to_owned(),
            run_id: 100 + i,
            conclusion: Conclusion::Success,
            failure_class: FailureClass::Unknown,
            queue_wait_secs: None,
            steps: vec![],
        };
        store
            .record_telemetry(&lease, &telemetry, 300, now - 60)
            .await
            .unwrap();
    }
    (h, token)
}

fn stamp() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).unwrap()
}

/// A queued main medium job named `name`.
fn queued(id: u64, name: &str) -> Value {
    json!({"id": id, "run_id": 1, "name": name, "status": "queued",
           "labels": ["borg-ci-medium"], "created_at": stamp()})
}

/// Job `name` in progress on the runner of `lease`.
fn running(id: u64, name: &str, lease: &Value, h: &Harness) -> Value {
    let runner = lease["runner_name"].as_str().unwrap();
    let runner_id = runner_id(h, lease);
    h.set_runner(runner, "online", true);
    json!({"id": id, "run_id": 1, "name": name, "status": "in_progress",
           "labels": ["borg-ci-medium"], "created_at": stamp(), "started_at": stamp(),
           "runner_id": runner_id, "runner_name": runner})
}

/// What a runner minted at the last pass for main medium jobs reserved, if
/// under the class size.
fn main_mint(status: &Value) -> Option<u64> {
    status["job_memory"]["mint"]
        .as_array()?
        .iter()
        .find(|m| m["class"] == "medium" && m["scope"] == "main")
        .and_then(|m| m["mem_mib"].as_u64())
}

/// The GitHub id of the runner minted for `lease`.
fn runner_id(h: &Harness, lease: &Value) -> u64 {
    h.state()
        .runners
        .iter()
        .find(|r| r["name"] == lease["runner_name"])
        .and_then(|r| r["id"].as_u64())
        .unwrap()
}

/// Job `name` as GitHub lists it once it has ended on `runner`.
fn completed(id: u64, name: &str, runner: (u64, &Value)) -> Value {
    json!({"id": id, "run_id": 1, "name": name, "status": "completed",
           "conclusion": "failure", "labels": ["borg-ci-medium"], "created_at": stamp(),
           "started_at": stamp(), "completed_at": stamp(),
           "runner_id": runner.0, "runner_name": runner.1})
}

/// Report lease `id` OOM-killed, as a drone does: no job telemetry.
async fn report_kill(h: &Harness, token: &str, id: &str) {
    let killed = h
        .http
        .post(format!("{}/v1/leases/{id}/result", h.url))
        .bearer_auth(token)
        .json(
            &json!({"exit_code": 137, "duration_secs": 40, "peak_rss_mib": 1100,
                      "oom_killed": true}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(killed.status(), 204);
}

fn set_jobs(h: &Harness, jobs: Vec<Value>) {
    let mut st = h.state();
    st.queued_runs = vec![1];
    st.jobs = jobs;
}

async fn beat(h: &Harness, token: &str, active: &[&str]) -> Value {
    h.heartbeat(token, active).await.json().await.unwrap()
}

/// What the heartbeat says lease `id` reserves now: `Some(None)` is its
/// class's memory, `None` that the lease is not listed.
fn reserve_of(resp: &Value, id: &str) -> Option<Option<u64>> {
    resp["lease_reserve"]
        .as_array()?
        .iter()
        .find(|r| r["lease_id"] == id)
        .map(|r| r["mem_mib"].as_u64())
}

#[tokio::test]
async fn learned_jobs_pack_more_runners_and_each_lease_follows_its_job() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, (1..=4).map(|id| queued(id, "lint")).collect());
    h.tick().await;
    // Four runners, where class sizes fit two: each reserves what `lint`
    // is known to need.
    assert_eq!(h.state().mints.len(), 4);
    let leases = h.leases(&token, &[]).await;
    assert_eq!(leases.len(), 4);
    for lease in &leases {
        assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
        // The memory limit stays the class's: the runner may take any
        // queued medium job.
        assert_eq!(
            lease["memory"]["max_bytes"].as_u64().unwrap(),
            (medium_mib() * 3 / 2) << 20
        );
    }
    let status = h.status().await;
    assert_eq!(main_mint(&status), Some(LEARNED_MIB));
    assert_eq!(status["job_memory"]["jobs_learned"], 1);
    let job = &status["job_memory"]["jobs"][0];
    assert_eq!(
        (&job["job_name"], &job["reserve_mib"], &job["class_mem_mib"]),
        (&json!("lint"), &json!(LEARNED_MIB), &json!(medium_mib()))
    );

    // One runner takes a job nothing is known about, another takes `lint`;
    // two `lint` jobs still wait for the other two runners.
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    let jobs = vec![
        running(11, "mystery", &leases[0], &h),
        running(12, "lint", &leases[1], &h),
        queued(3, "lint"),
        queued(4, "lint"),
    ];
    set_jobs(&h, jobs);
    h.tick().await;
    assert_eq!(
        h.state().mints.len(),
        4,
        "the pending runners cover the queue"
    );
    let resp = beat(&h, &token, &ids).await;
    // The unknown job holds its class size again; the others what they know.
    assert_eq!(reserve_of(&resp, ids[0]), Some(None));
    for id in &ids[1..] {
        assert_eq!(reserve_of(&resp, id), Some(Some(LEARNED_MIB)));
    }
    let active = &h.status().await["job_memory"]["active"][0];
    assert_eq!(
        (
            &active["leases"],
            &active["learned_leases"],
            &active["class_mib"]
        ),
        (&json!(4), &json!(1), &json!(4 * medium_mib()))
    );
    assert_eq!(active["learned_mib"], medium_mib() + 3 * LEARNED_MIB);
    let metrics = h.metrics().await;
    assert!(metrics.contains("borg_job_memory_applied 1"), "{metrics}");
    assert!(
        metrics.contains(&format!(
            "borg_job_memory_active_reserved_mib{{class=\"medium\",sizing=\"learned\"}} {}",
            medium_mib() + 3 * LEARNED_MIB
        )),
        "{metrics}"
    );
}

#[tokio::test]
async fn a_queued_job_nothing_is_known_about_keeps_the_class_size() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(
        &h,
        vec![queued(1, "lint"), queued(2, "lint"), queued(3, "brand-new")],
    );
    h.tick().await;
    // Any of the runners may take `brand-new`: two fit, at the class size.
    assert_eq!(h.state().mints.len(), 2);
    for lease in h.leases(&token, &[]).await {
        assert!(lease.get("reserve_mem_mib").is_none(), "{lease}");
    }
}

#[tokio::test]
async fn the_kill_switch_restores_class_sized_reservations() {
    let (h, token) = fleet(json!({"job_memory": {"enabled": false}}), "lint").await;
    set_jobs(&h, (1..=4).map(|id| queued(id, "lint")).collect());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 2);
    let leases = h.leases(&token, &[]).await;
    assert_eq!(leases.len(), 2);
    for lease in &leases {
        assert!(lease.get("reserve_mem_mib").is_none(), "{lease}");
    }
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    // The drone is told each lease holds its class size.
    let resp = beat(&h, &token, &ids).await;
    for id in &ids {
        assert_eq!(reserve_of(&resp, id), Some(None));
    }
    let status = h.status().await;
    assert_eq!(status["job_memory"]["enabled"], false);
    assert_eq!(status["job_memory"]["jobs_learned"], 0);
    assert_eq!(status["classes"]["medium"]["free_slots"], 0);
    assert!(h.metrics().await.contains("borg_job_memory_applied 0"));
}

#[tokio::test]
async fn dry_run_reports_what_would_be_reserved_and_reserves_class_sizes() {
    let (h, token) = fleet(json!({"job_memory": {"dry_run": true}}), "lint").await;
    set_jobs(&h, (1..=4).map(|id| queued(id, "lint")).collect());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 2);
    let leases = h.leases(&token, &[]).await;
    for lease in &leases {
        assert!(lease.get("reserve_mem_mib").is_none(), "{lease}");
    }
    let jobs = vec![
        running(11, "lint", &leases[0], &h),
        queued(2, "lint"),
        queued(3, "lint"),
        queued(4, "lint"),
    ];
    set_jobs(&h, jobs);
    h.tick().await;
    let status = h.status().await;
    let m = &status["job_memory"];
    assert_eq!((&m["enabled"], &m["dry_run"]), (&json!(true), &json!(true)));
    assert_eq!(main_mint(&status), Some(LEARNED_MIB));
    // Both leases would reserve the learned size; they hold class sizes.
    assert_eq!(m["active"][0]["class_mib"], 2 * medium_mib());
    assert_eq!(m["active"][0]["learned_mib"], 2 * LEARNED_MIB);
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    let resp = beat(&h, &token, &ids).await;
    for id in &ids {
        assert_eq!(reserve_of(&resp, id), Some(None));
    }
    for lease in h.queen.store().active_leases().await.unwrap() {
        assert_eq!(lease.reserve_mib, None);
    }
}

#[tokio::test]
async fn an_oom_killed_job_is_retried_at_its_class_size() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    let id = lease["lease_id"].as_str().unwrap();
    // The job is killed for memory on its learned reservation.
    let killed = h
        .http
        .post(format!("{}/v1/leases/{id}/result", h.url))
        .bearer_auth(&token)
        .json(&json!({
            "exit_code": 137, "duration_secs": 40, "peak_rss_mib": 1100, "oom_killed": true,
            "telemetry": {"job_name": "lint", "repo": REPO, "run_id": 1,
                          "conclusion": "failure"},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(killed.status(), 204);
    h.state().runners.clear();

    // Its retry is queued: the runner minted for it holds the class size,
    // at once, and the profile records the kill.
    set_jobs(&h, vec![queued(2, "lint")]);
    h.tick().await;
    let retry = h.leases(&token, &[]).await.remove(0);
    assert_ne!(retry["lease_id"], lease["lease_id"]);
    assert!(retry.get("reserve_mem_mib").is_none(), "{retry}");
    let status = h.status().await;
    assert_eq!(main_mint(&status), None);
    let job = &status["job_memory"]["jobs"][0];
    assert_eq!(
        (&job["oom_kills"], &job["reserve_mib"]),
        (&json!(1), &json!(medium_mib()))
    );
    // Once it runs `lint` again it still holds the class size.
    set_jobs(&h, vec![running(12, "lint", &retry, &h)]);
    h.tick().await;
    let retry_id = retry["lease_id"].as_str().unwrap();
    assert_eq!(
        reserve_of(&beat(&h, &token, &[retry_id]).await, retry_id),
        Some(None)
    );
    assert!(
        h.metrics()
            .await
            .contains("borg_job_memory_recent_oom_kills{class=\"medium\"} 1")
    );
}

/// A lease sized while learned sizes were on outlives a queen restarted with
/// them off: the grant and the heartbeat ignore the stored size at once, so a
/// drone's ledger goes back to its class table, and the next pass clears it.
#[tokio::test]
async fn the_kill_switch_resets_a_lease_that_was_already_sized() {
    for extra in [
        json!({"job_memory": {"enabled": false}}),
        json!({"job_memory": {"dry_run": true}}),
    ] {
        let (h, token) = fleet(extra, "lint").await;
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let sized = |id: &str, jit: Option<&str>| LeaseRow {
            runner_id: 1,
            jit_config: jit.map(|j| borg::secret::Secret::new(j.to_owned())),
            created_at: now,
            expires_at: now + 600,
            reserve_mib: Some(LEARNED_MIB),
            ..LeaseRow::new(id, DRONE, Class::Medium, Scope::Main)
        };
        let store = h.queen.store();
        store.insert_lease(&sized("held", None)).await.unwrap();
        store
            .insert_lease(&sized("new", Some("jit")))
            .await
            .unwrap();
        let resp = beat(&h, &token, &["held"]).await;
        assert_eq!(reserve_of(&resp, "held"), Some(None));
        let grant = &resp["leases"][0];
        assert_eq!(grant["lease_id"], "new");
        assert!(grant.get("reserve_mem_mib").is_none(), "{grant}");
        h.tick().await;
        for id in ["held", "new"] {
            let row = store.lease(id).await.unwrap().unwrap();
            assert_eq!(row.reserve_mib, None, "{id}");
        }
    }
}

/// A job that starts and is OOM-killed between two passes: the drone's
/// result names no job and the queen never saw the job in progress. The next
/// pass lists the ended job on the lease's runner beside its queued retry,
/// and sizes the retry by the kill.
#[tokio::test]
async fn a_job_killed_between_two_passes_still_sizes_its_retry() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    let runner = (runner_id(&h, &lease), &lease["runner_name"]);
    report_kill(&h, &token, lease["lease_id"].as_str().unwrap()).await;
    h.state().runners.clear();

    set_jobs(&h, vec![completed(1, "lint", runner), queued(2, "lint")]);
    h.tick().await;
    let retry = h.leases(&token, &[]).await.remove(0);
    assert_ne!(retry["lease_id"], lease["lease_id"]);
    assert!(retry.get("reserve_mem_mib").is_none(), "{retry}");
    let job = &h.status().await["job_memory"]["jobs"][0];
    assert_eq!(
        (&job["job_name"], &job["oom_kills"], &job["reserve_mib"]),
        (&json!("lint"), &json!(1), &json!(medium_mib()))
    );
}

/// The runner deregisters when its job is killed, and a pass ends the lease
/// before its drone has reported. The report that follows is still the
/// lease's result: the kill sizes the retry.
#[tokio::test]
async fn a_kill_reported_after_the_queen_ended_the_lease_still_sizes_its_retry() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    let id = lease["lease_id"].as_str().unwrap();
    // The job runs, then its runner is gone: the next pass ends the lease.
    set_jobs(&h, vec![running(11, "lint", &lease, &h)]);
    h.heartbeat(&token, &[id]).await;
    h.tick().await;
    h.state().runners.clear();
    set_jobs(&h, vec![]);
    h.tick().await;
    let ended = h.queen.store().lease(id).await.unwrap().unwrap();
    assert_eq!(ended.state, LeaseStatus::Done);

    report_kill(&h, &token, id).await;
    set_jobs(&h, vec![queued(2, "lint")]);
    h.tick().await;
    let retry = h.leases(&token, &[]).await.remove(0);
    assert_ne!(retry["lease_id"], lease["lease_id"]);
    assert!(retry.get("reserve_mem_mib").is_none(), "{retry}");
    assert_eq!(h.status().await["job_memory"]["jobs"][0]["oom_kills"], 1);
}
