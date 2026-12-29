//! Learned per-job memory reservations through the queen: a runner is minted
//! at what the queued jobs need, its lease follows the job it takes, the
//! drone is told the same number, and an OOM kill sends the retry back to
//! its class size.

use crate::support;

use borg::classes::{Class, Classes, Scope};
use borg::store::{LeaseResult, LeaseRow, LeaseStatus};
use borg::telemetry::{Conclusion, FailureClass, JobOutcome, JobTelemetry};
use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

const REPO: &str = "example-org/app";
const DRONE: &str = "d1";
/// The id of the workflow the jobs of these tests belong to unless one says
/// otherwise: the workflow of run 1, as the runs listing reports it.
const WORKFLOW: u64 = 4100;
/// Six runs that peaked at 1000 MiB reserve 1000 * 1.25, rounded to 64 MiB.
const LEARNED_MIB: u64 = 1280;

fn medium_mib() -> u64 {
    Classes::default().medium.mem_mib
}

/// A queen with one drone (16 vCPU, 28 GiB budget: two medium leases by
/// class size, four by vCPU) that has run `job` of workflow [`WORKFLOW`]
/// six times at 1000 MiB.
async fn fleet(extra: Value, job: &str) -> (Harness, String) {
    let h = Harness::start(extra).await;
    let token = h.enroll(DRONE).await;
    h.heartbeat(&token, &[]).await;
    ran(&h, Some(WORKFLOW), job, 6).await;
    (h, token)
}

/// Record `n` finished medium leases that ran `job` at 1000 MiB. With a
/// `workflow` the lease names its job as the queen records it now; without
/// one it is a lease from before workflows were recorded, known only by the
/// job name in its telemetry.
async fn ran(h: &Harness, workflow: Option<u64>, job: &str, n: u64) {
    ran_at(h, workflow, job, n, 1000).await;
}

/// [`ran`], peaking at `peak_mib`.
async fn ran_at(h: &Harness, workflow: Option<u64>, job: &str, n: u64, peak_mib: u64) {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let store = h.queen.store();
    for i in 0..n {
        let id = format!("past-{}-{job}-{i}", workflow.unwrap_or(0));
        let lease = LeaseRow {
            runner_id: 9000 + i,
            state: LeaseStatus::Running,
            created_at: now - 600,
            ..LeaseRow::new(&id, DRONE, Class::Medium, Scope::Main)
        };
        store.insert_lease(&lease).await.unwrap();
        let result = LeaseResult {
            exit_code: 0,
            duration_secs: 300,
            peak_rss_mib: Some(peak_mib),
            peak_held_mib: None,
            peak_work_disk_mib: None,
            peak_cache_slot_disk_mib: None,
            outcome: JobOutcome::Success,
            oom_killed: false,
            oom_killed_reported: true,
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
        store
            .set_lease_job(&lease.id, REPO, (workflow, Some("CI")), job)
            .await
            .unwrap();
    }
}

fn stamp() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).unwrap()
}

/// A queued main medium job named `name` of [`WORKFLOW`].
fn queued(id: u64, name: &str) -> Value {
    json!({"id": id, "run_id": 1, "name": name, "workflow_name": "CI", "status": "queued",
           "labels": ["borg-ci-medium"], "created_at": stamp()})
}

/// Job `name` in progress on the runner of `lease`.
fn running(id: u64, name: &str, lease: &Value, h: &Harness) -> Value {
    let runner = lease["runner_name"].as_str().unwrap();
    let runner_id = runner_id(h, lease);
    h.set_runner(runner, "online", true);
    json!({"id": id, "run_id": 1, "name": name, "workflow_name": "CI", "status": "in_progress",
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
    json!({"id": id, "run_id": 1, "name": name, "workflow_name": "CI", "status": "completed",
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

/// Run 1, of [`WORKFLOW`], is active with `jobs`.
fn set_jobs(h: &Harness, jobs: Vec<Value>) {
    set_run(h, 1, Some(WORKFLOW), jobs);
}

/// Run `run` of `workflow` (none: the runs listing does not say) is the one
/// active run, with `jobs`.
fn set_run(h: &Harness, run: u64, workflow: Option<u64>, mut jobs: Vec<Value>) {
    for job in &mut jobs {
        job["run_id"] = json!(run);
    }
    let mut st = h.state();
    st.jobs_by_run = true;
    st.queued_runs = vec![run];
    st.run_workflows.remove(&run);
    if let Some(workflow) = workflow {
        st.run_workflows.insert(run, workflow);
    }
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
async fn a_run_the_listings_drop_keeps_its_workflow_and_its_learned_memory() {
    // 2026-12-27: 275 of 562 job sizings in 14 minutes had no workflow. Their
    // runs were remembered, not listed, so merge-gate jobs that peak near
    // 6 GiB each held the heavy class's 20 GiB.
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    // GitHub's listings leave the run out from now on; two more jobs queue.
    for last in 2..=3 {
        set_jobs(&h, (1..=last).map(|id| queued(id, "lint")).collect());
        h.state().queued_runs.clear();
        h.tick().await;
    }
    let leases = h.leases(&token, &[]).await;
    assert_eq!(leases.len(), 3);
    for lease in &leases {
        assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    }
}

#[tokio::test]
async fn pr_only_pending_lease_does_not_grow_to_cover_main_when_pr_leaves() {
    let h = Harness::start(json!({"classes": {
        "medium": {"mem_mib": 8192, "vcpu": 2, "docker": true}
    }}))
    .await;
    let token = h.enroll(DRONE).await;
    h.heartbeat(&token, &[]).await;
    ran_at(&h, Some(WORKFLOW), "pr", 6, 6800).await;
    ran_at(&h, Some(WORKFLOW), "main", 6, 8000).await;
    ran_at(&h, Some(WORKFLOW), "larger", 6, 9600).await;
    let store = h.queen.store();
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let classes = Classes::default();
    for (id, trust) in [
        ("pr", borg::classes::Trust::PrOnly),
        ("shared", borg::classes::Trust::Shared),
    ] {
        let row = LeaseRow {
            runner_id: if id == "pr" { 1 } else { 2 },
            labels: classes.runner_labels_for(Class::Medium, Scope::Pr, trust),
            created_at: now,
            expires_at: now + 600,
            reserve_mib: Some(8512),
            work_disk_mib: None,
            job_disk_mib: None,
            ..LeaseRow::new(id, DRONE, Class::Medium, Scope::Pr)
        };
        store.insert_lease(&row).await.unwrap();
    }
    let mut pr = queued(1, "pr");
    pr["labels"] = json!([classes.job_label(Class::Medium, Scope::Pr)]);
    set_jobs(&h, vec![pr.clone(), queued(2, "main")]);
    h.tick().await;
    assert_eq!(
        store.lease("pr").await.unwrap().unwrap().reserve_mib,
        Some(8512)
    );
    set_jobs(&h, vec![pr, queued(3, "larger")]);
    h.tick().await;
    assert_eq!(
        store.lease("pr").await.unwrap().unwrap().reserve_mib,
        Some(8512)
    );
    assert_eq!(
        store.lease("shared").await.unwrap().unwrap().reserve_mib,
        Some(9984)
    );
    set_jobs(&h, vec![queued(2, "main")]);
    h.tick().await;
    assert_eq!(main_mint(&h.status().await), Some(10_048));
    assert_eq!(store.lease("pr").await.unwrap().unwrap().reserve_mib, None);
    assert_eq!(
        store.lease("shared").await.unwrap().unwrap().reserve_mib,
        Some(10_048)
    );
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
    // Any of the runners may take `brand-new`, which counts at the class
    // size: two fit, each sized for a `lint` job but never further under
    // the class size than a drone holds back for its system.
    assert_eq!(h.state().mints.len(), 2);
    let floor = medium_mib() - borg::jobmem::MISPAIR_SLACK_MIB;
    for lease in h.leases(&token, &[]).await {
        let reserve = lease["reserve_mem_mib"].as_u64().unwrap_or(medium_mib());
        assert!(reserve >= floor, "{lease}");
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

/// A learned job runs, its lease ends with `result` (a kill), and its retry
/// is queued: the runner minted for the retry holds the class size at once,
/// the profile records the kill, and the retry keeps the class size once it
/// runs the job again.
async fn killed_then_retried(result: Value) {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    let id = lease["lease_id"].as_str().unwrap();
    set_jobs(&h, vec![running(11, "lint", &lease, &h)]);
    h.heartbeat(&token, &[id]).await;
    h.tick().await;
    let killed = h
        .http
        .post(format!("{}/v1/leases/{id}/result", h.url))
        .bearer_auth(&token)
        .json(&result)
        .send()
        .await
        .unwrap();
    assert_eq!(killed.status(), 204);
    h.state().runners.clear();

    set_jobs(&h, vec![queued(2, "lint")]);
    h.tick().await;
    let retry = h.leases(&token, &[]).await.remove(0);
    assert_ne!(retry["lease_id"], lease["lease_id"]);
    assert!(retry.get("reserve_mem_mib").is_none(), "{retry}");
    let status = h.status().await;
    assert_eq!(main_mint(&status), None);
    let job = &status["job_memory"]["jobs"][0];
    assert_eq!(
        (
            &job["workflow_id"],
            &job["workflow"],
            &job["oom_kills"],
            &job["reserve_mib"]
        ),
        (
            &json!(WORKFLOW),
            &json!("CI"),
            &json!(1),
            &json!(medium_mib())
        )
    );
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

#[tokio::test]
async fn an_oom_killed_job_is_retried_at_its_class_size() {
    killed_then_retried(json!({
        "exit_code": 137, "duration_secs": 40, "peak_rss_mib": 1100, "oom_killed": true,
    }))
    .await;
}

/// The lease has no cgroup of its own, so its drone cannot say whose
/// process the kernel killed: it reports a kill in its container while the
/// lease ran (2026-12-01, build-heavy-1: the leases there reported none and
/// nothing was learned). The queen records the lease as OOM-killed.
#[tokio::test]
async fn a_kill_in_the_drones_container_counts_for_the_job_that_ran_there() {
    killed_then_retried(json!({
        "exit_code": 1, "duration_secs": 40, "peak_rss_mib": 1100, "host_oom": true,
    }))
    .await;
}

/// Two workflows each have a job named `sweep` (2026-12-01): the one the
/// queen has seen run at 1000 MiB says nothing about the other's.
#[tokio::test]
async fn a_job_of_the_same_name_in_another_workflow_keeps_its_class_size() {
    let sweeps = || (1..=4).map(|id| queued(id, "sweep")).collect();
    let (h, token) = fleet(json!({}), "sweep").await;
    // Run 2 belongs to another workflow.
    set_run(&h, 2, Some(WORKFLOW + 1), sweeps());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 2, "class-sized: two fit, not four");
    for lease in h.leases(&token, &[]).await {
        assert!(lease.get("reserve_mem_mib").is_none(), "{lease}");
    }
    assert_eq!(main_mint(&h.status().await), None);
    // Nor does a queued job whose run names no workflow.
    let (h, _) = fleet(json!({}), "sweep").await;
    set_run(&h, 2, None, sweeps());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 2);
    // The workflow that was learned still packs four, whatever its run.
    let (h, _) = fleet(json!({}), "sweep").await;
    set_run(&h, 3, Some(WORKFLOW), sweeps());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 4);
}

/// A lease's job is recorded with the workflow of the run it belongs to, as
/// the runs listing reports it, and its finished lease is evidence for that
/// workflow's job only.
#[tokio::test]
async fn a_finished_lease_teaches_the_job_of_its_runs_workflow() {
    let (h, token) = fleet(json!({}), "lint").await;
    // Six runs of another workflow's `build`, each seen in progress.
    for i in 0..6u64 {
        set_run(&h, 2, Some(WORKFLOW + 1), vec![queued(10 + i, "build")]);
        h.tick().await;
        let lease = h.leases(&token, &[]).await.remove(0);
        let id = lease["lease_id"].as_str().unwrap().to_owned();
        set_run(
            &h,
            2,
            Some(WORKFLOW + 1),
            vec![running(10 + i, "build", &lease, &h)],
        );
        h.heartbeat(&token, &[&id]).await;
        h.tick().await;
        let done = h
            .http
            .post(format!("{}/v1/leases/{id}/result", h.url))
            .bearer_auth(&token)
            .json(&json!({"exit_code": 0, "duration_secs": 60, "peak_rss_mib": 3000, "peak_held_mib": 1200}))
            .send()
            .await
            .unwrap();
        assert_eq!(done.status(), 204);
        h.state().runners.clear();
    }
    let samples = h.queen.store().job_memory_samples(0, 1000).await.unwrap();
    let builds: Vec<_> = samples
        .iter()
        .filter(|s| s.job_name.as_deref() == Some("build"))
        .collect();
    assert_eq!(builds.len(), 6);
    for build in builds {
        assert_eq!(build.workflow_id, Some(WORKFLOW + 1));
        assert_eq!(build.workflow.as_deref(), Some("CI"));
        assert_eq!(build.peak_rss_mib, Some(3000));
        assert_eq!(build.peak_held_mib, Some(1200));
    }
}

/// The job starts and is killed between two polls, its run ends, and an
/// operator re-runs it: the poll now lists the new attempt only, and the
/// failed job was never seen on the lease's runner. Until the queen finds
/// it, the kill holds the whole class at class size, so the retry is not
/// sized by what was learned before; then it lists every attempt of the
/// re-run run, finds the job, and the hold narrows to that job.
#[tokio::test]
async fn a_kill_whose_job_the_poll_never_listed_holds_its_class_until_found() {
    let (h, token) = fleet(json!({}), "lint").await;
    ran(&h, Some(WORKFLOW), "docs", 6).await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    let runner = (runner_id(&h, &lease), &lease["runner_name"]);
    report_kill(&h, &token, lease["lease_id"].as_str().unwrap()).await;
    h.state().runners.clear();

    // The re-run: attempt 2 has the retry and another learned job queued.
    let mut retry = queued(2, "lint");
    retry["run_attempt"] = json!(2);
    set_jobs(&h, vec![retry, queued(3, "docs")]);
    h.state().past_jobs = vec![completed(1, "lint", runner)];
    h.tick().await;
    // No medium job is sized under its class while the kill has no job.
    assert_eq!(h.state().mints.len(), 3, "the first runner and two more");
    for lease in h.leases(&token, &[]).await {
        assert!(lease.get("reserve_mem_mib").is_none(), "{lease}");
    }
    let status = h.status().await;
    assert_eq!(status["job_memory"]["held_classes"], json!(["medium"]));
    assert_eq!(main_mint(&status), None);
    // That pass looked the run's earlier attempt up and found the job.
    assert_eq!(h.state().all_attempts_requests, [1]);
    h.tick().await;
    let status = h.status().await;
    assert_eq!(status["job_memory"]["held_classes"], json!([]));
    let jobs = status["job_memory"]["jobs"].as_array().unwrap();
    let of = |name: &str| jobs.iter().find(|j| j["job_name"] == name).unwrap();
    assert_eq!(
        (&of("lint")["oom_kills"], &of("lint")["reserve_mib"]),
        (&json!(1), &json!(medium_mib()))
    );
    // `docs` goes back to what it learned.
    assert_eq!(of("docs")["reserve_mib"], LEARNED_MIB);
    assert_eq!(h.state().all_attempts_requests, [1], "looked up once");
}

/// The same, with no re-run: the run ended with its killed job, so the poll
/// stops listing it. The queen lists the run that stopped being listed when
/// the lease ended.
#[tokio::test]
async fn a_kill_whose_run_ended_with_it_is_found_among_the_runs_that_just_ended() {
    let (h, token) = fleet(json!({}), "lint").await;
    set_jobs(&h, vec![queued(1, "lint")]);
    h.tick().await;
    let lease = h.leases(&token, &[]).await.remove(0);
    let runner = (runner_id(&h, &lease), &lease["runner_name"]);
    report_kill(&h, &token, lease["lease_id"].as_str().unwrap()).await;
    h.state().runners.clear();
    // Run 1 is gone from the poll; a new run of the workflow is queued.
    set_run(&h, 5, Some(WORKFLOW), vec![queued(2, "lint")]);
    h.state().past_jobs = vec![completed(1, "lint", runner)];
    h.tick().await;
    assert_eq!(
        h.status().await["job_memory"]["held_classes"],
        json!(["medium"])
    );
    assert_eq!(h.state().all_attempts_requests, [1]);
    h.tick().await;
    let status = h.status().await;
    assert_eq!(status["job_memory"]["held_classes"], json!([]));
    assert_eq!(status["job_memory"]["jobs"][0]["oom_kills"], 1);
}

/// Leases from before the workflow was recorded name their job only in
/// telemetry. They are evidence for no job: nothing is learned from them.
#[tokio::test]
async fn leases_recorded_without_a_workflow_teach_nothing() {
    let h = Harness::start(json!({})).await;
    let token = h.enroll(DRONE).await;
    h.heartbeat(&token, &[]).await;
    ran(&h, None, "lint", 12).await;
    set_jobs(&h, (1..=4).map(|id| queued(id, "lint")).collect());
    h.tick().await;
    assert_eq!(h.state().mints.len(), 2);
    assert_eq!(h.status().await["job_memory"]["jobs_learned"], 0);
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
            work_disk_mib: None,
            job_disk_mib: None,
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

#[tokio::test]
async fn a_job_only_a_labelled_runner_can_take_does_not_size_plain_runners() {
    // 2026-12-21: two queued shards labelled `borg-disk-72g`, known to need
    // 61,952 MiB, had every plain heavy pull-request runner sized for them,
    // though GitHub hands them only to a runner that carries the label. No
    // drone had the room, and 200 smaller heavy jobs queued beside idle
    // machines.
    let (h, token) = fleet(json!({}), "lint").await;
    ran_at(&h, Some(WORKFLOW), "shard", 6, 16_000).await;
    // The most the shard can use under a medium lease's memory limit (12 GiB
    // and a half), less the 2 GiB a runner may be sized under it.
    let shard_mib = medium_mib() * 3 / 2 - 2048;
    let mut shard = queued(1, "shard");
    shard["labels"] = json!(["borg-ci-medium", "borg-disk-20g"]);
    let mut jobs: Vec<Value> = (2..=4).map(|id| queued(id, "lint")).collect();
    jobs.push(shard);
    set_jobs(&h, jobs);
    h.tick().await;
    let mut leases = h.leases(&token, &[]).await;
    assert_eq!(leases.len(), 4, "the shard and every lint job: {leases:?}");
    let labelled = |l: &Value| {
        l["labels"]
            .as_array()
            .unwrap()
            .contains(&json!("borg-disk-20g"))
    };
    leases.sort_by_key(|l| !labelled(l));
    // Only the labelled runner may be handed the shard, and is sized for it.
    assert!(labelled(&leases[0]) && !leases[1..].iter().any(labelled));
    assert_eq!(leases[0]["reserve_mem_mib"], shard_mib);
    for lease in &leases[1..] {
        assert_eq!(lease["reserve_mem_mib"], LEARNED_MIB);
    }
    assert_eq!(main_mint(&h.status().await), Some(LEARNED_MIB));

    // No runner has taken a job yet: the next pass changes neither size.
    h.tick().await;
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    let resp = beat(&h, &token, &ids).await;
    assert_eq!(reserve_of(&resp, ids[0]), Some(Some(shard_mib)));
    for id in &ids[1..] {
        assert_eq!(reserve_of(&resp, id), Some(Some(LEARNED_MIB)));
    }
}

#[tokio::test]
async fn a_job_only_a_labelled_runner_can_take_holds_no_drone_for_plain_runners() {
    // 2026-12-21: build-heavy-1 stood held for the labelled shard above once
    // it had waited 600 s, for a plain runner that could never be handed it.
    let (h, token) = fleet(json!({}), "lint").await;
    ran_at(&h, Some(WORKFLOW), "shard", 6, 16_000).await;
    set_jobs(&h, vec![queued(11, "mystery"), queued(12, "mystery")]);
    h.tick().await;
    let leases = h.leases(&token, &[]).await;
    assert_eq!(
        leases.len(),
        2,
        "two medium leases by class size: {leases:?}"
    );
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    beat(&h, &token, &ids).await;
    // 4 GiB is left: room for `lint`, not for the shard, which waited longest
    // and asks for more disk than the drone has.
    let mut shard = queued(1, "shard");
    shard["labels"] = json!(["borg-ci-medium", "borg-disk-500g"]);
    shard["created_at"] = json!(
        (OffsetDateTime::now_utc() - time::Duration::seconds(900))
            .format(&Rfc3339)
            .unwrap()
    );
    let jobs = vec![
        running(11, "mystery", &leases[0], &h),
        running(12, "mystery", &leases[1], &h),
        shard,
        queued(2, "lint"),
    ];
    set_jobs(&h, jobs);
    h.tick().await;
    let status = h.status().await;
    assert_eq!(status["reserved_for"], json!([]), "{}", status["unmet"]);
    assert_eq!(h.state().mints.len(), 3, "the lint job got a runner");
}

#[tokio::test]
async fn a_labelled_runner_is_sized_only_for_jobs_whose_resource_labels_it_carries() {
    let (h, token) = fleet(json!({}), "lint").await;
    ran_at(&h, Some(WORKFLOW), "shard", 6, 16_000).await;
    // Two running class-sized jobs leave 4 GiB: enough for lint at its
    // declared 3 GiB floor, not enough for the shard even with fit slack.
    set_jobs(&h, vec![queued(11, "busy"), queued(12, "busy")]);
    h.tick().await;
    let busy = h.leases(&token, &[]).await;
    assert_eq!(busy.len(), 2);
    let mut ids: Vec<&str> = busy
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    beat(&h, &token, &ids).await;
    let mut lint = queued(2, "lint");
    lint["labels"] = json!(["borg-ci-medium", "borg-mem-3g", "borg-disk-20g"]);
    let mut shard = queued(1, "shard");
    for labels in [
        json!(["borg-ci-medium"]),
        json!(["borg-ci-medium", "BORG-DISK-20G"]),
        lint["labels"].clone(),
        json!(["borg-ci-medium", "borg-mem-3g", "borg-disk-21g"]),
    ] {
        shard["labels"] = labels;
        set_jobs(
            &h,
            vec![
                running(11, "busy", &busy[0], &h),
                running(12, "busy", &busy[1], &h),
                shard.clone(),
                lint.clone(),
            ],
        );
        h.tick().await;
        if shard["labels"][2] != "borg-disk-21g" {
            assert_eq!(h.state().mints.len(), 2, "eligible shard: {shard}");
        }
    }
    let grants = h.leases(&token, &ids).await;
    assert_eq!(grants.len(), 1, "only lint fits: {grants:?}");
    let labels = grants[0]["labels"].as_array().unwrap();
    assert!(labels.contains(&json!("borg-disk-20g")));
    assert!(labels.contains(&json!("borg-mem-3g")));
    assert!(!labels.contains(&json!("borg-disk-21g")));
    assert_eq!(grants[0]["reserve_mem_mib"], 3 << 10);

    // The incompatible shard cannot inflate the pending lease next tick.
    let id = grants[0]["lease_id"].as_str().unwrap();
    ids.push(id);
    h.tick().await;
    assert_eq!(
        reserve_of(&beat(&h, &token, &ids).await, id),
        Some(Some(3 << 10))
    );
}

#[tokio::test]
async fn a_labelled_runner_reserves_what_the_job_it_was_handed_needs() {
    // 2026-12-27: half the runners minted for a `borg-mem-32g` job were handed
    // a heavy job without that label, and held 32 GiB for jobs that need 10 to
    // 16: a sixth of all the memory the fleet reserved in a day.
    const FLOOR_MIB: u64 = 13 << 10;
    let (h, token) = fleet(json!({}), "lint").await;
    let labelled = |mut job: Value| {
        job["labels"] = json!(["borg-ci-medium", "borg-mem-13g"]);
        job
    };
    set_jobs(
        &h,
        vec![labelled(queued(1, "big")), labelled(queued(2, "big"))],
    );
    h.tick().await;
    let leases = h.leases(&token, &[]).await;
    assert_eq!(leases.len(), 2);
    let ids: Vec<&str> = leases
        .iter()
        .map(|l| l["lease_id"].as_str().unwrap())
        .collect();
    for lease in &leases {
        assert_eq!(lease["reserve_mem_mib"], FLOOR_MIB);
    }

    // GitHub does not say which labels `lint` has: the runner's still count.
    let big = labelled(running(1, "big", &leases[0], &h));
    let mut lint = running(3, "lint", &leases[1], &h);
    lint["labels"] = Value::Null;
    set_jobs(&h, vec![big.clone(), lint]);
    h.tick().await;
    let resp = beat(&h, &token, &ids).await;
    assert_eq!(reserve_of(&resp, ids[1]), Some(Some(FLOOR_MIB)));

    // It does: `lint` never asked for the memory, `big` did.
    let lint = running(3, "lint", &leases[1], &h);
    set_jobs(&h, vec![big, lint]);
    h.tick().await;
    let resp = beat(&h, &token, &ids).await;
    assert_eq!(reserve_of(&resp, ids[0]), Some(Some(FLOOR_MIB)));
    assert_eq!(reserve_of(&resp, ids[1]), Some(Some(LEARNED_MIB)));

    // A poll that leaves both jobs out changes neither.
    set_jobs(&h, vec![]);
    h.tick().await;
    let resp = beat(&h, &token, &ids).await;
    assert_eq!(reserve_of(&resp, ids[0]), Some(Some(FLOOR_MIB)));
    assert_eq!(reserve_of(&resp, ids[1]), Some(Some(LEARNED_MIB)));
}
