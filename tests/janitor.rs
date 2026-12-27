use crate::support;

use serde_json::json;
use support::Harness;

fn with(flags: serde_json::Value) -> serde_json::Value {
    let mut j = json!({"dry_run": false});
    j.as_object_mut()
        .unwrap()
        .extend(flags.as_object().unwrap().clone());
    json!({"supersede_janitor": j})
}

fn enabled(dry_run: bool, max: u32) -> serde_json::Value {
    json!({"supersede_janitor": {"dry_run": dry_run, "max_cancels_per_pass": max}})
}

#[tokio::test]
async fn cancels_only_queued_runs_of_superseded_heads_and_is_idempotent() {
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    h.queue_pr_run(2, 10, "new", "new");
    h.queue_pr_run(3, 11, "old11", "new11");

    let r = h.janitor_pass().await;
    assert_eq!(
        (r.considered, r.superseded, r.cancelled),
        (3, 2, 2),
        "{r:?}"
    );
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [1, 3]);

    // A second pass finds nothing left to do.
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.considered, r.superseded, r.cancelled),
        (1, 0, 0),
        "{r:?}"
    );
    assert_eq!(h.state().cancelled.len(), 2);
}

#[tokio::test]
async fn dry_run_cancels_nothing() {
    let h = Harness::start(json!({"supersede_janitor": {}})).await;
    h.queue_pr_run(1, 10, "old", "new");
    let r = h.janitor_pass().await;
    assert_eq!((r.would_cancel, r.cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn a_run_that_started_after_listing_is_left_alone() {
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    h.state().fresh_status.insert(1, "in_progress".into());
    let r = h.janitor_pass().await;
    assert_eq!((r.raced, r.cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn an_already_finished_run_answering_409_is_not_an_error() {
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    h.state().uncancellable.push(1);
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.uncancellable, r.raced, r.cancelled, r.errors),
        (1, 0, 0, 0),
        "{r:?}"
    );
}

#[tokio::test]
async fn the_run_s_own_pull_request_head_needs_no_pulls_api() {
    // The queen's App may lack pull-request read access: with the head in the
    // run's entry the pulls API is never asked.
    let h = Harness::start(enabled(false, 20)).await;
    h.state().pr_runs.push(json!({
        "id": 1, "status": "queued", "event": "pull_request", "head_sha": "old",
        "pull_requests": [{"number": 10, "head": {"sha": "new"}}]
    }));
    h.state().pr_runs.push(json!({
        "id": 2, "status": "queued", "event": "pull_request", "head_sha": "new",
        "pull_requests": [{"number": 10, "head": {"sha": "new"}}]
    }));
    let r = h.janitor_pass().await;
    assert_eq!((r.superseded, r.cancelled, r.errors), (1, 1, 0), "{r:?}");
    assert_eq!(h.state().cancelled, [1]);
}

#[tokio::test]
async fn runs_of_closed_pull_requests_are_cancelled_for_listed_workflows_only() {
    let h = Harness::start(with(json!({
        "cancel_running": true,
        "closed_pr_workflows": [".github/workflows/pr-gates.yml", "platform-ci"]
    })))
    .await;
    let closed = |id: u64, status: &str, path: &str, name: &str, repo: &str| {
        json!({"id": id, "status": status, "event": "pull_request", "head_sha": "a",
            "head_branch": "feat/x", "path": path, "name": name,
            "head_repository": {"full_name": repo}, "pull_requests": []})
    };
    {
        let mut st = h.state();
        st.pr_runs.push(closed(
            1,
            "queued",
            ".github/workflows/pr-gates.yml",
            "pr-gates",
            "example-org/app",
        ));
        st.pr_runs.push(closed(
            2,
            "in_progress",
            ".github/workflows/platform-ci.yml",
            "platform-ci",
            "example-org/app",
        ));
        // Not listed: a teardown that runs on the closed event.
        st.pr_runs.push(closed(
            3,
            "queued",
            ".github/workflows/teardown.yml",
            "teardown",
            "example-org/app",
        ));
        // A fork's run never names a pull request either.
        st.pr_runs.push(closed(
            4,
            "queued",
            ".github/workflows/pr-gates.yml",
            "pr-gates",
            "fork/r",
        ));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.closed_pr, r.cancelled, r.cancelled_running),
        (2, 1, 1),
        "{r:?}"
    );
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [1, 2]);
}

#[tokio::test]
async fn a_listed_run_whose_pull_request_is_open_at_its_head_is_kept() {
    let h = Harness::start(with(json!({
        "cancel_running": true,
        "closed_pr_workflows": [".github/workflows/pr-gates.yml"]
    })))
    .await;
    let run = |id: u64, branch: &str| {
        json!({"id": id, "status": "in_progress", "event": "pull_request", "head_sha": "a",
            "head_branch": branch, "path": ".github/workflows/pr-gates.yml", "name": "pr-gates",
            "head_repository": {"full_name": "example-org/app"}, "pull_requests": []})
    };
    {
        let mut st = h.state();
        // GitHub left `pull_requests` empty, but the pull request is open at
        // this run's head.
        st.pr_runs.push(run(1, "feat/open"));
        st.pulls_by_head.insert(
            "feat/open".into(),
            vec![json!({"number": 7, "state": "open",
                "head": {"sha": "a", "repo": {"full_name": "example-org/app"}},
                "closed_at": null})],
        );
        // No open pull request for this branch: still cancelled.
        st.pr_runs.push(run(2, "feat/gone"));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.closed_pr, r.cancelled_running), (1, 1), "{r:?}");
    assert_eq!(h.state().cancelled, [2]);
}

#[tokio::test]
async fn older_queued_main_pushes_are_cancelled_and_running_ones_kept() {
    let h = Harness::start(with(json!({"superseded_push_branches": ["main"]}))).await;
    let push = |id: u64, status: &str, sha: &str, branch: &str| {
        json!({"id": id, "workflow_id": 1, "status": status, "event": "push",
            "head_sha": sha, "head_branch": branch, "pull_requests": []})
    };
    {
        let mut st = h.state();
        st.pr_runs.push(push(1, "queued", "a", "main"));
        st.pr_runs.push(push(2, "queued", "b", "main"));
        st.pr_runs.push(push(3, "queued", "c", "main"));
        st.pr_runs.push(push(4, "queued", "a", "feat"));
        st.pr_runs.push(push(5, "queued", "b", "feat"));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.superseded_push, r.cancelled), (2, 2), "{r:?}");
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [1, 2]);
}

#[tokio::test]
async fn a_superseded_main_push_with_a_running_job_is_kept() {
    // GitHub shows a run as queued while any job waits for a runner, so a
    // publish run building one image while its siblings wait reads `queued`.
    let h = Harness::start(with(json!({"superseded_push_branches": ["main"]}))).await;
    let push = |id: u64, sha: &str| {
        json!({"id": id, "workflow_id": 1, "status": "queued", "event": "push",
            "head_sha": sha, "head_branch": "main", "pull_requests": []})
    };
    {
        let mut st = h.state();
        st.pr_runs.push(push(1, "a"));
        st.pr_runs.push(push(2, "b"));
        st.jobs
            .push(json!({"id": 10, "run_id": 1, "status": "in_progress"}));
        st.jobs
            .push(json!({"id": 11, "run_id": 1, "status": "queued"}));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.superseded_push, r.started_push, r.cancelled),
        (1, 1, 0),
        "{r:?}"
    );
    assert!(h.state().cancelled.is_empty());
}

const PUBLISH: &str = ".github/workflows/publish.yml";

fn delivery_rule() -> serde_json::Value {
    with(json!({"superseded_push_branches": ["main"],
                "superseded_unstarted_workflows": [PUBLISH]}))
}

fn publish_run(id: u64, status: &str, sha: &str) -> serde_json::Value {
    json!({"id": id, "workflow_id": 7, "status": status, "event": "push", "path": PUBLISH,
        "name": "Publish Images", "head_sha": sha, "head_branch": "main", "pull_requests": []})
}

#[tokio::test]
async fn an_unstarted_delivery_run_is_superseded_by_a_newer_run_already_running() {
    // cancel_running and dedupe_same_sha are off, so the running replacement
    // is listed for the delivery rule alone.
    let h = Harness::start(delivery_rule()).await;
    {
        let mut st = h.state();
        st.pr_runs.push(publish_run(1, "queued", "a"));
        st.pr_runs.push(publish_run(2, "in_progress", "b"));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.superseded_push, r.cancelled), (1, 1), "{r:?}");
    assert_eq!(h.state().cancelled, [1]);
}

#[tokio::test]
async fn a_delivery_run_whose_job_starts_before_the_cancel_is_kept() {
    let h = Harness::start(delivery_rule()).await;
    {
        let mut st = h.state();
        st.pr_runs.push(publish_run(1, "queued", "a"));
        st.pr_runs.push(publish_run(2, "in_progress", "b"));
    }
    // The run still reads `queued` when its first job starts, after the jobs
    // were first read and while the janitor rereads the run.
    let reached = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    h.state().hold_run_read = Some((reached.clone(), release.clone()));
    let queen = h.queen.clone();
    let repos = queen.config().repos.clone();
    let pass = tokio::spawn(async move { queen.janitor().unwrap().pass(&repos).await });
    reached.notified().await;
    h.state()
        .jobs
        .push(json!({"id": 10, "run_id": 1, "status": "in_progress"}));
    release.notify_one();
    let r = pass.await.unwrap();
    assert_eq!((r.raced, r.cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn queued_publish_runs_are_not_cancelled_before_their_start_checks() {
    // The deployed queen supersedes platform-ci runs, but publish.yml uses
    // unique workflow groups and must reach its per-service start checks.
    let h = Harness::start(with(json!({
        "superseded_push_branches": ["main"],
        "superseded_push_workflows": [".github/workflows/platform-ci.yml"]
    })))
    .await;
    {
        let mut st = h.state();
        st.pr_runs.push(publish_run(1, "queued", "a"));
        st.pr_runs.push(publish_run(2, "queued", "b"));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.superseded_push, r.cancelled), (0, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[cfg(borg_mono)]
#[test]
fn the_deployed_queen_config_does_not_supersede_unstarted_publish_runs() {
    // A queued publish must reach its per-service start checks; cancelling an
    // unstarted whole workflow can replace the newest queued run indefinitely.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let text = std::fs::read_to_string(root.join("config/borg/queen.json")).unwrap();
    // The queen rejects unknown keys: this binary must accept the file.
    borg::config::QueenConfig::from_json(&text).expect("queen.json parses as a queen config");
    let config: serde_json::Value = serde_json::from_str(&text).unwrap();
    let janitor = &config["supersede_janitor"];
    let publish = json!(PUBLISH);
    assert!(
        !janitor["superseded_push_workflows"]
            .as_array()
            .unwrap()
            .contains(&publish)
    );
    let unstarted = janitor["superseded_unstarted_workflows"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(!unstarted.contains(&publish));
    assert!(
        janitor["superseded_unstarted_light_jobs"]
            .get(PUBLISH)
            .is_none()
    );
}

/// An opt-in unstarted-delivery rule used to exercise the janitor's generic
/// supersession behavior. Production publish.yml is deliberately not listed.
fn light_delivery_rule(force_after_mins: Option<u64>) -> serde_json::Value {
    let mut rule = json!({"superseded_push_branches": ["main"],
        "superseded_unstarted_workflows": [PUBLISH],
        "superseded_unstarted_light_jobs": {PUBLISH: ["changes", "ui-api-readiness"]}});
    if let Some(mins) = force_after_mins {
        rule["superseded_unstarted_force_cancel_after_mins"] = json!(mins);
    }
    with(rule)
}

fn job(id: u64, run: u64, name: &str, status: &str, conclusion: Option<&str>) -> serde_json::Value {
    json!({"id": id, "run_id": run, "name": name, "status": status, "conclusion": conclusion})
}

const PUBLISH_LEG: &str = "publish (platform-api, platform-api, platform-api, platform-api)";

/// Run `run` after its selection finished, with its publish leg in `leg`.
fn selected(h: &Harness, run: u64, leg: (&str, Option<&str>)) {
    let mut st = h.state();
    st.jobs
        .push(job(run * 10, run, "changes", "completed", Some("success")));
    st.jobs.push(job(
        run * 10 + 1,
        run,
        "ui-api-readiness",
        "completed",
        Some("success"),
    ));
    st.jobs
        .push(job(run * 10 + 2, run, PUBLISH_LEG, leg.0, leg.1));
}

#[tokio::test]
async fn delivery_runs_whose_publish_legs_all_wait_are_superseded_by_the_newest() {
    // A backlog: selection ran for every push, and no publish leg has a
    // runner. The newest run stays, and the oldest, which is next in line.
    let h = Harness::start(light_delivery_rule(None)).await;
    for (id, sha) in [(1, "a"), (2, "b"), (3, "c"), (4, "d")] {
        h.state().pr_runs.push(publish_run(id, "queued", sha));
        selected(&h, id, ("queued", None));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.superseded_push, r.cancelled, r.started_push),
        (3, 2, 0),
        "{r:?}"
    );
    assert_eq!(h.state().cancelled, [2, 3]);
}

#[tokio::test]
async fn steady_merges_never_cancel_the_delivery_run_next_in_line() {
    // Until 2026-12-18 the queen cancelled every unstarted Publish Images run
    // but the newest. With a merge between passes the newest was always
    // replaced before it got a runner, and main stopped publishing.
    let h = Harness::start(delivery_rule()).await;
    h.state().pr_runs.push(publish_run(1, "queued", "s1"));
    for id in 2..=6 {
        h.state()
            .pr_runs
            .push(publish_run(id, "queued", &format!("s{id}")));
        h.janitor_pass().await;
        assert!(!h.state().cancelled.contains(&1), "after merge {id}");
    }
    assert_eq!(h.state().cancelled, [2, 3, 4, 5], "only the runs between");

    // Run 1 gets its runner: run 6, now the oldest that waits, is next.
    h.state()
        .jobs
        .push(json!({"id": 10, "run_id": 1, "status": "in_progress"}));
    for id in 7..=8 {
        h.state()
            .pr_runs
            .push(publish_run(id, "queued", &format!("s{id}")));
        h.janitor_pass().await;
    }
    assert_eq!(h.state().cancelled, [2, 3, 4, 5, 7]);
}

#[tokio::test]
async fn without_light_jobs_a_finished_selection_job_keeps_a_delivery_run() {
    let h = Harness::start(delivery_rule()).await;
    for (id, sha) in [(1, "a"), (2, "b")] {
        h.state().pr_runs.push(publish_run(id, "queued", sha));
        selected(&h, id, ("queued", None));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.started_push, r.cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn a_delivery_run_with_a_started_or_finished_publish_leg_is_kept() {
    // GitHub still reports such a run `queued` while another leg waits.
    for leg in [
        ("in_progress", None),
        ("completed", Some("success")),
        ("completed", Some("failure")),
    ] {
        let h = Harness::start(light_delivery_rule(None)).await;
        h.state().pr_runs.push(publish_run(1, "queued", "a"));
        selected(&h, 1, leg);
        h.state().jobs.push(job(
            19,
            1,
            "publish (keys, keys, keys, keys)",
            "queued",
            None,
        ));
        h.state().pr_runs.push(publish_run(2, "queued", "b"));
        selected(&h, 2, ("queued", None));
        let r = h.janitor_pass().await;
        assert_eq!((r.started_push, r.cancelled), (1, 0), "{leg:?} {r:?}");
        assert!(h.state().cancelled.is_empty(), "{leg:?}");
    }
}

#[tokio::test]
async fn a_job_that_is_not_listed_as_light_keeps_a_delivery_run() {
    // Any job outside the list protects the run: here the Maestro publish.
    let h = Harness::start(light_delivery_rule(None)).await;
    h.state().pr_runs.push(publish_run(1, "queued", "a"));
    selected(&h, 1, ("queued", None));
    h.state().jobs.push(job(
        19,
        1,
        "publish-maestro / Maestro runtime image publish",
        "in_progress",
        None,
    ));
    h.state().pr_runs.push(publish_run(2, "queued", "b"));
    let r = h.janitor_pass().await;
    assert_eq!((r.started_push, r.cancelled), (1, 0), "{r:?}");
}

#[tokio::test]
async fn a_dispatched_delivery_run_is_never_superseded() {
    let h = Harness::start(light_delivery_rule(None)).await;
    let mut dispatched = publish_run(1, "queued", "a");
    dispatched["event"] = json!("workflow_dispatch");
    h.state().pr_runs.push(dispatched);
    selected(&h, 1, ("queued", None));
    h.state().pr_runs.push(publish_run(2, "queued", "b"));
    selected(&h, 2, ("queued", None));
    let r = h.janitor_pass().await;
    assert_eq!((r.superseded_push, r.cancelled), (0, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn a_publish_leg_that_starts_before_the_cancel_keeps_the_delivery_run() {
    let h = Harness::start(light_delivery_rule(None)).await;
    h.state().pr_runs.push(publish_run(1, "queued", "a"));
    h.state()
        .jobs
        .push(job(10, 1, "changes", "completed", Some("success")));
    h.state().pr_runs.push(publish_run(2, "in_progress", "b"));
    let reached = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    h.state().hold_run_read = Some((reached.clone(), release.clone()));
    let queen = h.queen.clone();
    let repos = queen.config().repos.clone();
    let pass = tokio::spawn(async move { queen.janitor().unwrap().pass(&repos).await });
    reached.notified().await;
    h.state()
        .jobs
        .push(job(12, 1, PUBLISH_LEG, "in_progress", None));
    release.notify_one();
    let r = pass.await.unwrap();
    assert_eq!((r.raced, r.cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn a_cancelled_delivery_run_that_stays_queued_is_force_cancelled() {
    let h = Harness::start(light_delivery_rule(Some(0))).await;
    for (id, status, sha) in [(1, "queued", "a"), (2, "in_progress", "b")] {
        h.state().pr_runs.push(publish_run(id, status, sha));
        selected(&h, id, ("queued", None));
    }
    h.state().stuck_on_cancel.push(1);
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.force_cancelled), (1, 0), "{r:?}");
    // The cancel did not finish the run: the next pass force-cancels it and
    // does not send the cancel again.
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.force_cancelled), (0, 1), "{r:?}");
    assert_eq!(h.state().cancelled, [1]);
    assert_eq!(h.state().force_cancelled, [1]);
    // The newest run is still there, untouched.
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.force_cancelled), (0, 0), "{r:?}");
    assert_eq!(h.state().pr_runs.len(), 1);
}

#[tokio::test]
async fn a_stuck_cancelled_delivery_run_is_not_forced_without_the_setting_or_once_a_job_runs() {
    // No setting: the cancel is not repeated and nothing is forced.
    let h = Harness::start(light_delivery_rule(None)).await;
    for (id, status, sha) in [(1, "queued", "a"), (2, "in_progress", "b")] {
        h.state().pr_runs.push(publish_run(id, status, sha));
        selected(&h, id, ("queued", None));
    }
    h.state().stuck_on_cancel.push(1);
    h.janitor_pass().await;
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.force_cancelled), (0, 0), "{r:?}");
    assert_eq!(h.state().cancelled, [1]);
    assert!(h.state().force_cancelled.is_empty());

    // With the setting, a job that started after the cancel (the run's own
    // end-of-run catch-up) is left to finish.
    let h = Harness::start(light_delivery_rule(Some(0))).await;
    for (id, status, sha) in [(1, "queued", "a"), (2, "in_progress", "b")] {
        h.state().pr_runs.push(publish_run(id, status, sha));
        selected(&h, id, ("queued", None));
    }
    h.state().stuck_on_cancel.push(1);
    h.janitor_pass().await;
    h.state().jobs.push(job(
        19,
        1,
        "Re-dispatch superseded publications",
        "in_progress",
        None,
    ));
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.force_cancelled), (0, 0), "{r:?}");
    assert!(h.state().force_cancelled.is_empty());
}

#[tokio::test]
async fn a_red_superseded_main_run_runs_to_completion() {
    // 2026-12-07: red main platform-ci runs were cancelled at their first
    // failure once a newer push waited (run 47884353262 after 56 minutes,
    // twelve jobs red, the rest unreported), so no main run finished all day.
    let push = |id: u64, status: &str, sha: &str| {
        json!({"id": id, "workflow_id": 1, "status": status, "event": "push",
            "head_sha": sha, "head_branch": "main", "pull_requests": []})
    };
    for conclusion in ["failure", "cancelled", "timed_out"] {
        let h = Harness::start(with(
            json!({"superseded_push_branches": ["main"], "cancel_running": true}),
        ))
        .await;
        {
            let mut st = h.state();
            st.pr_runs.push(push(1, "in_progress", "a"));
            st.pr_runs.push(push(2, "pending", "b"));
            st.jobs.push(
                json!({"id": 10, "run_id": 1, "name": "ci-contract-checks (corpus)",
                "status": "completed", "conclusion": conclusion}),
            );
            st.jobs.push(
                json!({"id": 11, "run_id": 1, "name": "platform-ui-e2e (1/6)",
                "status": "in_progress"}),
            );
        }
        let r = h.janitor_pass().await;
        assert_eq!(
            (r.superseded_push, r.started_push, r.cancelled_running),
            (1, 1, 0),
            "{conclusion}: {r:?}"
        );
        assert!(h.state().cancelled.is_empty(), "{conclusion}");
    }
}

#[tokio::test]
async fn the_per_pass_cap_defers_the_rest_to_later_passes() {
    let h = Harness::start(enabled(false, 2)).await;
    for id in 1..=5 {
        h.queue_pr_run(id, 10 + id, "old", "new");
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.deferred), (2, 3), "{r:?}");
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.deferred), (2, 1), "{r:?}");
    let r = h.janitor_pass().await;
    assert_eq!((r.cancelled, r.deferred), (1, 0), "{r:?}");
    assert_eq!(h.state().cancelled.len(), 5);
}

#[tokio::test]
async fn an_unstarted_main_holder_runs_to_a_verdict_while_the_tip_waits() {
    // Run 47269718659: the main platform-ci holder waited for a runner with
    // no job started, and every pass cancelled it for the pending tip, so
    // main had no verdict for 34 hours.
    let push = |id: u64, status: &str, sha: &str| {
        json!({"id": id, "workflow_id": 1, "status": status, "event": "push",
            "head_sha": sha, "head_branch": "main", "pull_requests": [],
            "path": ".github/workflows/platform-ci.yml", "name": "platform-ci"})
    };
    let h = Harness::start(with(json!({
        "cancel_running": true,
        "superseded_push_branches": ["main"],
        "superseded_push_workflows": [".github/workflows/platform-ci.yml"]
    })))
    .await;
    {
        let mut st = h.state();
        st.pr_runs.push(push(1, "queued", "a"));
        st.pr_runs.push(push(2, "pending", "b"));
        st.jobs
            .push(json!({"id": 10, "run_id": 1, "name": "affected-scope",
            "status": "queued"}));
    }
    for _ in 0..3 {
        let r = h.janitor_pass().await;
        assert_eq!((r.superseded_push, r.cancelled), (1, 0), "{r:?}");
    }
    assert!(
        h.state().cancelled.is_empty(),
        "the holder is never cancelled"
    );
}

#[tokio::test]
async fn a_publishing_delivery_holder_reading_pending_keeps_its_publish_jobs() {
    // Run 47284768717: Publish Images held the publish-main group, `changes`
    // had selected the images and every publish job waited on its own
    // job-level group, so GitHub read the run `pending`. The janitor
    // cancelled it for the newer pending tip, publish jobs and all.
    let push = |id: u64, status: &str, sha: &str| {
        json!({"id": id, "workflow_id": 7, "status": status, "event": "push",
            "head_sha": sha, "head_branch": "main", "pull_requests": [],
            "path": ".github/workflows/publish.yml", "name": "Publish Images"})
    };
    let h = Harness::start(with(json!({
        "cancel_running": true,
        "superseded_push_branches": ["main"],
        "superseded_push_workflows": [".github/workflows/platform-ci.yml"],
        "superseded_unstarted_workflows": [".github/workflows/publish.yml"],
        "superseded_unstarted_light_jobs": {
            ".github/workflows/publish.yml": ["changes", "ui-api-readiness"]
        }
    })))
    .await;
    {
        let mut st = h.state();
        st.pr_runs.push(push(1, "pending", "a"));
        st.pr_runs.push(push(2, "pending", "b"));
        st.jobs
            .push(json!({"id": 10, "run_id": 1, "name": "changes",
            "status": "completed", "conclusion": "success"}));
        st.jobs.push(json!({"id": 11, "run_id": 1,
            "name": "publish (tool-executor, rust/services/tool-executor, tool-executor, tool-execution)",
            "status": "queued"}));
    }
    for _ in 0..3 {
        let r = h.janitor_pass().await;
        assert_eq!((r.superseded_push, r.cancelled), (1, 0), "{r:?}");
    }
    assert!(
        h.state().cancelled.is_empty(),
        "the publishing holder is never cancelled"
    );
}

#[tokio::test]
async fn superseded_main_pushes_take_the_cap_before_closed_pull_request_runs() {
    // 2026-12-03: a superseded main platform-ci run held the main concurrency
    // group for six hours because every pass spent its 50 cancels on closed
    // pull requests first and deferred it.
    let rule = |max: u32| {
        with(json!({
            "cancel_running": true,
            "max_cancels_per_pass": max,
            "closed_pr_workflows": [".github/workflows/pr-gates.yml"],
            "superseded_push_branches": ["main"]
        }))
    };
    let closed = |id: u64| {
        json!({"id": id, "status": "queued", "event": "pull_request", "head_sha": "a",
            "head_branch": format!("feat/{id}"), "path": ".github/workflows/pr-gates.yml",
            "name": "pr-gates", "head_repository": {"full_name": "example-org/app"},
            "pull_requests": []})
    };
    let push = |id: u64, status: &str, sha: &str| {
        json!({"id": id, "workflow_id": 1, "status": status, "event": "push",
            "head_sha": sha, "head_branch": "main", "pull_requests": []})
    };

    // Three closed-PR runs, a cap of two, and an unstarted superseded main
    // run listed after them: it is cancelled in this pass, the PR runs take
    // the rest.
    let h = Harness::start(rule(2)).await;
    {
        let mut st = h.state();
        for id in 1..=3 {
            st.pr_runs.push(closed(id));
        }
        st.pr_runs.push(push(10, "queued", "a"));
        st.pr_runs.push(push(11, "queued", "b"));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (
            r.superseded_push,
            r.cancelled_running,
            r.closed_pr,
            r.cancelled,
            r.deferred,
            r.deferred_push
        ),
        (1, 0, 3, 2, 2, 0),
        "{r:?}"
    );
    let cancelled = h.state().cancelled.clone();
    assert_eq!(cancelled, [10, 1], "the main run goes first");

    // More superseded pushes than the cap: the leftover is reported as a
    // deferred push in /status.
    let h = Harness::start(rule(1)).await;
    {
        let mut st = h.state();
        // Queued tips: a run pending on the group would keep its holder.
        st.pr_runs.push(push(10, "queued", "a"));
        st.pr_runs.push(push(11, "queued", "b"));
        st.pr_runs.push(push(12, "queued", "c"));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.superseded_push, r.cancelled, r.deferred, r.deferred_push),
        (2, 1, 1, 1),
        "{r:?}"
    );
    let status = h.status().await;
    assert_eq!(status["janitor"]["last"]["deferred_push"], 1);
}

#[tokio::test]
async fn runs_without_exactly_one_pull_request_are_never_touched() {
    let h = Harness::start(enabled(false, 20)).await;
    {
        let mut st = h.state();
        st.pulls.insert(10, "new".into());
        st.pr_runs
            .push(json!({"id": 1, "status": "queued", "event": "pull_request",
            "head_sha": "old", "pull_requests": []}));
        st.pr_runs
            .push(json!({"id": 2, "status": "queued", "event": "pull_request",
            "head_sha": "old", "pull_requests": [{"number": 10}, {"number": 11}]}));
        st.pr_runs
            .push(json!({"id": 3, "status": "queued", "event": "merge_group",
            "head_sha": "old", "pull_requests": [{"number": 10}]}));
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.considered, r.cancelled), (0, 0), "{r:?}");
}

#[tokio::test]
async fn an_unknown_pull_request_is_an_error_not_a_cancellation() {
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    h.state().pulls.clear();
    let r = h.janitor_pass().await;
    assert_eq!((r.errors, r.cancelled), (1, 0), "{r:?}");
}

#[tokio::test]
async fn the_janitor_uses_its_own_token() {
    // The fake accepts only the janitor token on these endpoints; a pass that
    // used the queen's installation token would see 401s and cancel nothing.
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    assert_eq!(h.janitor_pass().await.cancelled, 1);
}

#[tokio::test]
async fn running_stale_runs_are_cancelled_only_with_cancel_running() {
    let off = Harness::start(enabled(false, 20)).await;
    off.state().pulls.insert(10, "new".into());
    off.add_run(1, "in_progress", "pull_request", "old", Some(10));
    let r = off.janitor_pass().await;
    assert_eq!((r.considered, r.cancelled_running), (0, 0), "{r:?}");
    assert!(off.state().cancelled.is_empty());

    let on = Harness::start(with(json!({"cancel_running": true}))).await;
    on.state().pulls.insert(10, "new".into());
    on.add_run(1, "in_progress", "pull_request", "old", Some(10));
    on.add_run(2, "in_progress", "pull_request", "new", Some(10));
    on.add_run(3, "in_progress", "pull_request", "old", Some(10));
    on.state().fresh_status.insert(3, "completed".into());
    let r = on.janitor_pass().await;
    assert_eq!(
        (r.superseded, r.cancelled, r.cancelled_running, r.raced),
        (2, 0, 1, 1),
        "{r:?}"
    );
    assert_eq!(on.state().cancelled, [1]);
}

#[tokio::test]
async fn queued_duplicates_keep_the_lowest_id() {
    let h = Harness::start(with(json!({"dedupe_same_sha": true}))).await;
    h.state().pulls.insert(10, "sha".into());
    for id in [9, 4, 6] {
        h.add_run(id, "queued", "pull_request", "sha", Some(10));
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.duplicates, r.dedup_cancelled, r.cancelled),
        (2, 2, 0),
        "{r:?}"
    );
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [6, 9]);
    let r = h.janitor_pass().await;
    assert_eq!(r.duplicates, 0, "{r:?}");
}

#[tokio::test]
async fn a_queued_duplicate_with_a_running_job_is_kept() {
    // GitHub's workflow stays queued while a sibling job waits for a runner.
    // cancel_running must never opt same-head duplicate cleanup into killing it.
    for cancel_running in [false, true] {
        let h = Harness::start(with(json!({
            "dedupe_same_sha": true, "cancel_running": cancel_running
        })))
        .await;
        h.state().pulls.insert(10, "sha".into());
        h.add_run(4, "queued", "pull_request", "sha", Some(10));
        h.add_run(9, "queued", "pull_request", "sha", Some(10));
        h.add_run_job(9, "active", "in_progress", Some("runner-1"));
        h.add_run_job(9, "waiting", "queued", None);

        let r = h.janitor_pass().await;
        assert_eq!(
            (r.duplicates, r.dedup_cancelled, r.errors, r.raced),
            (1, 0, 0, 1),
            "{r:?}"
        );
        assert!(h.state().cancelled.is_empty());
    }
}

#[tokio::test]
async fn an_unreadable_duplicate_job_response_preserves_the_run() {
    let h = Harness::start(with(json!({"dedupe_same_sha": true}))).await;
    h.state().pulls.insert(10, "sha".into());
    h.add_run(4, "queued", "pull_request", "sha", Some(10));
    h.add_run(9, "queued", "pull_request", "sha", Some(10));
    // An invalid provider response cannot establish that no job is running.
    h.state()
        .jobs
        .push(json!({"id": 90, "run_id": 9, "status": false}));

    let r = h.janitor_pass().await;
    assert_eq!((r.dedup_cancelled, r.errors), (0, 1), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn keeping_an_active_duplicate_leaves_the_cancel_budget_for_an_idle_one() {
    let h = Harness::start(with(json!({
        "dedupe_same_sha": true, "max_cancels_per_pass": 1
    })))
    .await;
    h.state().pulls.insert(10, "sha".into());
    for id in [4, 6, 9] {
        h.add_run(id, "queued", "pull_request", "sha", Some(10));
    }
    h.add_run_job(6, "active", "in_progress", Some("runner-1"));

    let r = h.janitor_pass().await;
    assert_eq!((r.dedup_cancelled, r.deferred, r.raced), (1, 0, 1), "{r:?}");
    assert_eq!(h.state().cancelled, [9]);
}

#[tokio::test]
async fn a_running_duplicate_is_kept_and_never_cancelled() {
    let h = Harness::start(with(json!({"dedupe_same_sha": true}))).await;
    h.state().pulls.insert(10, "sha".into());
    h.add_run(5, "queued", "pull_request", "sha", Some(10));
    h.add_run(7, "in_progress", "pull_request", "sha", Some(10));
    h.add_run(8, "in_progress", "pull_request", "sha", Some(10));
    h.add_run(9, "queued", "pull_request", "sha", Some(10));
    let r = h.janitor_pass().await;
    assert_eq!((r.duplicates, r.dedup_cancelled), (3, 2), "{r:?}");
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [5, 9]);
}

#[tokio::test]
async fn dispatch_and_merge_group_duplicates_are_untouched() {
    let h = Harness::start(with(json!({"dedupe_same_sha": true}))).await;
    for id in 1..=3 {
        h.add_run(id, "queued", "workflow_dispatch", "sha", None);
    }
    for id in 4..=5 {
        h.add_run(id, "queued", "merge_group", "sha", None);
    }
    h.add_run(6, "in_progress", "repository_dispatch", "sha", None);
    h.add_run(7, "queued", "repository_dispatch", "sha", None);
    let r = h.janitor_pass().await;
    assert_eq!((r.duplicates, r.dedup_cancelled), (0, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn dry_run_counts_both_kinds_and_calls_no_cancel() {
    let h = Harness::start(json!({"supersede_janitor":
        {"cancel_running": true, "dedupe_same_sha": true}}))
    .await;
    h.state().pulls.insert(10, "new".into());
    h.add_run(1, "in_progress", "pull_request", "old", Some(10));
    h.add_run(2, "queued", "pull_request", "new", Some(10));
    h.add_run(3, "queued", "pull_request", "new", Some(10));
    let r = h.janitor_pass().await;
    assert_eq!(
        (
            r.would_cancel,
            r.cancelled,
            r.cancelled_running,
            r.dedup_cancelled
        ),
        (2, 0, 0, 0),
        "{r:?}"
    );
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn totals_reach_status_and_metrics() {
    let h = Harness::start(enabled(false, 20)).await;
    h.queue_pr_run(1, 10, "old", "new");
    h.janitor_pass().await;
    h.janitor_pass().await;
    let status = h.status().await;
    assert_eq!(status["janitor"]["passes"], 2);
    assert!(status["janitor"]["since"].as_i64().unwrap() > 0);
    assert!(status["janitor"]["last_pass_at"].as_i64().unwrap() > 0);
    assert_eq!(status["janitor"]["total"]["cancelled"], 1);
    assert_eq!(status["janitor"]["last"]["cancelled"], 0);
    let metrics = h
        .http
        .get(format!("{}/metrics", h.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("borg_janitor_cancelled_total 1"),
        "{metrics}"
    );
}

const PROMOTE: &str = ".github/workflows/promote-runtime-images.yml";
const EVENT: &str = "platform_runtime_images_published";

fn branch_run(
    id: u64,
    status: &str,
    path: &str,
    branch: &str,
    sha: &str,
    created: &str,
) -> serde_json::Value {
    json!({"id": id, "status": status, "event": "pull_request", "head_sha": sha,
        "head_branch": branch, "path": path, "name": path,
        "head_repository": {"full_name": "example-org/app"}, "pull_requests": [],
        "created_at": created})
}

fn pull(number: u64, state: &str, sha: &str, closed_at: Option<&str>) -> serde_json::Value {
    json!({"number": number, "state": state, "head": {"sha": sha}, "closed_at": closed_at})
}

#[tokio::test]
async fn runs_of_closed_or_moved_pull_requests_are_cancelled_for_any_workflow() {
    // No closed_pr_workflows: the verdict comes from the branch's pull requests.
    let h = Harness::start(with(json!({"cancel_running": true}))).await;
    {
        let mut st = h.state();
        // Merged after the review run was created: the run is waste.
        st.pr_runs.push(branch_run(
            1,
            "queued",
            "review.yml",
            "feat/a",
            "a1",
            "2026-10-23T10:00:00Z",
        ));
        st.pulls_by_head.insert(
            "feat/a".into(),
            vec![pull(10, "closed", "a1", Some("2026-10-23T10:00:05Z"))],
        );
        // The `closed` event's own handler: created after the close, kept.
        st.pr_runs.push(branch_run(
            2,
            "queued",
            "teardown.yml",
            "feat/a",
            "a1",
            "2026-10-23T10:00:06Z",
        ));
        // Same second as the close: ambiguous, kept.
        st.pr_runs.push(branch_run(
            3,
            "queued",
            "review.yml",
            "feat/a",
            "a1",
            "2026-10-23T10:00:05Z",
        ));
        // Open at another head: superseded, even though GitHub listed no pull request.
        st.pr_runs.push(branch_run(
            4,
            "in_progress",
            "review.yml",
            "feat/b",
            "b1",
            "2026-10-23T10:00:00Z",
        ));
        st.pulls_by_head
            .insert("feat/b".into(), vec![pull(11, "open", "b2", None)]);
        // Reopened: an open pull request at this head keeps the run.
        st.pr_runs.push(branch_run(
            5,
            "queued",
            "review.yml",
            "feat/c",
            "c1",
            "2026-10-23T10:00:00Z",
        ));
        st.pulls_by_head.insert(
            "feat/c".into(),
            vec![
                pull(12, "open", "c1", None),
                pull(9, "closed", "c0", Some("2026-10-22T10:00:00Z")),
            ],
        );
        // No pull request on the branch at all, and a run without a creation time: kept.
        st.pr_runs.push(branch_run(
            6,
            "queued",
            "review.yml",
            "feat/d",
            "d1",
            "2026-10-23T10:00:00Z",
        ));
        st.pr_runs
            .push(branch_run(7, "queued", "review.yml", "feat/a", "a1", ""));
        // A fork's run is never looked up.
        let mut fork = branch_run(
            8,
            "queued",
            "review.yml",
            "feat/a",
            "a1",
            "2026-10-23T10:00:00Z",
        );
        fork["head_repository"] = json!({"full_name": "fork/app"});
        st.pr_runs.push(fork);
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (
            r.considered,
            r.closed_pr,
            r.superseded,
            r.cancelled,
            r.cancelled_running,
            r.errors
        ),
        (7, 1, 1, 1, 1, 0),
        "{r:?}"
    );
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [1, 4]);
}

#[tokio::test]
async fn a_refused_pull_request_read_is_one_error_and_keeps_every_run() {
    let h = Harness::start(with(json!({}))).await;
    h.require_mirror_for_pulls();
    {
        let mut st = h.state();
        for id in 1..=3 {
            st.pr_runs.push(branch_run(
                id,
                "queued",
                "review.yml",
                &format!("feat/{id}"),
                "a1",
                "2026-10-23T10:00:00Z",
            ));
            st.pulls_by_head.insert(
                format!("feat/{id}"),
                vec![pull(id, "closed", "a1", Some("2026-10-23T10:00:05Z"))],
            );
        }
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.considered, r.cancelled, r.errors), (0, 0, 1), "{r:?}");
    assert!(h.state().cancelled.is_empty());

    // With compare_auth the same reads go through with the mirror token.
    let mut cfg = with(json!({}));
    cfg["supersede_janitor"]["compare_auth"] = json!({"app_id": "12345", "repositories": ["app"]});
    let h = Harness::start(cfg).await;
    h.require_mirror_for_pulls();
    {
        let mut st = h.state();
        for id in 1..=3 {
            st.pr_runs.push(branch_run(
                id,
                "queued",
                "review.yml",
                &format!("feat/{id}"),
                "a1",
                "2026-10-23T10:00:00Z",
            ));
            st.pulls_by_head.insert(
                format!("feat/{id}"),
                vec![pull(id, "closed", "a1", Some("2026-10-23T10:00:05Z"))],
            );
        }
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.considered, r.closed_pr, r.cancelled, r.errors),
        (3, 3, 3, 0),
        "{r:?}"
    );
}

#[tokio::test]
async fn a_refused_compare_is_one_error_per_pass() {
    let h = Harness::start(promotions(false, json!({}))).await;
    h.state().compare_needs_contents = true;
    for (id, sha) in [(1, 'a'), (2, 'b'), (3, 'c')] {
        h.add_promotion_run(promo(id, "queued", None, sha, "memory", 3600));
        ahead(&h, sha, 'f');
    }
    h.add_promotion_run(promo(9, "in_progress", None, 'f', "memory", 600));
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.promotion_considered, r.promotion_cancelled, r.errors),
        (3, 0, 1),
        "{r:?}"
    );
}

fn sha(c: char) -> String {
    c.to_string().repeat(40)
}

fn ago(secs: i64) -> String {
    (time::OffsetDateTime::now_utc() - time::Duration::seconds(secs))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

fn promo(
    id: u64,
    status: &str,
    conclusion: Option<&str>,
    c: char,
    services: &str,
    age: i64,
) -> serde_json::Value {
    json!({
        "id": id, "workflow_id": 7, "path": PROMOTE, "status": status,
        "conclusion": conclusion, "event": "repository_dispatch",
        "head_sha": "main", "pull_requests": [],
        "created_at": ago(age),
        "display_title": format!(
            "Promote runtime images sha-{} services={services} dex-governance=false source-event={EVENT} source-run=1",
            sha(c)
        ),
    })
}

fn promotions(dry_run: bool, extra: serde_json::Value) -> serde_json::Value {
    let mut block = json!({
        "repo": "o/k8s", "workflow": PROMOTE, "dry_run": dry_run,
        "source_repos": {EVENT: "o/mono"}, "sweep_secs": 0,
    });
    block
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    json!({"supersede_janitor": {"dry_run": false, "superseded_promotions": [block]}})
}

fn ahead(h: &Harness, base: char, head: char) {
    h.state()
        .compares
        .insert(format!("{}...{}", sha(base), sha(head)), "ahead".into());
}

#[tokio::test]
async fn metadata_ineligible_promotions_read_no_job_pages() {
    for scenario in ["unmapped", "uncovered", "queued_successor", "stale_started"] {
        let extra = if scenario == "unmapped" {
            json!({"source_repos": {}})
        } else {
            json!({})
        };
        let h = Harness::start(promotions(false, extra)).await;
        h.add_promotion_run(promo(
            1,
            if scenario == "stale_started" {
                "in_progress"
            } else {
                "queued"
            },
            None,
            'a',
            "memory",
            7 * 24 * 3600,
        ));
        h.add_promotion_run(promo(
            2,
            if scenario == "queued_successor" {
                "queued"
            } else {
                "in_progress"
            },
            None,
            'b',
            if scenario == "uncovered" {
                "grid"
            } else {
                "memory"
            },
            60,
        ));
        let r = h.janitor_pass().await;
        assert_eq!(
            (r.promotion_cancelled, r.errors),
            (0, 0),
            "{scenario}: {r:?}"
        );
        assert_eq!(r.promotion_unprovable, u32::from(scenario == "unmapped"));
        let st = h.state();
        for id in [1, 2] {
            assert!(
                !st.http_requests
                    .contains_key(&format!("/repos/o/k8s/actions/runs/{id}/jobs")),
                "{scenario}: job inventory for metadata-ineligible run {id}"
            );
        }
        assert!(st.cancelled.is_empty());
    }
}

#[tokio::test]
async fn a_pending_promotion_yields_to_a_started_newer_run_of_its_services() {
    let h = Harness::start(promotions(false, json!({}))).await;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory,ingest", 600));
    // Other service set, and a newer run that has not started: both kept.
    h.add_promotion_run(promo(3, "queued", None, 'c', "grid", 3600));
    h.add_promotion_run(promo(4, "queued", None, 'd', "grid", 60));
    // Same services but not a promotion: never examined.
    h.add_run(5, "queued", "workflow_run", "main", None);
    ahead(&h, 'a', 'b');
    ahead(&h, 'c', 'd');

    let r = h.janitor_pass().await;
    assert_eq!(
        (r.promotion_superseded, r.promotion_cancelled, r.errors),
        (1, 1, 0),
        "{r:?}"
    );
    assert_eq!(h.state().cancelled, [1]);
}

#[tokio::test]
async fn a_run_waiting_in_apply_is_never_superseded_by_a_newer_receipt() {
    // 2026-11-02: k8s 41392061823 (the platform-api read fix) waited on its
    // publication lock and was cancelled when 41392484470 merely started.
    for apply_status in ["queued", "pending", "waiting"] {
        let h = Harness::start(promotions(false, json!({}))).await;
        h.add_promotion_run(promo(1, "pending", None, 'a', "platform-api", 600));
        h.add_run_job(1, "resolve-lane-contract", "completed", Some("arc-light-1"));
        h.add_run_job(
            1,
            "prepare-platform-production",
            "completed",
            Some("promotion-gce-02-1"),
        );
        h.add_run_job(1, "apply-platform-production", apply_status, None);
        h.add_promotion_run(promo(2, "in_progress", None, 'b', "platform-api", 60));
        ahead(&h, 'a', 'b');
        let r = h.janitor_pass().await;
        assert_eq!(
            (r.promotion_superseded, r.promotion_cancelled, r.errors),
            (0, 0, 0),
            "{apply_status}: {r:?}"
        );
        assert!(h.state().cancelled.is_empty(), "{apply_status}");
    }
}

#[tokio::test]
async fn two_receipts_before_apply_keep_only_the_newer() {
    let h = Harness::start(promotions(false, json!({}))).await;
    // The older run is still preparing: no apply job yet, so latest wins.
    h.add_promotion_run(promo(1, "pending", None, 'a', "platform-api", 600));
    h.add_run_job(1, "resolve-lane-contract", "completed", Some("arc-light-1"));
    h.add_run_job(1, "prepare-platform-production", "queued", None);
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "platform-api", 60));
    ahead(&h, 'a', 'b');
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.promotion_superseded, r.promotion_cancelled),
        (1, 1),
        "{r:?}"
    );
    assert_eq!(h.state().cancelled, [1]);
    assert_eq!(
        h.state()
            .http_requests
            .get("/repos/o/k8s/actions/runs/1/jobs")
            .copied(),
        Some(1),
        "actionable metadata still requires the live mutation/apply job guards",
    );
}

#[tokio::test]
async fn an_unproven_successor_never_cancels() {
    let h = Harness::start(promotions(false, json!({}))).await;
    // The compare answers 404: ancestry is unproven, the run is kept.
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_cancelled, r.errors), (0, 1), "{r:?}");

    // A newer run behind the older one is not a successor either.
    let h = Harness::start(promotions(false, json!({}))).await;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    h.state()
        .compares
        .insert(format!("{}...{}", sha('a'), sha('b')), "behind".into());
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_cancelled, r.errors), (0, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn an_event_without_a_source_repository_is_kept() {
    let h = Harness::start(promotions(false, json!({"source_repos": {}}))).await;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.promotion_unprovable, r.promotion_cancelled),
        (1, 0),
        "{r:?}"
    );
}

#[tokio::test]
async fn an_applied_run_is_only_cancelled_when_stale_and_then_forced() {
    let week = 7 * 24 * 3600;
    let h = Harness::start(promotions(false, json!({"force_cancel_after_mins": 0}))).await;
    // Applied, waiting on verification for a week; a newer run succeeded.
    h.add_promotion_run(promo(1, "in_progress", None, 'a', "memory", week));
    h.add_run_job(
        1,
        "apply-platform-production",
        "completed",
        Some("promotion-gce-01-1"),
    );
    h.add_run_job(
        1,
        "verify-direct-promotion",
        "in_progress",
        Some("gha-runner-pve50-e"),
    );
    // Applied but young: the pending rule never covers an applied run.
    h.add_promotion_run(promo(2, "queued", None, 'a', "ingest", 600));
    h.add_run_job(
        2,
        "apply-platform-production",
        "completed",
        Some("promotion-gce-01-2"),
    );
    h.add_promotion_run(promo(
        3,
        "completed",
        Some("success"),
        'b',
        "memory,ingest",
        300,
    ));
    h.add_promotion_run(promo(4, "in_progress", None, 'c', "ingest", 60));
    ahead(&h, 'a', 'b');
    ahead(&h, 'a', 'c');
    h.state().stuck_on_cancel.push(1);

    let r = h.janitor_pass().await;
    assert_eq!(
        (
            r.promotion_stale,
            r.promotion_superseded,
            r.promotion_cancelled
        ),
        (1, 0, 1),
        "{r:?}"
    );
    assert_eq!(h.state().cancelled, [1]);

    // The cancel did not take: the next pass force-cancels and does not
    // cancel it again.
    let r = h.janitor_pass().await;
    assert_eq!((r.force_cancelled, r.promotion_cancelled), (1, 0), "{r:?}");
    assert_eq!(h.state().force_cancelled, [1]);
    assert_eq!(h.state().cancelled, [1]);
}

#[tokio::test]
async fn a_running_mutation_job_is_never_interrupted() {
    let h = Harness::start(promotions(false, json!({}))).await;
    h.add_promotion_run(promo(1, "in_progress", None, 'a', "memory", 7 * 24 * 3600));
    h.add_run_job(
        1,
        "rollback-verified-bad",
        "in_progress",
        Some("promotion-gce-01-1"),
    );
    h.add_promotion_run(promo(2, "completed", Some("success"), 'b', "memory", 300));
    ahead(&h, 'a', 'b');
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_cancelled, r.promotion_stale), (0, 0), "{r:?}");
}

#[tokio::test]
async fn a_nameless_queued_run_without_jobs_is_dropped_after_the_ghost_age() {
    let h = Harness::start(promotions(false, json!({}))).await;
    let mut old = promo(1, "queued", None, 'a', "memory", 15 * 24 * 3600);
    old["display_title"] = json!(EVENT);
    h.add_promotion_run(old);
    let mut with_jobs = promo(2, "queued", None, 'a', "memory", 15 * 24 * 3600);
    with_jobs["display_title"] = json!(EVENT);
    h.add_promotion_run(with_jobs);
    h.add_run_job(2, "resolve-lane-contract", "queued", None);
    let mut young = promo(3, "queued", None, 'a', "memory", 3600);
    young["display_title"] = json!(EVENT);
    h.add_promotion_run(young);
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_ghost, r.promotion_cancelled), (1, 1), "{r:?}");
    assert_eq!(h.state().cancelled, [1]);
}

#[tokio::test]
async fn dry_run_promotion_rules_cancel_nothing() {
    let h = Harness::start(promotions(true, json!({}))).await;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    ahead(&h, 'a', 'b');
    let r = h.janitor_pass().await;
    assert_eq!((r.would_cancel, r.promotion_cancelled), (1, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());
}

#[tokio::test]
async fn compares_use_the_contents_credential_when_the_janitor_token_cannot_read() {
    // Without compare_auth the 403 keeps the run (unproven) and counts an error.
    let h = Harness::start(promotions(false, json!({}))).await;
    h.state().compare_needs_contents = true;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    ahead(&h, 'a', 'b');
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_cancelled, r.errors), (0, 1), "{r:?}");

    let mut cfg = promotions(false, json!({}));
    cfg["supersede_janitor"]["compare_auth"] = json!({"app_id": "12345", "repositories": ["mono"]});
    let h = Harness::start(cfg).await;
    h.state().compare_needs_contents = true;
    h.add_promotion_run(promo(1, "queued", None, 'a', "memory", 3600));
    h.add_promotion_run(promo(2, "in_progress", None, 'b', "memory", 600));
    ahead(&h, 'a', 'b');
    let r = h.janitor_pass().await;
    assert_eq!((r.promotion_cancelled, r.errors), (1, 0), "{r:?}");
    let st = h.state();
    assert_eq!(st.compare_tokens, [support::MIRROR_TOKEN]);
    assert_eq!(
        st.scoped_requests[0]["permissions"],
        json!({"contents": "read", "pull_requests": "read"})
    );
    assert_eq!(st.scoped_requests[0]["repositories"], json!(["mono"]));
}

#[tokio::test]
async fn merge_group_runs_whose_queue_branch_is_gone_are_cancelled() {
    let h = Harness::start(with(json!({
        "cancel_running": true,
        "dead_merge_queue_runs": true
    })))
    .await;
    let mg = |id: u64, status: &str, branch: &str| {
        json!({"id": id, "status": status, "event": "merge_group", "head_sha": "a",
            "head_branch": branch, "head_repository": {"full_name": "example-org/app"},
            "pull_requests": []})
    };
    {
        let mut st = h.state();
        st.branches
            .push("gh-readonly-queue/main/pr-3-live".to_owned());
        // Gone: the queue entry merged.
        st.pr_runs
            .push(mg(1, "queued", "gh-readonly-queue/main/pr-1-merged"));
        // Gone and running: cancelled because cancel_running is set.
        st.pr_runs
            .push(mg(2, "in_progress", "gh-readonly-queue/main/pr-2-merged"));
        // Still in the queue: kept.
        st.pr_runs
            .push(mg(3, "queued", "gh-readonly-queue/main/pr-3-live"));
        // A merge group on some other branch shape: never touched.
        st.pr_runs.push(mg(4, "queued", "main"));
        // A fork's head: never touched.
        let mut fork = mg(5, "queued", "gh-readonly-queue/main/pr-5-gone");
        fork["head_repository"] = json!({"full_name": "someone/fork"});
        st.pr_runs.push(fork);
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (
            r.dead_merge_group,
            r.cancelled,
            r.cancelled_running,
            r.errors
        ),
        (2, 1, 1, 0),
        "{r:?}"
    );
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [1, 2]);
}

#[tokio::test]
async fn dead_merge_queue_runs_are_opt_in_and_unreadable_refs_keep_runs() {
    let mg = json!({"id": 1, "status": "queued", "event": "merge_group", "head_sha": "a",
        "head_branch": "gh-readonly-queue/main/pr-1-x",
        "head_repository": {"full_name": "example-org/app"}, "pull_requests": []});
    // Off by default.
    let h = Harness::start(with(json!({"dedupe_same_sha": true}))).await;
    h.state().pr_runs.push(mg.clone());
    let r = h.janitor_pass().await;
    assert_eq!((r.dead_merge_group, r.cancelled), (0, 0), "{r:?}");

    // On, but the ref read fails: the run is kept and the error counted.
    let h = Harness::start(with(json!({"dead_merge_queue_runs": true}))).await;
    {
        let mut st = h.state();
        st.pr_runs.push(mg);
        st.refs_fail = true;
    }
    let r = h.janitor_pass().await;
    assert_eq!(
        (r.dead_merge_group, r.cancelled, r.errors),
        (0, 0, 1),
        "{r:?}"
    );
    assert!(h.state().cancelled.is_empty());
}

#[cfg(borg_mono)]
#[test]
fn the_deployed_queen_config_places_promotion_gates_on_the_deploy_lane() {
    // dx-corp/k8s runs its promotion gate jobs on this label: they must be
    // deploy demand, so they never queue behind main or pull-request CI, and
    // only drones that already take main work (deploy trust) may run them.
    use borg::classes::{Class, Scope, Trust};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let text = std::fs::read_to_string(root.join("config/borg/queen.json")).unwrap();
    let config = borg::config::QueenConfig::from_json(&text).expect("queen.json parses");
    // Promotion gates (light), promotion verification gates (medium) and a
    // promotion's own native smoke (light): the deploy-scope aliases named
    // `*-deploy`. The names are the deployment's, so they come from its file.
    let raw: serde_json::Value = serde_json::from_str(&text).unwrap();
    let gates: Vec<(String, Class)> = raw["classes"]["aliases"]
        .as_object()
        .expect("queen.json declares class aliases")
        .iter()
        .filter(|(label, alias)| label.ends_with("-deploy") && alias["scope"] == "deploy")
        .map(|(label, alias)| {
            let class = match alias["class"].as_str() {
                Some("light") => Class::Light,
                Some("medium") => Class::Medium,
                other => panic!("{label} is a {other:?} promotion gate"),
            };
            (label.clone(), class)
        })
        .collect();
    let count = |class: Class| gates.iter().filter(|(_, c)| *c == class).count();
    assert_eq!(
        (count(Class::Light), count(Class::Medium)),
        (2, 2),
        "{gates:?}"
    );
    for (label, class) in gates.iter().map(|(label, class)| (label.as_str(), *class)) {
        assert_eq!(
            config.classes.parse_label(label),
            Some((class, Scope::Deploy))
        );
        assert!(
            config
                .classes
                .runner_labels_for(class, Scope::Deploy, Trust::Deploy)
                .iter()
                .any(|l| l == label),
            "a deploy drone's {class:?} deploy runner answers {label}"
        );
        for scope in [Scope::Main, Scope::Pr] {
            assert!(
                !config
                    .classes
                    .runner_labels_for(class, scope, Trust::Shared)
                    .iter()
                    .any(|l| l == label),
                "a shared {scope:?} runner never takes {label}"
            );
        }
    }
    // No wider placement than the main label it replaces: every drone that
    // admits deploy demand already admits main demand, except deploy-only.
    assert!(!Trust::Shared.admits(Scope::Deploy));
    assert!(!Trust::PrOnly.admits(Scope::Deploy));
    assert!(Trust::Deploy.admits(Scope::Main));
}

#[tokio::test]
async fn a_replay_goes_only_when_its_pull_request_closed_or_moved_on() {
    let h = Harness::start(with(
        json!({"cancel_running": true, "closed_pr_workflows": ["pr-gates"]}),
    ))
    .await;
    let (head, newer) = ("a".repeat(40), "b".repeat(40));
    let replay = |id: u64, status: &str, event: &str, title: String| {
        json!({"id": id, "status": status, "event": event, "head_sha": "main",
            "head_branch": "main", "display_title": title, "pull_requests": []})
    };
    let of = |pr: u64| format!("replay for #{pr} {head}");
    {
        let mut st = h.state();
        for (pr, at, state) in [
            (10, &head, "open"),
            (11, &newer, "open"),
            (12, &head, "closed"),
        ] {
            st.pulls.insert(pr, at.clone());
            st.pull_fields.insert(pr, json!({"state": state}));
        }
        st.pr_runs.extend([
            // Still needed: the pull request is open at this head.
            replay(1, "in_progress", "workflow_dispatch", of(10)),
            replay(2, "queued", "workflow_dispatch", of(11)),
            replay(3, "in_progress", "workflow_dispatch", of(12)),
            // The pull request cannot be read.
            replay(4, "queued", "workflow_dispatch", of(13)),
            // Not replays: a person's dispatch, a short head, main's own run.
            replay(5, "queued", "workflow_dispatch", "pr-gates".into()),
            replay(
                6,
                "queued",
                "workflow_dispatch",
                "replay for #12 abc".into(),
            ),
            replay(7, "queued", "push", of(12)),
        ]);
    }
    let r = h.janitor_pass().await;
    assert_eq!((r.considered, r.closed_pr, r.errors), (4, 2, 1), "{r:?}");
    let mut cancelled = h.state().cancelled.clone();
    cancelled.sort_unstable();
    assert_eq!(cancelled, [2, 3]);
}
