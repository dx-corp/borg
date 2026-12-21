//! Runs of conflicting pull requests are parked and come back on their own.

use crate::support;

use serde_json::{Value, json};
use support::Harness;

const GATES: &str = ".github/workflows/pr-gates.yml";

async fn harness(extra: Value) -> Harness {
    let mut j = json!({"dry_run": false, "conflicting_pr_workflows": [GATES]});
    j.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    Harness::start(json!({"supersede_janitor": j})).await
}

/// A queued run of `path` for `pr` at `sha`, the pull request's head.
fn add(h: &Harness, id: u64, pr: u64, sha: &str, fields: Value) {
    let repo = h.queen.config().repos[0].clone();
    let mut run = json!({
        "id": id, "workflow_id": 1, "status": "queued", "event": "pull_request",
        "path": GATES, "head_sha": sha, "head_branch": format!("fix/{pr}"),
        "head_repository": {"full_name": repo}, "run_attempt": 1,
        "pull_requests": [{"number": pr}]
    });
    run.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let mut st = h.state();
    st.pulls.insert(pr, sha.to_owned());
    st.pr_runs.push(run);
}

fn dirty() -> Value {
    json!({"mergeable": false, "mergeable_state": "dirty"})
}

fn clean() -> Value {
    json!({"mergeable": true, "mergeable_state": "blocked"})
}

/// GitHub's record of run `id` once its cancel finished.
fn finish(h: &Harness, id: u64, conclusion: &str, attempt: u64) {
    let mut st = h.state();
    st.pr_runs.retain(|r| r["id"].as_u64() != Some(id));
    st.pr_runs.push(json!({
        "id": id, "status": "completed", "event": "pull_request", "head_sha": "x",
        "conclusion": conclusion, "run_attempt": attempt
    }));
}

async fn parked(h: &Harness) -> Vec<u64> {
    let rows = h.queen.store().parked_runs().await.unwrap();
    rows.iter().map(|r| r.run_id).collect()
}

#[tokio::test]
async fn a_conflicting_run_is_parked_and_rerun_when_the_same_head_merges_again() {
    let h = harness(json!({})).await;
    add(&h, 1, 10, "a", json!({}));
    h.state().pull_fields.insert(10, dirty());

    assert_eq!(h.conflict_pass().await.parked, 1);
    assert_eq!(h.state().cancelled, [1]);
    assert_eq!(parked(&h).await, [1]);

    // Still conflicting, then unknown: it waits.
    finish(&h, 1, "cancelled", 1);
    assert_eq!(h.conflict_pass().await.waiting, 1);
    h.state().pull_fields.insert(10, json!({"mergeable": null}));
    assert_eq!(h.conflict_pass().await.waiting, 1);
    assert!(h.state().run_reruns.is_empty());

    // Main moved and the head merges again. A refused re-run is tried again.
    h.state().pull_fields.insert(10, clean());
    h.state().rerun_status.insert(1, 403);
    assert_eq!(h.conflict_pass().await.errors, 1);
    assert_eq!(parked(&h).await, [1]);
    h.state().rerun_status.clear();
    assert_eq!(h.conflict_pass().await.resumed, 1);
    assert_eq!(h.state().run_reruns, [1]);
    assert!(parked(&h).await.is_empty());

    h.conflict_pass().await;
    assert_eq!(h.state().run_reruns, [1], "resumed once");
    let status = h.status().await;
    assert_eq!(status["janitor"]["conflicts_total"]["resumed"], json!(1));
}

/// The sweep of 2026-12-21 cancelled the current CI of about 36 pull requests
/// that had nothing wrong with them.
#[tokio::test]
async fn current_heads_of_pull_requests_without_a_conflict_are_never_cancelled() {
    let h = harness(json!({"max_cancels_per_pass": 50})).await;
    for pr in 1..=36 {
        add(&h, pr, pr, &format!("sha{pr}"), json!({}));
        let fields = match pr % 6 {
            0 => clean(),
            // GitHub has not worked it out.
            1 => json!({"mergeable": null, "mergeable_state": "unknown"}),
            // Checks are red or missing, the branch is behind, or a draft.
            2 => json!({"mergeable": true, "mergeable_state": "unstable"}),
            3 => json!({"mergeable": true, "mergeable_state": "behind"}),
            4 => json!({"mergeable": false, "mergeable_state": "blocked"}),
            _ => json!({}),
        };
        h.state().pull_fields.insert(pr, fields);
    }
    // One of the 36 cannot be read at all.
    h.state().pulls.remove(&36);
    let r = h.conflict_pass().await;
    assert_eq!((r.parked, r.errors), (0, 1), "{r:?}");
    assert!(h.state().cancelled.is_empty());
    assert!(parked(&h).await.is_empty());
}

#[tokio::test]
async fn only_listed_same_repository_pull_request_runs_with_no_running_job_are_parked() {
    let h = harness(json!({})).await;
    for (id, fields) in [
        (1, json!({"event": "push"})),
        (2, json!({"event": "merge_group"})),
        (3, json!({"event": "workflow_dispatch"})),
        (4, json!({"path": ".github/workflows/publish.yml"})),
        (5, json!({"head_branch": "mergify/merge-queue/abc"})),
        (6, json!({"head_repository": {"full_name": "someone/fork"}})),
        (7, json!({"pull_requests": []})),
        (8, json!({"head_sha": "older"})),
        (9, json!({})),
    ] {
        add(&h, id, id, "a", fields);
        h.state().pull_fields.insert(id, dirty());
    }
    h.add_run_job(9, "shard", "in_progress", Some("r"));
    h.add_run_job(9, "other", "queued", None);
    let r = h.conflict_pass().await;
    assert_eq!((r.parked, r.errors), (0, 0), "{r:?}");
    assert!(h.state().cancelled.is_empty());

    // Its running job is done; the queued one would only wait.
    h.state().jobs[0]["status"] = json!("completed");
    assert_eq!(h.conflict_pass().await.parked, 1);
    assert_eq!(h.state().cancelled, [9]);
}

#[tokio::test]
async fn a_new_head_a_close_or_someone_elses_rerun_drops_the_row() {
    let h = harness(json!({})).await;
    for pr in 1..=4 {
        add(&h, pr, pr, "a", json!({}));
        h.state().pull_fields.insert(pr, dirty());
    }
    assert_eq!(h.conflict_pass().await.parked, 4);
    for id in 1..=4 {
        finish(&h, id, "cancelled", 1);
    }
    finish(&h, 3, "failure", 2);
    finish(&h, 4, "success", 1);
    h.state().pulls.insert(1, "b".into());
    h.state().pull_fields.insert(1, clean());
    h.state().pull_fields.insert(2, json!({"state": "closed"}));
    h.state().pull_fields.insert(3, clean());
    h.state().pull_fields.insert(4, clean());
    let r = h.conflict_pass().await;
    assert_eq!((r.dropped, r.resumed), (4, 0), "{r:?}");
    assert!(h.state().run_reruns.is_empty());
    assert!(parked(&h).await.is_empty());
}

#[tokio::test]
async fn a_cancel_that_did_not_happen_leaves_no_row_and_a_pass_is_bounded() {
    let h = harness(json!({"max_cancels_per_pass": 50})).await;
    add(&h, 1, 1, "a", json!({}));
    h.state().uncancellable.push(1);
    h.state().pull_fields.insert(1, dirty());
    assert_eq!(h.conflict_pass().await.parked, 0);
    assert!(parked(&h).await.is_empty());

    for pr in 2..=20 {
        add(&h, pr, pr, "a", json!({}));
        h.state().pull_fields.insert(pr, dirty());
    }
    h.state().uncancellable.clear();
    assert_eq!(h.conflict_pass().await.parked, 10);
}

#[tokio::test]
async fn dry_run_and_an_empty_list_cancel_nothing() {
    for extra in [
        json!({"dry_run": true}),
        json!({"conflicting_pr_workflows": []}),
    ] {
        let h = harness(extra.clone()).await;
        add(&h, 1, 1, "a", json!({}));
        h.state().pull_fields.insert(1, dirty());
        let r = h.conflict_pass().await;
        assert_eq!(r.would_park, u32::from(extra["dry_run"] == json!(true)));
        assert!(h.state().cancelled.is_empty());
        assert!(parked(&h).await.is_empty());
    }
}
