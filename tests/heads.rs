//! The head watcher against real git repositories: seeding, changes, a
//! source that cannot be read, and a queen restart.

use std::path::Path;
use std::process::Command;

use serde_json::json;
use time::OffsetDateTime;

use crate::support::Harness;

fn git(dir: &Path, args: &[&str]) -> String {
    #[allow(
        clippy::disallowed_methods,
        reason = "test fixture: scratch git repositories built with the real git binary"
    )]
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.test",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn commit(dir: &Path, message: &str) -> String {
    git(dir, &["commit", "-q", "--allow-empty", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

fn repo() -> (tempfile::TempDir, String) {
    let tmp = tempfile::tempdir().unwrap();
    git(tmp.path(), &["init", "-q", "-b", "main"]);
    let first = commit(tmp.path(), "first");
    git(tmp.path(), &["update-ref", "refs/pull/1/head", &first]);
    // Not asked for, so never tracked.
    git(tmp.path(), &["update-ref", "refs/pull/1/merge", &first]);
    (tmp, first)
}

fn cfg(urls: &[&str]) -> serde_json::Value {
    json!({"heads": {"repo": "example-org/app", "urls": urls, "poll_secs": 1}})
}

async fn pass(h: &Harness) {
    h.queen.heads_pass(OffsetDateTime::now_utc()).await.unwrap();
}

#[tokio::test]
async fn heads_are_seeded_then_each_change_is_logged_and_shown() {
    let (tmp, first) = repo();
    let url = tmp.path().to_str().unwrap();
    let h = Harness::start(cfg(&[url])).await;
    assert_eq!(h.status().await["heads"]["source"], json!(null));

    pass(&h).await;
    let store = h.queen.store();
    assert!(store.head_changes_after(0, 100).await.unwrap().is_empty());
    let status = h.status().await;
    assert_eq!(
        (&status["heads"]["tracked"], &status["heads"]["source"]),
        (&json!(2), &json!(url))
    );
    assert_eq!(status["heads"]["last_error"], json!(null));

    // A push to main and a new pull request.
    let second = commit(tmp.path(), "second");
    git(tmp.path(), &["update-ref", "refs/pull/2/head", &second]);
    pass(&h).await;
    pass(&h).await;
    let log = store.head_changes_after(0, 100).await.unwrap();
    let seen: Vec<_> = log
        .iter()
        .map(|c| {
            (
                c.ref_name.as_str(),
                c.old_sha.as_deref(),
                c.new_sha.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            (
                "refs/heads/main",
                Some(first.as_str()),
                Some(second.as_str())
            ),
            ("refs/pull/2/head", None, Some(second.as_str())),
        ]
    );
    assert_eq!(borg::heads::pull_of(&log[1].ref_name), Some(2));
    let status = h.status().await;
    assert_eq!(
        (&status["heads"]["tracked"], &status["heads"]["changes"]),
        (&json!(3), &json!(2))
    );
}

#[tokio::test]
async fn an_unreadable_source_falls_back_and_changes_nothing_when_none_answers() {
    let (tmp, first) = repo();
    let good = tmp.path().to_str().unwrap().to_owned();
    let gone = tmp.path().join("no-such-repo");
    let gone = gone.to_str().unwrap();

    // The preferred source is down: the next one answers, and status says so.
    let h = Harness::start(cfg(&[gone, &good])).await;
    pass(&h).await;
    let status = h.status().await;
    assert_eq!(status["heads"]["source"], json!(good));
    let why = status["heads"]["last_error"].as_str().unwrap();
    assert!(why.starts_with("source 1: "), "{why}");

    // Every source is down: the stored heads stay, nothing is logged, and
    // the pass is not an error.
    let down = Harness::start(cfg(&[gone])).await;
    let store = down.queen.store();
    let known = [("refs/heads/main".to_owned(), first.clone())]
        .into_iter()
        .collect();
    store
        .apply_heads("example-org/app", &known, 1)
        .await
        .unwrap();
    pass(&down).await;
    assert_eq!(
        store
            .watched_head("example-org/app", "refs/heads/main")
            .await
            .unwrap(),
        Some(first)
    );
    assert!(store.head_changes_after(0, 100).await.unwrap().is_empty());
    let status = down.status().await;
    assert_eq!(status["heads"]["last_ok_at"], json!(null));
    assert!(status["heads"]["last_error"].as_str().is_some());
}

#[tokio::test]
async fn a_head_that_moved_while_the_queen_was_down_is_logged_after_the_restart() {
    let (tmp, first) = repo();
    let url = tmp.path().to_str().unwrap();
    let db = tempfile::tempdir().unwrap();
    let path = db.path().join("queen.db");

    let before = Harness::start_file(cfg(&[url]), &path).await;
    pass(&before).await;
    drop(before);

    let second = commit(tmp.path(), "pushed while down");
    let after = Harness::start_file(cfg(&[url]), &path).await;
    pass(&after).await;
    let log = after
        .queen
        .store()
        .head_changes_after(0, 100)
        .await
        .unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(
        (log[0].old_sha.as_deref(), log[0].new_sha.as_deref()),
        (Some(first.as_str()), Some(second.as_str()))
    );
}

#[tokio::test]
async fn the_watcher_is_off_by_default() {
    let h = Harness::start(json!({})).await;
    pass(&h).await;
    assert_eq!(h.status().await["heads"], json!(null));
}
