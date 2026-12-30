//! The queen's git copy over HTTP, driven by a real `git` client: who may
//! read, who may push, and where a push may land.

use std::path::Path;

use crate::support;
use borg::enroll;
use serde_json::json;
use support::Harness;

/// Run `git` in `dir`, presenting `token` when given. Never prompts.
async fn git(dir: &Path, token: Option<&str>, args: &[&str]) -> (bool, String) {
    #[allow(
        clippy::disallowed_methods,
        reason = "fixed git commands against this test's own queen and temporary repositories"
    )]
    let mut command = tokio::process::Command::new("git");
    command
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.email=ci@example.test", "-c", "user.name=CI"])
        .args(["-c", "credential.helper="])
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    if let Some(token) = token {
        command.args([
            "-c",
            &format!("http.extraheader=Authorization: Bearer {token}"),
        ]);
    }
    let out = command.args(args).output().await.unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text.trim().to_owned())
}

async fn ok(dir: &Path, token: Option<&str>, args: &[&str]) -> String {
    let (success, text) = git(dir, token, args).await;
    assert!(success, "git {args:?}: {text}");
    text
}

struct Copy {
    h: Harness,
    _root: tempfile::TempDir,
    work: std::path::PathBuf,
    upstream: std::path::PathBuf,
    url: String,
    /// The first commit on `main`.
    one: String,
}

/// A queen with a git copy of `example-org/app` that has followed an
/// upstream holding one commit.
async fn copy() -> Copy {
    let root = tempfile::tempdir().unwrap();
    let upstream = root.path().join("upstream/example-org/app.git");
    let work = root.path().join("work");
    std::fs::create_dir_all(&upstream).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    ok(
        &upstream,
        None,
        &["init", "--bare", "--quiet", "-b", "main", "."],
    )
    .await;
    ok(&work, None, &["init", "--quiet", "-b", "main", "."]).await;
    ok(
        &work,
        None,
        &["commit", "--allow-empty", "-m", "one", "--quiet"],
    )
    .await;
    let up = upstream.to_str().unwrap().to_owned();
    ok(&work, None, &["push", "--quiet", &up, "main:main"]).await;
    let one = ok(&work, None, &["rev-parse", "HEAD"]).await;

    let h = Harness::start(json!({"git_copy": {
        "root": root.path().join("copy"),
        "repositories": ["example-org/app"],
        "upstream_base": root.path().join("upstream"),
    }}))
    .await;
    h.queen
        .git_copy()
        .unwrap()
        .follow("example-org/app", None)
        .await
        .unwrap();
    let url = format!("{}/git/example-org/app.git", h.url);
    Copy {
        h,
        _root: root,
        work,
        upstream,
        url,
        one,
    }
}

#[tokio::test]
async fn a_drone_reads_the_copy_with_the_token_from_its_heartbeat() {
    let c = copy().await;
    let drone = c.h.enroll("d1").await;
    let body = c.h.heartbeat_with(&drone, json!({})).await;
    let read = body["git_copy_token"].as_str().unwrap().to_owned();
    assert_eq!(read.len(), 64);

    let refs = ok(&c.work, Some(&read), &["ls-remote", &c.url]).await;
    assert!(
        refs.contains(&format!("{}\trefs/heads/main", c.one)),
        "{refs}"
    );

    // What a drone's mirror does: one commit, by id, into an empty repository.
    let mirror = c.work.join("../mirror");
    std::fs::create_dir_all(&mirror).unwrap();
    ok(&mirror, None, &["init", "--bare", "--quiet", "."]).await;
    ok(
        &mirror,
        Some(&read),
        &["fetch", "--no-tags", "--quiet", &c.url, &c.one],
    )
    .await;
    ok(
        &mirror,
        None,
        &["cat-file", "-e", &format!("{}^{{commit}}", c.one)],
    )
    .await;

    for (who, token) in [
        ("nobody", None),
        ("a wrong token", Some("0".repeat(64))),
        // The drone's own token is not a read credential: drones present the
        // read token, which is all a job on the host could ever observe.
        ("the drone token", Some(drone.clone())),
    ] {
        let (success, text) = git(&c.work, token.as_deref(), &["ls-remote", &c.url]).await;
        assert!(!success, "{who} must not read: {text}");
    }
    let other = format!("{}/git/example-org/other.git", c.h.url);
    assert!(!git(&c.work, Some(&read), &["ls-remote", &other]).await.0);

    // A queen without the copy configured sends no token and serves nothing.
    let off = Harness::start(json!({})).await;
    let token = off.enroll("d1").await;
    let body = off.heartbeat_with(&token, json!({})).await;
    assert!(body.get("git_copy_token").is_none(), "{body}");
    let url = format!("{}/git/example-org/app.git", off.url);
    assert!(!git(&c.work, Some(&read), &["ls-remote", &url]).await.0);
}

#[tokio::test]
async fn only_a_client_can_push_and_only_under_refs_push() {
    let c = copy().await;
    let drone = c.h.enroll("d1").await;
    let body = c.h.heartbeat_with(&drone, json!({})).await;
    let read = body["git_copy_token"].as_str().unwrap().to_owned();
    let client = enroll::new_token();
    c.h.queen
        .store()
        .enroll_client("agent", &enroll::hash_token(&client), 0)
        .await
        .unwrap();

    ok(
        &c.work,
        None,
        &["commit", "--allow-empty", "-m", "mine", "--quiet"],
    )
    .await;
    let mine = ok(&c.work, None, &["rev-parse", "HEAD"]).await;
    let push = |token: Option<String>, to: &'static str| {
        let (work, url) = (c.work.clone(), c.url.clone());
        async move {
            let refspec = format!("HEAD:{to}");
            git(
                &work,
                token.as_deref(),
                &["push", "--quiet", &url, &refspec],
            )
            .await
        }
    };

    // What a job on a drone could present: nothing, the read token, or (if
    // it somehow had it) the drone's token. None of them can write.
    for token in [None, Some(read.clone()), Some(drone.clone())] {
        let (success, text) = push(token, "refs/push/job").await;
        assert!(!success, "{text}");
    }
    // A client cannot move a followed ref.
    for to in ["refs/heads/main", "refs/heads/new", "refs/tags/v1"] {
        let (success, text) = push(Some(client.clone()), to).await;
        assert!(!success, "{to}: {text}");
        assert!(text.contains("only refs/push/*"), "{to}: {text}");
    }
    let (success, text) = push(Some(client.clone()), "refs/push/agent/mine").await;
    assert!(success, "{text}");

    // A reader sees the pushed commit; main and the upstream did not move.
    let refs = ok(&c.work, Some(&read), &["ls-remote", &c.url]).await;
    assert!(
        refs.contains(&format!("{mine}\trefs/push/agent/mine")),
        "{refs}"
    );
    assert!(
        refs.contains(&format!("{}\trefs/heads/main", c.one)),
        "{refs}"
    );
    assert_eq!(
        ok(&c.upstream, None, &["rev-parse", "refs/heads/main"]).await,
        c.one
    );
    // Following again keeps the pushed ref.
    c.h.queen
        .git_copy()
        .unwrap()
        .follow("example-org/app", None)
        .await
        .unwrap();
    let refs = ok(&c.work, Some(&read), &["ls-remote", &c.url]).await;
    assert!(
        refs.contains(&format!("{mine}\trefs/push/agent/mine")),
        "{refs}"
    );
}
