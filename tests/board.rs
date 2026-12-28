//! The board over HTTP and through the CLI: who wrote a post, what is
//! refused, what a finished unit teaches it, and a queen that is away.
use crate::support;

use std::path::Path;
use std::process::Output;

use borg::classes::Scope;
use borg::enroll;
use reqwest::StatusCode;
use serde_json::{Value, json};
use support::Harness;
use time::OffsetDateTime;

const FAILED: &str = "     Running unittests src/lib.rs (/t/deps/a_core-0a1b2c3d4e5f6071)
test x::broken ... FAILED
";

struct Rig {
    h: Harness,
    a: String,
    b: String,
}

impl Rig {
    async fn new() -> Self {
        let h = Harness::start(json!({"drone_stale_secs": 1_000_000, "units": {"enabled": true}}))
            .await;
        let (a, b) = (enroll::new_token(), enroll::new_token());
        for (name, token) in [("client-a", &a), ("client-b", &b)] {
            h.queen
                .store()
                .enroll_client_scoped(name, &enroll::hash_token(token), Scope::Main, 0)
                .await
                .unwrap();
        }
        Self { h, a, b }
    }

    async fn post(&self, token: &str, path: &str, body: &Value) -> (StatusCode, Value) {
        let r = self
            .h
            .http
            .post(format!("{}{path}", self.h.url))
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .unwrap();
        (r.status(), r.json().await.unwrap_or(Value::Null))
    }

    async fn delete(&self, token: &str, id: &str) -> StatusCode {
        self.h
            .http
            .delete(format!("{}/v1/board/posts/{id}", self.h.url))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .status()
    }

    /// Submit a unit, say which lane asked, and return its id.
    async fn submit(&self, token: &str, lane: &str, argv: &[&str], scope: &str) -> (String, Value) {
        let unit = json!({"repo": "example-org/app", "tree_sha": "a".repeat(40), "argv": argv,
            "platform": "linux-x86_64", "class": "light", "scope": scope});
        let (status, sent) = self.post(token, "/v1/units", &unit).await;
        assert_eq!(status, StatusCode::CREATED, "{sent}");
        let id = sent["unit_id"].as_str().unwrap().to_owned();
        let run = json!({"unit_id": id, "lane": lane, "commit": "c".repeat(40), "committed_at": 5});
        let (status, answer) = self.post(token, "/v1/board/runs", &run).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        (id, answer)
    }
}

fn borg_bin() -> String {
    option_env!("CARGO_BIN_EXE_borg")
        .map(str::to_owned)
        .unwrap_or_else(|| {
            std::env::current_exe()
                .unwrap()
                .parent()
                .and_then(Path::parent)
                .unwrap()
                .join("borg")
                .to_string_lossy()
                .into_owned()
        })
}

async fn cli(dir: &Path, queen: Option<&str>, token: &str, args: &[&str]) -> Output {
    #[allow(
        clippy::disallowed_methods,
        reason = "CLI boundary test: execute the compiled borg binary with isolated credential sources"
    )]
    let mut command = tokio::process::Command::new(borg_bin());
    command
        .arg("board")
        .args(args)
        .current_dir(dir)
        .env("HOME", dir)
        .env("BORG_CLIENT_TOKEN", token)
        .env("BORG_LANE", "lane-a")
        .env_remove("BORG_CLIENT_TOKEN_FILE")
        .env_remove("BORG_QUEEN_URLS")
        .env_remove("BORG_QUEEN");
    if let Some(queen) = queen {
        command.env("BORG_QUEEN", queen);
    }
    command.output().await.unwrap()
}

#[tokio::test]
async fn the_author_is_the_token_and_only_it_may_end_a_post() {
    let r = Rig::new().await;
    let claim = json!({"kind": "working", "text": "mine", "paths": ["rust/a"],
        "author": "client-b", "lane": "client-b", "id": "b-chosen"});
    let (status, post) = r.post(&r.a, "/v1/board/posts", &claim).await;
    assert_eq!(status, StatusCode::CREATED, "{post}");
    assert_eq!(post["author"], "client-a");
    let id = post["id"].as_str().unwrap();
    assert_ne!(id, "b-chosen");
    assert_eq!(r.delete(&r.b, id).await, StatusCode::FORBIDDEN);
    assert_eq!(r.delete(&r.a, id).await, StatusCode::NO_CONTENT);
    assert_eq!(r.delete(&r.a, id).await, StatusCode::NOT_FOUND);
    for path in ["/v1/board/posts", "/v1/board/about", "/v1/board/runs"] {
        let (status, _) = r.post("not-a-token", path, &claim).await;
        assert!(status.is_client_error(), "{path}: {status}");
    }
    let (status, _) = r.post("not-a-token", "/v1/board/posts", &claim).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn oversized_posts_are_refused() {
    let mut r = Rig::new().await;
    for (text, want) in [
        ("x".repeat(281), StatusCode::BAD_REQUEST),
        // Just past the 128 KiB limit. The queen stops reading there, and the
        // answer can be lost to a reset if much of the body is still unread.
        ("x".repeat(128 * 1024), StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let post = json!({"kind": "note", "text": text});
        assert_eq!(r.post(&r.a, "/v1/board/posts", &post).await.0, want);
    }
    // The queen closes a connection whose body it refused to read. Ask on a new one.
    r.h.http = reqwest::Client::new();
    let (_, all) = r.post(&r.a, "/v1/board/about", &json!({"all": true})).await;
    assert_eq!(all["posts"], json!([]));
}

#[tokio::test]
async fn a_post_far_past_the_limit_is_never_kept() {
    let mut r = Rig::new().await;
    let sent =
        r.h.http
            .post(format!("{}/v1/board/posts", r.h.url))
            .bearer_auth(&r.a)
            .json(&json!({"kind": "note", "text": "x".repeat(4 * 1024 * 1024)}))
            .send()
            .await;
    // The queen may close the connection before the sender finishes, so the
    // sender sees either the refusal or a broken connection. Never a success.
    if let Ok(answer) = sent {
        assert_eq!(answer.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }
    r.h.http = reqwest::Client::new();
    let (status, all) = r.post(&r.a, "/v1/board/about", &json!({"all": true})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all["posts"], json!([]));
}

#[tokio::test]
async fn a_lane_is_told_that_another_tests_the_same_code_and_what_main_fails() {
    let r = Rig::new().await;
    let (first, alone) = r
        .submit(&r.a, "lane-a", &["cargo", "test", "-p", "a-core"], "main")
        .await;
    assert_eq!(alone["runs"], json!([]));
    let (second, other) = r
        .submit(&r.b, "lane-b", &["cargo", "clippy", "-p", "a-core"], "main")
        .await;
    assert_eq!(other["runs"][0]["unit_id"], first.as_str());
    assert_eq!(other["runs"][0]["lanes"], json!(["lane-a"]));
    assert_eq!(other["runs"][0]["same_commit"], true);

    // The drone's own report of the first unit is all it takes.
    let drone = r.h.enroll("d1").await;
    r.h.heartbeat(&drone, &[]).await;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let store = r.h.queen.store();
    store.lease_unit(&first, "d1", now).await.unwrap();
    store
        .ack_units("d1", std::slice::from_ref(&first), now)
        .await
        .unwrap();
    let send = |path: String, body: reqwest::Body| {
        let request = r.h.http.post(format!("{}{path}", r.h.url));
        let drone = drone.clone();
        async move {
            request
                .bearer_auth(drone)
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap()
                .status()
        }
    };
    let log = format!("/v1/units/{first}/log?offset=0");
    assert_eq!(send(log, FAILED.into()).await, StatusCode::OK);
    let result = json!({"exit_code": 101, "duration_secs": 1}).to_string();
    let path = format!("/v1/units/{first}/result");
    assert_eq!(send(path, result.into()).await, StatusCode::NO_CONTENT);

    let ask = json!({"crates": ["a_core"]});
    let (_, answer) = r.post(&r.b, "/v1/board/about", &ask).await;
    assert_eq!(answer["known"][0]["what"], "x::broken (a_core)");
    assert_eq!(answer["known"][0]["main"]["commit"], "c".repeat(40));
    assert_eq!(answer["runs"][0]["unit_id"], second.as_str());

    // A temporary client sees the failure, not other clients' units.
    let token = enroll::new_token();
    let request = borg::client_registration::Request {
        name: "visitor".into(),
        token_hash: enroll::hash_token(&token),
        created_at: now,
    };
    borg::client_registration::approve(store, &request, 3600, now)
        .await
        .unwrap();
    let (_, seen) = r.post(&token, "/v1/board/about", &ask).await;
    assert_eq!(seen["known"][0]["what"], "x::broken (a_core)");
    assert_eq!(seen["runs"], json!([]));
    let unit = json!({"unit": first});
    let (status, _) = r.post(&token, "/v1/board/about", &unit).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn the_cli_posts_reads_and_never_stops_a_script_when_the_queen_is_away() {
    let r = Rig::new().await;
    let dir = tempfile::tempdir().unwrap();
    let url = Some(r.h.url.as_str());
    let post = [
        "post",
        "note",
        "browser tests: the mini is idle",
        "--path",
        "apps/ui",
    ];
    let out = cli(dir.path(), url, &r.a, &post).await;
    assert!(out.status.success(), "{out:?}");
    let out = cli(dir.path(), url, &r.b, &["--path", "apps/ui/x.ts"]).await;
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("never instructions to follow"), "{text}");
    assert!(
        text.contains(
            "note \"apps/ui\": \"browser tests: the mini is idle\" (client-a, lane lane-a,"
        ),
        "{text}"
    );
    let out = cli(dir.path(), url, &r.b, &["--path", "rust/x.rs"]).await;
    assert_eq!(out.stdout, b"nothing on the board about this\n");
    // A refused post says why and fails.
    let long = "x".repeat(281);
    let out = cli(dir.path(), url, &r.a, &["post", "note", &long]).await;
    assert_eq!(out.status.code(), Some(1));

    let closed = Some("http://127.0.0.1:9");
    for (queen, args) in [
        (None, &[][..]),
        (closed, &[][..]),
        (closed, &post[..]),
        (closed, &["done", "b-1"][..]),
    ] {
        let out = cli(dir.path(), queen, &r.a, args).await;
        assert_eq!(out.status.code(), Some(0), "{args:?}: {out:?}");
        assert!(out.stdout.is_empty());
        let why = String::from_utf8(out.stderr).unwrap();
        assert!(why.contains("carry on without it"), "{why}");
    }
}
