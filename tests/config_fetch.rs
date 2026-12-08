//! `borg config fetch`: the queen config is read from the private repository
//! with a contents-read token scoped to that one repository.

use crate::support;

use serde_json::json;
use support::Harness;

fn queen_cfg(h: &Harness, key: &std::path::Path, with_app: bool) -> borg::config::QueenConfig {
    let mut cfg = json!({
        "github": {"org": support::ORG, "app_id": "999", "api_base": h.gh_url},
        "repos": [format!("{}/app", support::ORG)],
        "db_path": "/tmp/q.db",
    });
    if with_app {
        cfg["mirror_auth"] =
            json!({"app_id": "12345", "private_key_path": key, "repositories": ["app"]});
    }
    borg::config::QueenConfig::from_json(&cfg.to_string()).unwrap()
}

#[tokio::test]
async fn fetch_reads_the_file_at_the_ref_with_a_contents_read_token_for_that_repo() {
    let h = Harness::start(json!({})).await;
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("mirror-app.pem");
    std::fs::write(&key, &h.private_pem).unwrap();
    let path = format!(
        "/repos/{}/mono/contents/config/borg/queen.json",
        support::ORG
    );
    h.state()
        .http_replies
        .insert(path.clone(), (200, vec![], "{\"repos\":[]}\n".into()));

    let cfg = queen_cfg(&h, &key, true);
    let bytes = borg::configfetch::fetch(&cfg, "mono", "main", "config/borg/queen.json")
        .await
        .unwrap();
    assert_eq!(bytes, b"{\"repos\":[]}\n");
    // The token is scoped to contents: read on mono only, not the
    // mirror_auth repositories.
    let scoped = h.state().scoped_requests.clone();
    assert_eq!(
        scoped.last().unwrap(),
        &json!({"permissions": {"contents": "read"}, "repositories": ["mono"]})
    );

    let out = dir.path().join("queen.json.new");
    borg::configfetch::write_atomic(&out, &bytes).unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), bytes);

    // A missing file is an error, never an empty config.
    h.state()
        .http_replies
        .insert(path, (404, vec![], String::new()));
    let err = borg::configfetch::fetch(&cfg, "mono", "main", "config/borg/queen.json")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("404"), "{err}");

    // Without a contents-read App there is nothing to read with.
    let err = borg::configfetch::fetch(&queen_cfg(&h, &key, false), "mono", "main", "x")
        .await
        .unwrap_err();
    assert!(matches!(err, borg::configfetch::FetchError::NoApp), "{err}");
}

#[test]
fn a_fetched_config_this_binary_rejects_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("queen.json");
    let good = json!({
        "github": {"org": support::ORG, "app_id": "999"},
        "repos": [format!("{}/app", support::ORG)],
        "db_path": "/tmp/q.db",
        "supersede_janitor": {},
    });
    let write = |value: &serde_json::Value| {
        borg::configfetch::write_validated(
            &out,
            "config/borg/queen.json",
            "main",
            value.to_string().as_bytes(),
        )
    };
    write(&good).unwrap();
    let kept = std::fs::read(&out).unwrap();
    assert_eq!(kept, good.to_string().as_bytes());

    // A key this binary does not know (a config written for a newer borg),
    // a config that fails validation, and bytes that are not a config at
    // all: each is an error and the file on disk stays as it was.
    let mut newer = good.clone();
    newer["supersede_janitor"]["a_setting_from_a_newer_borg"] = json!(["x"]);
    let mut invalid = good.clone();
    invalid["repos"] = json!([]);
    for bad in [newer, invalid] {
        let err = write(&bad).unwrap_err();
        assert!(
            matches!(err, borg::configfetch::FetchError::Rejected { .. }),
            "{err}"
        );
        assert!(err.to_string().contains("nothing written"), "{err}");
        assert_eq!(std::fs::read(&out).unwrap(), kept);
    }
    let err = borg::configfetch::write_validated(&out, "config/borg/queen.json", "main", b"<html>")
        .unwrap_err();
    assert!(
        matches!(err, borg::configfetch::FetchError::Rejected { .. }),
        "{err}"
    );
    assert_eq!(std::fs::read(&out).unwrap(), kept);
    // No temporary file is left behind by a refusal.
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn a_fetched_script_must_be_a_real_script() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("toolchain.sh");
    let path = "scripts/install-owned-runner-toolchain.sh";
    let good = format!(
        "#!/usr/bin/env bash\nset -euo pipefail\n{}",
        "# pinned\n".repeat(200)
    );
    borg::configfetch::write_validated(&out, path, "main", good.as_bytes()).unwrap();
    assert_eq!(std::fs::read_to_string(&out).unwrap(), good);
    // Empty, truncated, or not a script (an HTML error page): refused, and
    // the script already in place is kept.
    let html = format!("<html>{}</html>", " ".repeat(2000));
    for bad in [&b""[..], &b"#!/bin/bash\n"[..], html.as_bytes()] {
        let err = borg::configfetch::write_validated(&out, path, "main", bad).unwrap_err();
        assert!(
            matches!(err, borg::configfetch::FetchError::Rejected { .. }),
            "{err}"
        );
        assert_eq!(std::fs::read_to_string(&out).unwrap(), good);
    }
}
