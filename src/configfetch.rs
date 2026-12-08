//! `borg config fetch`: read one file of a private repository at a git ref
//! with the queen's existing contents-read App (`mirror_auth`, else the
//! janitor's `compare_auth`), so the queen config can be delivered without
//! publishing it and without a new identity. Tokens are minted per call,
//! limited to `contents: read` on that one repository, and never logged.

use std::path::Path;

use crate::config::{MirrorAuthSettings, QueenConfig};
use crate::github::GithubClient;
use crate::mirror_auth::MirrorAuth;

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error(
        "the queen config has no contents-read App (mirror_auth or supersede_janitor.compare_auth)"
    )]
    NoApp,
    #[error("{0}")]
    Config(#[from] crate::config::ConfigError),
    #[error("{0}")]
    Github(#[from] crate::github::GithubError),
    #[error("fetch {path}@{git_ref}: {source}")]
    Http {
        path: String,
        git_ref: String,
        source: reqwest::Error,
    },
    #[error(
        "{path}@{git_ref} is not a queen config this binary accepts, nothing written: {source}"
    )]
    Rejected {
        path: String,
        git_ref: String,
        source: crate::config::ConfigError,
    },
    #[error("write {out}: {source}")]
    Write {
        out: std::path::PathBuf,
        source: std::io::Error,
    },
    #[error("fetch {path}@{git_ref}: GitHub answered {status}")]
    Status {
        path: String,
        git_ref: String,
        status: u16,
    },
}

/// The App to read with: `mirror_auth`, else the janitor's `compare_auth`.
fn app(cfg: &QueenConfig) -> Option<&MirrorAuthSettings> {
    cfg.mirror_auth.as_ref().or_else(|| {
        cfg.supersede_janitor
            .as_ref()
            .and_then(|j| j.compare_auth.as_ref())
    })
}

/// The bytes of `path` in `<org>/<repo>` at `git_ref`.
pub async fn fetch(
    cfg: &QueenConfig,
    repo: &str,
    git_ref: &str,
    path: &str,
) -> Result<Vec<u8>, FetchError> {
    let settings = app(cfg).ok_or(FetchError::NoApp)?;
    let pem = settings.private_key(std::env::var("BORG_MIRROR_APP_PRIVATE_KEY").ok())?;
    let client = GithubClient::new(
        &cfg.github.api_base,
        &cfg.github.org,
        &settings.app_id,
        &pem,
    )?;
    let credential = MirrorAuth::new(client, &cfg.github.org, &[repo.to_owned()])
        .credential()
        .await?;
    let url = format!(
        "{}/repos/{}/{repo}/contents/{path}",
        cfg.github.api_base.trim_end_matches('/'),
        cfg.github.org
    );
    let http_err = |source| FetchError::Http {
        path: path.to_owned(),
        git_ref: git_ref.to_owned(),
        source,
    };
    let response = reqwest::Client::builder()
        .user_agent("borg-queen")
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(http_err)?
        .get(url)
        .query(&[("ref", git_ref)])
        .bearer_auth(credential.token.expose())
        .header("Accept", "application/vnd.github.raw")
        .send()
        .await
        .map_err(http_err)?;
    if !response.status().is_success() {
        return Err(FetchError::Status {
            path: path.to_owned(),
            git_ref: git_ref.to_owned(),
            status: response.status().as_u16(),
        });
    }
    Ok(response.bytes().await.map_err(http_err)?.to_vec())
}

/// Write the fetched queen config `bytes` to `out`, but only when this binary
/// parses and validates them as a queen config (TOML when `path` ends in
/// `.toml`, else JSON). The queen rejects unknown keys, so a config written
/// for a newer borg would stop an older queen at its next start; a rejected
/// fetch leaves `out` as it was and is an error.
///
/// A `path` ending in `.sh` is a script the queen serves (the burst toolchain
/// installer, `burst.gce.toolchain_script_path`): it must be UTF-8, start with
/// a `#!` line and be at least [`MIN_SCRIPT_BYTES`], so an empty or truncated
/// fetch never replaces a working script.
pub fn write_validated(
    out: &Path,
    path: &str,
    git_ref: &str,
    bytes: &[u8],
) -> Result<(), FetchError> {
    let parsed = match std::str::from_utf8(bytes) {
        Ok(text) if path.ends_with(".sh") => check_script(text),
        Ok(text) if path.ends_with(".toml") => QueenConfig::from_toml(text).map(drop),
        Ok(text) => QueenConfig::from_json(text).map(drop),
        Err(e) => Err(crate::config::ConfigError::Invalid(format!(
            "not UTF-8: {e}"
        ))),
    };
    parsed.map_err(|source| FetchError::Rejected {
        path: path.to_owned(),
        git_ref: git_ref.to_owned(),
        source,
    })?;
    write_atomic(out, bytes).map_err(|source| FetchError::Write {
        out: out.to_owned(),
        source,
    })
}

/// The smallest script [`write_validated`] accepts.
pub const MIN_SCRIPT_BYTES: usize = 1024;

fn check_script(text: &str) -> Result<(), crate::config::ConfigError> {
    let invalid = |why: String| Err(crate::config::ConfigError::Invalid(why));
    if text.len() < MIN_SCRIPT_BYTES {
        return invalid(format!(
            "script is {} bytes, under the {MIN_SCRIPT_BYTES}-byte floor",
            text.len()
        ));
    }
    if !text.starts_with("#!") {
        return invalid("script does not start with a #! line".to_owned());
    }
    Ok(())
}

/// Write `bytes` to `out` atomically (temporary file, then rename), 0644.
pub fn write_atomic(out: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let tmp = out.with_extension("fetch-tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644))?;
    std::fs::rename(&tmp, out)
}
