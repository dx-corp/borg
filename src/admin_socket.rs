//! Credential administration on a Queen with shared leadership.
//!
//! In shared mode only the active Queen process holds the authority writer
//! that publishes credential changes, so a CLI that opened the SQLite file
//! itself could never enroll, remove, approve or revoke anything. The Queen
//! daemon instead serves these commands on a Unix socket beside its database:
//! the same local administrator who could open the database can use it, and
//! nothing is exposed over the network. Each connection carries one JSON
//! request line and gets one JSON reply line.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use crate::classes::Scope;
use crate::client_registration;
use crate::enroll;
use crate::store::Store;

/// The longest request line accepted (a registration request is at most 4 KiB).
const MAX_REQUEST_BYTES: u64 = 8192;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum AdminRequest {
    EnrollDrone {
        name: String,
    },
    RemoveDrone {
        name: String,
    },
    EnrollClient {
        name: String,
        max_scope: Scope,
    },
    ApproveClient {
        request: client_registration::Request,
        lifetime_secs: u32,
    },
    RevokeClient {
        name: String,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminReply {
    /// A one-time token for an enrolled drone or client.
    Token(String),
    /// The drone was removed with this many unfinished leases.
    Removed(u32),
    /// The temporary client is approved until this Unix time.
    Approved(i64),
    /// Whether a temporary client was revoked.
    Revoked(bool),
    Error(String),
}

/// The socket a Queen using `db_path` serves administration on.
#[must_use]
pub fn socket_path(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_owned();
    name.push(".admin.sock");
    PathBuf::from(name)
}

/// Serve administration requests against `store` until the task is dropped.
/// A request this Queen cannot apply (it is not the active leader) is
/// answered with the reason; nothing is written outside the authority writer.
pub async fn serve(store: Store, path: PathBuf) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("remove stale {}", path.display())),
        }
        let listener = tokio::net::UnixListener::bind(&path)
            .with_context(|| format!("bind {}", path.display()))?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("restrict {}", path.display()))?;
        tracing::info!("queen administration socket at {}", path.display());
        loop {
            let (stream, _) = listener.accept().await?;
            let store = store.clone();
            tokio::spawn(async move {
                if let Err(error) = handle(&store, stream).await {
                    tracing::warn!(%error, "administration request failed");
                }
            });
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (store, path);
        bail!("queen administration needs a Unix socket")
    }
}

#[cfg(unix)]
async fn handle(store: &Store, stream: tokio::net::UnixStream) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let mut line = String::new();
    BufReader::new(read.take(MAX_REQUEST_BYTES))
        .read_line(&mut line)
        .await?;
    let reply = match serde_json::from_str::<AdminRequest>(&line) {
        Ok(request) => apply(store, request).await,
        Err(error) => AdminReply::Error(format!("bad administration request: {error}")),
    };
    let mut bytes = serde_json::to_vec(&reply)?;
    bytes.push(b'\n');
    write.write_all(&bytes).await?;
    write.shutdown().await?;
    Ok(())
}

/// Apply one request with the daemon's store.
pub async fn apply(store: &Store, request: AdminRequest) -> AdminReply {
    if !store.authority_ready() {
        return AdminReply::Error(
            "this Queen is not the active leader; run the command on the active Queen".into(),
        );
    }
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let result: Result<AdminReply> = async {
        Ok(match request {
            AdminRequest::EnrollDrone { name } => {
                AdminReply::Token(crate::admin::enroll_drone(store, &name, now).await?)
            }
            AdminRequest::RemoveDrone { name } => {
                AdminReply::Removed(crate::admin::remove_drone(store, &name).await?)
            }
            AdminRequest::EnrollClient { name, max_scope } => {
                if !enroll::valid_drone_name(&name) {
                    bail!(
                        "client name must be 1-40 lowercase letters, digits or dashes, not starting with a dash"
                    );
                }
                let token = enroll::new_token();
                store
                    .enroll_client_scoped(&name, &enroll::hash_token(&token), max_scope, now)
                    .await?;
                AdminReply::Token(token)
            }
            AdminRequest::ApproveClient {
                request,
                lifetime_secs,
            } => AdminReply::Approved(
                client_registration::approve(store, &request, lifetime_secs, now).await?,
            ),
            AdminRequest::RevokeClient { name } => {
                AdminReply::Revoked(client_registration::revoke(store, &name).await?)
            }
        })
    }
    .await;
    result.unwrap_or_else(|error| AdminReply::Error(format!("{error:#}")))
}

/// Send `request` to the Queen daemon serving `path`. An error reply is an
/// error here.
pub async fn request(path: &Path, request: &AdminRequest) -> Result<AdminReply> {
    #[cfg(unix)]
    {
        let stream = tokio::net::UnixStream::connect(path).await.with_context(|| {
            format!(
                "connect to the Queen administration socket {} (is the Queen running on this host?)",
                path.display()
            )
        })?;
        let (read, mut write) = stream.into_split();
        let mut bytes = serde_json::to_vec(request)?;
        bytes.push(b'\n');
        write.write_all(&bytes).await?;
        write.shutdown().await?;
        let mut line = String::new();
        BufReader::new(read.take(MAX_REQUEST_BYTES))
            .read_line(&mut line)
            .await?;
        match serde_json::from_str::<AdminReply>(&line).context("decode the Queen's reply")? {
            AdminReply::Error(message) => bail!("{message}"),
            reply => Ok(reply),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (path, request);
        bail!("queen administration needs a Unix socket")
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn credential_commands_use_the_daemon_store_and_refuse_when_not_leader() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().await.unwrap();
        let path = socket_path(&dir.path().join("queen.db"));
        let server = tokio::spawn(serve(store.clone(), path.clone()));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !path.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let enroll = AdminRequest::EnrollDrone { name: "d1".into() };
        let Ok(AdminReply::Token(token)) = request(&path, &enroll).await else {
            panic!("enrolling a drone returns its token");
        };
        assert_eq!(
            store
                .drone_for_token_hash(&enroll::hash_token(&token))
                .await
                .unwrap()
                .as_deref(),
            Some("d1")
        );
        assert_eq!(
            request(&path, &AdminRequest::RemoveDrone { name: "d1".into() })
                .await
                .unwrap(),
            AdminReply::Removed(0)
        );
        assert_eq!(
            request(
                &path,
                &AdminRequest::RevokeClient {
                    name: "nobody".into()
                }
            )
            .await
            .unwrap(),
            AdminReply::Revoked(false)
        );

        // A Queen without authority (a follower) applies nothing.
        store.set_authority_ready(false);
        let refused = request(&path, &AdminRequest::EnrollDrone { name: "d2".into() })
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("not the active leader"), "{refused}");
        store.set_authority_ready(true);
        assert!(store.drones().await.unwrap().is_empty());
        server.abort();
    }
}
