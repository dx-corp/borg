//! What the running queen is (`/status` `queen`), the health record the
//! self-updater waits for after a swap, and the rollout target that follows
//! the queen's own build.

use serde::Serialize;

use super::Queen;
use crate::rollout::RolloutState;

/// What this queen process runs, for `/status` and the updater.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueenBuild {
    /// `0.1.0+<first 12 hex of the binary's SHA-256>`, the same scheme drones
    /// report, so it matches a release manifest.
    version: String,
    /// The git commit it was built from (`BORG_BUILD_SHA` at build time);
    /// `None` for a build that did not set it.
    build_sha: Option<&'static str>,
    started_at: i64,
}

impl QueenBuild {
    /// Reads the running binary to hash it: call it off the async threads.
    pub fn current(started_at: i64) -> Self {
        Self {
            version: crate::drone::selfupdate::running_build_version()
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned()),
            build_sha: option_env!("BORG_BUILD_SHA"),
            started_at,
        }
    }

    /// The build version (`0.1.0+<12 hex>`), the rollout target with
    /// `rollout.follow_queen`.
    fn version(&self) -> &str {
        &self.version
    }
}

impl Queen {
    /// Record what this process runs; see [`QueenBuild`].
    #[must_use]
    pub fn with_build(mut self, build: QueenBuild) -> Self {
        self.build = Some(build);
        self
    }

    pub(crate) fn build(&self) -> Option<&QueenBuild> {
        self.build.as_ref()
    }

    /// When this process started listening for heartbeats, if recorded.
    pub(crate) fn started_at(&self) -> Option<i64> {
        self.build.as_ref().map(|b| b.started_at)
    }

    /// The version drones are rolled out to: the configured target, or with
    /// `rollout.follow_queen` the build this queen runs.
    pub(crate) fn rollout_target(&self) -> Option<String> {
        self.cfg.rollout_target_version.clone().or_else(|| {
            self.cfg
                .rollout
                .follow_queen
                .then(|| self.build.as_ref().map(|b| b.version().to_owned()))
                .flatten()
        })
    }

    /// The target this pass, held while a rollout is in flight when the
    /// target only follows the queen's own build; see
    /// [`crate::rollout::settled_target`]. A configured target applies at once.
    pub(super) fn settled_target(
        &self,
        target: String,
        stored: Option<&RolloutState>,
        now: i64,
    ) -> String {
        if self.cfg.rollout_target_version.is_some() || !self.cfg.rollout.follow_queen {
            return target;
        }
        crate::rollout::settled_target(target, stored, now, &self.cfg.rollout)
    }

    /// Drones the gated rollout has cordoned: told the target, still holding
    /// leases past `rollout.drain_timeout_secs`. They get no new leases,
    /// standby starts or units; their running jobs finish.
    pub fn rollout_cordoned(&self) -> std::collections::BTreeSet<String> {
        self.snapshot()
            .rollout
            .map(|r| {
                r.state
                    .cordoned
                    .iter()
                    .filter(|n| crate::rollout::cordoned(&r.state, n))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// After a pass that succeeded, tell the updater this binary works: write
    /// `health_file` once any drone has heartbeated to this process (so a
    /// queen that ticks but that no drone reaches is not healthy).
    pub(super) async fn write_health(&self, drones: &[crate::store::DroneRow], now: i64) {
        let healthy = self.build.as_ref().is_some_and(|build| {
            drones
                .iter()
                .any(|d| d.last_heartbeat.is_some_and(|t| t >= build.started_at))
        });
        self.write_health_record(healthy, now).await;
    }

    /// A follower has no direct drone heartbeats; its healthy state is a known,
    /// live leader that can receive the requests it redirects.
    pub(super) async fn write_follower_health(&self, now: i64) {
        let healthy = if self.shared_leadership_enabled() && !self.is_leader() {
            match (self.follower_leader_url(), self.leadership_status()) {
                (Some(url), Some(status)) if status.role == "follower" => {
                    follower_leader_serves_heartbeat(&url, status.epoch).await
                }
                _ => false,
            }
        } else {
            false
        };
        self.write_health_record(healthy, now).await;
    }

    async fn write_health_record(&self, healthy: bool, now: i64) {
        let (Some(path), Some(build)) = (self.cfg.health_file.clone(), self.build.clone()) else {
            return;
        };
        if !healthy {
            return;
        }
        let record = crate::update::health::HealthRecord {
            version: build.version,
            at: now,
            pid: std::process::id(),
            starting: false,
        };
        match tokio::task::spawn_blocking(move || crate::update::health::write(&path, &record))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("write queen health file failed: {e}"),
            Err(e) => tracing::warn!("write queen health file task failed: {e}"),
        }
    }
}

async fn follower_leader_serves_heartbeat(leader_url: &str, min_epoch: u64) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
    else {
        return false;
    };
    let base = leader_url.trim_end_matches('/');
    let Ok(response) = client.get(format!("{base}/status")).send().await else {
        return false;
    };
    let Ok(response) = response.error_for_status() else {
        return false;
    };
    let Ok(status) = response.json::<serde_json::Value>().await else {
        return false;
    };
    if status
        .pointer("/leadership/role")
        .and_then(serde_json::Value::as_str)
        != Some("leader")
        || status
            .pointer("/leadership/epoch")
            .and_then(serde_json::Value::as_u64)
            .is_none_or(|epoch| epoch < min_epoch)
    {
        return false;
    }

    let probe = serde_json::json!({
        "capacity": {
            "hostname": "health-probe",
            "os": "linux",
            "arch": "x86_64",
            "kind": "vm",
            "vcpu": 1,
            "mem_mib": 1,
            "free_disk_mib": null,
            "docker_usable": false,
            "mise_version": null,
            "git_version": null
        }
    });
    client
        .post(format!("{base}/v1/heartbeat"))
        .json(&probe)
        .send()
        .await
        .is_ok_and(|response| response.status().as_u16() == 401)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Json;
    use axum::http::StatusCode;
    use axum::routing::{get, post};

    async fn serve(status: serde_json::Value, heartbeat_status: StatusCode) -> String {
        let app = axum::Router::new()
            .route(
                "/status",
                get(move || {
                    let status = status.clone();
                    async move { Json(status) }
                }),
            )
            .route(
                "/v1/heartbeat",
                post(move || async move { heartbeat_status }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn follower_health_requires_a_live_leader_and_heartbeat_route() {
        let leader = serve(
            serde_json::json!({"leadership": {"role": "leader", "epoch": 8}}),
            StatusCode::UNAUTHORIZED,
        )
        .await;
        assert!(follower_leader_serves_heartbeat(&leader, 7).await);
        assert!(!follower_leader_serves_heartbeat(&leader, 9).await);

        let rejecting = serve(
            serde_json::json!({"leadership": {"role": "leader", "epoch": 8}}),
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
        assert!(!follower_leader_serves_heartbeat(&rejecting, 7).await);

        let expired = serve(
            serde_json::json!({"leadership": {"role": "follower", "epoch": 8}}),
            StatusCode::UNAUTHORIZED,
        )
        .await;
        assert!(!follower_leader_serves_heartbeat(&expired, 7).await);

        // Nothing listens on the local port of a connected socket, and no
        // other test can bind it while the connection is open.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let held = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let address = held.local_addr().unwrap();
        assert!(!follower_leader_serves_heartbeat(&format!("http://{address}"), 7).await);
    }
}
