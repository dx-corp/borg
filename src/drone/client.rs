//! The drone's HTTP client for the queen API.

use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::api::{HeartbeatRequest, HeartbeatResponse, ResultRequest};
use crate::drone::config::DroneConfig;
use crate::secret::Secret;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("queen returned {status} for {path}")]
    Status { path: String, status: u16 },
    #[error("queen redirect is not in queen_urls: {0}")]
    Redirect(String),
    #[error("queen grant epoch {grant_epoch} is below drone fence {seen_epoch}")]
    Fenced { seen_epoch: u64, grant_epoch: u64 },
    #[error("read CA certificate {path}: {source}")]
    CaRead {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid CA certificate: {0}")]
    CaParse(reqwest::Error),
}

/// Upper bound for one bundle download.
const BUNDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// What the queen did with a unit log append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogAppend {
    /// The queen now holds this many bytes (it may cap the log below what was
    /// sent).
    Stored(u64),
    /// The queen holds fewer bytes than the offset sent (409).
    Gap,
    /// The unit is not this drone's (404).
    NotOurs,
}

pub struct QueenClient {
    http: reqwest::Client,
    queen_urls: Vec<String>,
    current: AtomicUsize,
    heartbeat_failures: AtomicU32,
    heartbeat_failure_limit: u32,
    highest_epoch: AtomicU64,
    token: Secret,
}

impl QueenClient {
    /// With `ca_cert_path` set, that CA is the only trust root (system roots
    /// are disabled), which pins the queen's CA.
    pub fn new(cfg: &DroneConfig, token: Secret) -> Result<Self, ClientError> {
        let mut builder = reqwest::Client::builder()
            .user_agent("borg-drone")
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(path) = &cfg.ca_cert_path {
            let pem = std::fs::read(path).map_err(|source| ClientError::CaRead {
                path: path.display().to_string(),
                source,
            })?;
            let cert = reqwest::Certificate::from_pem(&pem).map_err(ClientError::CaParse)?;
            builder = builder.tls_certs_only([cert]);
        }
        let queen_urls = if cfg.queen_urls.is_empty() {
            vec![cfg.queen_url.clone()]
        } else {
            cfg.queen_urls.clone()
        }
        .into_iter()
        .map(|url| url.trim_end_matches('/').to_owned())
        .collect();
        Ok(Self {
            http: builder.build()?,
            queen_urls,
            current: AtomicUsize::new(0),
            heartbeat_failures: AtomicU32::new(0),
            heartbeat_failure_limit: cfg.heartbeat_failures.max(1),
            highest_epoch: AtomicU64::new(0),
            token,
        })
    }

    pub async fn heartbeat(
        &self,
        req: &HeartbeatRequest,
    ) -> Result<HeartbeatResponse, ClientError> {
        let path = "/v1/heartbeat";
        let resp = match self
            .send_with_redirect(|base| {
                self.http
                    .post(format!("{base}{path}"))
                    .bearer_auth(self.token.expose())
                    .json(req)
            })
            .await
        {
            Ok(resp) => resp,
            Err(error) => {
                self.record_heartbeat_failure();
                return Err(error);
            }
        };
        if !resp.status().is_success() {
            self.record_heartbeat_failure();
            return Err(ClientError::Status {
                path: path.to_owned(),
                status: resp.status().as_u16(),
            });
        }
        let response = match resp.json::<HeartbeatResponse>().await {
            Ok(response) => response,
            Err(error) => {
                self.record_heartbeat_failure();
                return Err(ClientError::Http(error));
            }
        };
        if let Err(error) = self.fence_epoch(response.epoch) {
            self.record_heartbeat_failure();
            return Err(error);
        }
        self.heartbeat_failures.store(0, Ordering::Release);
        Ok(response)
    }

    /// `POST /v1/units/{id}/log?offset=N`: append `data` at `offset`.
    pub async fn append_unit_log(
        &self,
        unit_id: &str,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<LogAppend, ClientError> {
        let path = format!("/v1/units/{unit_id}/log");
        let resp = self
            .send_with_redirect(|base| {
                self.http
                    .post(format!("{base}{path}"))
                    .bearer_auth(self.token.expose())
                    .query(&[("offset", offset)])
                    .body(data.clone())
            })
            .await?;
        match resp.status().as_u16() {
            200..=299 => {
                let body = resp.text().await?;
                body.trim()
                    .parse()
                    .map(LogAppend::Stored)
                    .map_err(|_| ClientError::Status { path, status: 200 })
            }
            409 => Ok(LogAppend::Gap),
            404 => Ok(LogAppend::NotOurs),
            status => Err(ClientError::Status { path, status }),
        }
    }

    /// `GET /v1/units/{id}/bundle`: the client's git bundle for a tree that
    /// is on no remote. Refused when larger than `max_bytes`.
    pub async fn unit_bundle(&self, unit_id: &str, max_bytes: u64) -> Result<Vec<u8>, ClientError> {
        let path = format!("/v1/units/{unit_id}/bundle");
        let mut resp = self
            .send_with_redirect(|base| {
                self.http
                    .get(format!("{base}{path}"))
                    .bearer_auth(self.token.expose())
                    // Bundles are bounded by the queen's `max_bundle_bytes` (64 MiB
                    // by default), more than the default request timeout allows for
                    // on a slow link.
                    .timeout(BUNDLE_TIMEOUT)
            })
            .await?;
        if !resp.status().is_success() {
            return Err(ClientError::Status {
                path,
                status: resp.status().as_u16(),
            });
        }
        let too_large = || ClientError::Status {
            path: format!("{path} (over {max_bytes} bytes)"),
            status: 413,
        };
        if resp.content_length().is_some_and(|n| n > max_bytes) {
            return Err(too_large());
        }
        let mut data = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            data.extend_from_slice(&chunk);
            if u64::try_from(data.len()).unwrap_or(u64::MAX) > max_bytes {
                return Err(too_large());
            }
        }
        Ok(data)
    }

    /// `POST /v1/units/{id}/result`. `Ok(false)`: the unit is no longer this
    /// drone's (re-queued or gone), so retrying is pointless.
    pub async fn report_unit(
        &self,
        unit_id: &str,
        result: &crate::units_api::UnitResult,
    ) -> Result<bool, ClientError> {
        let path = format!("/v1/units/{unit_id}/result");
        let resp = self
            .send_with_redirect(|base| {
                self.http
                    .post(format!("{base}{path}"))
                    .bearer_auth(self.token.expose())
                    .json(result)
            })
            .await?;
        match resp.status().as_u16() {
            200..=299 => Ok(true),
            404 => Ok(false),
            status => Err(ClientError::Status { path, status }),
        }
    }

    pub async fn report_result(
        &self,
        lease_id: &str,
        result: &ResultRequest,
    ) -> Result<(), ClientError> {
        let path = format!("/v1/leases/{lease_id}/result");
        let resp = self
            .send_with_redirect(|base| {
                self.http
                    .post(format!("{base}{path}"))
                    .bearer_auth(self.token.expose())
                    .json(result)
            })
            .await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(ClientError::Status {
                path,
                status: resp.status().as_u16(),
            })
        }
    }

    async fn send_with_redirect(
        &self,
        request: impl Fn(&str) -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, ClientError> {
        let index = self.current.load(Ordering::Acquire) % self.queen_urls.len();
        let response = crate::queen_redirect::send_to_queen(
            &self.http,
            request(&self.queen_urls[index]),
            &self.queen_urls,
        )
        .await
        .map_err(|error| match error {
            crate::queen_redirect::QueenRedirectError::Http(error) => ClientError::Http(error),
            error => ClientError::Redirect(error.to_string()),
        })?;
        if let Some(target) = self.queen_index(response.url().as_str())
            && target != index
        {
            self.current.store(target, Ordering::Release);
        }
        Ok(response)
    }

    /// The queen endpoint requests currently go to.
    pub fn queen_url(&self) -> &str {
        &self.queen_urls[self.current.load(Ordering::Acquire) % self.queen_urls.len()]
    }

    fn queen_index(&self, location: &str) -> Option<usize> {
        let target = reqwest::Url::parse(location).ok()?;
        self.queen_urls
            .iter()
            .enumerate()
            .find_map(|(index, candidate)| {
                let base = reqwest::Url::parse(candidate).ok()?;
                let base_path = base.path().trim_end_matches('/');
                let target_path = target.path();
                let under_base = base_path.is_empty()
                    || target_path == base_path
                    || target_path.starts_with(&format!("{base_path}/"));
                (target.scheme() == base.scheme()
                    && target.host_str() == base.host_str()
                    && target.port_or_known_default() == base.port_or_known_default()
                    && under_base)
                    .then_some(index)
            })
    }

    fn record_heartbeat_failure(&self) {
        let failures = self
            .heartbeat_failures
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        if failures >= self.heartbeat_failure_limit {
            self.heartbeat_failures.store(0, Ordering::Release);
            if self.queen_urls.len() > 1 {
                let next = (self.current.load(Ordering::Acquire) + 1) % self.queen_urls.len();
                self.current.store(next, Ordering::Release);
            }
        }
    }

    fn fence_epoch(&self, grant_epoch: u64) -> Result<(), ClientError> {
        self.highest_epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |seen_epoch| {
                crate::lead::fence_ok(seen_epoch, grant_epoch).then_some(grant_epoch)
            })
            .map(|_| ())
            .map_err(|seen_epoch| ClientError::Fenced {
                seen_epoch,
                grant_epoch,
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{Json, Router, http::StatusCode, routing::post};
    use serde_json::json;

    use super::*;

    async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (url, task)
    }

    fn client(urls: &[String], heartbeat_failures: u32) -> QueenClient {
        let cfg = DroneConfig::from_json(
            &json!({
                "queen_url": urls[0],
                "queen_urls": urls,
                "heartbeat_failures": heartbeat_failures,
                "allow_insecure": true,
                "runner_dir": "/tmp/runners",
                "work_root": "/tmp/work",
                "cache_root": "/tmp/cache"
            })
            .to_string(),
        )
        .unwrap();
        QueenClient::new(&cfg, Secret::new("test-token")).unwrap()
    }

    fn heartbeat() -> HeartbeatRequest {
        serde_json::from_value(json!({
            "capacity": {
                "hostname": "drone-test",
                "os": "linux",
                "arch": "x86_64",
                "kind": "vm",
                "vcpu": 2,
                "mem_mib": 4096,
                "free_disk_mib": 1024,
                "docker_usable": false,
                "mise_version": null,
                "git_version": null
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn heartbeat_rotates_after_the_configured_failures_and_remembers_success() {
        let down = Router::new().route(
            "/v1/heartbeat",
            post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "offline") }),
        );
        let (first, first_task) = serve(down).await;
        let ok = Router::new().route(
            "/v1/heartbeat",
            post(|| async { Json(json!({"epoch": 2, "leases": []})) }),
        );
        let (second, second_task) = serve(ok).await;
        let client = client(&[first, second], 2);

        assert!(matches!(
            client.heartbeat(&heartbeat()).await,
            Err(ClientError::Status { status: 503, .. })
        ));
        assert_eq!(client.current.load(Ordering::Acquire), 0);
        assert!(matches!(
            client.heartbeat(&heartbeat()).await,
            Err(ClientError::Status { status: 503, .. })
        ));
        assert_eq!(client.current.load(Ordering::Acquire), 1);
        let response = client.heartbeat(&heartbeat()).await.unwrap();
        assert_eq!(response.epoch, 2);
        assert_eq!(client.current.load(Ordering::Acquire), 1);

        first_task.abort();
        second_task.abort();
    }

    #[tokio::test]
    async fn heartbeat_follows_only_a_configured_queen_redirect() {
        let ok = Router::new().route(
            "/v1/heartbeat",
            post(|| async { Json(json!({"epoch": 3, "leases": []})) }),
        );
        let (leader, leader_task) = serve(ok).await;
        let location = format!("{leader}/v1/heartbeat");
        let follower = Router::new().route(
            "/v1/heartbeat",
            post(move || {
                let location = location.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, location)],
                    )
                }
            }),
        );
        let (follower_url, follower_task) = serve(follower).await;
        let client = client(&[follower_url, leader], 3);

        assert_eq!(client.heartbeat(&heartbeat()).await.unwrap().epoch, 3);
        assert_eq!(client.current.load(Ordering::Acquire), 1);

        follower_task.abort();
        leader_task.abort();
    }

    #[tokio::test]
    async fn heartbeat_rejects_a_redirect_to_an_unconfigured_queen() {
        let calls = Arc::new(AtomicUsize::new(0));
        let target_calls = Arc::clone(&calls);
        let target = Router::new().route(
            "/v1/heartbeat",
            post(move || {
                let calls = Arc::clone(&target_calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"epoch": 3, "leases": []}))
                }
            }),
        );
        let (target_url, target_task) = serve(target).await;
        let location = format!("{target_url}/v1/heartbeat");
        let follower = Router::new().route(
            "/v1/heartbeat",
            post(move || {
                let location = location.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, location)],
                    )
                }
            }),
        );
        let (follower_url, follower_task) = serve(follower).await;
        let client = client(&[follower_url], 3);

        assert!(matches!(
            client.heartbeat(&heartbeat()).await,
            Err(ClientError::Redirect(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        follower_task.abort();
        target_task.abort();
    }

    #[tokio::test]
    async fn failed_redirect_does_not_skip_the_next_configured_queen() {
        let ok = Router::new().route(
            "/v1/heartbeat",
            post(|| async { Json(json!({"epoch": 3, "leases": []})) }),
        );
        let (reachable, reachable_task) = serve(ok).await;
        let unreachable = "http://127.0.0.1:1".to_owned();
        let location = format!("{unreachable}/v1/heartbeat");
        let follower = Router::new().route(
            "/v1/heartbeat",
            post(move || {
                let location = location.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, location)],
                    )
                }
            }),
        );
        let (follower_url, follower_task) = serve(follower).await;
        let client = client(&[follower_url, reachable, unreachable], 1);

        assert!(matches!(
            client.heartbeat(&heartbeat()).await,
            Err(ClientError::Http(_))
        ));
        assert_eq!(client.current.load(Ordering::Acquire), 1);
        assert_eq!(client.heartbeat(&heartbeat()).await.unwrap().epoch, 3);
        assert_eq!(client.current.load(Ordering::Acquire), 1);

        follower_task.abort();
        reachable_task.abort();
    }

    #[tokio::test]
    async fn heartbeat_rejects_a_grant_below_the_highest_seen_epoch() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let app = Router::new().route(
            "/v1/heartbeat",
            post(move || {
                let epoch = if handler_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    5
                } else {
                    4
                };
                async move { Json(json!({"epoch": epoch, "leases": []})) }
            }),
        );
        let (url, task) = serve(app).await;
        let client = client(&[url], 3);

        assert_eq!(client.heartbeat(&heartbeat()).await.unwrap().epoch, 5);
        assert!(matches!(
            client.heartbeat(&heartbeat()).await,
            Err(ClientError::Fenced {
                seen_epoch: 5,
                grant_epoch: 4
            })
        ));

        task.abort();
    }
}
