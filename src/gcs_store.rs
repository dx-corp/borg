//! Generation-matched Google Cloud Storage objects used by Queen leadership.
//!
//! The platform VFS GCS adapter only creates immutable blobs; Borg needs
//! replace-by-generation for a lease and the authority snapshot, and Borg is
//! also built as a standalone crate. This adapter keeps that CAS contract
//! narrow and uses the GCS JSON API's `ifGenerationMatch` precondition.

use std::sync::Arc;
use std::time::Duration;

use reqwest::{Method, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::gce::GoogleAccessTokenProvider;
use crate::lead::{Generation, LeaseRecord, LeaseStore, LeaseStoreError, Precondition};
use crate::secret::Secret;
use crate::wake::BoxFuture;

const GCS_API_BASE: &str = "https://storage.googleapis.com/";
const METADATA_TOKEN_URL: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
const METADATA_TOKEN_SLACK_SECS: i64 = 60;

#[derive(Debug, thiserror::Error)]
pub enum GcsError {
    #[error("Google Cloud Storage request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Google Cloud Storage URL is invalid: {0}")]
    Url(String),
    #[error("Google Cloud Storage credentials failed: {0}")]
    Credentials(String),
    #[error("Google Cloud Storage returned {status}: {body}")]
    Status { status: u16, body: String },
    #[error("Google Cloud Storage object response is invalid: {0}")]
    Decode(String),
    #[error("Google Cloud Storage generation precondition failed")]
    PreconditionFailed,
}

pub trait GcsTokenProvider: Send + Sync {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<Secret, GcsError>>;
}

impl GcsTokenProvider for GoogleAccessTokenProvider {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<Secret, GcsError>> {
        Box::pin(async move {
            GoogleAccessTokenProvider::access_token(self)
                .await
                .map_err(|e| GcsError::Credentials(e.to_string()))
        })
    }
}

#[derive(Default)]
struct CachedToken {
    token: Option<Secret>,
    expires_at: i64,
}

/// Uses the attached service account on GCE. The VM's configured OAuth scope
/// must include `cloud-platform`; IAM still limits the account to its grants.
pub struct MetadataTokenProvider {
    http: reqwest::Client,
    url: Url,
    cached: Mutex<CachedToken>,
}

impl MetadataTokenProvider {
    pub fn new() -> Result<Self, GcsError> {
        let http = reqwest::Client::builder()
            .user_agent("borg-queen")
            .timeout(Duration::from_secs(5))
            .build()?;
        let url = Url::parse(METADATA_TOKEN_URL).map_err(|e| GcsError::Url(e.to_string()))?;
        Ok(Self {
            http,
            url,
            cached: Mutex::new(CachedToken::default()),
        })
    }
}

impl GcsTokenProvider for MetadataTokenProvider {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<Secret, GcsError>> {
        Box::pin(async move {
            let mut cached = self.cached.lock().await;
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            if let Some(token) = &cached.token
                && now + METADATA_TOKEN_SLACK_SECS < cached.expires_at
            {
                return Ok(token.clone());
            }
            #[derive(Deserialize)]
            struct TokenReply {
                access_token: String,
                expires_in: i64,
            }
            let response = self
                .http
                .get(self.url.clone())
                .header("Metadata-Flavor", "Google")
                .send()
                .await?;
            let status = response.status();
            if !status.is_success() {
                let body = response.text().await.unwrap_or_default();
                return Err(GcsError::Status {
                    status: status.as_u16(),
                    body: body.chars().take(200).collect(),
                });
            }
            let reply: TokenReply = response
                .json()
                .await
                .map_err(|e| GcsError::Decode(format!("metadata token: {e}")))?;
            let token = Secret::new(reply.access_token);
            cached.expires_at = now.saturating_add(reply.expires_in);
            cached.token = Some(token.clone());
            Ok(token)
        })
    }
}

pub struct GcsObjectStore {
    http: reqwest::Client,
    api_base: Url,
    bucket: String,
    token: Arc<dyn GcsTokenProvider>,
}

#[derive(Deserialize)]
struct ObjectMetadata {
    generation: String,
}

impl GcsObjectStore {
    pub fn new(
        bucket: impl Into<String>,
        token: Arc<dyn GcsTokenProvider>,
    ) -> Result<Self, GcsError> {
        Self::with_api_base(bucket, GCS_API_BASE, token)
    }

    pub fn with_api_base(
        bucket: impl Into<String>,
        api_base: &str,
        token: Arc<dyn GcsTokenProvider>,
    ) -> Result<Self, GcsError> {
        let bucket = bucket.into();
        if bucket.is_empty() || bucket.contains('/') {
            return Err(GcsError::Url(
                "bucket name is empty or contains a slash".into(),
            ));
        }
        let mut api_base = Url::parse(api_base).map_err(|e| GcsError::Url(e.to_string()))?;
        if !api_base.path().ends_with('/') {
            api_base.set_path(&format!("{}/", api_base.path()));
        }
        let http = reqwest::Client::builder()
            .user_agent("borg-queen")
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            http,
            api_base,
            bucket,
            token,
        })
    }

    fn object_url(&self, object: &str) -> Result<Url, GcsError> {
        let mut url = self.api_base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| GcsError::Url("API base cannot be a base URL".into()))?;
            path.pop_if_empty()
                .push("storage")
                .push("v1")
                .push("b")
                .push(&self.bucket)
                .push("o")
                .push(object);
        }
        Ok(url)
    }

    fn upload_url(&self) -> Result<Url, GcsError> {
        let mut url = self.api_base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| GcsError::Url("API base cannot be a base URL".into()))?;
            path.pop_if_empty()
                .push("upload")
                .push("storage")
                .push("v1")
                .push("b")
                .push(&self.bucket)
                .push("o");
        }
        Ok(url)
    }

    pub(crate) async fn read<T: DeserializeOwned>(
        &self,
        object: &str,
    ) -> Result<Option<(T, Generation)>, GcsError> {
        let token = self.token.access_token().await?;
        let object_url = self.object_url(object)?;
        let metadata = self
            .http
            .get(object_url.clone())
            .bearer_auth(token.expose())
            .query(&[("alt", "json")])
            .send()
            .await?;
        if metadata.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let metadata = self.decode::<ObjectMetadata>("GET", metadata).await?;

        let content = self
            .http
            .get(object_url)
            .bearer_auth(token.expose())
            .query(&[
                ("alt", "media"),
                ("ifGenerationMatch", metadata.generation.as_str()),
            ])
            .send()
            .await?;
        if content.status() == StatusCode::PRECONDITION_FAILED {
            return Err(GcsError::PreconditionFailed);
        }
        let content = self.decode_bytes("GET", content).await?;
        let value = serde_json::from_slice(&content)
            .map_err(|e| GcsError::Decode(format!("object {object}: {e}")))?;
        Ok(Some((value, Generation(metadata.generation))))
    }

    pub(crate) async fn write<T: Serialize>(
        &self,
        object: &str,
        value: &T,
        expected: Precondition,
    ) -> Result<Generation, GcsError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|e| GcsError::Decode(format!("encode object {object}: {e}")))?;
        self.write_bytes(object, &bytes, expected).await
    }

    async fn write_bytes(
        &self,
        object: &str,
        bytes: &[u8],
        expected: Precondition,
    ) -> Result<Generation, GcsError> {
        let token = self.token.access_token().await?;
        let expected_generation = match expected {
            Precondition::Absent => "0".to_owned(),
            Precondition::Generation(generation) => generation.0,
        };
        let mut request = self
            .http
            .request(Method::POST, self.upload_url()?)
            .bearer_auth(token.expose())
            .query(&[
                ("uploadType", "media"),
                ("name", object),
                ("ifGenerationMatch", expected_generation.as_str()),
            ])
            .header(reqwest::header::CONTENT_TYPE, "application/json");
        request = request.body(bytes.to_vec());
        let response = request.send().await?;
        if response.status() == StatusCode::PRECONDITION_FAILED {
            return Err(GcsError::PreconditionFailed);
        }
        let metadata: ObjectMetadata = self.decode("POST", response).await?;
        Ok(Generation(metadata.generation))
    }

    async fn decode<T: DeserializeOwned>(
        &self,
        method: &'static str,
        response: reqwest::Response,
    ) -> Result<T, GcsError> {
        let bytes = self.decode_bytes(method, response).await?;
        serde_json::from_slice(&bytes).map_err(|e| GcsError::Decode(e.to_string()))
    }

    async fn decode_bytes(
        &self,
        _method: &'static str,
        response: reqwest::Response,
    ) -> Result<Vec<u8>, GcsError> {
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(GcsError::Status {
                status: status.as_u16(),
                body: body.chars().take(200).collect(),
            });
        }
        Ok(response.bytes().await?.to_vec())
    }
}

pub struct GcsLeaseStore {
    objects: Arc<GcsObjectStore>,
    object: String,
}

impl GcsLeaseStore {
    pub fn new(objects: Arc<GcsObjectStore>) -> Self {
        Self {
            objects,
            object: "queen-lead.json".into(),
        }
    }
}

impl LeaseStore for GcsLeaseStore {
    fn read(&self) -> BoxFuture<'_, Result<Option<(LeaseRecord, Generation)>, LeaseStoreError>> {
        Box::pin(async move {
            self.objects
                .read(&self.object)
                .await
                .map_err(lease_store_error)
        })
    }

    fn write<'a>(
        &'a self,
        record: &'a LeaseRecord,
        expected: Precondition,
    ) -> BoxFuture<'a, Result<Generation, LeaseStoreError>> {
        Box::pin(async move {
            self.objects
                .write(&self.object, record, expected)
                .await
                .map_err(lease_store_error)
        })
    }
}

fn lease_store_error(error: GcsError) -> LeaseStoreError {
    match error {
        GcsError::PreconditionFailed => LeaseStoreError::PreconditionFailed,
        other => LeaseStoreError::Unavailable(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::body::{Body, to_bytes};
    use axum::extract::{Request, State};
    use axum::http::{Response, StatusCode};
    use axum::routing::any;
    use axum::{Json, Router};
    use tokio::sync::Mutex as AsyncMutex;

    use super::*;

    #[derive(Default)]
    struct MemoryObject {
        generation: u64,
        body: Vec<u8>,
    }

    #[derive(Default)]
    struct MockGcs {
        objects: AsyncMutex<BTreeMap<String, MemoryObject>>,
        next_generation: AtomicU64,
    }

    struct FixedToken;

    impl GcsTokenProvider for FixedToken {
        fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<Secret, GcsError>> {
            Box::pin(async { Ok(Secret::new("mock-token")) })
        }
    }

    async fn handle(State(state): State<Arc<MockGcs>>, request: Request) -> Response<Body> {
        let query: BTreeMap<_, _> = request
            .uri()
            .query()
            .map(|query| {
                form_urlencoded::parse(query.as_bytes())
                    .into_owned()
                    .collect()
            })
            .unwrap_or_default();
        let path = request.uri().path().to_owned();
        let object = query.get("name").cloned().unwrap_or_else(|| {
            path.rsplit_once("/o/")
                .map(|(_, name)| name.to_owned())
                .unwrap_or_default()
        });
        let object = object.as_str();
        let mut objects = state.objects.lock().await;
        if request.method() == Method::GET {
            let Some(current) = objects.get(object) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            if query.get("alt").map(String::as_str) == Some("json") {
                return Json(serde_json::json!({"generation": current.generation.to_string()}))
                    .into_response();
            }
            let generation = current.generation.to_string();
            if query.get("ifGenerationMatch").map(String::as_str) != Some(generation.as_str()) {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            return Response::builder()
                .status(StatusCode::OK)
                .body(Body::from(current.body.clone()))
                .unwrap();
        }

        let expected = query.get("ifGenerationMatch").map(String::as_str);
        let current = objects.get(object).map(|obj| obj.generation);
        let matches = match (expected, current) {
            (Some("0"), None) => true,
            (Some(expected), Some(current)) => expected == current.to_string(),
            _ => false,
        };
        if !matches {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        let object = object.to_owned();
        let body = to_bytes(request.into_body(), 4096).await.unwrap().to_vec();
        let generation = state.next_generation.fetch_add(1, Ordering::Relaxed) + 1;
        objects.insert(object, MemoryObject { generation, body });
        Json(serde_json::json!({"generation": generation.to_string()})).into_response()
    }

    use axum::response::IntoResponse;

    async fn server() -> (Arc<GcsObjectStore>, tokio::task::JoinHandle<()>) {
        let state = Arc::new(MockGcs::default());
        let app = Router::new()
            .fallback(any(handle))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let objects =
            GcsObjectStore::with_api_base("test-bucket", &base, Arc::new(FixedToken)).unwrap();
        (Arc::new(objects), task)
    }

    #[test]
    fn object_routes_preserve_the_base_path_and_encode_object_names() {
        let objects = GcsObjectStore::with_api_base(
            "test-bucket",
            "https://example.com/proxy/",
            Arc::new(FixedToken),
        )
        .unwrap();
        assert_eq!(
            objects.object_url("a/b").unwrap().path(),
            "/proxy/storage/v1/b/test-bucket/o/a%2Fb"
        );
        assert_eq!(
            objects.upload_url().unwrap().path(),
            "/proxy/upload/storage/v1/b/test-bucket/o"
        );
    }

    #[tokio::test]
    async fn lease_store_uses_gcs_generations_as_cas_fences() {
        let (objects, server) = server().await;
        let store = GcsLeaseStore::new(objects);
        let first = LeaseRecord {
            holder: "queen-a".into(),
            leader_url: None,
            epoch: 1,
            expires_at: 200,
        };
        assert!(store.read().await.unwrap().is_none());
        let generation = store.write(&first, Precondition::Absent).await.unwrap();
        assert_eq!(generation.0, "1");
        assert_eq!(
            store.read().await.unwrap(),
            Some((first.clone(), generation.clone()))
        );

        let second = LeaseRecord {
            holder: "queen-b".into(),
            leader_url: None,
            epoch: 2,
            expires_at: 300,
        };
        assert_eq!(
            store
                .write(&second, Precondition::Generation(Generation("0".into())))
                .await,
            Err(LeaseStoreError::PreconditionFailed)
        );
        let next = store
            .write(&second, Precondition::Generation(generation))
            .await
            .unwrap();
        assert_eq!(next.0, "2");
        assert_eq!(store.read().await.unwrap(), Some((second, next)));
        server.abort();
    }
}
