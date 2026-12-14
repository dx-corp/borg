//! Fetch a Queen GitHub App key by its Google Secret Manager resource name.

use std::sync::Arc;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Url};
use serde::Deserialize;

use crate::gcs_store::{GcsError, GcsTokenProvider};

const API_BASE: &str = "https://secretmanager.googleapis.com";
const MAX_RESPONSE_BYTES: usize = 128 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum SecretManagerError {
    #[error("Google Secret Manager request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Google Cloud credentials are unavailable")]
    Credentials,
    #[error("Google Secret Manager resource name is invalid")]
    InvalidResource,
    #[error("Google Secret Manager returned HTTP {0}")]
    Status(u16),
    #[error("Google Secret Manager response is invalid")]
    Payload,
    #[error("Google Secret Manager API URL is invalid")]
    Url,
}

pub struct SecretManagerClient {
    http: Client,
    api_base: Url,
    token: Arc<dyn GcsTokenProvider>,
}

impl SecretManagerClient {
    pub fn new(token: Arc<dyn GcsTokenProvider>) -> Result<Self, SecretManagerError> {
        Self::with_api_base(token, API_BASE)
    }

    fn with_api_base(
        token: Arc<dyn GcsTokenProvider>,
        api_base: &str,
    ) -> Result<Self, SecretManagerError> {
        let mut api_base = Url::parse(api_base).map_err(|_| SecretManagerError::Url)?;
        if !matches!(api_base.scheme(), "http" | "https") || api_base.host_str().is_none() {
            return Err(SecretManagerError::Url);
        }
        if !api_base.path().ends_with('/') {
            api_base.set_path(&format!("{}/", api_base.path()));
        }
        let http = Client::builder()
            .user_agent("borg-queen")
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            http,
            api_base,
            token,
        })
    }

    pub async fn fetch(&self, resource: &str) -> Result<String, SecretManagerError> {
        validate_resource(resource)?;
        let token = self
            .token
            .access_token()
            .await
            .map_err(|_: GcsError| SecretManagerError::Credentials)?;
        let response = self
            .http
            .get(self.secret_url(resource)?)
            .bearer_auth(token.expose())
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(SecretManagerError::Status(status.as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
        {
            return Err(SecretManagerError::Payload);
        }
        let mut body = Vec::new();
        let mut response = response;
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(body.len()) {
                return Err(SecretManagerError::Payload);
            }
            body.extend_from_slice(&chunk);
        }
        decode_payload(&body, resource)
    }

    fn secret_url(&self, resource: &str) -> Result<Url, SecretManagerError> {
        let parsed = parse_resource(resource)?;
        let mut url = self.api_base.clone();
        if url.host_str() == Some("secretmanager.googleapis.com")
            && let Some(location) = parsed.location
        {
            url.set_host(Some(&format!(
                "secretmanager.{location}.rep.googleapis.com"
            )))
            .map_err(|_| SecretManagerError::Url)?;
        }
        let prefix = url.path().trim_end_matches('/');
        url.set_path(&format!("{prefix}/v1/{resource}:access"));
        Ok(url)
    }
}

pub fn validate_resource(resource: &str) -> Result<(), SecretManagerError> {
    let parts: Vec<_> = resource.split('/').collect();
    parse_resource_parts(&parts).map(|_| ())
}

#[derive(Debug, PartialEq, Eq)]
struct SecretResource<'a> {
    project: &'a str,
    location: Option<&'a str>,
    secret: &'a str,
    version: &'a str,
}

fn parse_resource_parts<'a>(parts: &[&'a str]) -> Result<SecretResource<'a>, SecretManagerError> {
    let (project, location, secret, version) = match parts.len() {
        6 if parts[0] == "projects" && parts[2] == "secrets" && parts[4] == "versions" => {
            (parts[1], None, parts[3], parts[5])
        }
        8 if parts[0] == "projects"
            && parts[2] == "locations"
            && parts[4] == "secrets"
            && parts[6] == "versions" =>
        {
            (parts[1], Some(parts[3]), parts[5], parts[7])
        }
        _ => return Err(SecretManagerError::InvalidResource),
    };
    let valid_project = !project.is_empty()
        && project.len() <= 128
        && project
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    let valid_location = location.is_none_or(|value| {
        !value.is_empty()
            && value.len() <= 63
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    });
    let valid_secret = !secret.is_empty()
        && secret.len() <= 255
        && secret
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
    if !valid_project || !valid_location || !valid_secret || !valid_version(version) {
        return Err(SecretManagerError::InvalidResource);
    }
    Ok(SecretResource {
        project,
        location,
        secret,
        version,
    })
}

fn parse_resource(resource: &str) -> Result<SecretResource<'_>, SecretManagerError> {
    parse_resource_parts(&resource.split('/').collect::<Vec<_>>())
}

fn valid_version(version: &str) -> bool {
    let numeric = !version.starts_with('0')
        && version.bytes().all(|byte| byte.is_ascii_digit())
        && version.parse::<u64>().is_ok();
    let alias = !version.is_empty()
        && version.len() <= 63
        && version
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic())
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
    numeric || alias
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AccessResponse {
    name: String,
    payload: SecretPayload,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SecretPayload {
    data: String,
    data_crc32c: Option<String>,
}

fn decode_payload(body: &[u8], resource: &str) -> Result<String, SecretManagerError> {
    let response: AccessResponse =
        serde_json::from_slice(body).map_err(|_| SecretManagerError::Payload)?;
    let requested = parse_resource(resource).map_err(|_| SecretManagerError::Payload)?;
    let returned = parse_resource(&response.name).map_err(|_| SecretManagerError::Payload)?;
    let same_project = requested.project == returned.project
        || (!requested.project.bytes().all(|byte| byte.is_ascii_digit())
            && returned.project.bytes().all(|byte| byte.is_ascii_digit()));
    let returned_version = returned.version;
    if !same_project
        || requested.location != returned.location
        || requested.secret != returned.secret
        || returned_version.starts_with('0')
        || returned_version.parse::<u64>().is_err()
        || (requested.version.parse::<u64>().is_ok() && requested.version != returned_version)
    {
        return Err(SecretManagerError::Payload);
    }
    let data = STANDARD
        .decode(response.payload.data)
        .map_err(|_| SecretManagerError::Payload)?;
    if let Some(checksum) = response.payload.data_crc32c
        && checksum
            .parse::<u32>()
            .map_err(|_| SecretManagerError::Payload)?
            != crc32c(&data)
    {
        return Err(SecretManagerError::Payload);
    }
    let value = String::from_utf8(data).map_err(|_| SecretManagerError::Payload)?;
    if value.is_empty() {
        return Err(SecretManagerError::Payload);
    }
    Ok(value)
}

fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in data {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secret::Secret;
    use crate::wake::BoxFuture;
    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
        response::Response,
    };
    use tokio::sync::mpsc;

    const RESOURCE: &str = "projects/example-project/secrets/borg-app-key/versions/latest";

    struct TestToken;

    impl GcsTokenProvider for TestToken {
        fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<Secret, GcsError>> {
            Box::pin(async { Ok(Secret::new("test-access-token")) })
        }
    }

    async fn server(
        response: Response,
    ) -> (
        String,
        mpsc::UnboundedReceiver<(String, String)>,
        tokio::task::JoinHandle<()>,
    ) {
        let (requests, receiver) = mpsc::unbounded_channel();
        let response = std::sync::Arc::new(std::sync::Mutex::new(Some(response)));
        let app = Router::new().fallback(move |request: Request<Body>| {
            let response = response.clone();
            let requests = requests.clone();
            async move {
                let authorization = request
                    .headers()
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                let _ = requests.send((request.uri().to_string(), authorization));
                response.lock().unwrap().take().unwrap_or_else(|| {
                    Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(Body::empty())
                        .unwrap()
                })
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, receiver, task)
    }

    fn client(endpoint: &str) -> SecretManagerClient {
        SecretManagerClient::with_api_base(Arc::new(TestToken), endpoint).unwrap()
    }

    #[tokio::test]
    async fn fetch_uses_resource_reference_and_verifies_google_response() {
        let value = b"-----BEGIN PRIVATE KEY-----\ntest\n";
        let body = serde_json::to_vec(&serde_json::json!({
            "name": "projects/123456/secrets/borg-app-key/versions/3",
            "payload": {
                "data": STANDARD.encode(value),
                "dataCrc32c": crc32c(value).to_string()
            }
        }))
        .unwrap();
        let (endpoint, mut requests, task) = server(Response::new(Body::from(body))).await;
        assert_eq!(
            client(&endpoint).fetch(RESOURCE).await.unwrap().as_bytes(),
            value
        );
        task.abort();
        assert_eq!(
            requests.recv().await.unwrap(),
            (
                format!("/v1/{RESOURCE}:access"),
                "Bearer test-access-token".to_owned()
            )
        );
    }

    #[tokio::test]
    async fn fetch_rejects_invalid_resources_without_a_request() {
        let (endpoint, mut requests, task) = server(Response::new(Body::empty())).await;
        let error = client(&endpoint)
            .fetch("projects/example/secrets/key/versions/0")
            .await
            .unwrap_err();
        task.abort();
        assert!(matches!(error, SecretManagerError::InvalidResource));
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn fetch_sanitizes_status_errors_and_does_not_follow_redirects() {
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::FOUND,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let response = Response::builder()
                .status(status)
                .header("location", "http://127.0.0.1/redirect-target")
                .body(Body::from("provider-body test-access-token"))
                .unwrap();
            let (endpoint, mut requests, task) = server(response).await;
            let error = client(&endpoint).fetch(RESOURCE).await.unwrap_err();
            task.abort();
            assert!(matches!(error, SecretManagerError::Status(_)));
            assert!(!error.to_string().contains("provider-body"));
            assert!(!error.to_string().contains("test-access-token"));
            assert!(requests.try_recv().is_ok());
            assert!(requests.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn fetch_caps_the_response_body() {
        let body = Body::from(vec![b'a'; MAX_RESPONSE_BYTES + 1]);
        let (endpoint, _requests, task) = server(Response::new(body)).await;
        let error = client(&endpoint).fetch(RESOURCE).await.unwrap_err();
        task.abort();
        assert!(matches!(error, SecretManagerError::Payload));
    }

    #[test]
    fn decode_rejects_mismatched_secret_and_checksum() {
        let body = serde_json::to_vec(&serde_json::json!({
            "name": "projects/123456/secrets/other-key/versions/3",
            "payload": {"data": STANDARD.encode(b"key")}
        }))
        .unwrap();
        assert!(matches!(
            decode_payload(&body, RESOURCE),
            Err(SecretManagerError::Payload)
        ));
        let body = serde_json::to_vec(&serde_json::json!({
            "name": "projects/123456/secrets/borg-app-key/versions/3",
            "payload": {"data": STANDARD.encode(b"key"), "dataCrc32c": "1"}
        }))
        .unwrap();
        assert!(matches!(
            decode_payload(&body, RESOURCE),
            Err(SecretManagerError::Payload)
        ));
    }

    #[test]
    fn resource_names_support_global_and_regional_secrets() {
        assert!(
            validate_resource("projects/example-project/secrets/borg-app-key/versions/latest")
                .is_ok()
        );
        assert!(
            validate_resource(
                "projects/example-project/locations/us-central1/secrets/borg-app-key/versions/4"
            )
            .is_ok()
        );
        assert!(
            validate_resource(
                "projects/example-project/locations/us-central1/secrets/borg-app-key/versions/latest/extra"
            )
            .is_err()
        );
    }

    #[test]
    fn regional_resources_use_the_location_scoped_google_endpoint() {
        let client = SecretManagerClient::new(Arc::new(TestToken)).unwrap();
        let global = client.secret_url(RESOURCE).unwrap();
        assert_eq!(global.host_str(), Some("secretmanager.googleapis.com"));

        let regional = client
            .secret_url(
                "projects/example-project/locations/us-central1/secrets/borg-app-key/versions/4",
            )
            .unwrap();
        assert_eq!(
            regional.host_str(),
            Some("secretmanager.us-central1.rep.googleapis.com")
        );
        assert_eq!(
            regional.path(),
            "/v1/projects/example-project/locations/us-central1/secrets/borg-app-key/versions/4:access"
        );
    }

    #[test]
    fn crc32c_matches_the_google_checksum_format() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    }
}
