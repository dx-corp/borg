//! Follow Queen redirects only when the target is an explicitly configured Queen.

use reqwest::{Client, RequestBuilder, Response, StatusCode, Url, header::LOCATION};

#[derive(Debug, thiserror::Error)]
pub enum QueenRedirectError {
    #[error("Queen request failed ({0})")]
    Http(#[from] reqwest::Error),
    #[error("Queen redirect has no valid Location")]
    Location,
    #[error("Queen redirect target is invalid")]
    InvalidTarget,
    #[error("Queen redirect target is not an explicitly configured endpoint")]
    UnconfiguredTarget,
    #[error("Queen request cannot be replayed after redirect")]
    UnreplayableRequest,
    #[error("Queen returned a second redirect")]
    TooManyRedirects,
}

pub async fn send_to_queen(
    client: &Client,
    request: RequestBuilder,
    allowed_queens: &[String],
) -> Result<Response, QueenRedirectError> {
    let request = request.build()?;
    let replayable = request.try_clone();
    let response = client.execute(request).await?;
    if response.status() != StatusCode::TEMPORARY_REDIRECT {
        return Ok(response);
    }

    let location = response
        .headers()
        .get(LOCATION)
        .and_then(|value| value.to_str().ok())
        .ok_or(QueenRedirectError::Location)?;
    let target = response
        .url()
        .join(location)
        .map_err(|_| QueenRedirectError::InvalidTarget)?;
    if !target.username().is_empty()
        || target.password().is_some()
        || target.fragment().is_some()
        || !allowed_queens
            .iter()
            .filter_map(|url| Url::parse(url).ok())
            .any(|allowed| matches_endpoint(&target, &allowed))
    {
        return Err(QueenRedirectError::UnconfiguredTarget);
    }

    let mut redirected = replayable.ok_or(QueenRedirectError::UnreplayableRequest)?;
    *redirected.url_mut() = target;
    let response = client.execute(redirected).await?;
    if response.status() == StatusCode::TEMPORARY_REDIRECT {
        return Err(QueenRedirectError::TooManyRedirects);
    }
    Ok(response)
}

fn matches_endpoint(target: &Url, endpoint: &Url) -> bool {
    let endpoint_path = endpoint.path().trim_end_matches('/');
    let target_path = target.path();
    let under_endpoint = endpoint_path.is_empty()
        || target_path == endpoint_path
        || target_path.starts_with(&format!("{endpoint_path}/"));

    under_endpoint
        && target.scheme() == endpoint.scheme()
        && target.host_str() == endpoint.host_str()
        && target.port_or_known_default() == endpoint.port_or_known_default()
}

pub(crate) fn configured_endpoint<'a>(
    target: &Url,
    allowed_queens: &'a [String],
) -> Option<&'a str> {
    allowed_queens.iter().find_map(|queen| {
        let endpoint = Url::parse(queen).ok()?;
        matches_endpoint(target, &endpoint).then_some(queen.as_str())
    })
}

#[cfg(test)]
fn parse_url(url: &str) -> Url {
    Url::parse(url).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use axum::{Router, response::Redirect};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn server(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    async fn redirect(State(target): State<String>) -> Redirect {
        Redirect::temporary(&target)
    }

    async fn authorized(
        State(requests): State<Arc<AtomicUsize>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        requests.fetch_add(1, Ordering::Relaxed);
        if headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some("Bearer test-token")
            && body.as_ref() == b"payload"
        {
            StatusCode::OK
        } else {
            StatusCode::UNAUTHORIZED
        }
    }

    async fn endpoints() -> (String, String, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let leader = server(
            Router::new()
                .route("/v1/control", post(authorized))
                .with_state(Arc::clone(&requests)),
        )
        .await;
        let leader_target = format!("{leader}/v1/control");
        let follower = server(
            Router::new()
                .route("/v1/control", post(redirect))
                .with_state(leader_target),
        )
        .await;
        (follower, leader, requests)
    }

    #[tokio::test]
    async fn trusted_redirect_preserves_authorization_and_request_body() {
        let (follower, leader, requests) = endpoints().await;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let response = send_to_queen(
            &client,
            client
                .post(format!("{follower}/v1/control"))
                .bearer_auth("test-token")
                .body("payload"),
            &[follower, leader],
        )
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn unconfigured_redirect_never_receives_the_authorization_header() {
        let (follower, _leader, requests) = endpoints().await;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let error = send_to_queen(
            &client,
            client
                .post(format!("{follower}/v1/control"))
                .bearer_auth("test-token")
                .body("payload"),
            std::slice::from_ref(&follower),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, QueenRedirectError::UnconfiguredTarget));
        assert_eq!(requests.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn configured_endpoint_matches_scheme_origin_and_base_path() {
        let endpoint = parse_url("https://queen.example.test/borg/");
        assert!(matches_endpoint(
            &parse_url("https://queen.example.test/borg/v1/heartbeat"),
            &endpoint
        ));
        assert!(!matches_endpoint(
            &parse_url("https://queen.example.test/borg-admin/v1/heartbeat"),
            &endpoint
        ));
        assert!(!matches_endpoint(
            &parse_url("http://queen.example.test/borg/v1/heartbeat"),
            &endpoint
        ));
    }
}
