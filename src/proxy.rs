use crate::config::ProxyConfig;
use crate::metrics;
use crate::routing::CacheRouter;
use crate::worker::{LoadGuard, Worker};
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::stream::Stream;
use futures_util::StreamExt;
use pin_project_lite::pin_project;
use rand::Rng;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

pin_project! {
    struct LoadTrackingStream<S> {
        #[pin]
        inner: S,
        worker: Option<Arc<Worker>>,
    }

    impl<S> PinnedDrop for LoadTrackingStream<S> {
        fn drop(this: Pin<&mut Self>) {
            if let Some(worker) = this.project().worker.take() {
                worker.decrement_load();
            }
        }
    }
}

impl<S: Stream> Stream for LoadTrackingStream<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

/// HTTP status codes that are safe to retry
fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

/// Calculate exponential backoff with jitter
fn backoff_delay(config: &ProxyConfig, attempt: u32) -> Duration {
    let base = config.initial_backoff_ms as f32 * config.backoff_multiplier.powi(attempt as i32);
    let capped = (base as u64).min(config.max_backoff_ms);

    let jitter = config.jitter_factor.clamp(0.0, 1.0);
    if jitter > 0.0 {
        let mut rng = rand::rng();
        let jitter_scale: f32 = rng.random_range(-jitter..=jitter);
        let adjusted = (capped as f64 * (1.0 + jitter_scale as f64)).max(0.0) as u64;
        Duration::from_millis(adjusted)
    } else {
        Duration::from_millis(capped)
    }
}

/// Extract request text from a pre-parsed JSON value for cache-aware routing.
/// Returns empty string if json is None (parse failure) — graceful degradation.
pub fn extract_request_text(json: Option<&serde_json::Value>, path: &str) -> String {
    let Some(json) = json else {
        return String::new();
    };

    match path {
        "/v1/chat/completions" => extract_chat_text(json).unwrap_or_default(),
        "/v1/completions" => extract_completion_text(json).unwrap_or_default(),
        "/v1/messages" => extract_messages_text(json).unwrap_or_default(),
        "/v1/responses" => extract_responses_text(json).unwrap_or_default(),
        _ => String::new(),
    }
}

fn extract_chat_text(json: &serde_json::Value) -> Option<String> {
    let mut text = String::new();

    if let Some(tools) = json.get("tools") {
        text.push_str(&tools.to_string());
    }

    if let Some(messages) = json.get("messages") {
        text.push_str(&messages.to_string());
    }

    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn extract_completion_text(json: &serde_json::Value) -> Option<String> {
    json.get("prompt")
        .and_then(|p| p.as_str())
        .map(|s| s.to_string())
}

/// Extract text from Anthropic /v1/messages format.
/// Order: system → tools → messages (the stable parts first, messages vary).
fn extract_messages_text(json: &serde_json::Value) -> Option<String> {
    let mut text = String::new();

    // Anthropic carries the system prompt in a top-level field rather than as a
    // message, and the engine renders it ahead of everything else, so it is the
    // front of the KV prefix. Leaving it out made two sessions that share a
    // first message but have different system prompts produce the same key.
    if let Some(system) = json.get("system") {
        text.push_str(&system.to_string());
    }

    if let Some(tools) = json.get("tools") {
        text.push_str(&tools.to_string());
    }

    if let Some(messages) = json.get("messages") {
        text.push_str(&messages.to_string());
    }

    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// Extract text from the OpenAI Responses API format (`/v1/responses`).
/// Order: instructions → tools → input.
///
/// `instructions` and `tools` are the stable part of an agent session and
/// `input` is the growing conversation, so putting them in that order gives the
/// prefix tree the same shape it already sees for chat completions.
///
/// `input` is serialized whole, whether it is a plain string or the array of
/// items (`message`, `function_call`, `function_call_output`, `reasoning`, ...)
/// that agent clients send. Serializing the value rather than walking it keeps
/// this in step with `extract_chat_text`, and means item types added upstream
/// still contribute to the prefix instead of silently dropping out of it.
fn extract_responses_text(json: &serde_json::Value) -> Option<String> {
    let mut text = String::new();

    if let Some(instructions) = json.get("instructions") {
        text.push_str(&instructions.to_string());
    }

    if let Some(tools) = json.get("tools") {
        text.push_str(&tools.to_string());
    }

    if let Some(input) = json.get("input") {
        text.push_str(&input.to_string());
    }

    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

// ------------------------------------------------------------------
// Remote-media (image_url / video_url / input_image) SSRF guard
// ------------------------------------------------------------------

const REMOTE_MEDIA_ERROR_BODY: &str = r#"{"error":{"message":"Remote image/video URLs are not permitted.","type":"invalid_request_error","code":"remote_media_url_disallowed"}}"#;

/// Extract the URL string from an `image_url` / `video_url` part.
/// Handles both shorthand (`"image_url": "data:image/..."`) and object form
/// (`"image_url": {"url": "data:image/..."}`).
fn get_media_url<'v>(item: &'v serde_json::Value, key: &str) -> Option<&'v str> {
    let media = item.get(key)?;
    media.as_str().or_else(|| media.get("url")?.as_str())
}

/// Map a content part's `type` to the field its URL lives under.
///
/// Chat Completions and Anthropic messages use `image_url` / `video_url`. The
/// Responses API names an image part `input_image` but still carries the URL
/// under `image_url`, and adds `input_file`, whose remote form is `file_url` —
/// a form that exists on Responses only, which is exactly why it was missing
/// here. The table is shared across all paths on purpose: recognizing a part
/// type that a given API would not send only makes the guard stricter, never
/// weaker.
fn media_url_field(part_type: &str) -> Option<&'static str> {
    match part_type {
        "image_url" => Some("image_url"),
        "video_url" => Some("video_url"),
        "input_image" => Some("image_url"),
        "input_file" => Some("file_url"),
        _ => None,
    }
}

/// Whether any part of one `content[]` array carries a non-`data:` URL.
fn parts_carry_remote_media(parts: &[serde_json::Value]) -> bool {
    parts.iter().any(|part| {
        let Some(field) = part
            .get("type")
            .and_then(serde_json::Value::as_str)
            .and_then(media_url_field)
        else {
            return false;
        };
        // An `input_image` may carry a `file_id` instead of a URL; no URL means
        // nothing remote to block.
        get_media_url(part, field)
            .and_then(|url| url.as_bytes().get(..5))
            .is_some_and(|p| !p.eq_ignore_ascii_case(b"data:"))
    })
}

/// Validate that no image or video part in the request contains a remote URL.
/// Operates on an already-parsed `serde_json::Value` (from `proxy_request`).
///
/// Returns `Ok(())` if the request is allowed, or `Err((status, body))` if it must be blocked.
pub fn validate_remote_media(
    json: Option<&serde_json::Value>,
    path: &str,
    policy: u16,
) -> Result<(), (StatusCode, String)> {
    if policy == 200 {
        return Ok(());
    }
    let json = match json {
        Some(v) => v,
        None => return Ok(()),
    };

    // Both shapes are an array of items that each hold a `content[]` array:
    // `messages` for chat completions and Anthropic messages, `input` for the
    // Responses API. Any other path carries no media parts to check.
    let items = match path {
        "/v1/chat/completions" | "/v1/messages" => json.get("messages"),
        "/v1/responses" => json.get("input"),
        _ => return Ok(()),
    };
    let Some(items) = items.and_then(serde_json::Value::as_array) else {
        return Ok(());
    };

    for item in items {
        let Some(parts) = item.get("content").and_then(serde_json::Value::as_array) else {
            continue;
        };
        if parts_carry_remote_media(parts) {
            warn!("{} blocked remote media URL in request", path);
            let status = StatusCode::from_u16(policy).unwrap_or(StatusCode::BAD_REQUEST);
            return Err((status, REMOTE_MEDIA_ERROR_BODY.to_string()));
        }
    }

    Ok(())
}

/// Check if the response indicates streaming (SSE)
fn is_streaming_response(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("text/event-stream"))
        .unwrap_or(false)
}

/// Headers to strip when forwarding
const STRIP_HEADERS: &[&str] = &["host", "content-length", "transfer-encoding"];

/// Build forwarded headers from the original request
fn build_forward_headers(original: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in original.iter() {
        let name_str = name.as_str().to_lowercase();
        if STRIP_HEADERS.contains(&name_str.as_str()) {
            continue;
        }
        headers.insert(name.clone(), value.clone());
    }
    headers
}

/// Forward a request to a specific worker, handling streaming.
/// Returns the response and whether it was successful.
async fn forward_to_worker(
    client: &reqwest::Client,
    worker: &Worker,
    path: &str,
    method: &reqwest::Method,
    body: Bytes,
    headers: &HeaderMap,
    timeout: Duration,
) -> Result<Response, StatusCode> {
    let url = format!("{}{}", worker.url(), path);

    let forward_headers = build_forward_headers(headers);

    let response = client
        .request(method.clone(), &url)
        .headers(reqwest_headers(&forward_headers))
        .body(body.clone())
        .timeout(timeout)
        .send()
        .await
        .map_err(|e| {
            if e.is_timeout() {
                debug!("Request to {} timed out", url);
                StatusCode::GATEWAY_TIMEOUT
            } else if e.is_connect() {
                debug!("Connection to {} failed: {}", url, e);
                StatusCode::BAD_GATEWAY
            } else {
                debug!("Request to {} failed: {}", url, e);
                StatusCode::BAD_GATEWAY
            }
        })?;

    let status = response.status();
    let resp_headers = response.headers().clone();

    if is_streaming_response(&resp_headers) {
        // Streaming response: pipe the byte stream through
        let stream = response.bytes_stream().map(|result| {
            result.map_err(|e| axum::Error::new(std::io::Error::new(std::io::ErrorKind::Other, e)))
        });

        let mut builder = Response::builder().status(status.as_u16());
        for (name, value) in resp_headers.iter() {
            builder = builder.header(name.as_str(), value.as_bytes());
        }

        Ok(builder
            .body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()))
    } else {
        // Non-streaming: read full body
        let resp_body = response.bytes().await.map_err(|e| {
            debug!("Failed to read response body from {}: {}", url, e);
            StatusCode::BAD_GATEWAY
        })?;

        let mut builder = Response::builder().status(status.as_u16());
        for (name, value) in resp_headers.iter() {
            builder = builder.header(name.as_str(), value.as_bytes());
        }

        Ok(builder
            .body(Body::from(resp_body))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()))
    }
}

/// Convert axum HeaderMap to reqwest HeaderMap
fn reqwest_headers(headers: &HeaderMap) -> reqwest::header::HeaderMap {
    let mut out = reqwest::header::HeaderMap::new();
    for (name, value) in headers.iter() {
        if let (Ok(n), Ok(v)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            out.insert(n, v);
        }
    }
    out
}

/// Main proxy handler with retry logic.
pub async fn proxy_request(
    client: &reqwest::Client,
    router: &CacheRouter,
    path: &str,
    method: &reqwest::Method,
    body: Bytes,
    headers: &HeaderMap,
    proxy_config: &ProxyConfig,
) -> Response {
    let json_value = serde_json::from_slice::<serde_json::Value>(&body).ok();

    // SSRF guard: block requests with remote (non-data-URI) image/video URLs
    if let Err((status, body)) = validate_remote_media(
        json_value.as_ref(),
        path,
        proxy_config.remote_media_url_policy,
    ) {
        return Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap_or_else(|_| status.into_response());
    }

    let request_text = extract_request_text(json_value.as_ref(), path);
    let start = Instant::now();

    let max_attempts = proxy_config.max_retries + 1;
    let mut last_response: Option<Response> = None;
    let mut last_failed: Option<usize> = None;

    for attempt in 0..max_attempts {
        // Select a worker, excluding the one that just failed
        let worker_idx = match router.select_worker(&request_text, last_failed) {
            Some(idx) => idx,
            None => {
                warn!("No available workers for request to {}", path);
                return (StatusCode::SERVICE_UNAVAILABLE, "No available workers").into_response();
            }
        };

        let worker = Arc::clone(&router.workers()[worker_idx]);

        // RAII guard: load is decremented when guard is dropped (including on cancellation)
        let guard = LoadGuard::new(Arc::clone(&worker));

        let result = forward_to_worker(
            client,
            &worker,
            path,
            method,
            body.clone(),
            headers,
            Duration::from_secs(proxy_config.request_timeout_secs),
        )
        .await;

        match result {
            Ok(response) => {
                let status = response.status();
                let success = status.is_success() || status.is_client_error();

                worker.record_outcome(success);

                if is_retryable_status(status) && attempt + 1 < max_attempts {
                    // Guard drops here → load decremented automatically
                    drop(guard);
                    last_failed = Some(worker_idx);
                    metrics::record_retry(attempt);
                    warn!(
                        "{} → {} retryable error status={} retry={}/{}, retrying",
                        path,
                        worker.url(),
                        status.as_u16(),
                        attempt + 1,
                        proxy_config.max_retries
                    );

                    let delay = backoff_delay(proxy_config, attempt);
                    tokio::time::sleep(delay).await;

                    last_response = Some(response);
                    continue;
                }

                if !status.is_success() {
                    warn!("{} → {} status={}", path, worker.url(), status.as_u16());
                }

                router.record_routed(worker_idx, &request_text);
                metrics::record_request_duration(worker.url(), start.elapsed());

                let mut response = if is_streaming_sse(&response) {
                    // Streaming: transfer load ownership to stream wrapper
                    let worker_arc = guard.disarm();
                    let (parts, body) = response.into_parts();
                    let tracking_stream = LoadTrackingStream {
                        inner: body.into_data_stream(),
                        worker: Some(worker_arc),
                    };
                    Response::from_parts(parts, Body::from_stream(tracking_stream))
                } else {
                    // Non-streaming: guard drops → load decremented automatically
                    response
                };

                if proxy_config.add_routed_peer_header {
                    response.headers_mut().insert(
                        "x-routed-peer",
                        worker
                            .url()
                            .parse()
                            .unwrap_or_else(|_| "invalid".parse().unwrap()),
                    );
                }

                return response;
            }
            Err(status) => {
                // Guard drops here → load decremented automatically
                worker.record_outcome(false);

                if attempt + 1 < max_attempts {
                    drop(guard);
                    last_failed = Some(worker_idx);
                    metrics::record_retry(attempt);
                    warn!(
                        "{} → {} connection error status={} retry={}/{}, retrying",
                        path,
                        worker.url(),
                        status.as_u16(),
                        attempt + 1,
                        proxy_config.max_retries
                    );

                    let delay = backoff_delay(proxy_config, attempt);
                    tokio::time::sleep(delay).await;

                    continue;
                }

                warn!(
                    "{} → {} connection error status={} all {} attempts exhausted",
                    path,
                    worker.url(),
                    status.as_u16(),
                    max_attempts
                );
                return (status, "Backend unavailable").into_response();
            }
        }
    }

    // Exhausted all retries
    warn!("All {} retry attempts exhausted for {}", max_attempts, path);
    last_response.unwrap_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "All retry attempts exhausted",
        )
            .into_response()
    })
}

/// Check if a response is a streaming SSE response
fn is_streaming_sse(response: &Response) -> bool {
    response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("text/event-stream"))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_json(s: &str) -> Option<serde_json::Value> {
        serde_json::from_str(s).ok()
    }

    fn response_status(result: (StatusCode, String)) -> StatusCode {
        result.0
    }

    #[tokio::test]
    async fn test_allow_plain_text_content() {
        let json = parse_json(r#"{"messages":[{"role":"user","content":"Hello"}]}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_data_uri_image_url() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"data:image/png;base64,abc"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_data_uri_image_url_object_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,abc"}}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_block_http_image_url_string_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"http://evil.com/img.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn test_block_https_image_url_string_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"https://evil.com/img.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn test_block_http_image_url_object_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://evil.com/img.png"}}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_block_video_url_string_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"video_url","video_url":"http://evil.com/vid.mp4"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_block_video_url_object_form() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"video_url","video_url":{"url":"https://evil.com/vid.mp4"}}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_allow_when_policy_is_200() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"http://evil.com/img.png"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 200).is_ok());
    }

    #[tokio::test]
    async fn test_allow_non_chat_path() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"http://evil.com/img.png"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_malformed_json() {
        let json: Option<serde_json::Value> = None;
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_missing_messages() {
        let json = parse_json(r#"{"model":"gpt-4"}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_messages_not_array() {
        let json = parse_json(r#"{"messages":"not-an-array"}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_content_string() {
        let json = parse_json(r#"{"messages":[{"role":"user","content":"hello"}]}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_unknown_part_type() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_no_url_key_in_object() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{}}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_url_not_string() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":123}}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_data_uri_video_url() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"video_url","video_url":"data:video/mp4;base64,abc"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_block_returns_custom_status_500() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"http://evil.com/img.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 500);
        assert!(result.is_err());
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[tokio::test]
    async fn test_block_ftp_url() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"ftp://evil.com/img.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_allow_empty_content_array() {
        let json = parse_json(r#"{"messages":[{"role":"user","content":[]}]}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_empty_messages_array() {
        let json = parse_json(r#"{"messages":[]}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_missing_content_field() {
        let json = parse_json(r#"{"messages":[{"role":"user"}]}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_allow_image_url_without_type() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"image_url":"http://evil.com/img.png"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/chat/completions", 400).is_ok());
    }

    #[tokio::test]
    async fn test_extract_request_text_with_valid_json() {
        let json = parse_json(r#"{"messages":[{"role":"user","content":"Hello"}]}"#);
        let text = extract_request_text(json.as_ref(), "/v1/chat/completions");
        assert!(text.contains("Hello"));
    }

    #[tokio::test]
    async fn test_extract_request_text_with_none() {
        let text = extract_request_text(None, "/v1/chat/completions");
        assert!(text.is_empty());
    }

    #[tokio::test]
    async fn test_extract_request_text_completions_path() {
        let json = parse_json(r#"{"prompt":"summarize"}"#);
        let text = extract_request_text(json.as_ref(), "/v1/completions");
        assert_eq!(text, "summarize");
    }

    #[tokio::test]
    async fn test_messages_system_string_is_in_the_key() {
        let json =
            parse_json(r#"{"system":"BE_TERSE","messages":[{"role":"user","content":"hi"}]}"#);
        let text = extract_request_text(json.as_ref(), "/v1/messages");
        assert!(text.contains("BE_TERSE"), "system missing from key: {text}");
    }

    #[tokio::test]
    async fn test_messages_system_block_array_is_in_the_key() {
        // Anthropic also allows system as an array of text blocks.
        let json = parse_json(
            r#"{"system":[{"type":"text","text":"BE_TERSE"}],"messages":[{"role":"user","content":"hi"}]}"#,
        );
        let text = extract_request_text(json.as_ref(), "/v1/messages");
        assert!(text.contains("BE_TERSE"), "system missing from key: {text}");
    }

    #[tokio::test]
    async fn test_messages_system_precedes_tools_and_messages() {
        let json = parse_json(
            r#"{"system":"SYS_A","tools":[{"name":"TOOL_B"}],"messages":[{"role":"user","content":"MSG_C"}]}"#,
        );
        let text = extract_request_text(json.as_ref(), "/v1/messages");
        let (s, t, m) = (
            text.find("SYS_A").unwrap(),
            text.find("TOOL_B").unwrap(),
            text.find("MSG_C").unwrap(),
        );
        assert!(
            s < t && t < m,
            "expected system -> tools -> messages, got {text}"
        );
    }

    /// The point of the fix: differing system prompts must not collapse to one
    /// key just because the first message happens to match.
    #[tokio::test]
    async fn test_messages_differing_system_prompts_diverge_immediately() {
        let a = parse_json(
            r#"{"system":"you are a pirate","messages":[{"role":"user","content":"hello"}]}"#,
        );
        let b = parse_json(
            r#"{"system":"you are a lawyer","messages":[{"role":"user","content":"hello"}]}"#,
        );
        let ta = extract_request_text(a.as_ref(), "/v1/messages");
        let tb = extract_request_text(b.as_ref(), "/v1/messages");
        assert_ne!(ta, tb);

        // They must diverge inside the system prompt, not only at the tail --
        // the radix tree matches by prefix, so a late divergence would still be
        // scored as a long shared prefix and routed as a hit.
        let shared = ta
            .chars()
            .zip(tb.chars())
            .take_while(|(x, y)| x == y)
            .count();
        assert!(
            shared < "{\"system\":\"you are a ".len() + 4,
            "keys shared {shared} leading chars; divergence is too late to matter"
        );
    }

    #[tokio::test]
    async fn test_messages_without_system_still_works() {
        let json = parse_json(r#"{"messages":[{"role":"user","content":"hi"}]}"#);
        let text = extract_request_text(json.as_ref(), "/v1/messages");
        assert!(text.contains("hi"));
    }

    #[tokio::test]
    async fn test_error_body_contains_expected_fields() {
        let parsed: serde_json::Value = serde_json::from_str(REMOTE_MEDIA_ERROR_BODY).unwrap();
        assert_eq!(
            parsed["error"]["code"].as_str().unwrap(),
            "remote_media_url_disallowed"
        );
        assert_eq!(
            parsed["error"]["type"].as_str().unwrap(),
            "invalid_request_error"
        );
        assert!(parsed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not permitted"));
    }

    // ----------------------------------------------------------------
    // /v1/responses (OpenAI Responses API)
    // ----------------------------------------------------------------

    #[tokio::test]
    async fn test_responses_string_input_is_extracted() {
        let json = parse_json(r#"{"model":"m","input":"summarize this"}"#);
        let text = extract_request_text(json.as_ref(), "/v1/responses");
        assert!(text.contains("summarize this"));
    }

    #[tokio::test]
    async fn test_responses_item_array_input_is_extracted() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello there"}]}]}"#,
        );
        let text = extract_request_text(json.as_ref(), "/v1/responses");
        assert!(text.contains("hello there"));
    }

    #[tokio::test]
    async fn test_responses_instructions_and_tools_precede_input() {
        let json = parse_json(
            r#"{"instructions":"BE_TERSE","tools":[{"name":"TOOL_X"}],"input":"INPUT_Y"}"#,
        );
        let text = extract_request_text(json.as_ref(), "/v1/responses");
        let (i, t, p) = (
            text.find("BE_TERSE").unwrap(),
            text.find("TOOL_X").unwrap(),
            text.find("INPUT_Y").unwrap(),
        );
        assert!(
            i < t && t < p,
            "expected instructions → tools → input, got {text}"
        );
    }

    #[tokio::test]
    async fn test_responses_non_message_items_contribute_to_prefix() {
        // Agent clients replay function calls and reasoning items verbatim; they
        // are part of the prompt the engine sees, so they must shape the prefix.
        let json = parse_json(
            r#"{"input":[{"type":"function_call","name":"get_weather","arguments":"{}"},{"type":"function_call_output","output":"sunny"},{"type":"reasoning","summary":[]}]}"#,
        );
        let text = extract_request_text(json.as_ref(), "/v1/responses");
        assert!(text.contains("get_weather"));
        assert!(text.contains("sunny"));
    }

    #[tokio::test]
    async fn test_responses_growing_session_shares_a_prefix() {
        // The whole point of the route: turn 2 must extend turn 1's text rather
        // than hash to something unrelated.
        let turn1 = parse_json(
            r#"{"instructions":"sys","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"one"}]}]}"#,
        );
        let turn2 = parse_json(
            r#"{"instructions":"sys","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"one"}]},{"type":"message","role":"user","content":[{"type":"input_text","text":"two"}]}]}"#,
        );
        let t1 = extract_request_text(turn1.as_ref(), "/v1/responses");
        let t2 = extract_request_text(turn2.as_ref(), "/v1/responses");

        let shared = t1
            .char_indices()
            .zip(t2.chars())
            .take_while(|((_, a), b)| a == b)
            .count();
        // All of turn 1 bar the closing `]` of `input` is a prefix of turn 2.
        assert!(
            shared >= t1.chars().count() - 1,
            "only {shared} of {} chars shared",
            t1.chars().count()
        );
    }

    #[tokio::test]
    async fn test_responses_empty_body_yields_empty_text() {
        let json = parse_json(r#"{"model":"m"}"#);
        assert!(extract_request_text(json.as_ref(), "/v1/responses").is_empty());
    }

    #[tokio::test]
    async fn test_responses_block_remote_input_image() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://example.com/a.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/responses", 400);
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn test_responses_block_remote_input_image_object_form() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":"http://example.com/a.png"}}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/responses", 400);
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn test_responses_allow_data_uri_input_image() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,abc"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_responses_allow_input_image_with_file_id() {
        // No URL at all: nothing remote to block.
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_image","file_id":"file-123"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_responses_allow_string_input() {
        let json = parse_json(r#"{"input":"just text"}"#);
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_responses_allow_when_policy_is_200() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://example.com/a.png"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 200).is_ok());
    }

    #[tokio::test]
    async fn test_responses_guard_ignores_messages_field() {
        // A Responses body has no `messages`; the guard must not read the wrong
        // field and miss (or invent) a violation.
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"https://example.com/a.png"}]}],"input":"text"}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_responses_block_remote_input_file_url() {
        // `input_file` + `file_url` is a Responses-only shape, which is exactly
        // why it was missing from the guard.
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_file","file_url":"https://example.com/a.pdf"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/responses", 400);
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn test_responses_allow_input_file_with_file_id() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_file","file_id":"file-123"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_responses_allow_input_file_with_base64_data() {
        let json = parse_json(
            r#"{"input":[{"type":"message","role":"user","content":[{"type":"input_file","file_data":"data:application/pdf;base64,abc","filename":"a.pdf"}]}]}"#,
        );
        assert!(validate_remote_media(json.as_ref(), "/v1/responses", 400).is_ok());
    }

    #[tokio::test]
    async fn test_chat_completions_still_blocked_after_refactor() {
        let json = parse_json(
            r#"{"messages":[{"role":"user","content":[{"type":"image_url","image_url":"https://example.com/a.png"}]}]}"#,
        );
        let result = validate_remote_media(json.as_ref(), "/v1/chat/completions", 400);
        assert_eq!(
            response_status(result.unwrap_err()),
            StatusCode::BAD_REQUEST
        );
    }
}
