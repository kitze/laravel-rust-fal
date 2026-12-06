use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use laravel::http::client::{Client, PendingRequest};
use laravel::stream::StreamExt;
use serde_json::{Value, json};
use url::Url;

use crate::config::{
    FalConfig, FalMode, HEADER_OBJECT_LIFECYCLE, HEADER_STORE_IO, MockConfig, PollPolicy,
    PrivacyPolicy, is_loopback, is_non_public_host,
};
use crate::error::FalError;
use crate::types::{
    ChainOptions, ChainOutcome, DeletePayloadOutcome, FalJobOutput, ModelRoute, QueueStatus,
    QueueStatusResponse, QueueSubmission, RouteAttempt,
};

static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(Client::for_provider);

#[derive(Debug, Default)]
struct MockState {
    seq: AtomicU64,
    /// request_id -> (endpoint_id, poll_count)
    jobs: Mutex<HashMap<String, (String, u32)>>,
    deleted_requests: Mutex<Vec<String>>,
}

/// Privacy-hardened fal.ai async queue HTTP client (`queue.fal.run` + `api.fal.ai/v1`).
///
/// - Always sends privacy headers (`X-Fal-Store-IO: 0` and
///   `X-Fal-Object-Lifecycle-Preference: {"expiration_duration_seconds":3600}`, configurable).
/// - Uses `laravel::http::client::Client::for_provider()` so `laravel::http::client::fake()`
///   intercepts live-mode requests cleanly in integration tests.
/// - Supports deterministic offline [`FalMode::Mock`] returning fixture JSON & bytes without
///   requiring `FAL_KEY` or spending fal.ai credits.
#[derive(Clone)]
pub struct FalClient {
    config: FalConfig,
    mock_config: MockConfig,
    mock_state: Arc<MockState>,
}

impl fmt::Debug for FalClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FalClient")
            .field("config", &self.config)
            .field("mode", &self.mode())
            .finish()
    }
}

impl FalClient {
    /// Creates a new [`FalClient`] from [`FalConfig`].
    #[must_use]
    pub fn new(config: FalConfig) -> Self {
        let mock_config = MockConfig {
            delay_ms: config.mock_delay_ms,
            ..MockConfig::default()
        };
        Self {
            config,
            mock_config,
            mock_state: Arc::new(MockState::default()),
        }
    }

    /// Creates a deterministic offline mock client with custom [`MockConfig`].
    #[must_use]
    pub fn mock_with(mock_config: MockConfig) -> Self {
        Self {
            config: FalConfig::mock(),
            mock_config,
            mock_state: Arc::new(MockState::default()),
        }
    }

    /// Replaces the mock configuration used when [`FalMode::Mock`] is active.
    #[must_use]
    pub fn with_mock_config(mut self, mock_config: MockConfig) -> Self {
        self.mock_config = mock_config;
        self
    }

    #[must_use]
    pub fn config(&self) -> &FalConfig {
        &self.config
    }

    #[must_use]
    pub fn mode(&self) -> FalMode {
        self.config.parsed_mode()
    }

    #[must_use]
    pub fn privacy_policy(&self) -> PrivacyPolicy {
        self.config.privacy_policy()
    }

    /// Returns the list of request IDs whose payloads were deleted while running in mock mode.
    #[must_use]
    pub fn mock_deleted_requests(&self) -> Vec<String> {
        self.mock_state
            .deleted_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Submits a job to `POST {queue_base_url}/{endpoint_id}` with mandatory privacy headers.
    pub async fn submit(
        &self,
        endpoint_id: &str,
        input: &Value,
    ) -> Result<QueueSubmission, FalError> {
        let endpoint = validate_endpoint_id(endpoint_id)?;

        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            if let Some(reason) = self.mock_config.failing_endpoints.get(endpoint) {
                return Err(FalError::JobFailed {
                    endpoint_id: endpoint.to_owned(),
                    request_id: "mock-failed-submit".to_owned(),
                    message: reason.clone(),
                });
            }
            let seq = self.mock_state.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let request_id = format!("{}-{seq}", self.mock_config.request_id_prefix);
            self.mock_state
                .jobs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(request_id.clone(), (endpoint.to_owned(), 0));
            return Ok(QueueSubmission {
                request_id: request_id.clone(),
                status: Some(QueueStatus::InQueue),
                response_url: Some(format!(
                    "mock://queue.fal.run/{endpoint}/requests/{request_id}"
                )),
                status_url: Some(format!(
                    "mock://queue.fal.run/{endpoint}/requests/{request_id}/status"
                )),
                cancel_url: Some(format!(
                    "mock://queue.fal.run/{endpoint}/requests/{request_id}/cancel"
                )),
                queue_position: Some(0),
            });
        }

        let (queue_base, api_key) = self.ready_queue()?;
        let url = format!("{queue_base}/{endpoint}");
        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.post(url), api_key)
            .timeout(self.config.http_timeout())
            .json(input)
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::Api {
            status_code: status,
            message: format!("Invalid fal submit response JSON: {err}"),
        })
    }

    /// Queries job status via `GET {queue_base_url}/{endpoint_id}/requests/{request_id}/status`.
    pub async fn status(
        &self,
        endpoint_id: &str,
        request_id: &str,
        include_logs: bool,
    ) -> Result<QueueStatusResponse, FalError> {
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            let poll_num = {
                let mut jobs = self
                    .mock_state
                    .jobs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let entry = jobs
                    .entry(req_id.to_owned())
                    .or_insert_with(|| (endpoint.to_owned(), 0));
                entry.1 += 1;
                entry.1
            };

            let status = if poll_num <= self.mock_config.polls_before_complete {
                QueueStatus::InProgress
            } else {
                QueueStatus::Completed
            };
            return Ok(QueueStatusResponse {
                status,
                request_id: Some(req_id.to_owned()),
                queue_position: Some(0),
                response_url: Some(format!("mock://queue.fal.run/{endpoint}/requests/{req_id}")),
                logs: Vec::new(),
                error: None,
            });
        }

        let (queue_base, api_key) = self.ready_queue()?;
        let logs_flag = if include_logs { "1" } else { "0" };
        let url = format!("{queue_base}/{endpoint}/requests/{req_id}/status?logs={logs_flag}");
        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.get(url), api_key)
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::Api {
            status_code: status,
            message: format!("Invalid fal status response JSON: {err}"),
        })
    }

    /// Fetches the completed job JSON payload via `GET {queue_base_url}/{endpoint_id}/requests/{request_id}`.
    pub async fn result(&self, endpoint_id: &str, request_id: &str) -> Result<Value, FalError> {
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            let payload = self
                .mock_config
                .endpoint_fixtures
                .get(endpoint)
                .cloned()
                .unwrap_or_else(|| self.mock_config.fixture_json.clone());
            return Ok(payload);
        }

        let (queue_base, api_key) = self.ready_queue()?;
        let url = format!("{queue_base}/{endpoint}/requests/{req_id}");
        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.get(url), api_key)
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::Api {
            status_code: status,
            message: format!("Invalid fal result response JSON: {err}"),
        })
    }

    /// Polls `status()` with exponential backoff until `COMPLETED` (then fetches `result()`),
    /// returning `FalError::JobFailed` on `FAILED` or `FalError::Timeout` when deadline expires.
    pub async fn poll_until_ready(
        &self,
        endpoint_id: &str,
        request_id: &str,
        policy: &PollPolicy,
    ) -> Result<FalJobOutput, FalError> {
        self.poll_loop(endpoint_id, request_id, None, None, policy)
            .await
    }

    /// Polls a [`QueueSubmission`] until `COMPLETED`, honoring fal.ai's canonical same-origin
    /// `status_url` / `response_url` when present (required for subpath models like
    /// `fal-ai/flux/dev`) while falling back cleanly to constructed queue paths.
    pub async fn poll_submission(
        &self,
        endpoint_id: &str,
        submission: &QueueSubmission,
        policy: &PollPolicy,
    ) -> Result<FalJobOutput, FalError> {
        self.poll_loop(
            endpoint_id,
            &submission.request_id,
            submission.status_url.as_deref(),
            submission.response_url.as_deref(),
            policy,
        )
        .await
    }

    async fn poll_loop(
        &self,
        endpoint_id: &str,
        request_id: &str,
        status_url_hint: Option<&str>,
        response_url_hint: Option<&str>,
        policy: &PollPolicy,
    ) -> Result<FalJobOutput, FalError> {
        const MAX_CONSECUTIVE_TRANSIENT_ERRORS: u32 = 5;
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        let started = Instant::now();
        let deadline_std = started
            .checked_add(policy.timeout)
            .unwrap_or_else(|| started + Duration::from_secs(86_400));
        let deadline = tokio::time::Instant::from_std(deadline_std);
        let mut attempts: u32 = 0;
        let mut consecutive_transient_errors: u32 = 0;

        loop {
            if attempts > 0 && tokio::time::Instant::now() >= deadline {
                return Err(FalError::Timeout {
                    endpoint_id: endpoint.to_owned(),
                    request_id: req_id.to_owned(),
                    attempts,
                });
            }

            attempts += 1;
            let status_fut = self.status_with_url_hint(
                endpoint,
                req_id,
                policy.include_logs,
                status_url_hint,
            );
            let status_resp = match tokio::time::timeout_at(deadline, status_fut).await {
                Ok(Ok(resp)) => {
                    consecutive_transient_errors = 0;
                    resp
                }
                Ok(Err(err)) if is_transient_poll_error(&err) => {
                    consecutive_transient_errors += 1;
                    if consecutive_transient_errors >= MAX_CONSECUTIVE_TRANSIENT_ERRORS {
                        return Err(err);
                    }
                    tracing::warn!(
                        endpoint_id = %endpoint,
                        request_id = %req_id,
                        attempt = attempts,
                        error = %err,
                        "Transient fal status poll error; retrying within backoff policy"
                    );
                    if let Some(max_attempts) = policy.max_attempts
                        && attempts >= max_attempts
                    {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    let delay = policy.delay_for_attempt(attempts - 1).min(remaining);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    continue;
                }
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    return Err(FalError::Timeout {
                        endpoint_id: endpoint.to_owned(),
                        request_id: req_id.to_owned(),
                        attempts,
                    });
                }
            };

            match status_resp.status {
                QueueStatus::Completed => {
                    let result_url_hint = status_resp
                        .response_url
                        .as_deref()
                        .or(response_url_hint);
                    let result_fut = self.result_with_url_hint(endpoint, req_id, result_url_hint);
                    let data = match tokio::time::timeout_at(deadline, result_fut).await {
                        Ok(Ok(data)) => data,
                        Ok(Err(err)) => return Err(err),
                        Err(_) => {
                            return Err(FalError::Timeout {
                                endpoint_id: endpoint.to_owned(),
                                request_id: req_id.to_owned(),
                                attempts,
                            });
                        }
                    };
                    let elapsed_ms =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    return Ok(FalJobOutput {
                        endpoint_id: endpoint.to_owned(),
                        request_id: req_id.to_owned(),
                        data,
                        attempts,
                        elapsed_ms,
                    });
                }
                QueueStatus::Failed => {
                    return Err(FalError::JobFailed {
                        endpoint_id: endpoint.to_owned(),
                        request_id: req_id.to_owned(),
                        message: status_resp
                            .error
                            .unwrap_or_else(|| "fal job failed".to_owned()),
                    });
                }
                QueueStatus::InQueue | QueueStatus::InProgress | QueueStatus::Unknown => {
                    if let Some(max_attempts) = policy.max_attempts
                        && attempts >= max_attempts
                    {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    let delay = policy.delay_for_attempt(attempts - 1).min(remaining);
                    if delay >= remaining {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
    }

    async fn status_with_url_hint(
        &self,
        endpoint: &str,
        req_id: &str,
        include_logs: bool,
        status_url_hint: Option<&str>,
    ) -> Result<QueueStatusResponse, FalError> {
        if self.mode() == FalMode::Mock {
            return self.status(endpoint, req_id, include_logs).await;
        }
        let (queue_base, api_key) = self.ready_queue()?;
        let logs_flag = if include_logs { "1" } else { "0" };
        let url = match status_url_hint.and_then(|u| validate_same_origin_url(&queue_base, u)) {
            Some(mut parsed) => {
                // Preserve canonical fal status_url path while setting logs=0/1 cleanly.
                let existing_pairs: Vec<(String, String)> = parsed
                    .query_pairs()
                    .filter(|(k, _)| k != "logs")
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                {
                    let mut qp = parsed.query_pairs_mut();
                    qp.clear();
                    for (k, v) in existing_pairs {
                        qp.append_pair(&k, &v);
                    }
                    qp.append_pair("logs", logs_flag);
                }
                parsed.into()
            }
            None => format!("{queue_base}/{endpoint}/requests/{req_id}/status?logs={logs_flag}"),
        };

        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.get(url), api_key)
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::Api {
            status_code: status,
            message: format!("Invalid fal status response JSON: {err}"),
        })
    }

    async fn result_with_url_hint(
        &self,
        endpoint: &str,
        req_id: &str,
        response_url_hint: Option<&str>,
    ) -> Result<Value, FalError> {
        if self.mode() == FalMode::Mock {
            return self.result(endpoint, req_id).await;
        }
        let (queue_base, api_key) = self.ready_queue()?;
        let url = match response_url_hint.and_then(|u| validate_same_origin_url(&queue_base, u)) {
            Some(parsed) => parsed.into(),
            None => format!("{queue_base}/{endpoint}/requests/{req_id}"),
        };

        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.get(url), api_key)
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::Api {
            status_code: status,
            message: format!("Invalid fal result response JSON: {err}"),
        })
    }

    /// Downloads generated media bytes from a fal output URL, enforcing an upper `max_bytes` cap
    /// while streaming (never buffering unbounded responses into memory) and rejecting non-public
    /// / insecure SSRF destinations.
    pub async fn download_output(&self, url: &str, max_bytes: usize) -> Result<Vec<u8>, FalError> {
        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            let bytes = self.mock_config.fixture_bytes.clone();
            if bytes.len() > max_bytes {
                return Err(FalError::OutputTooLarge {
                    actual_bytes: bytes.len(),
                    max_bytes,
                });
            }
            return Ok(bytes);
        }

        let trimmed = url.trim();
        if trimmed
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(FalError::InvalidRequest(
                "Output URL must not contain control characters or whitespace.".to_owned(),
            ));
        }
        let parsed = Url::parse(trimmed)
            .map_err(|err| FalError::InvalidRequest(format!("Invalid output URL: {err}")))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(FalError::InvalidRequest(
                "Output URL must not embed credentials.".to_owned(),
            ));
        }
        if parsed.host_str().is_none() {
            return Err(FalError::InvalidRequest(
                "Output URL must include a host.".to_owned(),
            ));
        }

        let allow_loopback = self.config.allow_insecure_host && is_loopback(&parsed);
        match parsed.scheme() {
            "https" => {
                if is_non_public_host(&parsed) && !allow_loopback {
                    return Err(FalError::InvalidRequest(
                        "Refused to download output from a non-public host.".to_owned(),
                    ));
                }
            }
            "http" if allow_loopback => {}
            other => {
                return Err(FalError::InvalidRequest(format!(
                    "Refused to download non-HTTPS output URL scheme '{other}'."
                )));
            }
        }

        let timeout = self.config.http_timeout();
        let download_fut = async {
            let response = HTTP_CLIENT
                .get(parsed.as_str())
                .timeout(timeout)
                .stream()
                .await
                .map_err(|err| FalError::Http(err.to_string()))?;

            let status = response.status().as_u16();
            if !(200..300).contains(&status) {
                let mut err_buf = Vec::new();
                let mut chunks = response.chunks();
                while let Some(chunk) = chunks.next().await {
                    let chunk = chunk.map_err(|err| FalError::Http(err.to_string()))?;
                    let remaining = 4096usize.saturating_sub(err_buf.len());
                    if remaining == 0 {
                        break;
                    }
                    let take = chunk.len().min(remaining);
                    err_buf.extend_from_slice(&chunk[..take]);
                    if err_buf.len() >= 4096 {
                        break;
                    }
                }
                let text = String::from_utf8_lossy(&err_buf);
                return Err(FalError::Api {
                    status_code: status,
                    message: truncate_body(&text),
                });
            }

            if let Some(content_len) = response
                .header("content-length")
                .and_then(|v| v.trim().parse::<usize>().ok())
                && content_len > max_bytes
            {
                return Err(FalError::OutputTooLarge {
                    actual_bytes: content_len,
                    max_bytes,
                });
            }

            let mut out = Vec::new();
            let mut chunks = response.chunks();
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk.map_err(|err| FalError::Http(err.to_string()))?;
                let next_len = out.len().saturating_add(chunk.len());
                if next_len > max_bytes {
                    return Err(FalError::OutputTooLarge {
                        actual_bytes: next_len,
                        max_bytes,
                    });
                }
                out.extend_from_slice(&chunk);
            }
            Ok(out)
        };

        tokio::time::timeout(timeout, download_fut)
            .await
            .map_err(|_| FalError::Http(format!("download timed out after {}s", timeout.as_secs())))?
    }

    /// Cancels an in-flight queue request via `PUT {queue_base_url}/{endpoint_id}/requests/{request_id}/cancel`.
    pub async fn cancel(&self, endpoint_id: &str, request_id: &str) -> Result<(), FalError> {
        self.cancel_with_url_hint(endpoint_id, request_id, None)
            .await
    }

    async fn cancel_with_url_hint(
        &self,
        endpoint_id: &str,
        request_id: &str,
        cancel_url_hint: Option<&str>,
    ) -> Result<(), FalError> {
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            return Ok(());
        }

        let (queue_base, api_key) = self.ready_queue()?;
        let url = match cancel_url_hint.and_then(|u| validate_same_origin_url(&queue_base, u)) {
            Some(parsed) => parsed.into(),
            None => format!("{queue_base}/{endpoint}/requests/{req_id}/cancel"),
        };
        let response = self
            .with_privacy_and_auth(HTTP_CLIENT.put(url), api_key)
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        if (200..300).contains(&status) || status == 400 || status == 404 {
            return Ok(());
        }
        Err(FalError::Api {
            status_code: status,
            message: truncate_body(&response.text()),
        })
    }

    /// Deletes stored request payloads immediately after download via
    /// `DELETE {api_base_url}/models/requests/{request_id}/payloads` for privacy hygiene.
    ///
    /// Treats `404` as `AlreadyDeleted` and `400` (request still running; CDN lifecycle header
    /// still expires objects after 1 hour) as `StillRunningDeferred` — matching `gifs/fal-client.ts`.
    pub async fn delete_request_payload(
        &self,
        request_id: &str,
    ) -> Result<DeletePayloadOutcome, FalError> {
        let req_id = validate_request_id(request_id)?;

        if self.mode() == FalMode::Mock {
            self.sleep_mock_delay().await;
            self.mock_state
                .deleted_requests
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(req_id.to_owned());
            return Ok(DeletePayloadOutcome::MockNoop);
        }

        let (api_base, api_key) = self.ready_api()?;
        let url = format!("{api_base}/models/requests/{req_id}/payloads");
        let response = HTTP_CLIENT
            .delete(url)
            .header("Authorization", format!("Key {api_key}"))
            .timeout(self.config.http_timeout())
            .send()
            .await
            .map_err(|err| FalError::Http(err.to_string()))?;

        let status = response.status().as_u16();
        match status {
            200..=299 => Ok(DeletePayloadOutcome::Deleted),
            404 => Ok(DeletePayloadOutcome::AlreadyDeleted),
            400 => Ok(DeletePayloadOutcome::StillRunningDeferred),
            _ => Err(FalError::Api {
                status_code: status,
                message: truncate_body(&response.text()),
            }),
        }
    }

    /// Executes an ordered primary + fallback [`ModelRoute`] chain (e.g. PixVerse primary → Wan
    /// 2.2 Animate fallback), guaranteeing post-attempt `delete_request_payload()` cleanup on
    /// every submitted request regardless of whether an attempt succeeds or fails.
    pub async fn execute_model_chain(
        &self,
        routes: &[ModelRoute],
        options: &ChainOptions,
    ) -> Result<ChainOutcome, FalError> {
        if routes.is_empty() {
            return Err(FalError::InvalidRequest(
                "model route chain must contain at least one ModelRoute".to_owned(),
            ));
        }

        let default_policy = options
            .poll_policy
            .clone()
            .unwrap_or_else(|| self.config.default_poll_policy());
        let mut failed_attempts = Vec::new();

        for (index, route) in routes.iter().enumerate() {
            let mut submitted_request_id: Option<String> = None;
            let mut submitted_cancel_url: Option<String> = None;
            let poll_policy = route.poll_policy.as_ref().unwrap_or(&default_policy);

            let attempt_res = async {
                let submission = self.submit(&route.endpoint_id, &route.input).await?;
                submitted_request_id = Some(submission.request_id.clone());
                submitted_cancel_url = submission.cancel_url.clone();
                self.poll_submission(&route.endpoint_id, &submission, poll_policy)
                    .await
            }
            .await;

            // Cancel still-running jobs (timeout / transport / API poll errors) BEFORE falling
            // back to another route so fal.ai does not continue running and double-billing both.
            if let Err(ref err) = attempt_res
                && matches!(
                    err,
                    FalError::Timeout { .. } | FalError::Http(_) | FalError::Api { .. }
                )
                && let Some(ref req_id) = submitted_request_id
                && let Err(cancel_err) = self
                    .cancel_with_url_hint(&route.endpoint_id, req_id, submitted_cancel_url.as_deref())
                    .await
            {
                tracing::warn!(
                    route = %route.name,
                    request_id = %req_id,
                    error = %cancel_err,
                    "Failed to cancel timed-out/aborted fal job before fallback"
                );
            }

            if options.cleanup_request_payloads
                && let Some(ref req_id) = submitted_request_id
                && let Err(cleanup_err) = self.delete_request_payload(req_id).await
            {
                tracing::warn!(
                    route = %route.name,
                    request_id = %req_id,
                    error = %cleanup_err,
                    "Failed to delete fal request payload during cleanup"
                );
            }

            match attempt_res {
                Ok(output) => {
                    return Ok(ChainOutcome {
                        route_name: route.name.clone(),
                        endpoint_id: output.endpoint_id,
                        request_id: output.request_id,
                        data: output.data,
                        estimated_cost_usd: route.estimated_cost_usd,
                        fallback_used: index > 0,
                        attempts: output.attempts,
                        elapsed_ms: output.elapsed_ms,
                        failed_attempts,
                    });
                }
                Err(err) => {
                    tracing::warn!(
                        route = %route.name,
                        endpoint_id = %route.endpoint_id,
                        error = %err,
                        "fal model route failed; trying next fallback if available"
                    );
                    failed_attempts.push(RouteAttempt {
                        route_name: route.name.clone(),
                        endpoint_id: route.endpoint_id.clone(),
                        request_id: submitted_request_id,
                        error: err.to_string(),
                    });
                }
            }
        }

        let last_error = failed_attempts
            .last()
            .map(|a| a.error.clone())
            .unwrap_or_else(|| "unknown fal error".to_owned());
        Err(FalError::AllRoutesFailed {
            attempts: failed_attempts.len(),
            last_error,
        })
    }

    fn with_privacy_and_auth(&self, req: PendingRequest, api_key: &str) -> PendingRequest {
        let privacy = self.privacy_policy();
        req.header("Authorization", format!("Key {api_key}"))
            .header(HEADER_STORE_IO, privacy.store_io_header_value())
            .header(HEADER_OBJECT_LIFECYCLE, privacy.lifecycle_header_value())
    }

    fn ready_queue(&self) -> Result<(String, &str), FalError> {
        let key = self
            .config
            .validated_api_key()
            .map_err(FalError::InvalidConfig)?;
        let base = self
            .config
            .validated_queue_base_url()
            .map_err(FalError::InvalidConfig)?;
        Ok((base, key))
    }

    fn ready_api(&self) -> Result<(String, &str), FalError> {
        let key = self
            .config
            .validated_api_key()
            .map_err(FalError::InvalidConfig)?;
        let base = self
            .config
            .validated_api_base_url()
            .map_err(FalError::InvalidConfig)?;
        Ok((base, key))
    }

    async fn sleep_mock_delay(&self) {
        if self.mock_config.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.mock_config.delay_ms)).await;
        }
    }
}

/// Validates a fal.ai model endpoint identifier (e.g. `"fal-ai/pixverse/swap"`).
pub fn validate_endpoint_id(raw: &str) -> Result<&str, FalError> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() || trimmed.len() > 256 {
        return Err(FalError::InvalidRequest(
            "endpoint_id must be non-empty and at most 256 characters.".to_owned(),
        ));
    }
    if trimmed.contains("..")
        || trimmed.contains("//")
        || trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
    {
        return Err(FalError::InvalidRequest(format!(
            "endpoint_id '{trimmed}' contains invalid characters or traversal segments."
        )));
    }
    Ok(trimmed)
}

/// Validates a fal.ai queue `request_id`, preventing URL path traversal or header injection.
pub fn validate_request_id(raw: &str) -> Result<&str, FalError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 160 {
        return Err(FalError::InvalidRequest(
            "request_id must be non-empty and at most 160 characters.".to_owned(),
        ));
    }
    if trimmed == "."
        || trimmed == ".."
        || trimmed.contains("..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(FalError::InvalidRequest(format!(
            "request_id '{trimmed}' contains invalid characters."
        )));
    }
    Ok(trimmed)
}

fn is_transient_poll_error(err: &FalError) -> bool {
    matches!(
        err,
        FalError::Http(_)
            | FalError::Api {
                status_code: 408 | 429 | 500..=599,
                ..
            }
    )
}

fn validate_same_origin_url(base_url: &str, candidate: &str) -> Option<Url> {
    let base = Url::parse(base_url).ok()?;
    let parsed = Url::parse(candidate.trim()).ok()?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return None;
    }
    if parsed.scheme() != base.scheme()
        || parsed.host_str() != base.host_str()
        || parsed.port_or_known_default() != base.port_or_known_default()
    {
        return None;
    }
    Some(parsed)
}

/// Helper to extract a video URL from standard fal.ai video outputs (`{"video":{"url":"..."}}`).
#[must_use]
pub fn extract_video_url(data: &Value) -> Option<&str> {
    data.get("video")
        .and_then(|v| v.get("url"))
        .and_then(Value::as_str)
}

/// Helper to extract the first image URL from standard fal.ai image outputs
/// (`{"images":[{"url":"..."}]}` or `{"image":{"url":"..."}}`).
#[must_use]
pub fn extract_image_url(data: &Value) -> Option<&str> {
    data.get("images")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .or_else(|| {
            data.get("image")
                .and_then(|img| img.get("url"))
                .and_then(Value::as_str)
        })
}

/// Convenience helper for building JSON input maps when constructing [`ModelRoute`] payloads.
#[must_use]
pub fn json_input(value: Value) -> Value {
    if value.is_object() {
        value
    } else {
        json!({ "input": value })
    }
}

fn truncate_body(body: &str) -> String {
    const LIMIT: usize = 240;
    let trimmed = body.trim();
    if trimmed.chars().count() <= LIMIT {
        trimmed.to_owned()
    } else {
        let mut out: String = trimmed.chars().take(LIMIT).collect();
        out.push('…');
        out
    }
}
