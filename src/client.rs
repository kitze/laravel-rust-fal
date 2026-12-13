use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use laravel::http::client::{Client, PendingRequest};
use laravel::stream::StreamExt;
use serde_json::{Value, json};
use url::Url;

use crate::config::{
    DEFAULT_MOCK_MP4_BYTES, DEFAULT_MOCK_PNG_BYTES, FalConfig, FalMode, HEADER_OBJECT_LIFECYCLE,
    HEADER_STORE_IO, MockConfig, PollPolicy, PrivacyPolicy, is_loopback, is_non_public_host,
};
use crate::error::FalError;
use crate::types::{
    CancelOutcome, ChainOptions, ChainOutcome, DeletePayloadOutcome, FalJobOutput, ModelRoute,
    QueueStatus, QueueStatusResponse, QueueSubmission, RouteAttempt,
};

static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(Client::for_provider);

const MAX_MOCK_HISTORY: usize = 1024;
const MAX_MOCK_JOBS: usize = 1024;

#[derive(Debug, Clone)]
struct MockJob {
    endpoint_id: String,
    poll_count: u32,
    status: QueueStatus,
    cancelled: bool,
}

#[derive(Debug, Default)]
struct MockState {
    seq: AtomicU64,
    jobs: Mutex<HashMap<String, MockJob>>,
    job_order: Mutex<VecDeque<String>>,
    deleted_requests: Mutex<VecDeque<String>>,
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

    /// Validates `config` (including `FAL_MODE`) and constructs a new [`FalClient`].
    ///
    /// # Errors
    ///
    /// Returns [`FalError::InvalidConfig`] if `FAL_MODE` is not `"live"` or `"mock"`.
    pub fn try_new(config: FalConfig) -> Result<Self, FalError> {
        config.validated_mode().map_err(FalError::InvalidConfig)?;
        Ok(Self::new(config))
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

    fn validated_mode(&self) -> Result<FalMode, FalError> {
        self.config
            .validated_mode()
            .map_err(FalError::InvalidConfig)
    }

    #[must_use]
    pub fn privacy_policy(&self) -> PrivacyPolicy {
        self.config.privacy_policy()
    }

    /// Returns the list of request IDs whose payloads were deleted while running in mock mode
    /// (bounded to the most recent 1024 entries).
    #[must_use]
    pub fn mock_deleted_requests(&self) -> Vec<String> {
        self.mock_state
            .deleted_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    /// Returns the number of currently tracked mock jobs.
    #[must_use]
    pub fn mock_active_job_count(&self) -> usize {
        self.mock_state
            .jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Clears all tracked mock jobs and deletion history.
    pub fn reset_mock_state(&self) {
        self.mock_state
            .jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.mock_state
            .job_order
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.mock_state
            .deleted_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// Submits a job to `POST {queue_base_url}/{endpoint_id}` with mandatory privacy headers.
    pub async fn submit(
        &self,
        endpoint_id: &str,
        input: &Value,
    ) -> Result<QueueSubmission, FalError> {
        let mode = self.validated_mode()?;
        let endpoint = validate_endpoint_id(endpoint_id)?;

        if mode == FalMode::Mock {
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
            {
                let mut jobs = self
                    .mock_state
                    .jobs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut order = self
                    .mock_state
                    .job_order
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while jobs.len() >= MAX_MOCK_JOBS {
                    if let Some(oldest) = order.pop_front() {
                        jobs.remove(&oldest);
                    } else {
                        break;
                    }
                }
                jobs.insert(
                    request_id.clone(),
                    MockJob {
                        endpoint_id: endpoint.to_owned(),
                        poll_count: 0,
                        status: QueueStatus::InQueue,
                        cancelled: false,
                    },
                );
                order.push_back(request_id.clone());
            }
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
            .map_err(|err| FalError::SubmissionOutcomeUnknown {
                endpoint_id: endpoint.to_owned(),
                message: format!("submission transport error: {err}"),
            })?;

        let status = response.status().as_u16();
        let text = response.text();
        if !(200..300).contains(&status) {
            return Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            });
        }

        serde_json::from_str(&text).map_err(|err| FalError::SubmissionOutcomeUnknown {
            endpoint_id: endpoint.to_owned(),
            message: format!("Invalid fal submit response JSON (HTTP {status}): {err}"),
        })
    }

    /// Queries job status via `GET {queue_base_url}/{endpoint_id}/requests/{request_id}/status`.
    pub async fn status(
        &self,
        endpoint_id: &str,
        request_id: &str,
        include_logs: bool,
    ) -> Result<QueueStatusResponse, FalError> {
        let mode = self.validated_mode()?;
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if mode == FalMode::Mock {
            self.sleep_mock_delay().await;
            let (status, error) = {
                let mut jobs = self
                    .mock_state
                    .jobs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(job) = jobs.get_mut(req_id) else {
                    return Err(FalError::Api {
                        status_code: 404,
                        message: format!("Mock request '{req_id}' not found."),
                    });
                };
                if job.endpoint_id != endpoint {
                    return Err(FalError::Api {
                        status_code: 404,
                        message: format!(
                            "Mock request '{req_id}' does not belong to endpoint '{endpoint}'."
                        ),
                    });
                }
                if job.cancelled {
                    (QueueStatus::Failed, Some("request cancelled".to_owned()))
                } else {
                    job.poll_count += 1;
                    if job.poll_count <= self.mock_config.polls_before_complete {
                        job.status = QueueStatus::InProgress;
                    } else {
                        job.status = QueueStatus::Completed;
                    }
                    (job.status.clone(), None)
                }
            };

            return Ok(QueueStatusResponse {
                status,
                request_id: Some(req_id.to_owned()),
                queue_position: Some(0),
                response_url: Some(format!("mock://queue.fal.run/{endpoint}/requests/{req_id}")),
                logs: Vec::new(),
                error,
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
        let mode = self.validated_mode()?;
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if mode == FalMode::Mock {
            self.sleep_mock_delay().await;
            {
                let jobs = self
                    .mock_state
                    .jobs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(job) = jobs.get(req_id) else {
                    return Err(FalError::Api {
                        status_code: 404,
                        message: format!("Mock request '{req_id}' not found."),
                    });
                };
                if job.endpoint_id != endpoint {
                    return Err(FalError::Api {
                        status_code: 404,
                        message: format!(
                            "Mock request '{req_id}' does not belong to endpoint '{endpoint}'."
                        ),
                    });
                }
                if job.cancelled {
                    return Err(FalError::Api {
                        status_code: 400,
                        message: format!("Mock request '{req_id}' was cancelled."),
                    });
                }
                if job.status != QueueStatus::Completed {
                    return Err(FalError::Api {
                        status_code: 400,
                        message: format!("Mock request '{req_id}' is not yet completed."),
                    });
                }
            }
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
        let _ = self.validated_mode()?;
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        let started = Instant::now();
        let deadline_std = started
            .checked_add(policy.timeout)
            .unwrap_or_else(|| started + Duration::from_secs(86_400));
        let deadline = tokio::time::Instant::from_std(deadline_std);
        let max_attempts = policy.normalized_max_attempts();
        let mut attempts: u32 = 0;
        let mut consecutive_transient_errors: u32 = 0;
        let mut final_check_scheduled = false;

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
                    if let Some(limit) = max_attempts
                        && attempts >= limit
                    {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let now = tokio::time::Instant::now();
                    let remaining = deadline.saturating_duration_since(now);
                    let raw_delay = policy.delay_for_attempt(attempts - 1);
                    let Some(sleep_dur) =
                        compute_bounded_poll_sleep(raw_delay, remaining, &mut final_check_scheduled)
                    else {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    };
                    tokio::time::sleep(sleep_dur).await;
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
                    let mut result_transient_errors: u32 = 0;
                    let mut result_final_check = false;
                    let data = loop {
                        let result_fut =
                            self.result_with_url_hint(endpoint, req_id, result_url_hint);
                        match tokio::time::timeout_at(deadline, result_fut).await {
                            Ok(Ok(data)) => break data,
                            Ok(Err(err)) if is_transient_poll_error(&err) => {
                                result_transient_errors += 1;
                                if result_transient_errors >= MAX_CONSECUTIVE_TRANSIENT_ERRORS {
                                    return Err(FalError::ResultRetrievalFailed {
                                        endpoint_id: endpoint.to_owned(),
                                        request_id: req_id.to_owned(),
                                        message: err.to_string(),
                                    });
                                }
                                tracing::warn!(
                                    endpoint_id = %endpoint,
                                    request_id = %req_id,
                                    retry = result_transient_errors,
                                    error = %err,
                                    "Transient fal result retrieval error after COMPLETED; retrying"
                                );
                                let now = tokio::time::Instant::now();
                                let remaining = deadline.saturating_duration_since(now);
                                let raw_delay =
                                    policy.delay_for_attempt(result_transient_errors - 1);
                                let Some(sleep_dur) = compute_bounded_poll_sleep(
                                    raw_delay,
                                    remaining,
                                    &mut result_final_check,
                                ) else {
                                    return Err(FalError::ResultRetrievalFailed {
                                        endpoint_id: endpoint.to_owned(),
                                        request_id: req_id.to_owned(),
                                        message: format!(
                                            "deadline exhausted retrying result fetch: {err}"
                                        ),
                                    });
                                };
                                tokio::time::sleep(sleep_dur).await;
                            }
                            Ok(Err(err)) => {
                                return Err(FalError::ResultRetrievalFailed {
                                    endpoint_id: endpoint.to_owned(),
                                    request_id: req_id.to_owned(),
                                    message: err.to_string(),
                                });
                            }
                            Err(_) => {
                                return Err(FalError::ResultRetrievalFailed {
                                    endpoint_id: endpoint.to_owned(),
                                    request_id: req_id.to_owned(),
                                    message: "deadline expired while fetching completed result"
                                        .to_owned(),
                                });
                            }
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
                    if let Some(limit) = max_attempts
                        && attempts >= limit
                    {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    }
                    let now = tokio::time::Instant::now();
                    let remaining = deadline.saturating_duration_since(now);
                    let raw_delay = policy.delay_for_attempt(attempts - 1);
                    let Some(sleep_dur) =
                        compute_bounded_poll_sleep(raw_delay, remaining, &mut final_check_scheduled)
                    else {
                        return Err(FalError::Timeout {
                            endpoint_id: endpoint.to_owned(),
                            request_id: req_id.to_owned(),
                            attempts,
                        });
                    };
                    tokio::time::sleep(sleep_dur).await;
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
        let mode = self.validated_mode()?;
        if mode == FalMode::Mock {
            self.sleep_mock_delay().await;
            let bytes = if self.mock_config.fixture_bytes == DEFAULT_MOCK_MP4_BYTES
                && url.trim().to_ascii_lowercase().ends_with(".png")
            {
                DEFAULT_MOCK_PNG_BYTES.to_vec()
            } else {
                self.mock_config.fixture_bytes.clone()
            };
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
        self.cancel_with_outcome(endpoint_id, request_id)
            .await
            .map(|_| ())
    }

    /// Cancels an in-flight queue request and returns a typed [`CancelOutcome`] distinguishing
    /// active cancellation from an already-terminal provider state.
    pub async fn cancel_with_outcome(
        &self,
        endpoint_id: &str,
        request_id: &str,
    ) -> Result<CancelOutcome, FalError> {
        self.cancel_with_url_hint_outcome(endpoint_id, request_id, None)
            .await
    }

    async fn cancel_with_url_hint_outcome(
        &self,
        endpoint_id: &str,
        request_id: &str,
        cancel_url_hint: Option<&str>,
    ) -> Result<CancelOutcome, FalError> {
        let mode = self.validated_mode()?;
        let endpoint = validate_endpoint_id(endpoint_id)?;
        let req_id = validate_request_id(request_id)?;

        if mode == FalMode::Mock {
            self.sleep_mock_delay().await;
            let mut jobs = self
                .mock_state
                .jobs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(job) = jobs.get_mut(req_id) else {
                return Err(FalError::Api {
                    status_code: 404,
                    message: format!("Mock request '{req_id}' not found."),
                });
            };
            if job.endpoint_id != endpoint {
                return Err(FalError::Api {
                    status_code: 404,
                    message: format!(
                        "Mock request '{req_id}' does not belong to endpoint '{endpoint}'."
                    ),
                });
            }
            if job.status == QueueStatus::Completed || job.cancelled {
                return Ok(CancelOutcome::AlreadyTerminal);
            }
            job.cancelled = true;
            job.status = QueueStatus::Failed;
            return Ok(CancelOutcome::Cancelled);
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
        let text = response.text();
        if (200..300).contains(&status) {
            return Ok(CancelOutcome::Cancelled);
        }
        if matches!(status, 400 | 404) && is_terminal_cancel_response(status, &text) {
            return Ok(CancelOutcome::AlreadyTerminal);
        }
        Err(FalError::Api {
            status_code: status,
            message: truncate_body(&text),
        })
    }

    /// Deletes stored request payloads immediately after download via
    /// `DELETE {api_base_url}/models/requests/{request_id}/payloads` for privacy hygiene.
    ///
    /// Treats `404` as `AlreadyDeleted` and `400` responses indicating the request is still
    /// running as `StillRunningDeferred`. Unrelated `400` responses return [`FalError::Api`].
    pub async fn delete_request_payload(
        &self,
        request_id: &str,
    ) -> Result<DeletePayloadOutcome, FalError> {
        let mode = self.validated_mode()?;
        let req_id = validate_request_id(request_id)?;

        if mode == FalMode::Mock {
            self.sleep_mock_delay().await;
            {
                let mut jobs = self
                    .mock_state
                    .jobs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                jobs.remove(req_id);
            }
            {
                let mut deleted = self
                    .mock_state
                    .deleted_requests
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while deleted.len() >= MAX_MOCK_HISTORY {
                    deleted.pop_front();
                }
                deleted.push_back(req_id.to_owned());
            }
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
        let text = response.text();
        match status {
            200..=299 => Ok(DeletePayloadOutcome::Deleted),
            404 => Ok(DeletePayloadOutcome::AlreadyDeleted),
            400 if is_still_running_delete_response(&text) => {
                Ok(DeletePayloadOutcome::StillRunningDeferred)
            }
            _ => Err(FalError::Api {
                status_code: status,
                message: truncate_body(&text),
            }),
        }
    }

    /// Deletes stored request payloads with bounded retries when the provider reports
    /// [`DeletePayloadOutcome::StillRunningDeferred`].
    pub async fn delete_request_payload_with_retry(
        &self,
        request_id: &str,
        max_retries: u32,
        retry_delay: Duration,
    ) -> Result<DeletePayloadOutcome, FalError> {
        let mut attempt = 0u32;
        loop {
            let outcome = self.delete_request_payload(request_id).await?;
            match outcome {
                DeletePayloadOutcome::Deleted
                | DeletePayloadOutcome::AlreadyDeleted
                | DeletePayloadOutcome::MockNoop => return Ok(outcome),
                DeletePayloadOutcome::StillRunningDeferred => {
                    if attempt >= max_retries {
                        return Ok(DeletePayloadOutcome::StillRunningDeferred);
                    }
                    attempt += 1;
                    if !retry_delay.is_zero() {
                        tokio::time::sleep(retry_delay).await;
                    }
                }
            }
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
        self.execute_model_chain_internal(routes, options, options.cleanup_request_payloads)
            .await
    }

    pub(crate) async fn execute_model_chain_internal(
        &self,
        routes: &[ModelRoute],
        options: &ChainOptions,
        cleanup_successful_payload: bool,
    ) -> Result<ChainOutcome, FalError> {
        let _ = self.validated_mode()?;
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
            let mut in_flight_guard = InFlightJobGuard {
                client: self.clone(),
                active: None,
                cleanup_payload: options.cleanup_request_payloads,
            };
            let mut submitted_request_id: Option<String> = None;
            let mut submitted_cancel_url: Option<String> = None;
            let poll_policy = route.poll_policy.as_ref().unwrap_or(&default_policy);

            let attempt_res = async {
                let submission = self.submit(&route.endpoint_id, &route.input).await?;
                submitted_request_id = Some(submission.request_id.clone());
                submitted_cancel_url = submission.cancel_url.clone();
                in_flight_guard.active = Some((
                    route.endpoint_id.clone(),
                    submission.request_id.clone(),
                    submission.cancel_url.clone(),
                ));
                self.poll_submission(&route.endpoint_id, &submission, poll_policy)
                    .await
            }
            .await;

            // Attempt completed (success or error); disarm drop guard and run explicit cleanup.
            in_flight_guard.active = None;

            // Never fall back or destroy completed output when submission outcome is unknown or
            // result retrieval failed after COMPLETED.
            match &attempt_res {
                Err(FalError::SubmissionOutcomeUnknown { .. })
                | Err(FalError::ResultRetrievalFailed { .. }) => {
                    return Err(attempt_res.unwrap_err());
                }
                _ => {}
            }

            // Cancel still-running jobs (timeout / transport / API poll errors) BEFORE falling
            // back to another route so fal.ai does not continue running and double-billing both.
            let has_next_route = index + 1 < routes.len();
            if let Err(ref err) = attempt_res
                && matches!(
                    err,
                    FalError::Timeout { .. } | FalError::Http(_) | FalError::Api { .. }
                )
                && let Some(ref req_id) = submitted_request_id
                && let Err(cancel_err) = self
                    .cancel_with_url_hint_outcome(
                        &route.endpoint_id,
                        req_id,
                        submitted_cancel_url.as_deref(),
                    )
                    .await
            {
                tracing::warn!(
                    route = %route.name,
                    request_id = %req_id,
                    error = %cancel_err,
                    "Failed to confirm cancellation of timed-out/aborted fal job before fallback"
                );
                if has_next_route {
                    return Err(FalError::CancellationUnconfirmed {
                        endpoint_id: route.endpoint_id.clone(),
                        request_id: req_id.clone(),
                        cause: err.to_string(),
                        cancel_error: cancel_err.to_string(),
                    });
                }
            }

            let should_cleanup = match &attempt_res {
                Ok(_) => cleanup_successful_payload,
                Err(_) => options.cleanup_request_payloads,
            };
            if should_cleanup && let Some(ref req_id) = submitted_request_id {
                match self.delete_request_payload(req_id).await {
                    Ok(
                        DeletePayloadOutcome::Deleted
                        | DeletePayloadOutcome::AlreadyDeleted
                        | DeletePayloadOutcome::MockNoop,
                    ) => {}
                    Ok(DeletePayloadOutcome::StillRunningDeferred) => {
                        tracing::warn!(
                            route = %route.name,
                            request_id = %req_id,
                            "fal request payload deletion deferred because request is still running"
                        );
                    }
                    Err(cleanup_err) => {
                        tracing::warn!(
                            route = %route.name,
                            request_id = %req_id,
                            error = %cleanup_err,
                            "Failed to delete fal request payload during cleanup"
                        );
                    }
                }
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

fn compute_bounded_poll_sleep(
    raw_delay: Duration,
    remaining: Duration,
    final_check_scheduled: &mut bool,
) -> Option<Duration> {
    if remaining.is_zero() {
        return None;
    }
    if raw_delay < remaining {
        return Some(raw_delay);
    }
    if *final_check_scheduled || remaining <= Duration::from_millis(10) {
        return None;
    }
    *final_check_scheduled = true;
    Some((remaining / 2).max(Duration::from_millis(1)))
}

fn is_terminal_cancel_response(status: u16, body: &str) -> bool {
    let lower = body.trim().to_ascii_lowercase();
    if status == 404 {
        return lower.is_empty()
            || lower.contains("not found")
            || lower.contains("already")
            || lower.contains("completed")
            || lower.contains("cancel");
    }
    lower.contains("already completed")
        || lower.contains("already canceled")
        || lower.contains("already cancelled")
        || lower.contains("cannot cancel")
        || lower.contains("cannot be canceled")
        || lower.contains("cannot be cancelled")
        || lower.contains("already finished")
        || lower.contains("already terminal")
        || lower.contains("not in queue")
}

fn is_still_running_delete_response(body: &str) -> bool {
    let lower = body.trim().to_ascii_lowercase();
    lower.contains("still running")
        || lower.contains("in progress")
        || lower.contains("in_progress")
        || lower.contains("in_queue")
        || lower.contains("queued")
        || lower.contains("not completed")
        || lower.contains("running")
}

struct InFlightJobGuard {
    client: FalClient,
    active: Option<(String, String, Option<String>)>,
    cleanup_payload: bool,
}

impl Drop for InFlightJobGuard {
    fn drop(&mut self) {
        if let Some((endpoint_id, request_id, cancel_url)) = self.active.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let client = self.client.clone();
            let cleanup_payload = self.cleanup_payload;
            handle.spawn(async move {
                let _ = client
                    .cancel_with_url_hint_outcome(&endpoint_id, &request_id, cancel_url.as_deref())
                    .await;
                if cleanup_payload {
                    let _ = client.delete_request_payload(&request_id).await;
                }
            });
        }
    }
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
