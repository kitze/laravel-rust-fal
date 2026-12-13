use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::PollPolicy;

/// Response returned when submitting a job to `queue.fal.run/{endpoint_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueSubmission {
    pub request_id: String,
    #[serde(default)]
    pub status: Option<QueueStatus>,
    #[serde(default)]
    pub response_url: Option<String>,
    #[serde(default)]
    pub status_url: Option<String>,
    #[serde(default)]
    pub cancel_url: Option<String>,
    #[serde(default)]
    pub queue_position: Option<u64>,
}

/// Queue lifecycle status returned by fal.ai.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QueueStatus {
    InQueue,
    InProgress,
    Completed,
    Failed,
    #[serde(other)]
    Unknown,
}

/// Optional log line returned when `include_logs = true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueLogEntry {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub level: Option<String>,
    #[serde(default)]
    pub timestamp: Option<String>,
}

/// Response returned by `GET queue.fal.run/{endpoint_id}/requests/{request_id}/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStatusResponse {
    pub status: QueueStatus,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub queue_position: Option<u64>,
    #[serde(default)]
    pub response_url: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub logs: Vec<QueueLogEntry>,
    #[serde(default)]
    pub error: Option<String>,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Outcome of calling `PUT queue.fal.run/{endpoint_id}/requests/{request_id}/cancel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The cancellation request was accepted (`2xx`).
    Cancelled,
    /// The provider confirmed the job was already terminal (completed, cancelled, or not found).
    AlreadyTerminal,
}

/// Final output returned by [`crate::FalClient::poll_until_ready`].
#[derive(Debug, Clone, PartialEq)]
pub struct FalJobOutput {
    pub endpoint_id: String,
    pub request_id: String,
    pub data: Value,
    pub attempts: u32,
    pub elapsed_ms: u64,
}

/// Outcome of calling `DELETE api.fal.ai/v1/models/requests/{request_id}/payloads`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeletePayloadOutcome {
    /// Payloads were deleted (`2xx`).
    Deleted,
    /// Payloads were already absent (`404`).
    AlreadyDeleted,
    /// Request is still running (`400`); CDN lifecycle expiry header remains active.
    StillRunningDeferred,
    /// Offline mock mode no-op.
    MockNoop,
}

/// One model candidate in a primary + fallback execution chain (e.g., PixVerse primary → Wan 2.2
/// Animate fallback).
#[derive(Debug, Clone)]
pub struct ModelRoute {
    /// Friendly label for logs, metrics, and settlement records (e.g. `"pixverse"`, `"wan"`).
    pub name: String,
    /// fal.ai endpoint identifier (e.g. `"fal-ai/pixverse/swap"`).
    pub endpoint_id: String,
    /// JSON input payload submitted to this endpoint.
    pub input: Value,
    /// Optional per-route polling policy override.
    pub poll_policy: Option<PollPolicy>,
    /// Optional estimated cost in USD for credit settlement reporting.
    pub estimated_cost_usd: Option<f64>,
}

impl ModelRoute {
    #[must_use]
    pub fn new(name: impl Into<String>, endpoint_id: impl Into<String>, input: Value) -> Self {
        Self {
            name: name.into(),
            endpoint_id: endpoint_id.into(),
            input,
            poll_policy: None,
            estimated_cost_usd: None,
        }
    }

    #[must_use]
    pub fn with_poll_policy(mut self, policy: PollPolicy) -> Self {
        self.poll_policy = Some(policy);
        self
    }

    #[must_use]
    pub fn with_estimated_cost_usd(mut self, cost_usd: f64) -> Self {
        self.estimated_cost_usd = Some(cost_usd);
        self
    }
}

/// Options controlling [`crate::FalClient::execute_model_chain`].
#[derive(Debug, Clone)]
pub struct ChainOptions {
    /// Default poll policy applied to routes that do not specify one.
    pub poll_policy: Option<PollPolicy>,
    /// Automatically call `delete_request_payload(request_id)` after each attempt (both on
    /// success and failure) so user media payloads never linger on fal.ai (`true` by default).
    pub cleanup_request_payloads: bool,
}

impl Default for ChainOptions {
    fn default() -> Self {
        Self {
            poll_policy: None,
            cleanup_request_payloads: true,
        }
    }
}

/// Record of a failed attempt inside a primary + fallback model chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteAttempt {
    pub route_name: String,
    pub endpoint_id: String,
    pub request_id: Option<String>,
    pub error: String,
}

/// Result of running a primary + fallback [`ModelRoute`] chain.
#[derive(Debug, Clone, PartialEq)]
pub struct ChainOutcome {
    pub route_name: String,
    pub endpoint_id: String,
    pub request_id: String,
    pub data: Value,
    pub estimated_cost_usd: Option<f64>,
    pub fallback_used: bool,
    pub attempts: u32,
    pub elapsed_ms: u64,
    pub failed_attempts: Vec<RouteAttempt>,
}
