use thiserror::Error;

/// Errors returned by `laravel-rust-fal` queue operations, model chains, and pipeline hooks.
#[derive(Debug, Error)]
pub enum FalError {
    /// Invalid configuration (missing `FAL_KEY` in live mode, insecure URL, invalid endpoint).
    #[error("invalid fal configuration: {0}")]
    InvalidConfig(String),

    /// Invalid caller input (empty endpoint id, invalid request id, empty route chain, etc.).
    #[error("invalid fal request: {0}")]
    InvalidRequest(String),

    /// Transport or network failure talking to fal.ai.
    #[error("fal HTTP error: {0}")]
    Http(String),

    /// Non-2xx HTTP response from fal.ai.
    #[error("fal API error (HTTP {status_code}): {message}")]
    Api { status_code: u16, message: String },

    /// Remote fal job transitioned to `FAILED` (or mock simulated failure).
    #[error("fal job '{request_id}' on '{endpoint_id}' failed: {message}")]
    JobFailed {
        endpoint_id: String,
        request_id: String,
        message: String,
    },

    /// Polling exceeded the configured deadline or max attempts before completing.
    #[error("fal job '{request_id}' on '{endpoint_id}' timed out after {attempts} poll attempts")]
    Timeout {
        endpoint_id: String,
        request_id: String,
        attempts: u32,
    },

    /// Downloaded output exceeded `max_bytes`.
    #[error("fal output exceeded maximum allowed size ({actual_bytes} > {max_bytes} bytes)")]
    OutputTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },

    /// Every route in a primary + fallback model chain failed.
    #[error("all {attempts} fal model route(s) failed; last error: {last_error}")]
    AllRoutesFailed { attempts: usize, last_error: String },

    /// Credit ledger hook failed during reservation or settlement.
    #[error("credit hook error during {stage}: {message}")]
    CreditHook {
        stage: &'static str,
        message: String,
    },

    /// Output processing callback failed after generation succeeded.
    #[error("pipeline output handler error: {0}")]
    OutputHandler(String),

    /// Submission transport or response decoding failed ambiguously; fal.ai may have already
    /// accepted and started billing the job, so automatic fallback is halted.
    #[error("fal submission outcome unknown for '{endpoint_id}': {message}")]
    SubmissionOutcomeUnknown {
        endpoint_id: String,
        message: String,
    },

    /// The remote fal job reached `COMPLETED`, but fetching its result payload failed even after
    /// transient retries; automatic regeneration is halted so the completed generation is not lost.
    #[error("fal job '{request_id}' on '{endpoint_id}' completed, but result retrieval failed: {message}")]
    ResultRetrievalFailed {
        endpoint_id: String,
        request_id: String,
        message: String,
    },

    /// Cancelling an in-flight fal job before falling back could not be confirmed; fallback is
    /// halted to prevent concurrent duplicate billable generations.
    #[error("failed to confirm cancellation of fal job '{request_id}' on '{endpoint_id}' after '{cause}': {cancel_error}")]
    CancellationUnconfirmed {
        endpoint_id: String,
        request_id: String,
        cause: String,
        cancel_error: String,
    },

    /// Credit ledger commit failed with an unknown settlement outcome (e.g. lost ACK); the
    /// reservation was intentionally NOT released and requires idempotent reconciliation.
    #[error("credit commit outcome unknown for reservation '{reservation_id}': {message}")]
    CreditCommitUnknown {
        reservation_id: String,
        message: String,
    },

    /// Both the primary pipeline operation and releasing its credit reservation failed;
    /// `reservation_id` is preserved so callers can enqueue durable remediation.
    #[error("pipeline failed ('{primary_error}') and releasing reservation '{reservation_id}' also failed: {release_error}")]
    CompensationFailed {
        primary_error: String,
        reservation_id: String,
        release_error: String,
    },
}
