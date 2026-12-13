#![forbid(unsafe_code)]
//! Privacy-hardened **fal.ai** async queue HTTP client (`queue.fal.run`) for Laravel for Rust.
//!
//! Register [`FalServiceProvider`] in `src/app.rs` to inject [`FalClient`] anywhere:
//! - Automatically attaches privacy headers (`X-Fal-Store-IO: 0` and
//!   `X-Fal-Object-Lifecycle-Preference: {"expiration_duration_seconds":3600}`, configurable) on
//!   every queue request.
//! - Provides `submit()`, `status()`, `result()`, `cancel()`, `poll_until_ready()` with
//!   exponential backoff + deadline, `download_output()`, and post-download
//!   `delete_request_payload()` cleanup.
//! - Supports ordered primary + fallback [`ModelRoute`] chains with guaranteed payload deletion.
//! - Includes deterministic offline [`FalMode::Mock`] for local dev & CI without spending credits.
//! - Provides [`EphemeralUploadCleaner`] and [`CreditLedgerHook`] traits plus [`FalPipelineRunner`]
//!   compatible with `laravel-rust-r2-uploads` and `laravel-rust-ai-credits`.

pub mod client;
pub mod config;
pub mod error;
pub mod hooks;
pub mod types;

use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

pub use crate::client::{
    FalClient, extract_image_url, extract_video_url, json_input, validate_endpoint_id,
    validate_request_id,
};
pub use crate::config::{
    DEFAULT_FAL_API_BASE_URL, DEFAULT_FAL_QUEUE_BASE_URL, DEFAULT_HTTP_TIMEOUT_SECS,
    DEFAULT_JOB_TIMEOUT_SECS, DEFAULT_MOCK_MP4_BYTES, DEFAULT_MOCK_PNG_BYTES,
    DEFAULT_OBJECT_LIFECYCLE_SECS, DEFAULT_POLL_INITIAL_MS, DEFAULT_POLL_MAX_MS, FalConfig,
    FalMode, HEADER_OBJECT_LIFECYCLE, HEADER_STORE_IO, MockConfig, PollPolicy, PrivacyPolicy,
};
pub use crate::error::FalError;
pub use crate::hooks::{
    CleanupReport, CreditCommitError, CreditHoldContext, CreditLedgerHook, CreditSettlement,
    EphemeralUploadCleaner, FalPipelineOutcome, FalPipelineRequest, FalPipelineRunner, HookFuture,
    NoopCreditLedger, NoopUploadCleaner, OwnedFalPipelineRunner, RecordingCreditLedger,
    RecordingUploadCleaner,
};
pub use crate::types::{
    CancelOutcome, ChainOptions, ChainOutcome, DeletePayloadOutcome, FalJobOutput, ModelRoute,
    QueueLogEntry, QueueStatus, QueueStatusResponse, QueueSubmission, RouteAttempt,
};

/// Registers [`FalConfig`] discovery and a singleton [`FalClient`] in the Laravel container.
pub struct FalServiceProvider;

impl ServiceProvider for FalServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton(async |app| {
            let cfg = app.config().section::<FalConfig>().clone();
            FalClient::try_new(cfg).map_err(laravel::Error::from)
        });
    }
}
