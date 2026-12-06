use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::client::FalClient;
use crate::error::FalError;
use crate::types::{ChainOptions, ChainOutcome, ModelRoute};

/// Boxed future alias keeping pipeline hooks object-safe and zero-extra-dependency.
pub type HookFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Ephemeral upload cleanup hook compatible with `laravel-rust-r2-uploads` (`R2UploadService`).
///
/// Called in a guaranteed cleanup path after a generation pipeline finishes (whether it succeeds
/// or fails) so short-lived selfies or source frames are hard-deleted immediately.
pub trait EphemeralUploadCleaner: Send + Sync {
    fn delete_upload<'a>(&'a self, object_key: &'a str) -> HookFuture<'a, Result<(), String>>;
}

/// Reservation request passed to [`CreditLedgerHook::reserve`] before submitting a fal.ai job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreditHoldContext {
    pub user_id: String,
    pub job_id: String,
    pub credits: i64,
    pub idempotency_key: String,
}

/// Settlement metadata passed to [`CreditLedgerHook::commit`] only after output persistence succeeds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreditSettlement {
    pub reservation_id: String,
    pub route_name: String,
    pub endpoint_id: String,
    pub fal_request_id: String,
    pub cost_usd: Option<f64>,
    pub fallback_used: bool,
}

/// Credit reservation and settlement hook compatible with `laravel-rust-ai-credits`
/// (`AiCreditsService`: reserve → commit on success / release on failure).
pub trait CreditLedgerHook: Send + Sync {
    /// Places a double-spend-safe credit hold before generation starts, returning a reservation ID.
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>>;

    /// Commits a held reservation ONLY after generation & output processing succeed.
    fn commit<'a>(&'a self, settlement: &'a CreditSettlement)
    -> HookFuture<'a, Result<(), String>>;

    /// Releases a held reservation when generation, output processing, or commit fails.
    fn release<'a>(
        &'a self,
        reservation_id: &'a str,
        reason: &'a str,
    ) -> HookFuture<'a, Result<(), String>>;
}

/// No-op implementation of [`EphemeralUploadCleaner`] for pipelines without ephemeral uploads.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopUploadCleaner;

impl EphemeralUploadCleaner for NoopUploadCleaner {
    fn delete_upload<'a>(&'a self, _object_key: &'a str) -> HookFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

/// No-op implementation of [`CreditLedgerHook`] for pipelines without prepaid credit holds.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopCreditLedger;

impl CreditLedgerHook for NoopCreditLedger {
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>> {
        let id = format!("noop-res-{}", ctx.job_id);
        Box::pin(async move { Ok(id) })
    }

    fn commit<'a>(
        &'a self,
        _settlement: &'a CreditSettlement,
    ) -> HookFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn release<'a>(
        &'a self,
        _reservation_id: &'a str,
        _reason: &'a str,
    ) -> HookFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

/// In-memory recording cleaner useful for tests and local verification.
#[derive(Debug, Default)]
pub struct RecordingUploadCleaner {
    deleted: Mutex<Vec<String>>,
}

impl RecordingUploadCleaner {
    #[must_use]
    pub fn deleted_keys(&self) -> Vec<String> {
        self.deleted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl EphemeralUploadCleaner for RecordingUploadCleaner {
    fn delete_upload<'a>(&'a self, object_key: &'a str) -> HookFuture<'a, Result<(), String>> {
        let key = object_key.to_owned();
        Box::pin(async move {
            self.deleted
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(key);
            Ok(())
        })
    }
}

/// In-memory recording credit ledger useful for tests and local verification.
#[derive(Debug, Default)]
pub struct RecordingCreditLedger {
    events: Mutex<Vec<String>>,
    fail_commit: bool,
}

impl RecordingCreditLedger {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn failing_commit() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            fail_commit: true,
        }
    }

    #[must_use]
    pub fn events(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl CreditLedgerHook for RecordingCreditLedger {
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>> {
        let res_id = format!("res_{}", ctx.job_id);
        let log_line = format!("reserve:{}:{}:{}", ctx.user_id, ctx.job_id, ctx.credits);
        Box::pin(async move {
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(log_line);
            Ok(res_id)
        })
    }

    fn commit<'a>(
        &'a self,
        settlement: &'a CreditSettlement,
    ) -> HookFuture<'a, Result<(), String>> {
        let fail = self.fail_commit;
        let log_line = format!(
            "commit:{}:{}",
            settlement.reservation_id, settlement.route_name
        );
        Box::pin(async move {
            if fail {
                return Err("simulated commit failure".to_owned());
            }
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(log_line);
            Ok(())
        })
    }

    fn release<'a>(
        &'a self,
        reservation_id: &'a str,
        reason: &'a str,
    ) -> HookFuture<'a, Result<(), String>> {
        let log_line = format!("release:{reservation_id}:{reason}");
        Box::pin(async move {
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(log_line);
            Ok(())
        })
    }
}

/// Request payload for [`FalPipelineRunner::run`].
#[derive(Debug, Clone)]
pub struct FalPipelineRequest {
    pub hold: CreditHoldContext,
    pub routes: Vec<ModelRoute>,
    pub chain_options: ChainOptions,
    /// Ephemeral upload keys (e.g. selfie JPEG, temporary source GIF/MP4) hard-deleted in
    /// `finally` regardless of whether generation succeeds or fails.
    pub ephemeral_upload_keys: Vec<String>,
}

/// Result returned when [`FalPipelineRunner::run`] succeeds and credits have been committed.
#[derive(Debug, Clone)]
pub struct FalPipelineOutcome<T> {
    pub reservation_id: String,
    pub chain: ChainOutcome,
    pub output: T,
}

/// End-to-end privacy-hardened generation pipeline orchestrator (mirroring `gifs/pipeline.ts`):
///
/// 1. Reserves credits via [`CreditLedgerHook::reserve`].
/// 2. Executes the primary + fallback [`ModelRoute`] chain (auto-deleting fal request payloads
///    after each attempt).
/// 3. Runs the caller's output processor (e.g. download MP4, transcode, store output in R2).
/// 4. Commits credits via [`CreditLedgerHook::commit`] ONLY after output handling succeeds
///    (releasing credits if generation, output handling, or commit fails).
/// 5. Always cleans up every key in `ephemeral_upload_keys` via [`EphemeralUploadCleaner`].
pub struct FalPipelineRunner<'a, C: CreditLedgerHook, U: EphemeralUploadCleaner> {
    client: &'a FalClient,
    credits: &'a C,
    cleaner: &'a U,
}

impl<'a, C: CreditLedgerHook, U: EphemeralUploadCleaner> FalPipelineRunner<'a, C, U> {
    #[must_use]
    pub fn new(client: &'a FalClient, credits: &'a C, cleaner: &'a U) -> Self {
        Self {
            client,
            credits,
            cleaner,
        }
    }

    /// Executes the full reserve → generate → process → commit/release → cleanup lifecycle.
    pub async fn run<T, F, Fut>(
        &self,
        request: FalPipelineRequest,
        process_output: F,
    ) -> Result<FalPipelineOutcome<T>, FalError>
    where
        F: FnOnce(&ChainOutcome) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        let result: Result<FalPipelineOutcome<T>, FalError> = async {
            if request.hold.credits <= 0 {
                return Err(FalError::InvalidRequest(
                    "hold.credits must be positive".to_owned(),
                ));
            }

            let reservation_id = self
                .credits
                .reserve(&request.hold)
                .await
                .map_err(|message| FalError::CreditHook {
                    stage: "reserve",
                    message,
                })?;

            let inner: Result<FalPipelineOutcome<T>, FalError> = async {
                let chain = self
                    .client
                    .execute_model_chain(&request.routes, &request.chain_options)
                    .await?;

                let output = process_output(&chain)
                    .await
                    .map_err(FalError::OutputHandler)?;

                let settlement = CreditSettlement {
                    reservation_id: reservation_id.clone(),
                    route_name: chain.route_name.clone(),
                    endpoint_id: chain.endpoint_id.clone(),
                    fal_request_id: chain.request_id.clone(),
                    cost_usd: chain.estimated_cost_usd,
                    fallback_used: chain.fallback_used,
                };

                self.credits
                    .commit(&settlement)
                    .await
                    .map_err(|message| FalError::CreditHook {
                        stage: "commit",
                        message,
                    })?;

                Ok(FalPipelineOutcome {
                    reservation_id: reservation_id.clone(),
                    chain,
                    output,
                })
            }
            .await;

            if let Err(err) = &inner
                && let Err(release_err) = self
                    .credits
                    .release(&reservation_id, &err.to_string())
                    .await
            {
                tracing::warn!(
                    reservation_id = %reservation_id,
                    error = %release_err,
                    "Failed to release fal credit reservation after error"
                );
            }

            inner
        }
        .await;

        // Guaranteed ephemeral upload cleanup regardless of success or failure (including
        // validation and credit reservation failures).
        for key in &request.ephemeral_upload_keys {
            if let Err(cleanup_err) = self.cleaner.delete_upload(key).await {
                tracing::warn!(
                    object_key = %key,
                    error = %cleanup_err,
                    "Failed to delete ephemeral upload during fal pipeline cleanup"
                );
            }
        }

        result
    }
}
