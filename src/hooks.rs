use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::client::FalClient;
use crate::error::FalError;
use crate::types::{ChainOptions, ChainOutcome, DeletePayloadOutcome, ModelRoute};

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

/// Typed commit failure returned by [`CreditLedgerHook::commit_checked`], distinguishing
/// definitive rejections (safe to release) from unknown outcomes (must NOT unconditionally release).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreditCommitError {
    /// The ledger definitively rejected the commit; releasing the reservation is safe.
    Rejected(String),
    /// The commit outcome is unknown (e.g. lost network ACK); do NOT release — reconcile instead.
    OutcomeUnknown(String),
}

/// Structured record of non-fatal cleanup failures collected during a pipeline run so callers can
/// enqueue durable retries instead of losing remediation state to logs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CleanupReport {
    /// `(object_key, error)` pairs for ephemeral uploads that failed deletion.
    pub failed_upload_keys: Vec<(String, String)>,
    /// `(request_id, error)` pairs for fal payloads whose deletion failed or remained deferred.
    pub failed_payload_deletions: Vec<(String, String)>,
}

impl CleanupReport {
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.failed_upload_keys.is_empty() && self.failed_payload_deletions.is_empty()
    }
}

/// Credit reservation and settlement hook compatible with `laravel-rust-ai-credits`
/// (`AiCreditsService`: reserve → commit on success / release on failure).
pub trait CreditLedgerHook: Send + Sync {
    /// Places a double-spend-safe credit hold before generation starts, returning a reservation ID.
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>>;

    /// Commits a held reservation ONLY after generation & output processing succeed.
    fn commit<'a>(&'a self, settlement: &'a CreditSettlement)
    -> HookFuture<'a, Result<(), String>>;

    /// Typed variant of [`Self::commit`] that distinguishes definitive rejections from unknown
    /// settlement outcomes (e.g. lost network ACK). Defaults to delegating to [`Self::commit`]
    /// and treating errors as [`CreditCommitError::Rejected`].
    fn commit_checked<'a>(
        &'a self,
        settlement: &'a CreditSettlement,
    ) -> HookFuture<'a, Result<(), CreditCommitError>> {
        Box::pin(async move {
            self.commit(settlement)
                .await
                .map_err(CreditCommitError::Rejected)
        })
    }

    /// Releases a held reservation when generation, output processing, or a definitively rejected
    /// commit fails.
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

    /// Executes the full reserve → generate → process → delete-payload → commit/release → cleanup
    /// lifecycle.
    pub async fn run<T, F, Fut>(
        &self,
        request: FalPipelineRequest,
        process_output: F,
    ) -> Result<FalPipelineOutcome<T>, FalError>
    where
        F: FnOnce(&ChainOutcome) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        self.run_with_report(request, process_output)
            .await
            .map(|(outcome, _report)| outcome)
    }

    /// Like [`Self::run`], additionally returning a structured [`CleanupReport`] on success so
    /// callers can inspect and enqueue durable retries for any incomplete upload or payload
    /// cleanup.
    pub async fn run_with_report<T, F, Fut>(
        &self,
        request: FalPipelineRequest,
        process_output: F,
    ) -> Result<(FalPipelineOutcome<T>, CleanupReport), FalError>
    where
        F: FnOnce(&ChainOutcome) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        let mut report = CleanupReport::default();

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

            let mut commit_outcome_unknown = false;

            let inner: Result<FalPipelineOutcome<T>, FalError> = async {
                // Defer deleting the successful attempt's fal request payload until AFTER
                // `process_output` has downloaded/persisted the output.
                let chain = self
                    .client
                    .execute_model_chain_internal(&request.routes, &request.chain_options, false)
                    .await?;

                let output_res = process_output(&chain)
                    .await
                    .map_err(FalError::OutputHandler);

                if request.chain_options.cleanup_request_payloads {
                    match self.client.delete_request_payload(&chain.request_id).await {
                        Ok(
                            DeletePayloadOutcome::Deleted
                            | DeletePayloadOutcome::AlreadyDeleted
                            | DeletePayloadOutcome::MockNoop,
                        ) => {}
                        Ok(DeletePayloadOutcome::StillRunningDeferred) => {
                            let msg = "deferred (request still running)".to_owned();
                            tracing::warn!(
                                request_id = %chain.request_id,
                                "fal request payload deletion deferred after output processing"
                            );
                            report
                                .failed_payload_deletions
                                .push((chain.request_id.clone(), msg));
                        }
                        Err(cleanup_err) => {
                            tracing::warn!(
                                request_id = %chain.request_id,
                                error = %cleanup_err,
                                "Failed to delete fal request payload after output processing"
                            );
                            report
                                .failed_payload_deletions
                                .push((chain.request_id.clone(), cleanup_err.to_string()));
                        }
                    }
                }

                let output = output_res?;

                let settlement = CreditSettlement {
                    reservation_id: reservation_id.clone(),
                    route_name: chain.route_name.clone(),
                    endpoint_id: chain.endpoint_id.clone(),
                    fal_request_id: chain.request_id.clone(),
                    cost_usd: chain.estimated_cost_usd,
                    fallback_used: chain.fallback_used,
                };

                match self.credits.commit_checked(&settlement).await {
                    Ok(()) => Ok(FalPipelineOutcome {
                        reservation_id: reservation_id.clone(),
                        chain,
                        output,
                    }),
                    Err(CreditCommitError::Rejected(message)) => Err(FalError::CreditHook {
                        stage: "commit",
                        message,
                    }),
                    Err(CreditCommitError::OutcomeUnknown(message)) => {
                        commit_outcome_unknown = true;
                        Err(FalError::CreditCommitUnknown {
                            reservation_id: reservation_id.clone(),
                            message,
                        })
                    }
                }
            }
            .await;

            if let Err(err) = &inner
                && !commit_outcome_unknown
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
                return Err(FalError::CompensationFailed {
                    primary_error: err.to_string(),
                    reservation_id,
                    release_error: release_err,
                });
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
                report
                    .failed_upload_keys
                    .push((key.clone(), cleanup_err));
            }
        }

        result.map(|outcome| (outcome, report))
    }
}

/// Async-cancellation-safe pipeline orchestrator holding owned `Arc` handles to the credit ledger
/// and upload cleaner.
///
/// Unlike [`FalPipelineRunner`], if a future returned by [`Self::run`] is dropped mid-flight
/// (for example due to `tokio::time::timeout` or request cancellation), a `Drop` guard spawns a
/// detached recovery task on the current Tokio runtime to release any uncommitted credit
/// reservation, delete any successful fal payload, and clean up all `ephemeral_upload_keys`.
pub struct OwnedFalPipelineRunner<C: CreditLedgerHook + 'static, U: EphemeralUploadCleaner + 'static>
{
    client: FalClient,
    credits: Arc<C>,
    cleaner: Arc<U>,
}

struct CancellationRecoveryGuard<
    C: CreditLedgerHook + 'static,
    U: EphemeralUploadCleaner + 'static,
> {
    client: FalClient,
    credits: Arc<C>,
    cleaner: Arc<U>,
    reservation_id: Option<String>,
    pending_payload_request_id: Option<String>,
    ephemeral_upload_keys: Vec<String>,
    armed: bool,
}

impl<C: CreditLedgerHook + 'static, U: EphemeralUploadCleaner + 'static> Drop
    for CancellationRecoveryGuard<C, U>
{
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let reservation_id = self.reservation_id.take();
        let pending_payload = self.pending_payload_request_id.take();
        let upload_keys = std::mem::take(&mut self.ephemeral_upload_keys);
        if reservation_id.is_none() && pending_payload.is_none() && upload_keys.is_empty() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let client = self.client.clone();
            let credits = Arc::clone(&self.credits);
            let cleaner = Arc::clone(&self.cleaner);
            handle.spawn(async move {
                if let Some(req_id) = pending_payload {
                    let _ = client.delete_request_payload(&req_id).await;
                }
                if let Some(res_id) = reservation_id
                    && let Err(err) = credits
                        .release(&res_id, "pipeline future cancelled before completion")
                        .await
                {
                    tracing::error!(
                        reservation_id = %res_id,
                        error = %err,
                        "Cancellation recovery failed to release credit reservation"
                    );
                }
                for key in upload_keys {
                    if let Err(err) = cleaner.delete_upload(&key).await {
                        tracing::error!(
                            object_key = %key,
                            error = %err,
                            "Cancellation recovery failed to delete ephemeral upload"
                        );
                    }
                }
            });
        }
    }
}

impl<C: CreditLedgerHook + 'static, U: EphemeralUploadCleaner + 'static>
    OwnedFalPipelineRunner<C, U>
{
    #[must_use]
    pub fn new(client: FalClient, credits: Arc<C>, cleaner: Arc<U>) -> Self {
        Self {
            client,
            credits,
            cleaner,
        }
    }

    /// Executes the full pipeline with async-cancellation recovery on future drop.
    pub async fn run<T, F, Fut>(
        &self,
        request: FalPipelineRequest,
        process_output: F,
    ) -> Result<(FalPipelineOutcome<T>, CleanupReport), FalError>
    where
        F: FnOnce(&ChainOutcome) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        let mut guard = CancellationRecoveryGuard {
            client: self.client.clone(),
            credits: Arc::clone(&self.credits),
            cleaner: Arc::clone(&self.cleaner),
            reservation_id: None,
            pending_payload_request_id: None,
            ephemeral_upload_keys: request.ephemeral_upload_keys.clone(),
            armed: true,
        };
        let mut report = CleanupReport::default();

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
            guard.reservation_id = Some(reservation_id.clone());

            let mut commit_outcome_unknown = false;

            let inner: Result<FalPipelineOutcome<T>, FalError> = async {
                let chain = self
                    .client
                    .execute_model_chain_internal(&request.routes, &request.chain_options, false)
                    .await?;

                if request.chain_options.cleanup_request_payloads {
                    guard.pending_payload_request_id = Some(chain.request_id.clone());
                }

                let output_res = process_output(&chain)
                    .await
                    .map_err(FalError::OutputHandler);

                if request.chain_options.cleanup_request_payloads {
                    guard.pending_payload_request_id = None;
                    match self.client.delete_request_payload(&chain.request_id).await {
                        Ok(
                            DeletePayloadOutcome::Deleted
                            | DeletePayloadOutcome::AlreadyDeleted
                            | DeletePayloadOutcome::MockNoop,
                        ) => {}
                        Ok(DeletePayloadOutcome::StillRunningDeferred) => {
                            report.failed_payload_deletions.push((
                                chain.request_id.clone(),
                                "deferred (request still running)".to_owned(),
                            ));
                        }
                        Err(cleanup_err) => {
                            report
                                .failed_payload_deletions
                                .push((chain.request_id.clone(), cleanup_err.to_string()));
                        }
                    }
                }

                let output = output_res?;

                let settlement = CreditSettlement {
                    reservation_id: reservation_id.clone(),
                    route_name: chain.route_name.clone(),
                    endpoint_id: chain.endpoint_id.clone(),
                    fal_request_id: chain.request_id.clone(),
                    cost_usd: chain.estimated_cost_usd,
                    fallback_used: chain.fallback_used,
                };

                // Disarm reservation release BEFORE awaiting commit so a drop during an
                // ambiguous commit does not unconditionally release a potentially committed hold.
                guard.reservation_id = None;
                match self.credits.commit_checked(&settlement).await {
                    Ok(()) => Ok(FalPipelineOutcome {
                        reservation_id: reservation_id.clone(),
                        chain,
                        output,
                    }),
                    Err(CreditCommitError::Rejected(message)) => {
                        guard.reservation_id = Some(reservation_id.clone());
                        Err(FalError::CreditHook {
                            stage: "commit",
                            message,
                        })
                    }
                    Err(CreditCommitError::OutcomeUnknown(message)) => {
                        commit_outcome_unknown = true;
                        Err(FalError::CreditCommitUnknown {
                            reservation_id: reservation_id.clone(),
                            message,
                        })
                    }
                }
            }
            .await;

            if let Err(err) = &inner
                && !commit_outcome_unknown
            {
                guard.reservation_id = None;
                if let Err(release_err) = self
                    .credits
                    .release(&reservation_id, &err.to_string())
                    .await
                {
                    return Err(FalError::CompensationFailed {
                        primary_error: err.to_string(),
                        reservation_id,
                        release_error: release_err,
                    });
                }
            }

            inner
        }
        .await;

        guard.ephemeral_upload_keys.clear();
        guard.armed = false;

        for key in &request.ephemeral_upload_keys {
            if let Err(cleanup_err) = self.cleaner.delete_upload(key).await {
                report.failed_upload_keys.push((key.clone(), cleanup_err));
            }
        }

        result.map(|outcome| (outcome, report))
    }
}
