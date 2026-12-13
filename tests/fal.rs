use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::http::client;
use laravel::testing::prelude::*;
use laravel_rust_fal::{
    CancelOutcome, ChainOptions, CreditCommitError, CreditHoldContext, CreditLedgerHook,
    CreditSettlement, DEFAULT_MOCK_MP4_BYTES, DEFAULT_MOCK_PNG_BYTES, DeletePayloadOutcome,
    EphemeralUploadCleaner, FalClient, FalConfig, FalError, FalMode, FalPipelineRequest,
    FalPipelineRunner, FalServiceProvider, HEADER_OBJECT_LIFECYCLE, HEADER_STORE_IO, HookFuture,
    MockConfig, ModelRoute, OwnedFalPipelineRunner, PollPolicy, QueueStatusResponse,
    RecordingCreditLedger, RecordingUploadCleaner, extract_video_url, validate_endpoint_id,
    validate_request_id,
};
use serde_json::json;

fn create_live_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(FalServiceProvider);
        })
        .with_envs([
            ("FAL_MODE", "live"),
            ("FAL_KEY", "fal_secret_live_key_12345"),
            ("FAL_STORE_IO", "false"),
            ("FAL_OBJECT_LIFECYCLE_SECS", "3600"),
            ("FAL_POLL_INITIAL_MS", "10"),
            ("FAL_POLL_MAX_MS", "25"),
        ])
        .create()
}

fn create_mock_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(FalServiceProvider);
        })
        .with_envs([("FAL_MODE", "mock"), ("FAL_MOCK_DELAY_MS", "0")])
        .create()
}

#[test]
fn config_redacts_api_key_and_validates_urls_and_privacy_headers() {
    let mut cfg = FalConfig::live("fal_super_secret_token");
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("fal_super_secret_token"));
    assert!(dbg.contains("[REDACTED]"));

    let privacy = cfg.privacy_policy();
    assert_eq!(privacy.store_io_header_value(), "0");
    assert_eq!(
        privacy.lifecycle_header_value(),
        r#"{"expiration_duration_seconds":3600}"#
    );

    cfg.queue_base_url = "http://queue.fal.run".into();
    assert!(cfg.validated_queue_base_url().is_err());

    cfg.queue_base_url = "http://127.0.0.1:9000".into();
    assert!(cfg.validated_queue_base_url().is_err());
    cfg.allow_insecure_host = true;
    assert_eq!(
        cfg.validated_queue_base_url().unwrap(),
        "http://127.0.0.1:9000"
    );
}

#[laravel::test(app = create_live_app)]
async fn live_queue_always_sends_privacy_headers_polls_with_backoff_and_deletes_payload(
    app: Application,
) -> laravel::Result<()> {
    let http = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/pixverse/swap",
            client::response()
                .status(200)
                .json(json!({ "request_id": "req-pix-001", "status": "IN_QUEUE" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/pixverse/swap/requests/req-pix-001/status?logs=0",
            client::sequence()
                .push(client::response().status(200).json(json!({
                    "status": "IN_PROGRESS",
                    "queue_position": 1
                })))
                .push(client::response().status(200).json(json!({
                    "status": "COMPLETED"
                }))),
        )
        .with(
            "https://queue.fal.run/fal-ai/pixverse/swap/requests/req-pix-001",
            client::response().status(200).json(json!({
                "video": { "url": "https://v3.fal.media/files/out.mp4" }
            })),
        )
        .with(
            "https://v3.fal.media/files/out.mp4",
            client::response()
                .status(200)
                .body(DEFAULT_MOCK_MP4_BYTES.to_vec()),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-pix-001/payloads",
            client::response()
                .status(200)
                .json(json!({ "deleted": true })),
        );

    let fal = app.resolve::<FalClient>().await;
    assert_eq!(fal.mode(), FalMode::Live);

    let submission = fal
        .submit(
            "fal-ai/pixverse/swap",
            &json!({ "image_url": "https://r2.local/selfie.jpg", "video_url": "https://r2.local/src.gif" }),
        )
        .await
        .expect("submit");
    assert_eq!(submission.request_id, "req-pix-001");

    let policy = PollPolicy::default()
        .with_delays(Duration::from_millis(5), Duration::from_millis(20))
        .with_timeout(Duration::from_secs(5));
    let output = fal
        .poll_until_ready("fal-ai/pixverse/swap", &submission.request_id, &policy)
        .await
        .expect("poll completed");
    assert_eq!(output.attempts, 2);
    let video_url = extract_video_url(&output.data).expect("video url");
    assert_eq!(video_url, "https://v3.fal.media/files/out.mp4");

    let bytes = fal
        .download_output(video_url, 1024 * 1024)
        .await
        .expect("download");
    assert_eq!(bytes, DEFAULT_MOCK_MP4_BYTES);

    let deleted = fal
        .delete_request_payload(&submission.request_id)
        .await
        .expect("delete payload");
    assert_eq!(deleted, DeletePayloadOutcome::Deleted);

    // Assert every queue call carried mandatory privacy headers + Key auth!
    let recorded = http.recorded();
    let queue_calls: Vec<_> = recorded
        .iter()
        .filter(|(req, _)| req.url().starts_with("https://queue.fal.run/"))
        .collect();
    assert_eq!(queue_calls.len(), 4); // submit + 2 status polls + result
    for (req, _) in queue_calls {
        assert_eq!(
            req.header("authorization"),
            Some("Key fal_secret_live_key_12345")
        );
        assert_eq!(req.header(&HEADER_STORE_IO.to_ascii_lowercase()), Some("0"));
        assert_eq!(
            req.header(&HEADER_OBJECT_LIFECYCLE.to_ascii_lowercase()),
            Some(r#"{"expiration_duration_seconds":3600}"#)
        );
    }

    Ok(())
}

#[laravel::test(app = create_live_app)]
async fn live_model_chain_falls_back_from_primary_to_secondary_and_cleans_up_both(
    app: Application,
) -> laravel::Result<()> {
    let http = client::fake()
        // Primary PixVerse submits then fails during execution
        .with(
            "https://queue.fal.run/fal-ai/pixverse/swap",
            client::response()
                .status(200)
                .json(json!({ "request_id": "req-primary-fail" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/pixverse/swap/requests/req-primary-fail/status?logs=0",
            client::response()
                .status(200)
                .json(json!({ "status": "FAILED", "error": "no person detected" })),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-primary-fail/payloads",
            client::response().status(400).body("still running"),
        )
        // Fallback Wan 2.2 Animate succeeds
        .with(
            "https://queue.fal.run/fal-ai/wan/v2.2-14b/animate/replace",
            client::response()
                .status(200)
                .json(json!({ "request_id": "req-wan-ok" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/wan/v2.2-14b/animate/replace/requests/req-wan-ok/status?logs=0",
            client::response()
                .status(200)
                .json(json!({ "status": "COMPLETED" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/wan/v2.2-14b/animate/replace/requests/req-wan-ok",
            client::response().status(200).json(json!({
                "video": { "url": "https://v3.fal.media/files/wan.mp4" }
            })),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-wan-ok/payloads",
            client::response().status(200).json(json!({ "deleted": true })),
        );

    let fal = app.resolve::<FalClient>().await;
    let routes = vec![
        ModelRoute::new(
            "pixverse",
            "fal-ai/pixverse/swap",
            json!({"resolution": "540p"}),
        )
        .with_estimated_cost_usd(0.15),
        ModelRoute::new(
            "wan",
            "fal-ai/wan/v2.2-14b/animate/replace",
            json!({"resolution": "480p"}),
        )
        .with_estimated_cost_usd(0.08),
    ];

    let outcome = fal
        .execute_model_chain(&routes, &ChainOptions::default())
        .await
        .expect("fallback route succeeds");

    assert_eq!(outcome.route_name, "wan");
    assert!(outcome.fallback_used);
    assert_eq!(outcome.estimated_cost_usd, Some(0.08));
    assert_eq!(outcome.failed_attempts.len(), 1);
    assert_eq!(outcome.failed_attempts[0].route_name, "pixverse");

    // Both primary and fallback had DELETE /payloads called!
    let delete_urls: Vec<String> = http
        .recorded()
        .into_iter()
        .filter(|(req, _)| req.url().contains("/payloads"))
        .map(|(req, _)| req.url().to_owned())
        .collect();
    assert_eq!(delete_urls.len(), 2);
    assert!(delete_urls[0].contains("req-primary-fail"));
    assert!(delete_urls[1].contains("req-wan-ok"));

    Ok(())
}

#[laravel::test(app = create_mock_app)]
async fn mock_mode_and_pipeline_hooks_commit_release_and_always_cleanup_uploads(
    app: Application,
) -> laravel::Result<()> {
    let injected = app.resolve::<FalClient>().await;
    assert_eq!(injected.mode(), FalMode::Mock);

    // Offline mock client with primary failing and fallback succeeding after 2 status polls
    let fal = FalClient::mock_with(
        MockConfig::default()
            .with_polls_before_complete(2)
            .with_failing_endpoint("fal-ai/pixverse/swap", "safety checker rejection"),
    );

    let credits = RecordingCreditLedger::new();
    let cleaner = RecordingUploadCleaner::default();
    let runner = FalPipelineRunner::new(&fal, &credits, &cleaner);

    let req = FalPipelineRequest {
        hold: CreditHoldContext {
            user_id: "usr_1".into(),
            job_id: "job_42".into(),
            credits: 10,
            idempotency_key: "faceswap:job_42".into(),
        },
        routes: vec![
            ModelRoute::new("pixverse", "fal-ai/pixverse/swap", json!({}))
                .with_estimated_cost_usd(0.15),
            ModelRoute::new("wan", "fal-ai/wan/v2.2-14b/animate/replace", json!({}))
                .with_estimated_cost_usd(0.08),
        ],
        chain_options: ChainOptions {
            poll_policy: Some(
                PollPolicy::default()
                    .with_delays(Duration::from_millis(1), Duration::from_millis(2)),
            ),
            cleanup_request_payloads: true,
        },
        ephemeral_upload_keys: vec![
            "selfies/usr_1/tmp.jpg".into(),
            "jobs/job_42/src.gif".into(),
            "jobs/job_42/src.mp4".into(),
        ],
    };

    let res = runner
        .run(req, |chain| {
            let fal_clone = fal.clone();
            let url = extract_video_url(&chain.data)
                .unwrap_or("mock://fal.local/output.mp4")
                .to_owned();
            async move {
                fal_clone
                    .download_output(&url, 1024 * 1024)
                    .await
                    .map_err(|e| e.to_string())
            }
        })
        .await
        .expect("pipeline succeeds");

    assert_eq!(res.chain.route_name, "wan");
    assert!(res.chain.fallback_used);
    assert_eq!(res.chain.attempts, 3);
    assert_eq!(res.output, DEFAULT_MOCK_MP4_BYTES);
    assert_eq!(fal.mock_deleted_requests(), vec!["mock-fal-1"]);
    assert_eq!(
        credits.events(),
        vec!["reserve:usr_1:job_42:10", "commit:res_job_42:wan"]
    );
    assert_eq!(
        cleaner.deleted_keys(),
        vec![
            "selfies/usr_1/tmp.jpg",
            "jobs/job_42/src.gif",
            "jobs/job_42/src.mp4"
        ]
    );

    // If credit commit fails, pipeline MUST release credits AND still delete ephemeral uploads!
    let failing_credits = RecordingCreditLedger::failing_commit();
    let cleaner2 = RecordingUploadCleaner::default();
    let runner2 = FalPipelineRunner::new(&fal, &failing_credits, &cleaner2);

    let fail_req = FalPipelineRequest {
        hold: CreditHoldContext {
            user_id: "usr_2".into(),
            job_id: "job_99".into(),
            credits: 5,
            idempotency_key: "faceswap:job_99".into(),
        },
        routes: vec![ModelRoute::new(
            "wan",
            "fal-ai/wan/v2.2-14b/animate/replace",
            json!({}),
        )],
        chain_options: ChainOptions {
            poll_policy: Some(
                PollPolicy::default()
                    .with_delays(Duration::from_millis(1), Duration::from_millis(2)),
            ),
            cleanup_request_payloads: true,
        },
        ephemeral_upload_keys: vec!["selfies/usr_2/ephemeral.jpg".into()],
    };

    let err = runner2
        .run(fail_req, |_| async { Ok("stored-url".to_owned()) })
        .await
        .expect_err("commit failure must fail pipeline");
    assert!(matches!(
        err,
        FalError::CreditHook {
            stage: "commit",
            ..
        }
    ));
    assert_eq!(failing_credits.events().len(), 2);
    assert_eq!(failing_credits.events()[0], "reserve:usr_2:job_99:5");
    assert!(failing_credits.events()[1].starts_with("release:res_job_99:"));
    assert_eq!(cleaner2.deleted_keys(), vec!["selfies/usr_2/ephemeral.jpg"]);

    Ok(())
}

struct FailingReserveLedger;

impl CreditLedgerHook for FailingReserveLedger {
    fn reserve<'a>(&'a self, _ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>> {
        Box::pin(async { Err("insufficient credits".to_owned()) })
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

#[test]
fn validators_reject_dot_segments() {
    assert!(validate_request_id(".").is_err());
    assert!(validate_request_id("..").is_err());
    assert!(validate_request_id("req..1").is_err());
    assert!(validate_endpoint_id("fal-ai/./swap").is_err());
    assert!(validate_endpoint_id(".").is_err());
    assert_eq!(validate_request_id("req_ok-1.2").unwrap(), "req_ok-1.2");
}

#[laravel::test(app = create_live_app)]
async fn download_output_blocks_ssrf_and_streams_max_bytes_limit(
    app: Application,
) -> laravel::Result<()> {
    let mut cfg = app.resolve::<FalClient>().await.config().clone();
    cfg.allow_insecure_host = true;
    let fal = FalClient::new(cfg);

    // Even with allow_insecure_host = true, non-loopback HTTP/HTTPS metadata & private IPs must be refused.
    for blocked in [
        "http://169.254.169.254/latest/meta-data/",
        "https://169.254.169.254/latest/meta-data/",
        "https://10.0.0.5/internal.mp4",
        "http://example.com/insecure.mp4",
        "https://user:pass@v3.fal.media/files/out.mp4",
    ] {
        let err = fal
            .download_output(blocked, 1024)
            .await
            .expect_err("SSRF URL must be rejected");
        assert!(matches!(err, FalError::InvalidRequest(_)), "url={blocked} err={err:?}");
    }

    // Loopback HTTP is permitted when allow_insecure_host = true, and max_bytes rejects oversized streams.
    let _http = client::fake()
        .with(
            "http://127.0.0.1:9000/small.bin",
            client::response().status(200).body(vec![1u8; 16]),
        )
        .with(
            "https://v3.fal.media/files/too-big.bin",
            client::response().status(200).body(vec![2u8; 64]),
        );

    let small = fal
        .download_output("http://127.0.0.1:9000/small.bin", 32)
        .await
        .expect("loopback download allowed");
    assert_eq!(small.len(), 16);

    let too_big = fal
        .download_output("https://v3.fal.media/files/too-big.bin", 32)
        .await
        .expect_err("oversized body must fail");
    assert!(matches!(
        too_big,
        FalError::OutputTooLarge {
            actual_bytes: 64,
            max_bytes: 32
        }
    ));

    Ok(())
}

#[laravel::test(app = create_live_app)]
async fn chain_uses_canonical_submission_urls_tolerates_503_and_cancels_timed_out_primary(
    app: Application,
) -> laravel::Result<()> {
    let http = client::fake()
        // Primary times out after 1 attempt -> MUST cancel via canonical cancel_url before fallback!
        .with(
            "https://queue.fal.run/fal-ai/flux/dev",
            client::response().status(200).json(json!({
                "request_id": "req-flux-1",
                "status_url": "https://queue.fal.run/fal-ai/flux/requests/req-flux-1/status",
                "response_url": "https://queue.fal.run/fal-ai/flux/requests/req-flux-1",
                "cancel_url": "https://queue.fal.run/fal-ai/flux/requests/req-flux-1/cancel"
            })),
        )
        .with(
            "https://queue.fal.run/fal-ai/flux/requests/req-flux-1/status?logs=0",
            client::response()
                .status(200)
                .json(json!({ "status": "IN_PROGRESS" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/flux/requests/req-flux-1/cancel",
            client::response().status(200).json(json!({ "status": "CANCELED" })),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-flux-1/payloads",
            client::response().status(200).json(json!({ "deleted": true })),
        )
        // Fallback hits a transient 503 on poll 1, then succeeds on poll 2!
        .with(
            "https://queue.fal.run/fal-ai/flux/schnell",
            client::response().status(200).json(json!({
                "request_id": "req-flux-2",
                "status_url": "https://queue.fal.run/fal-ai/flux/requests/req-flux-2/status",
                "response_url": "https://queue.fal.run/fal-ai/flux/requests/req-flux-2"
            })),
        )
        .with(
            "https://queue.fal.run/fal-ai/flux/requests/req-flux-2/status?logs=0",
            client::sequence()
                .push(client::response().status(503).body("temporary overload"))
                .push(client::response().status(200).json(json!({ "status": "COMPLETED" }))),
        )
        .with(
            "https://queue.fal.run/fal-ai/flux/requests/req-flux-2",
            client::response()
                .status(200)
                .json(json!({ "images": [{ "url": "https://v3.fal.media/out.png" }] })),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-flux-2/payloads",
            client::response().status(200).json(json!({ "deleted": true })),
        );

    let fal = app.resolve::<FalClient>().await;
    let routes = vec![
        ModelRoute::new("primary", "fal-ai/flux/dev", json!({}))
            .with_poll_policy(
                PollPolicy::default()
                    .with_delays(Duration::from_millis(1), Duration::from_millis(2))
                    .with_max_attempts(1),
            ),
        ModelRoute::new("fallback", "fal-ai/flux/schnell", json!({}))
            .with_poll_policy(
                PollPolicy::default()
                    .with_delays(Duration::from_millis(1), Duration::from_millis(2))
                    .with_timeout(Duration::MAX),
            ),
    ];

    let outcome = fal
        .execute_model_chain(&routes, &ChainOptions::default())
        .await
        .expect("fallback succeeds after transient 503 and Duration::MAX timeout");
    assert_eq!(outcome.route_name, "fallback");
    assert!(outcome.fallback_used);
    assert_eq!(outcome.attempts, 2);

    // Primary must have been cancelled via its canonical subpath-free cancel_url!
    let recorded = http.recorded();
    assert!(recorded.iter().any(|(req, _)| {
        req.url() == "https://queue.fal.run/fal-ai/flux/requests/req-flux-1/cancel"
    }));

    Ok(())
}

#[laravel::test(app = create_mock_app)]
async fn pipeline_cleans_up_ephemeral_uploads_on_reserve_failure_and_rejects_non_positive_credits(
    _app: Application,
) -> laravel::Result<()> {
    let fal = FalClient::mock_with(MockConfig::default());

    // 1. Reserve failure must STILL clean up ephemeral uploads.
    let cleaner1 = RecordingUploadCleaner::default();
    let runner1 = FalPipelineRunner::new(&fal, &FailingReserveLedger, &cleaner1);
    let err1 = runner1
        .run(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u1".into(),
                    job_id: "j1".into(),
                    credits: 10,
                    idempotency_key: "k1".into(),
                },
                routes: vec![ModelRoute::new("wan", "fal-ai/wan/swap", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["selfies/u1/fail.jpg".into()],
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("reserve failure must fail");
    assert!(matches!(err1, FalError::CreditHook { stage: "reserve", .. }));
    assert_eq!(cleaner1.deleted_keys(), vec!["selfies/u1/fail.jpg"]);

    // 2. Non-positive hold.credits is rejected before touching ledger AND still cleans uploads.
    let ledger = RecordingCreditLedger::new();
    let cleaner2 = RecordingUploadCleaner::default();
    let runner2 = FalPipelineRunner::new(&fal, &ledger, &cleaner2);
    let err2 = runner2
        .run(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u2".into(),
                    job_id: "j2".into(),
                    credits: -5,
                    idempotency_key: "k2".into(),
                },
                routes: vec![ModelRoute::new("wan", "fal-ai/wan/swap", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["selfies/u2/neg.jpg".into()],
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("negative credits must be rejected");
    assert!(matches!(err2, FalError::InvalidRequest(_)));
    assert!(ledger.events().is_empty());
    assert_eq!(cleaner2.deleted_keys(), vec!["selfies/u2/neg.jpg"]);

    Ok(())
}

#[test]
fn deserializes_nullable_logs_validates_modes_and_normalizes_poll_delays() {
    // Nullable, missing, empty, and populated logs in QueueStatusResponse.
    let missing: QueueStatusResponse =
        serde_json::from_str(r#"{"status":"COMPLETED"}"#).unwrap();
    assert!(missing.logs.is_empty());
    let null_logs: QueueStatusResponse =
        serde_json::from_str(r#"{"status":"COMPLETED","logs":null}"#).unwrap();
    assert!(null_logs.logs.is_empty());
    let empty_logs: QueueStatusResponse =
        serde_json::from_str(r#"{"status":"COMPLETED","logs":[]}"#).unwrap();
    assert!(empty_logs.logs.is_empty());
    let populated: QueueStatusResponse = serde_json::from_str(
        r#"{"status":"IN_PROGRESS","logs":[{"message":"rendering","level":"INFO"}]}"#,
    )
    .unwrap();
    assert_eq!(populated.logs.len(), 1);
    assert_eq!(populated.logs[0].message, "rendering");

    // Strict mode parsing rejects typos and empty values.
    assert_eq!(FalMode::try_parse("live"), Ok(FalMode::Live));
    assert_eq!(FalMode::try_parse("MOCK"), Ok(FalMode::Mock));
    assert!(FalMode::try_parse("mokc").is_err());
    assert!(FalMode::try_parse("").is_err());

    let mut bad_cfg = FalConfig::live("key_123");
    bad_cfg.mode = "mokc".into();
    assert!(matches!(
        FalClient::try_new(bad_cfg),
        Err(FalError::InvalidConfig(_))
    ));

    // Zero, sub-millisecond, and NaN poll policies remain positive and finite.
    let clamped = PollPolicy::default().with_backoff_multiplier(f64::NAN);
    assert!(clamped.backoff_multiplier.is_finite());
}

#[tokio::test]
async fn poll_normalizes_zero_subms_and_nan_policies() {
    let fal = FalClient::mock_with(MockConfig::default().with_polls_before_complete(1));

    for policy in [
        PollPolicy::default().with_delays(Duration::ZERO, Duration::ZERO),
        PollPolicy::default().with_delays(Duration::from_micros(500), Duration::from_millis(5)),
        PollPolicy {
            initial_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            backoff_multiplier: f64::NAN,
            timeout: Duration::from_secs(2),
            max_attempts: Some(0),
            include_logs: false,
        },
    ] {
        let sub = fal.submit("fal-ai/norm", &json!({})).await.unwrap();
        let res = fal.poll_until_ready("fal-ai/norm", &sub.request_id, &policy).await;
        if policy.max_attempts == Some(0) {
            // Normalized to max_attempts = 1 -> 1 IN_PROGRESS attempt then Timeout.
            assert!(matches!(res, Err(FalError::Timeout { attempts: 1, .. })));
        } else {
            assert_eq!(res.unwrap().attempts, 2);
        }
        fal.delete_request_payload(&sub.request_id).await.unwrap();
    }
}

#[laravel::test(app = create_live_app)]
async fn ambiguous_submit_halts_fallback_and_result_503_retries_without_regenerating(
    app: Application,
) -> laravel::Result<()> {
    // 1. HTTP 200 with malformed submission JSON must return SubmissionOutcomeUnknown and NOT submit fallback.
    let http1 = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/model-a",
            client::response().status(200).body("{not valid json"),
        )
        .with(
            "https://queue.fal.run/fal-ai/model-b",
            client::response()
                .status(200)
                .json(json!({ "request_id": "should-never-run" })),
        );

    let fal = app.resolve::<FalClient>().await;
    let err = fal
        .execute_model_chain(
            &[
                ModelRoute::new("primary", "fal-ai/model-a", json!({})),
                ModelRoute::new("fallback", "fal-ai/model-b", json!({})),
            ],
            &ChainOptions::default(),
        )
        .await
        .expect_err("ambiguous submit must halt fallback");
    assert!(matches!(err, FalError::SubmissionOutcomeUnknown { .. }));
    assert!(
        !http1
            .recorded()
            .iter()
            .any(|(req, _)| req.url().contains("model-b")),
        "fallback model must NOT be submitted after ambiguous primary submit"
    );

    // 2. COMPLETED followed by result 503 -> 200 succeeds with 1 submission, 2 result calls, 0 cancels/fallbacks.
    let http2 = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/model-c",
            client::response()
                .status(200)
                .json(json!({ "request_id": "req-c-1" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/model-c/requests/req-c-1/status?logs=0",
            client::response()
                .status(200)
                .json(json!({ "status": "COMPLETED" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/model-c/requests/req-c-1",
            client::sequence()
                .push(client::response().status(503).body("temporarily unavailable"))
                .push(client::response().status(200).json(json!({ "ok": true }))),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-c-1/payloads",
            client::response().status(200).json(json!({ "deleted": true })),
        );

    let outcome = fal
        .execute_model_chain(
            &[
                ModelRoute::new("c", "fal-ai/model-c", json!({})).with_poll_policy(
                    PollPolicy::default()
                        .with_delays(Duration::from_millis(5), Duration::from_millis(10))
                        .with_timeout(Duration::from_secs(5)),
                ),
                ModelRoute::new("d", "fal-ai/model-d", json!({})),
            ],
            &ChainOptions::default(),
        )
        .await
        .expect("transient 503 on result must retry and succeed");
    assert_eq!(outcome.route_name, "c");
    assert!(!outcome.fallback_used);
    assert_eq!(outcome.data, json!({ "ok": true }));
    let rec2 = http2.recorded();
    assert_eq!(
        rec2.iter()
            .filter(|(r, _)| r.url() == "https://queue.fal.run/fal-ai/model-c")
            .count(),
        1
    );
    assert_eq!(
        rec2.iter()
            .filter(|(r, _)| r.url() == "https://queue.fal.run/fal-ai/model-c/requests/req-c-1")
            .count(),
        2
    );
    assert!(!rec2.iter().any(|(r, _)| r.url().contains("/cancel")));
    assert!(!rec2.iter().any(|(r, _)| r.url().contains("model-d")));

    Ok(())
}

#[laravel::test(app = create_live_app)]
async fn unconfirmed_cancel_halts_fallback_and_delete_distinguishes_400_and_retries(
    app: Application,
) -> laravel::Result<()> {
    let fal = app.resolve::<FalClient>().await;

    // 1. Unrelated HTTP 400 on cancel must NOT be treated as terminal and must halt fallback.
    let http1 = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/slow-a",
            client::response()
                .status(200)
                .json(json!({ "request_id": "req-slow-1" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/slow-a/requests/req-slow-1/status?logs=0",
            client::response()
                .status(200)
                .json(json!({ "status": "IN_PROGRESS" })),
        )
        .with(
            "https://queue.fal.run/fal-ai/slow-a/requests/req-slow-1/cancel",
            client::response().status(400).body("invalid header"),
        );

    let err = fal
        .execute_model_chain(
            &[
                ModelRoute::new("a", "fal-ai/slow-a", json!({})).with_poll_policy(
                    PollPolicy::default()
                        .with_delays(Duration::from_millis(1), Duration::from_millis(2))
                        .with_max_attempts(1),
                ),
                ModelRoute::new("b", "fal-ai/slow-b", json!({})),
            ],
            &ChainOptions::default(),
        )
        .await
        .expect_err("unconfirmed cancel must halt fallback");
    assert!(matches!(err, FalError::CancellationUnconfirmed { .. }));
    assert!(
        !http1
            .recorded()
            .iter()
            .any(|(r, _)| r.url().contains("slow-b"))
    );

    // 2. HTTP 400 "already completed" on cancel is classified as AlreadyTerminal.
    let _http2 = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/done/requests/req-done/cancel",
            client::response()
                .status(400)
                .body("Request already completed"),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-retry/payloads",
            client::sequence()
                .push(client::response().status(400).body("request still running"))
                .push(client::response().status(200).json(json!({ "deleted": true }))),
        )
        .with(
            "https://api.fal.ai/v1/models/requests/req-bad400/payloads",
            client::response().status(400).body("malformed auth header"),
        );

    assert_eq!(
        fal.cancel_with_outcome("fal-ai/done", "req-done").await?,
        CancelOutcome::AlreadyTerminal
    );
    assert_eq!(
        fal.delete_request_payload_with_retry("req-retry", 2, Duration::from_millis(1))
            .await?,
        DeletePayloadOutcome::Deleted
    );
    assert!(matches!(
        fal.delete_request_payload("req-bad400").await,
        Err(FalError::Api {
            status_code: 400,
            ..
        })
    ));

    // 3. Polling with initial_delay > timeout still performs a bounded final check before deadline.
    let _http3 = client::fake()
        .with(
            "https://queue.fal.run/fal-ai/fast/requests/req-fast/status?logs=0",
            client::sequence()
                .push(client::response().status(200).json(json!({ "status": "IN_PROGRESS" })))
                .push(client::response().status(200).json(json!({ "status": "COMPLETED" }))),
        )
        .with(
            "https://queue.fal.run/fal-ai/fast/requests/req-fast",
            client::response().status(200).json(json!({ "done": 1 })),
        );

    let tight_policy = PollPolicy::default()
        .with_delays(Duration::from_secs(10), Duration::from_secs(10))
        .with_timeout(Duration::from_millis(250));
    let output = fal
        .poll_until_ready("fal-ai/fast", "req-fast", &tight_policy)
        .await
        .expect("bounded final check should succeed within deadline");
    assert_eq!(output.attempts, 2);

    // 4. Invalid mode on FalClient::new refuses to issue any HTTP request.
    let http4 = client::fake();
    let mut bad_cfg = FalConfig::live("fal_key");
    bad_cfg.mode = "mokc".into();
    let bad_client = FalClient::new(bad_cfg);
    assert!(matches!(
        bad_client.submit("fal-ai/any", &json!({})).await,
        Err(FalError::InvalidConfig(_))
    ));
    assert!(http4.recorded().is_empty());

    Ok(())
}

struct AmbiguousCommitLedger {
    events: Mutex<Vec<String>>,
}

impl CreditLedgerHook for AmbiguousCommitLedger {
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>> {
        let id = format!("res_{}", ctx.job_id);
        Box::pin(async move {
            self.events.lock().unwrap().push(format!("reserve:{id}"));
            Ok(id)
        })
    }

    fn commit<'a>(
        &'a self,
        _settlement: &'a CreditSettlement,
    ) -> HookFuture<'a, Result<(), String>> {
        Box::pin(async { Err("ack lost".to_owned()) })
    }

    fn commit_checked<'a>(
        &'a self,
        settlement: &'a CreditSettlement,
    ) -> HookFuture<'a, Result<(), CreditCommitError>> {
        let id = settlement.reservation_id.clone();
        Box::pin(async move {
            self.events
                .lock()
                .unwrap()
                .push(format!("commit_persisted_ack_lost:{id}"));
            Err(CreditCommitError::OutcomeUnknown(
                "connection reset after commit".to_owned(),
            ))
        })
    }

    fn release<'a>(
        &'a self,
        reservation_id: &'a str,
        _reason: &'a str,
    ) -> HookFuture<'a, Result<(), String>> {
        let id = reservation_id.to_owned();
        Box::pin(async move {
            self.events.lock().unwrap().push(format!("release:{id}"));
            Ok(())
        })
    }
}

struct FailingCompensationLedger;

impl CreditLedgerHook for FailingCompensationLedger {
    fn reserve<'a>(&'a self, ctx: &'a CreditHoldContext) -> HookFuture<'a, Result<String, String>> {
        let id = format!("res_{}", ctx.job_id);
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
        Box::pin(async { Err("ledger unreachable".to_owned()) })
    }
}

struct FailingUploadCleaner;

impl EphemeralUploadCleaner for FailingUploadCleaner {
    fn delete_upload<'a>(&'a self, _object_key: &'a str) -> HookFuture<'a, Result<(), String>> {
        Box::pin(async { Err("r2 timeout".to_owned()) })
    }
}

#[tokio::test]
async fn pipeline_defers_payload_delete_handles_ambiguous_commit_compensation_and_cancellation() {
    // 1. Verify payload deletion happens AFTER process_output runs!
    let fal = FalClient::mock_with(MockConfig::default());
    let credits = RecordingCreditLedger::new();
    let cleaner = RecordingUploadCleaner::default();
    let runner = FalPipelineRunner::new(&fal, &credits, &cleaner);

    let fal_check = fal.clone();
    let outcome = runner
        .run(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u1".into(),
                    job_id: "j_order".into(),
                    credits: 1,
                    idempotency_key: "k_order".into(),
                },
                routes: vec![ModelRoute::new("m", "fal-ai/m", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["tmp/a.jpg".into()],
            },
            move |chain| {
                let fal_inner = fal_check.clone();
                let req_id = chain.request_id.clone();
                async move {
                    // During output processing, payload must NOT have been deleted yet!
                    assert!(
                        !fal_inner.mock_deleted_requests().contains(&req_id),
                        "payload must be deleted AFTER output processing, not before"
                    );
                    Ok("persisted".to_owned())
                }
            },
        )
        .await
        .expect("pipeline succeeds");
    assert_eq!(fal.mock_deleted_requests(), vec![outcome.chain.request_id]);

    // 2. Ambiguous commit failure must NOT call release().
    let ambig_ledger = AmbiguousCommitLedger {
        events: Mutex::new(Vec::new()),
    };
    let ambig_runner = FalPipelineRunner::new(&fal, &ambig_ledger, &cleaner);
    let err = ambig_runner
        .run(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u1".into(),
                    job_id: "j_ambig".into(),
                    credits: 2,
                    idempotency_key: "k_ambig".into(),
                },
                routes: vec![ModelRoute::new("m", "fal-ai/m", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec![],
            },
            |_| async { Ok("saved".to_owned()) },
        )
        .await
        .expect_err("ambiguous commit returns CreditCommitUnknown");
    assert!(matches!(
        err,
        FalError::CreditCommitUnknown { ref reservation_id, .. } if reservation_id == "res_j_ambig"
    ));
    let events = ambig_ledger.events.lock().unwrap().clone();
    assert!(!events.iter().any(|e| e.starts_with("release:")));

    // 3. Failing release returns CompensationFailed with reservation_id; failing cleaner recorded in CleanupReport.
    let comp_runner = FalPipelineRunner::new(&fal, &FailingCompensationLedger, &FailingUploadCleaner);
    let comp_err = comp_runner
        .run_with_report(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u1".into(),
                    job_id: "j_comp".into(),
                    credits: 3,
                    idempotency_key: "k_comp".into(),
                },
                routes: vec![ModelRoute::new("m", "fal-ai/m", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["tmp/fail.jpg".into()],
            },
            |_| async { Err::<(), String>("transcode failed".to_owned()) },
        )
        .await
        .expect_err("release failure surfaces as CompensationFailed");
    assert!(matches!(
        comp_err,
        FalError::CompensationFailed { ref reservation_id, .. } if reservation_id == "res_j_comp"
    ));

    let report_runner = FalPipelineRunner::new(&fal, &credits, &FailingUploadCleaner);
    let (_, report) = report_runner
        .run_with_report(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u1".into(),
                    job_id: "j_rep".into(),
                    credits: 1,
                    idempotency_key: "k_rep".into(),
                },
                routes: vec![ModelRoute::new("m", "fal-ai/m", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["tmp/stuck.jpg".into()],
            },
            |_| async { Ok("ok".to_owned()) },
        )
        .await
        .expect("generation succeeds while reporting failed upload cleanup");
    assert!(!report.is_clean());
    assert_eq!(report.failed_upload_keys.len(), 1);
    assert_eq!(report.failed_upload_keys[0].0, "tmp/stuck.jpg");

    // 4. Async cancellation of OwnedFalPipelineRunner triggers detached release + upload cleanup!
    let owned_credits = Arc::new(RecordingCreditLedger::new());
    let owned_cleaner = Arc::new(RecordingUploadCleaner::default());
    let owned_runner = OwnedFalPipelineRunner::new(
        fal.clone(),
        Arc::clone(&owned_credits),
        Arc::clone(&owned_cleaner),
    );
    let timed_out = tokio::time::timeout(
        Duration::from_millis(25),
        owned_runner.run(
            FalPipelineRequest {
                hold: CreditHoldContext {
                    user_id: "u_cancel".into(),
                    job_id: "j_cancel".into(),
                    credits: 4,
                    idempotency_key: "k_cancel".into(),
                },
                routes: vec![ModelRoute::new("m", "fal-ai/m", json!({}))],
                chain_options: ChainOptions::default(),
                ephemeral_upload_keys: vec!["tmp/cancelled.jpg".into()],
            },
            |_| async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok::<(), String>(())
            },
        ),
    )
    .await;
    assert!(timed_out.is_err());

    // Give the detached recovery task a moment to complete.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let cancel_events = owned_credits.events();
    assert!(cancel_events.iter().any(|e| e.starts_with("reserve:u_cancel:j_cancel:4")));
    assert!(cancel_events.iter().any(|e| e.starts_with("release:res_j_cancel:")));
    assert_eq!(owned_cleaner.deleted_keys(), vec!["tmp/cancelled.jpg"]);
}

#[tokio::test]
async fn strict_mock_lifecycle_bounded_state_and_valid_png_fixture() {
    let fal = FalClient::mock_with(MockConfig::default().with_polls_before_complete(1));

    // Unknown request IDs fail instead of manufacturing jobs.
    assert!(fal.status("fal-ai/a", "nonexistent", false).await.is_err());
    assert!(fal.result("fal-ai/a", "nonexistent").await.is_err());

    let sub = fal.submit("fal-ai/a", &json!({})).await.unwrap();
    // Endpoint mismatch rejected.
    assert!(fal.status("fal-ai/other", &sub.request_id, false).await.is_err());
    // Result before completion rejected.
    assert!(fal.result("fal-ai/a", &sub.request_id).await.is_err());

    // Poll until completed, then cancel reports AlreadyTerminal, and delete removes active job.
    let s1 = fal.status("fal-ai/a", &sub.request_id, false).await.unwrap();
    assert_eq!(s1.status, laravel_rust_fal::QueueStatus::InProgress);
    let s2 = fal.status("fal-ai/a", &sub.request_id, false).await.unwrap();
    assert_eq!(s2.status, laravel_rust_fal::QueueStatus::Completed);
    assert!(fal.result("fal-ai/a", &sub.request_id).await.is_ok());
    assert_eq!(
        fal.cancel_with_outcome("fal-ai/a", &sub.request_id).await.unwrap(),
        CancelOutcome::AlreadyTerminal
    );
    fal.delete_request_payload(&sub.request_id).await.unwrap();
    assert_eq!(fal.mock_active_job_count(), 0);

    // Cancelling an in-progress job persists cancelled state.
    let sub2 = fal.submit("fal-ai/a", &json!({})).await.unwrap();
    assert_eq!(
        fal.cancel_with_outcome("fal-ai/a", &sub2.request_id).await.unwrap(),
        CancelOutcome::Cancelled
    );
    let cancelled_status = fal.status("fal-ai/a", &sub2.request_id, false).await.unwrap();
    assert_eq!(cancelled_status.status, laravel_rust_fal::QueueStatus::Failed);
    assert!(fal.result("fal-ai/a", &sub2.request_id).await.is_err());

    // PNG mock URL returns valid PNG bytes with PNG signature.
    let png = fal
        .download_output("mock://fal.local/output.png", 1024)
        .await
        .unwrap();
    assert_eq!(png, DEFAULT_MOCK_PNG_BYTES);
    assert_eq!(&png[..8], &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
}
