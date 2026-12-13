use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use laravel::config::Section;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::{Host, Url};

pub const DEFAULT_FAL_QUEUE_BASE_URL: &str = "https://queue.fal.run";
pub const DEFAULT_FAL_API_BASE_URL: &str = "https://api.fal.ai/v1";
pub const DEFAULT_OBJECT_LIFECYCLE_SECS: u64 = 3600;
pub const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_JOB_TIMEOUT_SECS: u64 = 180;
pub const DEFAULT_POLL_INITIAL_MS: u64 = 1000;
pub const DEFAULT_POLL_MAX_MS: u64 = 5000;
pub const HEADER_STORE_IO: &str = "X-Fal-Store-IO";
pub const HEADER_OBJECT_LIFECYCLE: &str = "X-Fal-Object-Lifecycle-Preference";

/// Minimal deterministic transport-only MP4 header fixture (`ftypisom` box) returned in offline
/// mock mode for video downloads.
pub const DEFAULT_MOCK_MP4_BYTES: &[u8] = &[
    0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'i', b's', b'o', b'm', 0x00, 0x00, 0x02, 0x00,
    b'i', b's', b'o', b'm', b'm', b'p', b'4', b'1',
];

/// Valid 1x1 transparent PNG image fixture returned in offline mock mode for `.png` downloads.
pub const DEFAULT_MOCK_PNG_BYTES: &[u8] = &[
    0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D', b'R',
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4,
    0x89, 0x00, 0x00, 0x00, 0x0A, b'I', b'D', b'A', b'T', 0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00,
    0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, b'I', b'E', b'N', b'D', 0xAE,
    0x42, 0x60, 0x82,
];

/// Operating mode for [`crate::FalClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FalMode {
    /// Real HTTP calls against `queue.fal.run` and `api.fal.ai/v1`.
    #[default]
    Live,
    /// Deterministic offline mock mode for local dev and CI without spending credits.
    Mock,
}

impl FalMode {
    /// Strictly parses `FAL_MODE`, accepting only `"live"` or `"mock"` (case-insensitive).
    ///
    /// # Errors
    ///
    /// Returns an error string for empty or unrecognized mode values so typos never silently
    /// trigger billable live requests.
    pub fn try_parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "live" => Ok(Self::Live),
            "mock" => Ok(Self::Mock),
            other => Err(format!(
                "Invalid FAL_MODE '{other}'; expected 'live' or 'mock'."
            )),
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Self {
        Self::try_parse(raw).unwrap_or(Self::Live)
    }
}

/// Privacy header policy sent on every fal.ai queue request.
///
/// Defaults to zero request-payload persistence (`X-Fal-Store-IO: 0`) and 1-hour CDN object
/// expiry (`X-Fal-Object-Lifecycle-Preference: {"expiration_duration_seconds":3600}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivacyPolicy {
    /// Whether fal.ai may store request inputs/outputs (`false` → `X-Fal-Store-IO: 0`).
    pub store_io: bool,
    /// Expiration window in seconds for generated CDN objects (default `3600`).
    pub object_lifecycle_secs: u64,
}

impl Default for PrivacyPolicy {
    fn default() -> Self {
        Self {
            store_io: false,
            object_lifecycle_secs: DEFAULT_OBJECT_LIFECYCLE_SECS,
        }
    }
}

impl PrivacyPolicy {
    #[must_use]
    pub fn store_io_header_value(&self) -> &'static str {
        if self.store_io { "1" } else { "0" }
    }

    #[must_use]
    pub fn lifecycle_header_value(&self) -> String {
        format!(
            "{{\"expiration_duration_seconds\":{}}}",
            self.object_lifecycle_secs.max(60)
        )
    }
}

/// Exponential backoff & deadline policy for [`crate::FalClient::poll_until_ready`].
#[derive(Debug, Clone, PartialEq)]
pub struct PollPolicy {
    /// Delay before the second status check (default `1000ms`).
    pub initial_delay: Duration,
    /// Upper bound on backoff delay between polls (default `5000ms`).
    pub max_delay: Duration,
    /// Backoff multiplier applied after each non-terminal status poll (default `1.5`).
    pub backoff_multiplier: f64,
    /// Overall wall-clock timeout for the job (default `180s`).
    pub timeout: Duration,
    /// Optional hard cap on total poll attempts (`None` = bounded by `timeout`).
    pub max_attempts: Option<u32>,
    /// Whether to request queue logs on status checks (`false` by default).
    pub include_logs: bool,
}

impl Default for PollPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_millis(DEFAULT_POLL_INITIAL_MS),
            max_delay: Duration::from_millis(DEFAULT_POLL_MAX_MS),
            backoff_multiplier: 1.5,
            timeout: Duration::from_secs(DEFAULT_JOB_TIMEOUT_SECS),
            max_attempts: None,
            include_logs: false,
        }
    }
}

impl PollPolicy {
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    #[must_use]
    pub fn with_delays(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_delay = initial;
        self.max_delay = max.max(initial);
        self
    }

    #[must_use]
    pub fn with_backoff_multiplier(mut self, multiplier: f64) -> Self {
        self.backoff_multiplier = if multiplier.is_finite() {
            multiplier.clamp(1.0, 4.0)
        } else {
            1.5
        };
        self
    }

    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = Some(max_attempts.max(1));
        self
    }

    #[must_use]
    pub fn include_logs(mut self, include: bool) -> Self {
        self.include_logs = include;
        self
    }

    #[must_use]
    pub(crate) fn normalized_max_attempts(&self) -> Option<u32> {
        self.max_attempts.map(|m| m.max(1))
    }

    #[must_use]
    pub(crate) fn delay_for_attempt(&self, attempt_zero_based: u32) -> Duration {
        const ZERO_FALLBACK_DELAY: Duration = Duration::from_millis(1);
        const MIN_SUBMS_DELAY: Duration = Duration::from_micros(100);
        const MAX_CAP_DELAY: Duration = Duration::from_secs(60);

        let base = if self.initial_delay.is_zero() {
            ZERO_FALLBACK_DELAY
        } else {
            self.initial_delay.clamp(MIN_SUBMS_DELAY, MAX_CAP_DELAY)
        };
        let max_delay = self.max_delay.clamp(base, MAX_CAP_DELAY);
        let mult = if self.backoff_multiplier.is_finite() {
            self.backoff_multiplier.clamp(1.0, 4.0)
        } else {
            1.5
        };
        let factor = mult.powi(i32::try_from(attempt_zero_based.min(20)).unwrap_or(20));
        let computed_secs = (base.as_secs_f64() * factor)
            .min(max_delay.as_secs_f64())
            .max(base.as_secs_f64());
        Duration::from_secs_f64(computed_secs)
    }
}

/// Deterministic fixture settings used when [`FalMode::Mock`] is active.
#[derive(Debug, Clone)]
pub struct MockConfig {
    /// Prefix for deterministic request IDs (`"{prefix}-{seq}"`, default `"mock-fal"`).
    pub request_id_prefix: String,
    /// Optional simulated latency per mock operation in milliseconds (default `0`).
    pub delay_ms: u64,
    /// Default JSON result returned by `result()` / `poll_until_ready()`.
    pub fixture_json: Value,
    /// Default binary payload returned by `download_output()`.
    pub fixture_bytes: Vec<u8>,
    /// Optional per-endpoint custom JSON fixtures (`endpoint_id` → `Value`).
    pub endpoint_fixtures: BTreeMap<String, Value>,
    /// Optional per-endpoint simulated failure message (great for testing fallback chains!).
    pub failing_endpoints: BTreeMap<String, String>,
    /// Number of `IN_PROGRESS` status polls before returning `COMPLETED` (default `0`).
    pub polls_before_complete: u32,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            request_id_prefix: "mock-fal".to_owned(),
            delay_ms: 0,
            fixture_json: json!({
                "video": {
                    "url": "mock://fal.local/output.mp4",
                    "content_type": "video/mp4"
                },
                "images": [{
                    "url": "mock://fal.local/output.png",
                    "content_type": "image/png"
                }]
            }),
            fixture_bytes: DEFAULT_MOCK_MP4_BYTES.to_vec(),
            endpoint_fixtures: BTreeMap::new(),
            failing_endpoints: BTreeMap::new(),
            polls_before_complete: 0,
        }
    }
}

impl MockConfig {
    #[must_use]
    pub fn with_delay_ms(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }

    #[must_use]
    pub fn with_fixture_json(mut self, json: Value) -> Self {
        self.fixture_json = json;
        self
    }

    #[must_use]
    pub fn with_fixture_bytes(mut self, bytes: Vec<u8>) -> Self {
        self.fixture_bytes = bytes;
        self
    }

    #[must_use]
    pub fn with_endpoint_fixture(mut self, endpoint_id: impl Into<String>, json: Value) -> Self {
        self.endpoint_fixtures.insert(endpoint_id.into(), json);
        self
    }

    #[must_use]
    pub fn with_failing_endpoint(
        mut self,
        endpoint_id: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        self.failing_endpoints
            .insert(endpoint_id.into(), reason.into());
        self
    }

    #[must_use]
    pub fn with_polls_before_complete(mut self, polls: u32) -> Self {
        self.polls_before_complete = polls;
        self
    }
}

/// Environment-driven configuration for `laravel-rust-fal`, discovered automatically by
/// [`crate::FalServiceProvider`].
#[derive(Clone, Section)]
#[non_exhaustive]
pub struct FalConfig {
    /// Operating mode: `"live"` (default) or `"mock"` (offline deterministic fixtures).
    #[env("FAL_MODE", default = "live")]
    pub mode: String,

    /// fal.ai API key (`FAL_KEY` or `FAL_API_KEY`); always redacted in `Debug`.
    #[env("FAL_KEY", "FAL_API_KEY", default = "")]
    pub api_key: String,

    /// Queue API origin (default `"https://queue.fal.run"`).
    #[env("FAL_QUEUE_BASE_URL", default = "https://queue.fal.run")]
    pub queue_base_url: String,

    /// REST management API origin for payload deletion (default `"https://api.fal.ai/v1"`).
    #[env("FAL_API_BASE_URL", default = "https://api.fal.ai/v1")]
    pub api_base_url: String,

    /// Allow `http://` ONLY for loopback hosts (`localhost`, `127.0.0.1`, `::1`) in local dev/tests.
    #[env("FAL_ALLOW_INSECURE_HOST", default = false)]
    pub allow_insecure_host: bool,

    /// Privacy header `X-Fal-Store-IO`: `false` (default) sends `"0"` so fal never persists payloads.
    #[env("FAL_STORE_IO", default = false)]
    pub store_io: bool,

    /// Privacy header `X-Fal-Object-Lifecycle-Preference` expiration in seconds (default `3600`).
    #[env("FAL_OBJECT_LIFECYCLE_SECS", default = 3600)]
    pub object_lifecycle_secs: u64,

    /// Per-HTTP-request timeout in seconds (default `30`).
    #[env("FAL_HTTP_TIMEOUT_SECS", default = 30)]
    pub http_timeout_secs: u64,

    /// Overall default polling deadline in seconds (default `180`).
    #[env("FAL_TIMEOUT_SECS", default = 180)]
    pub job_timeout_secs: u64,

    /// Initial polling backoff delay in milliseconds (default `1000`).
    #[env("FAL_POLL_INITIAL_MS", default = 1000)]
    pub poll_initial_ms: u64,

    /// Maximum polling backoff delay in milliseconds (default `5000`).
    #[env("FAL_POLL_MAX_MS", default = 5000)]
    pub poll_max_ms: u64,

    /// Optional mock mode simulated delay in milliseconds (default `0`).
    #[env("FAL_MOCK_DELAY_MS", default = 0)]
    pub mock_delay_ms: u64,
}

impl fmt::Debug for FalConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FalConfig")
            .field("mode", &self.mode)
            .field(
                "api_key",
                &if self.api_key.trim().is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("queue_base_url", &self.queue_base_url)
            .field("api_base_url", &self.api_base_url)
            .field("allow_insecure_host", &self.allow_insecure_host)
            .field("store_io", &self.store_io)
            .field("object_lifecycle_secs", &self.object_lifecycle_secs)
            .field("http_timeout_secs", &self.http_timeout_secs)
            .field("job_timeout_secs", &self.job_timeout_secs)
            .field("poll_initial_ms", &self.poll_initial_ms)
            .field("poll_max_ms", &self.poll_max_ms)
            .field("mock_delay_ms", &self.mock_delay_ms)
            .finish()
    }
}

impl FalConfig {
    /// Creates a live programmatic configuration with default privacy hardening (`X-Fal-Store-IO: 0`,
    /// 1-hour object lifecycle).
    #[must_use]
    pub fn live(api_key: impl Into<String>) -> Self {
        Self {
            mode: "live".to_owned(),
            api_key: api_key.into(),
            queue_base_url: DEFAULT_FAL_QUEUE_BASE_URL.to_owned(),
            api_base_url: DEFAULT_FAL_API_BASE_URL.to_owned(),
            allow_insecure_host: false,
            store_io: false,
            object_lifecycle_secs: DEFAULT_OBJECT_LIFECYCLE_SECS,
            http_timeout_secs: DEFAULT_HTTP_TIMEOUT_SECS,
            job_timeout_secs: DEFAULT_JOB_TIMEOUT_SECS,
            poll_initial_ms: DEFAULT_POLL_INITIAL_MS,
            poll_max_ms: DEFAULT_POLL_MAX_MS,
            mock_delay_ms: 0,
        }
    }

    /// Creates an offline mock configuration requiring no API key.
    #[must_use]
    pub fn mock() -> Self {
        let mut cfg = Self::live("");
        cfg.mode = "mock".to_owned();
        cfg
    }

    #[must_use]
    pub fn parsed_mode(&self) -> FalMode {
        FalMode::parse(&self.mode)
    }

    /// Strictly validates `self.mode` (`"live"` or `"mock"`).
    ///
    /// # Errors
    ///
    /// Returns an error string when `FAL_MODE` is empty or unrecognized.
    pub fn validated_mode(&self) -> Result<FalMode, String> {
        FalMode::try_parse(&self.mode)
    }

    #[must_use]
    pub fn privacy_policy(&self) -> PrivacyPolicy {
        PrivacyPolicy {
            store_io: self.store_io,
            object_lifecycle_secs: self.object_lifecycle_secs.max(60),
        }
    }

    #[must_use]
    pub fn default_poll_policy(&self) -> PollPolicy {
        let initial = Duration::from_millis(self.poll_initial_ms.clamp(10, 60_000));
        let max = Duration::from_millis(self.poll_max_ms.clamp(10, 60_000)).max(initial);
        PollPolicy {
            initial_delay: initial,
            max_delay: max,
            backoff_multiplier: 1.5,
            timeout: Duration::from_secs(self.job_timeout_secs.clamp(1, 3600)),
            max_attempts: None,
            include_logs: false,
        }
    }

    #[must_use]
    pub fn http_timeout(&self) -> Duration {
        Duration::from_secs(self.http_timeout_secs.clamp(1, 300))
    }

    pub fn validated_api_key(&self) -> Result<&str, String> {
        let key = self.api_key.trim();
        if key.is_empty() {
            return Err("FAL_KEY is not configured.".to_owned());
        }
        if key.len() > 512
            || key
                .bytes()
                .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err("FAL_KEY contains invalid whitespace or control characters.".to_owned());
        }
        Ok(key)
    }

    pub fn validated_queue_base_url(&self) -> Result<String, String> {
        validate_base_url(
            "FAL_QUEUE_BASE_URL",
            &self.queue_base_url,
            self.allow_insecure_host,
        )
    }

    pub fn validated_api_base_url(&self) -> Result<String, String> {
        validate_base_url(
            "FAL_API_BASE_URL",
            &self.api_base_url,
            self.allow_insecure_host,
        )
    }
}

pub(crate) fn validate_base_url(
    label: &str,
    raw: &str,
    allow_insecure_loopback: bool,
) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{label} must not be empty."));
    }
    if trimmed
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(format!(
            "{label} must not contain control characters or whitespace."
        ));
    }
    let parsed = Url::parse(trimmed).map_err(|err| format!("Invalid {label}: {err}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!("{label} must not embed credentials."));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(format!("{label} must not contain query or fragment."));
    }
    if parsed.host_str().is_none() {
        return Err(format!("{label} must include a host."));
    }
    match parsed.scheme() {
        "https" => {}
        "http" if allow_insecure_loopback && is_loopback(&parsed) => {}
        "http" => {
            return Err(format!(
                "{label} must use https:// (plain http:// is only allowed for loopback hosts when FAL_ALLOW_INSECURE_HOST=true)."
            ));
        }
        other => {
            return Err(format!(
                "{label} scheme '{other}' is not allowed; expected https."
            ));
        }
    }
    Ok(parsed.as_str().trim_end_matches('/').to_owned())
}

pub(crate) fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(d)) => {
            d.eq_ignore_ascii_case("localhost") || d.to_ascii_lowercase().ends_with(".localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        None => false,
    }
}

pub(crate) fn is_non_public_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(d)) => {
            let lower = d.to_ascii_lowercase();
            lower == "localhost"
                || lower.ends_with(".localhost")
                || lower.ends_with(".local")
                || lower.ends_with(".internal")
        }
        Some(Host::Ipv4(ip)) => is_non_public_ipv4(ip),
        Some(Host::Ipv6(ip)) => is_non_public_ipv6(ip),
        None => true,
    }
}

fn is_non_public_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || ip.is_unspecified()
        || (o[0] == 100 && (64..=127).contains(&o[1])) // CGNAT 100.64.0.0/10
        || (o[0] == 192 && o[1] == 0 && o[2] == 0) // IETF protocol assignments
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19)) // Benchmarking 198.18.0.0/15
        || o[0] >= 240 // Reserved
}

fn is_non_public_ipv6(ip: std::net::Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_non_public_ipv4(v4);
    }
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (seg0 & 0xfe00) == 0xfc00 // Unique local fc00::/7
        || (seg0 & 0xffc0) == 0xfe80 // Link-local fe80::/10
}
