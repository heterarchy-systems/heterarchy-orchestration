//! Shared bounded loopback HTTP/1.1 transport primitives for the Orchestration
//! CLI client and the full `heterarchy-orchestration-client` crate.
//!
//! Each call executes a single bounded HTTP/1.1 exchange over `tokio::net::TcpStream`
//! with strict header/body ceilings, inline connection driving (no detached background
//! tasks, no pooling, no redirects), and closed redacted error classification.

use std::{fmt, net::SocketAddr, sync::Arc, time::Duration};

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::header::{
    AUTHORIZATION, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderMap, HeaderValue,
};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::wire::{AgentProfileResponse, AgentSessionResponse};

pub const CLIENT_CONCURRENCY: usize = 4;
pub const MAX_HEADERS: usize = 16;
pub const MAX_HEADER_BYTES: usize = 8 * 1024;
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 256 * 1024;
// Review pages retain up to 64 statements of 16 KiB plus identities and an
// incumbent response. This also bounds worst-case JSON string escaping.
pub const MAX_REVIEW_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_TIMEOUT: Duration = Duration::from_secs(5);

/// Closed, redacted service classifications. Peer messages are never exposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceCode {
    /// Unauthenticated caller.
    Authentication,
    /// Authenticated caller lacks permission.
    Forbidden,
    /// Invalid identity or bounded request input.
    InvalidInput,
    /// Missing resource.
    NotFound,
    /// Reused nonce, terminal state or stale revision.
    Conflict,
    /// Refresh the canonical snapshot.
    ResyncRequired,
    /// The requested Workspace scope is unavailable from the current authority.
    ScopeUnavailable,
    /// Provider-backed effects have been retired.
    ProviderRetired,
    /// Unrecognized peer classification; do not infer retry safety.
    Unknown,
}

impl ServiceCode {
    /// Stable recovery classification without reflecting untrusted peer text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Authentication => "UNAUTHENTICATED",
            Self::Forbidden => "FORBIDDEN",
            Self::InvalidInput => "INVALID_INPUT",
            Self::NotFound => "NOT_FOUND",
            Self::Conflict => "ORCHESTRATION_CONFLICT",
            Self::ResyncRequired => "RESYNC_REQUIRED",
            Self::ScopeUnavailable => "WORKSPACE_SCOPE_UNAVAILABLE",
            Self::ProviderRetired => "PROVIDER_RETIRED",
            Self::Unknown => "ORCHESTRATION_REJECTED",
        }
    }
}

/// Per-call bounded response size and deadline configuration.
#[derive(Debug, Clone, Copy)]
pub struct ExchangeLimits {
    pub max_response_bytes: usize,
    pub timeout: Duration,
}

/// Low-level transport outcome before readback wrapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportFailure {
    Configuration,
    InvalidRequest,
    Capacity,
    Unavailable,
    Protocol,
    TimedOut,
}

/// Classified non-2xx HTTP service response before readback wrapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceErrorDisposition {
    Capacity,
    ReadbackRequired,
    UnknownOutcome,
    Rejected { status: u16, code: ServiceCode },
}

/// A loopback HTTP/1.1 transport enforcing four simultaneous bounded one-shot exchanges.
#[derive(Clone)]
pub struct LoopbackJsonTransport {
    authority: SocketAddr,
    timeout: Duration,
    slots: Arc<Semaphore>,
}

impl fmt::Debug for LoopbackJsonTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoopbackJsonTransport")
            .field("authority", &self.authority)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl LoopbackJsonTransport {
    /// Select one trusted loopback endpoint and a deadline capped at five seconds.
    ///
    /// # Errors
    /// Rejects a remote/zero-port endpoint or a zero deadline.
    pub fn new(authority: SocketAddr, timeout: Duration) -> Result<Self, TransportFailure> {
        if !authority.ip().is_loopback() || authority.port() == 0 || timeout.is_zero() {
            return Err(TransportFailure::Configuration);
        }
        Ok(Self {
            authority,
            timeout: timeout.min(MAX_TIMEOUT),
            slots: Arc::new(Semaphore::new(CLIENT_CONCURRENCY)),
        })
    }

    #[must_use]
    pub const fn timeout(&self) -> Duration {
        self.timeout
    }

    #[doc(hidden)]
    #[must_use]
    pub const fn slots(&self) -> &Arc<Semaphore> {
        &self.slots
    }

    /// Execute one bounded loopback JSON HTTP/1.1 exchange.
    ///
    /// # Errors
    /// Returns bounded validation, capacity, timeout, protocol, or transport errors.
    pub async fn perform_bounded_exchange_with_timeout<B: Serialize>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        request_limit: usize,
        limits: ExchangeLimits,
    ) -> Result<(StatusCode, Bytes), TransportFailure> {
        let max_response_bytes = limits.max_response_bytes;
        let exchange_timeout = limits.timeout;
        if max_response_bytes == 0
            || max_response_bytes > MAX_REVIEW_RESPONSE_BYTES
            || exchange_timeout.is_zero()
        {
            return Err(TransportFailure::InvalidRequest);
        }
        let value = authorization
            .to_str()
            .map_err(|_| TransportFailure::InvalidRequest)?;
        if value.len() > heterarchy_orchestration_auth::MAX_MCP_TOKEN_BEARER_BYTES
            || !value.starts_with("Bearer ")
        {
            return Err(TransportFailure::InvalidRequest);
        }
        let _permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| TransportFailure::Capacity)?;
        let encoded_body = body
            .map(|value| bounded_json_with_limit(value, request_limit))
            .transpose()?
            .unwrap_or_default();
        tokio::time::timeout(
            exchange_timeout,
            self.exchange(
                authorization,
                method,
                path,
                encoded_body,
                max_response_bytes,
            ),
        )
        .await
        .map_err(|_| TransportFailure::TimedOut)?
    }

    async fn exchange(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Vec<u8>,
        max_response_bytes: usize,
    ) -> Result<(StatusCode, Bytes), TransportFailure> {
        let socket = tokio::net::TcpStream::connect(self.authority)
            .await
            .map_err(|_| TransportFailure::Unavailable)?;
        let mut builder = hyper::client::conn::http1::Builder::new();
        builder
            .max_headers(MAX_HEADERS)
            .max_buf_size(MAX_HEADER_BYTES);
        let (mut sender, connection) = builder
            .handshake::<_, Full<Bytes>>(TokioIo::new(socket))
            .await
            .map_err(|_| TransportFailure::Unavailable)?;
        let mut credential = authorization.clone();
        credential.set_sensitive(true);
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(HOST, self.authority.to_string())
            .header(AUTHORIZATION, credential)
            .header(CONNECTION, "close")
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, body.len())
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| TransportFailure::InvalidRequest)?;
        let exchange = async move {
            let response = sender
                .send_request(request)
                .await
                .map_err(|_| TransportFailure::Unavailable)?;
            if !valid_headers(response.headers()) {
                return Err(TransportFailure::Protocol);
            }
            let status = response.status();
            let body = Limited::new(response.into_body(), max_response_bytes)
                .collect()
                .await
                .map_err(|_| TransportFailure::Protocol)?
                .to_bytes();
            Ok((status, body))
        };
        tokio::pin!(connection, exchange);
        // Drive the connection inline: timeout/drop cannot leave an owned
        // transport task behind. No redirects, pool or detached driver exists.
        tokio::select! {
            result = &mut exchange => result,
            _connection_result = &mut connection => exchange.await,
        }
    }
}

/// Parse a canonical non-nil hyphenated lowercase UUID string.
///
/// # Errors
/// Returns [`TransportFailure::InvalidRequest`] if malformed or nil.
pub fn canonical_identity(value: &str) -> Result<Uuid, TransportFailure> {
    let id = Uuid::parse_str(value).map_err(|_| TransportFailure::InvalidRequest)?;
    require_identity(id)?;
    if id.to_string() != value {
        return Err(TransportFailure::InvalidRequest);
    }
    Ok(id)
}

/// Reject a nil UUID.
///
/// # Errors
/// Returns [`TransportFailure::InvalidRequest`] for `Uuid::nil()`.
pub const fn require_identity(value: Uuid) -> Result<(), TransportFailure> {
    if value.is_nil() {
        Err(TransportFailure::InvalidRequest)
    } else {
        Ok(())
    }
}

/// Serialize `value` to JSON within an explicit hard byte cap.
///
/// # Errors
/// Returns [`TransportFailure::InvalidRequest`] if serialization fails or exceeds `limit`.
pub fn bounded_json_with_limit<T: Serialize>(
    value: &T,
    limit: usize,
) -> Result<Vec<u8>, TransportFailure> {
    struct BoundedBody {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedBody {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("bounded request exceeded"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut body = BoundedBody {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut body, value).map_err(|_| TransportFailure::InvalidRequest)?;
    Ok(body.bytes)
}

#[must_use]
pub fn valid_profile(value: &AgentProfileResponse) -> bool {
    !value.profile_id.is_nil()
        && !value.request_id.is_nil()
        && value.revision > 0
        && matches!(value.provider_family.as_str(), "unbound" | "chatgpt")
        && value.created_at_ms >= 0
        && value.updated_at_ms >= value.created_at_ms
        && value.last_used_at_ms.is_none_or(|timestamp| timestamp >= 0)
        && matches!(
            value.creation_origin.as_str(),
            "user_manual" | "agent_request" | "imported" | "system_bootstrap"
        )
        && matches!(
            value.lifecycle_state.as_str(),
            "active" | "disabled" | "retired"
        )
        && value
            .persona_skill_id
            .as_deref()
            .is_none_or(heterarchy_orchestration_sessions::is_valid_persona_skill_id)
        && value
            .execution_preference
            .as_ref()
            .is_none_or(crate::wire::ExecutionPreferenceWire::is_structurally_valid_readback)
}

#[must_use]
pub fn valid_session(value: &AgentSessionResponse) -> bool {
    !value.session_id.is_nil()
        && !value.request_id.is_nil()
        && value.revision > 0
        && matches!(value.state.as_str(), "open" | "closed")
}

fn valid_headers(headers: &HeaderMap) -> bool {
    headers.len() <= MAX_HEADERS
        && headers
            .iter()
            .map(|(name, value)| name.as_str().len() + value.as_bytes().len() + 4)
            .sum::<usize>()
            <= MAX_HEADER_BYTES
        && headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
            })
}

#[derive(Deserialize)]
struct FailureBody {
    code: String,
}

fn is_dag_run_conflict_code(code: Option<&str>, status: StatusCode) -> bool {
    status == StatusCode::CONFLICT
        && matches!(
            code,
            Some(
                "SYBIL_LINEAGE_VIOLATION"
                    | "VERIFIER_MUST_INHERIT"
                    | "SPAWN_DEPTH_EXCEEDED"
                    | "MAX_MEMBERS_EXCEEDED"
                    | "TURN_BUDGET_EXCEEDED"
                    | "VERDICT_DIFF_DIGEST_MISMATCH"
                    | "REVIEW_NOT_ACCEPTED"
                    | "INVALID_STATE_TRANSITION"
                    | "FORBIDDEN_SSD_BUILD_WORKTREE"
                    | "MEMBER_ALREADY_IN_FLIGHT"
                    | "MEMBER_NOT_WAKE_QUEUED"
                    | "PROFILE_INACTIVE"
                    | "MISSING_EXECUTION_PREFERENCE"
                    | "PROFILE_REVISION_MISMATCH"
                    | "ENGINE_MISMATCH"
                    | "MODEL_MISMATCH"
                    | "REASONING_MISMATCH"
                    | "ROLE_PROMPT_MISMATCH"
                    | "INCOMPATIBLE_ENGINE_MODEL"
                    | "INVALID_WORKTREE_PATH"
                    | "INVALID_CLI_EXECUTABLE"
                    | "DAG_RUN_TURN_CANCELLED"
                    | "DAG_RUN_MERGE_CONFLICT"
                    | "INVALID_CONVERGENCE_CANDIDATES"
                    | "MISSING_MEMBER_OUTPUT_CAPTURE"
                    | "FORGE_BRIDGE_CONFLICT"
            )
        )
}

/// Classify a non-2xx HTTP error response into a closed, redacted disposition.
#[must_use]
pub fn classify_service_error(
    status: StatusCode,
    body: &[u8],
    has_readback: bool,
) -> ServiceErrorDisposition {
    if status == StatusCode::UNAUTHORIZED {
        return ServiceErrorDisposition::Rejected {
            status: status.as_u16(),
            code: ServiceCode::Authentication,
        };
    }
    if status == StatusCode::FORBIDDEN {
        return ServiceErrorDisposition::Rejected {
            status: status.as_u16(),
            code: ServiceCode::Forbidden,
        };
    }
    let body = serde_json::from_slice::<FailureBody>(body).ok();
    let code = body.as_ref().map(|body| body.code.as_str());
    if code == Some("ORCHESTRATION_CAPACITY") && status == StatusCode::SERVICE_UNAVAILABLE {
        return ServiceErrorDisposition::Capacity;
    }
    // This closed code is emitted only by the source proof before the
    // scoped mutation reaches its durable operation. Preserve known rejection.
    if code == Some("WORKSPACE_SCOPE_UNAVAILABLE") && status == StatusCode::SERVICE_UNAVAILABLE {
        return ServiceErrorDisposition::Rejected {
            status: status.as_u16(),
            code: ServiceCode::ScopeUnavailable,
        };
    }
    if has_readback {
        if code == Some("COMMITTED_BUT_UNCONFIRMED") {
            return ServiceErrorDisposition::ReadbackRequired;
        }
        if status.is_server_error() || body.is_none() || !status.is_client_error() {
            return ServiceErrorDisposition::UnknownOutcome;
        }
    }
    let code = match code {
        Some("INVALID_INPUT" | "INVALID_IDENTITY") => ServiceCode::InvalidInput,
        Some("NOT_FOUND") => ServiceCode::NotFound,
        Some("ORCHESTRATION_CONFLICT" | "STALE_REVISION") => ServiceCode::Conflict,
        _ if is_dag_run_conflict_code(code, status) => ServiceCode::Conflict,
        Some("RESYNC_REQUIRED") => ServiceCode::ResyncRequired,
        Some("WORKSPACE_SCOPE_UNAVAILABLE") => ServiceCode::ScopeUnavailable,
        Some("PROVIDER_RETIRED") if status == StatusCode::GONE => ServiceCode::ProviderRetired,
        _ => ServiceCode::Unknown,
    };
    if code == ServiceCode::Unknown && has_readback {
        return ServiceErrorDisposition::UnknownOutcome;
    }
    ServiceErrorDisposition::Rejected {
        status: status.as_u16(),
        code,
    }
}
