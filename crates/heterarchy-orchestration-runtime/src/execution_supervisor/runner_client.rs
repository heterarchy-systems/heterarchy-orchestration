//! Bounded loopback-only HTTP/1.1 client for `heterarchy-runner`.
//!
//! Each call executes a single bounded HTTP/1.1 exchange over
//! `tokio::net::TcpStream` without connection pooling, redirects, retries, or
//! detached background tasks.

use std::borrow::Cow;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use heterarchy_orchestration_operations::AssignmentExecutionSnapshot;
use heterarchy_orchestration_sessions::CliEngine;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::header::{CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderMap};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Semaphore;

use super::{
    CliExecutableResolver, CliExecutionContext, is_path_under_excluded_root,
    parse_excluded_build_root_spec, validate_attached_image_paths,
};
use crate::dag_run_autonomous::model_catalog::{ModelCatalog, active_model_catalog};

/// Default loopback socket address for the `heterarchy-runner` daemon.
pub const DEFAULT_RUNNER_ADDR: &str = "127.0.0.1:8800";

/// Maximum UTF-8 byte length permitted by `heterarchy-runner` for one prompt (`768 KiB`).
pub const MAX_RUNNER_PROMPT_BYTES: usize = 768 * 1024;

const DEFAULT_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_hours(24);
const MAX_CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RUN_TIMEOUT: Duration = Duration::from_hours(24);
const RUN_TIMEOUT_GRACE: Duration = Duration::from_secs(5);
const CLIENT_CONCURRENCY: usize = 16;
const MAX_HEADERS: usize = 32;
const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_REQUEST_BYTES: usize = 1536 * 1024;
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Return the default loopback `heterarchy-runner` socket address (`127.0.0.1:8800`).
#[must_use]
pub const fn default_runner_addr() -> SocketAddr {
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8800))
}

/// Validate that `addr` is a non-zero-port loopback socket address.
///
/// # Errors
/// Returns [`RunnerClientError::Configuration`] for non-loopback hosts or port `0`.
pub const fn validate_runner_addr(addr: SocketAddr) -> Result<SocketAddr, RunnerClientError> {
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err(RunnerClientError::Configuration);
    }
    Ok(addr)
}

/// Typed failures produced by [`RunnerHttpClient`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunnerClientError {
    #[error("runner client requires a non-zero loopback address and non-zero timeout")]
    Configuration,
    #[error("runner request payload violates client validation bounds")]
    InvalidRequest,
    #[error("runner client concurrency limit reached")]
    Capacity,
    #[error("runner daemon is unavailable")]
    Unavailable,
    /// The connection failed after the request was handed to the daemon, so
    /// the run may have started; unlike [`Self::Unavailable`] it is not a
    /// proof that nothing ran.
    #[error("runner daemon connection dropped after the request was sent")]
    Disconnected,
    #[error("runner daemon request timed out")]
    Timeout,
    #[error("runner daemon returned an invalid HTTP response")]
    Protocol,
    #[error("runner daemon rejected request with HTTP status {status}")]
    Rejected {
        status: u16,
        code: Option<String>,
        message: Option<String>,
    },
}

/// Response returned by `GET /healthz`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerHealthResponse {
    pub status: String,
    pub service: String,
    pub boot_id: String,
    pub active_runs: u64,
    pub max_concurrent_runs: u64,
}

/// Payload used by `GET /v1/cli/config` and `PUT /v1/cli/config`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerCliConfig {
    #[serde(default)]
    pub codex_path: Option<String>,
    #[serde(default)]
    pub agy_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub excluded_build_root: Option<String>,
}

/// Supported CLI execution provider in `POST /v1/runs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerProvider {
    Codex,
    Agy,
    Claude,
}

impl From<CliEngine> for RunnerProvider {
    fn from(engine: CliEngine) -> Self {
        match engine {
            CliEngine::Codex => Self::Codex,
            CliEngine::Agy => Self::Agy,
            CliEngine::Claude => Self::Claude,
        }
    }
}

impl From<RunnerProvider> for CliEngine {
    fn from(provider: RunnerProvider) -> Self {
        match provider {
            RunnerProvider::Codex => Self::Codex,
            RunnerProvider::Agy => Self::Agy,
            RunnerProvider::Claude => Self::Claude,
        }
    }
}

/// Sandbox approval tier forwarded to `POST /v1/runs`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunnerApprovalMode {
    #[default]
    #[serde(rename = "read-only")]
    ReadOnly,
    #[serde(rename = "workspace-write")]
    WorkspaceWrite,
    #[serde(rename = "full-access")]
    FullAccess,
}

/// Non-secret DAG-run/workspace environment metadata forwarded to `POST /v1/runs`.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerEnvContext {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub dag_run_id: Option<String>,
    #[serde(default)]
    pub dag_member_id: Option<String>,
    #[serde(default)]
    pub orchestration_backend_addr: Option<String>,
    #[serde(default)]
    pub bearer_file: Option<String>,
}

impl fmt::Debug for RunnerEnvContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RunnerEnvContext")
            .field("workspace_id", &self.workspace_id)
            .field("dag_run_id", &self.dag_run_id)
            .field("dag_member_id", &self.dag_member_id)
            .field(
                "orchestration_backend_addr",
                &self.orchestration_backend_addr,
            )
            .field(
                "bearer_file",
                &self.bearer_file.as_ref().map(|_| "[REDACTED_PATH]"),
            )
            .finish()
    }
}

/// Request body sent to `POST /v1/runs`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliRunRequest {
    pub run_id: String,
    pub provider: RunnerProvider,
    #[serde(default)]
    pub binary_override: Option<String>,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub approval_mode: RunnerApprovalMode,
    #[serde(default)]
    pub enable_web_search: bool,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub image_paths: Vec<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub env_context: RunnerEnvContext,
}

impl fmt::Debug for CliRunRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CliRunRequest")
            .field("run_id", &self.run_id)
            .field("provider", &self.provider)
            .field("binary_override", &self.binary_override)
            .field("model_id", &self.model_id)
            .field("effect", &self.effect)
            .field("workspace_path", &self.workspace_path)
            .field("approval_mode", &self.approval_mode)
            .field("enable_web_search", &self.enable_web_search)
            .field("prompt_bytes", &self.prompt.len())
            .field("image_paths", &self.image_paths)
            .field("timeout_ms", &self.timeout_ms)
            .field("env_context", &self.env_context)
            .finish()
    }
}

impl CliRunRequest {
    /// Construct a [`CliRunRequest`] from an [`AssignmentExecutionSnapshot`],
    /// [`CliExecutionContext`], and active [`CliExecutableResolver`].
    ///
    /// # Errors
    /// Returns [`RunnerClientError::InvalidRequest`] if the context has no prompt
    /// or the resulting request violates runner bounds.
    pub fn from_snapshot(
        run_id: impl Into<String>,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        resolver: &CliExecutableResolver,
    ) -> Result<Self, RunnerClientError> {
        let prompt = context
            .prompt()
            .ok_or(RunnerClientError::InvalidRequest)?
            .to_owned();
        let provider = RunnerProvider::from(snapshot.resolved_engine());
        let configured_binary = match provider {
            RunnerProvider::Codex => resolver.codex_binary(),
            RunnerProvider::Agy => resolver.agy_binary(),
            RunnerProvider::Claude => resolver.claude_binary(),
        };
        if resolver.excluded_build_root().is_some_and(|excluded_root| {
            (configured_binary.is_absolute()
                && is_path_under_excluded_root(configured_binary, Some(excluded_root)))
                || is_path_under_excluded_root(snapshot.worktree().as_path(), Some(excluded_root))
                || context
                    .bearer_file()
                    .is_some_and(|bf| is_path_under_excluded_root(bf, Some(excluded_root)))
                || context.image_paths().iter().any(|img| {
                    is_path_under_excluded_root(std::path::Path::new(img), Some(excluded_root))
                })
        }) {
            return Err(RunnerClientError::InvalidRequest);
        }
        let binary_override = configured_binary
            .is_absolute()
            .then(|| configured_binary.to_string_lossy().into_owned());
        let permissions = snapshot.permissions();
        let is_full_access = (permissions.allow_workspace_write()
            || context.unsandboxed_full_access())
            && permissions.allow_local_shell()
            && permissions.allow_network();
        let approval_mode = if is_full_access {
            RunnerApprovalMode::FullAccess
        } else if permissions.allow_workspace_write() {
            RunnerApprovalMode::WorkspaceWrite
        } else {
            RunnerApprovalMode::ReadOnly
        };
        let request = Self {
            run_id: run_id.into(),
            provider,
            binary_override,
            model_id: snapshot.resolved_model().to_owned(),
            effect: snapshot.resolved_reasoning().unwrap_or("medium").to_owned(),
            workspace_path: Some(snapshot.worktree().as_path().to_string_lossy().into_owned()),
            approval_mode,
            enable_web_search: permissions.allow_network(),
            prompt,
            image_paths: context.image_paths().to_vec(),
            timeout_ms: Some(snapshot.timeouts().execution_timeout_ms()),
            env_context: RunnerEnvContext {
                workspace_id: context.workspace_id().map(|id| id.to_string()),
                dag_run_id: context.dag_run_id().map(|id| id.to_string()),
                dag_member_id: context.dag_member_id().map(|id| id.to_string()),
                orchestration_backend_addr: context
                    .orchestration_backend_addr()
                    .map(|addr| addr.to_string()),
                bearer_file: context
                    .bearer_file()
                    .map(|path| path.to_string_lossy().into_owned()),
            },
        };
        validate_run_request(&request)?;
        Ok(request)
    }
}

/// Terminal execution classification returned in [`CliRunResponse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CliRunExecutionStatus {
    Completed,
    Unavailable,
    Failed,
}

/// Structured CLI event summary returned inside [`CliRunResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliRunEvent {
    pub sequence: u64,
    pub event_type: String,
    #[serde(default)]
    pub item_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
}

/// Response returned by `POST /v1/runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliRunResponse {
    pub run_id: String,
    #[serde(default)]
    pub provider: Option<RunnerProvider>,
    #[serde(default)]
    pub model_id: Option<String>,
    #[serde(default)]
    pub effect: Option<String>,
    #[serde(default)]
    pub workspace_bound: bool,
    pub execution_status: CliRunExecutionStatus,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub diagnostic: Option<String>,
    #[serde(default)]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub reply: Option<String>,
    #[serde(default)]
    pub reasoning_summary: Option<String>,
    #[serde(default)]
    pub events: Vec<CliRunEvent>,
    #[serde(default)]
    pub pid: Option<u32>,
    #[serde(default)]
    pub pgid: Option<u32>,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub process_start_time: Option<String>,
    #[serde(default)]
    pub stdout_truncated: bool,
    #[serde(default)]
    pub stderr_truncated: bool,
    #[serde(default)]
    pub latency_ms: u64,
}

/// Response returned by `POST /v1/runs/{run_id}/cancel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliRunCancelResponse {
    pub run_id: String,
    pub cancelled: bool,
}

/// Canonical alias exported for remote `heterarchy-runner` daemon operations.
pub type RunnerDaemonClient = RunnerHttpClient;

/// Loopback-only HTTP/1.1 client for `heterarchy-runner`.
#[derive(Clone)]
pub struct RunnerHttpClient {
    authority: SocketAddr,
    control_timeout: Duration,
    run_timeout: Duration,
    slots: Arc<Semaphore>,
}

impl fmt::Debug for RunnerHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RunnerHttpClient")
            .field("authority", &self.authority)
            .field("control_timeout", &self.control_timeout)
            .field("run_timeout", &self.run_timeout)
            .finish_non_exhaustive()
    }
}

pub(super) fn run_deadline(timeout_ms: Option<u64>, default_run_timeout: Duration) -> Duration {
    timeout_ms
        .map_or(default_run_timeout, Duration::from_millis)
        .min(MAX_RUN_TIMEOUT)
        .saturating_add(RUN_TIMEOUT_GRACE)
}

impl RunnerHttpClient {
    /// Construct a bounded loopback client targeting `authority`.
    ///
    /// # Errors
    /// Returns [`RunnerClientError::Configuration`] when `authority` is not a
    /// loopback address or uses port `0`.
    pub fn new(authority: SocketAddr) -> Result<Self, RunnerClientError> {
        let authority = validate_runner_addr(authority)?;
        Ok(Self {
            authority,
            control_timeout: DEFAULT_CONTROL_TIMEOUT,
            run_timeout: DEFAULT_RUN_TIMEOUT,
            slots: Arc::new(Semaphore::new(CLIENT_CONCURRENCY)),
        })
    }

    /// Override the timeout used for control endpoints (`/healthz`,
    /// `/v1/cli/config`, and `/v1/runs/{run_id}/cancel`).
    ///
    /// # Errors
    /// Rejects a zero timeout.
    pub fn with_control_timeout(mut self, timeout: Duration) -> Result<Self, RunnerClientError> {
        if timeout.is_zero() {
            return Err(RunnerClientError::Configuration);
        }
        self.control_timeout = timeout.min(MAX_CONTROL_TIMEOUT);
        Ok(self)
    }

    /// Override the fallback timeout used for `POST /v1/runs` when
    /// `timeout_ms` is omitted on [`CliRunRequest`].
    ///
    /// # Errors
    /// Rejects a zero timeout.
    pub fn with_run_timeout(mut self, timeout: Duration) -> Result<Self, RunnerClientError> {
        if timeout.is_zero() {
            return Err(RunnerClientError::Configuration);
        }
        self.run_timeout = timeout.min(MAX_RUN_TIMEOUT);
        Ok(self)
    }

    #[must_use]
    pub const fn authority(&self) -> SocketAddr {
        self.authority
    }

    /// Query `GET /healthz`.
    ///
    /// # Errors
    /// Returns transport, timeout, protocol, or HTTP rejection errors.
    pub async fn healthz(&self) -> Result<RunnerHealthResponse, RunnerClientError> {
        self.exchange_json::<RunnerHealthResponse, ()>(
            Method::GET,
            "/healthz",
            None,
            self.control_timeout,
        )
        .await
    }

    /// Query `GET /v1/cli/config`.
    ///
    /// # Errors
    /// Returns transport, timeout, protocol, or HTTP rejection errors.
    pub async fn get_cli_config(&self) -> Result<RunnerCliConfig, RunnerClientError> {
        self.exchange_json::<RunnerCliConfig, ()>(
            Method::GET,
            "/v1/cli/config",
            None,
            self.control_timeout,
        )
        .await
    }

    /// Push `PUT /v1/cli/config`.
    ///
    /// # Errors
    /// Rejects malformed non-null paths and propagates transport, timeout,
    /// protocol, or runner `400 INVALID_CLI_PATH` rejections.
    pub async fn put_cli_config(
        &self,
        config: &RunnerCliConfig,
    ) -> Result<RunnerCliConfig, RunnerClientError> {
        validate_cli_config(config)?;
        self.exchange_json(
            Method::PUT,
            "/v1/cli/config",
            Some(config),
            self.control_timeout,
        )
        .await
    }

    /// Execute one CLI run via `POST /v1/runs`.
    ///
    /// # Errors
    /// Validates request bounds and enforces response `run_id` correspondence.
    pub async fn execute_run(
        &self,
        request: &CliRunRequest,
    ) -> Result<CliRunResponse, RunnerClientError> {
        let wire_request = prepare_wire_run_request(request)?;
        let timeout = run_deadline(wire_request.timeout_ms, self.run_timeout);
        let response: CliRunResponse = self
            .exchange_json(
                Method::POST,
                "/v1/runs",
                Some(wire_request.as_ref()),
                timeout,
            )
            .await?;
        if response.run_id != request.run_id {
            return Err(RunnerClientError::Protocol);
        }
        Ok(response)
    }

    /// Cancel an active CLI run via `POST /v1/runs/{run_id}/cancel`.
    ///
    /// # Errors
    /// Rejects invalid `run_id` tokens and verifies `run_id` echo in the reply.
    pub async fn cancel_run(
        &self,
        run_id: &str,
    ) -> Result<CliRunCancelResponse, RunnerClientError> {
        validate_run_id(run_id)?;
        let path = format!("/v1/runs/{run_id}/cancel");
        let response: CliRunCancelResponse = self
            .exchange_json::<CliRunCancelResponse, ()>(
                Method::POST,
                &path,
                None,
                self.control_timeout,
            )
            .await?;
        if response.run_id != run_id {
            return Err(RunnerClientError::Protocol);
        }
        Ok(response)
    }

    async fn exchange_json<T: DeserializeOwned, B: Serialize>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        timeout: Duration,
    ) -> Result<T, RunnerClientError> {
        let _permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| RunnerClientError::Capacity)?;
        let encoded_body = body.map(bounded_json).transpose()?.unwrap_or_default();
        let (status, headers, response_body) = tokio::time::timeout(
            timeout,
            self.send_once(method, path.to_owned(), encoded_body),
        )
        .await
        .map_err(|_| RunnerClientError::Timeout)??;
        if !status.is_success() {
            return Err(parse_rejected_response(status, &headers, &response_body));
        }
        if status != StatusCode::OK || !is_json_content_type(&headers) {
            return Err(RunnerClientError::Protocol);
        }
        serde_json::from_slice(&response_body).map_err(|_| RunnerClientError::Protocol)
    }

    async fn send_once(
        &self,
        method: Method,
        path: String,
        body: Vec<u8>,
    ) -> Result<(StatusCode, HeaderMap, Bytes), RunnerClientError> {
        let stream = tokio::net::TcpStream::connect(self.authority)
            .await
            .map_err(|_| RunnerClientError::Unavailable)?;
        let mut builder = hyper::client::conn::http1::Builder::new();
        builder
            .max_headers(MAX_HEADERS)
            .max_buf_size(MAX_HEADER_BYTES);
        let (mut sender, connection) = builder
            .handshake::<_, Full<Bytes>>(TokioIo::new(stream))
            .await
            .map_err(|_| RunnerClientError::Unavailable)?;

        let mut request_builder = Request::builder()
            .method(method)
            .uri(path)
            .header(HOST, self.authority.to_string())
            .header(CONNECTION, "close")
            .header(CONTENT_LENGTH, body.len());
        if !body.is_empty() {
            request_builder = request_builder.header(CONTENT_TYPE, "application/json");
        }
        let request = request_builder
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| RunnerClientError::InvalidRequest)?;

        let exchange = async move {
            let response = sender
                .send_request(request)
                .await
                .map_err(|_| RunnerClientError::Disconnected)?;
            if !valid_headers(response.headers()) {
                return Err(RunnerClientError::Protocol);
            }
            let status = response.status();
            let headers = response.headers().clone();
            let body = Limited::new(response.into_body(), MAX_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|_| RunnerClientError::Protocol)?
                .to_bytes();
            Ok((status, headers, body))
        };
        tokio::pin!(connection, exchange);
        tokio::select! {
            result = &mut exchange => result,
            _connection_result = &mut connection => exchange.await,
        }
    }
}

fn validate_cli_config(config: &RunnerCliConfig) -> Result<(), RunnerClientError> {
    for candidate in [&config.codex_path, &config.agy_path, &config.claude_path] {
        if let Some(path) = candidate
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(RunnerClientError::InvalidRequest);
        }
    }
    if let Some(excluded_raw) = &config.excluded_build_root
        && parse_excluded_build_root_spec(excluded_raw).is_err()
    {
        return Err(RunnerClientError::InvalidRequest);
    }
    Ok(())
}

fn validate_run_id(run_id: &str) -> Result<(), RunnerClientError> {
    if run_id.is_empty()
        || run_id.len() > 256
        || run_id.bytes().any(|byte| {
            byte.is_ascii_control()
                || byte.is_ascii_whitespace()
                || matches!(byte, b'/' | b'\\' | b'?' | b'#' | b'%')
        })
    {
        return Err(RunnerClientError::InvalidRequest);
    }
    Ok(())
}

fn validate_optional_nonempty(value: Option<&str>) -> Result<(), RunnerClientError> {
    if let Some(text) = value
        && (text.trim().is_empty() || text.contains('\0'))
    {
        return Err(RunnerClientError::InvalidRequest);
    }
    Ok(())
}

fn strip_provider_namespace(model: &str) -> &str {
    for prefix in ["agy/", "claude/"] {
        if let Some(head) = model.get(..prefix.len())
            && head.eq_ignore_ascii_case(prefix)
        {
            return &model[prefix.len()..];
        }
    }
    model
}

fn validate_run_request(request: &CliRunRequest) -> Result<Vec<String>, RunnerClientError> {
    validate_run_id(&request.run_id)?;
    let model = request.model_id.trim();
    let unprefixed_model = strip_provider_namespace(model);
    let effect = request.effect.trim();
    if model.is_empty()
        || request.model_id.chars().any(char::is_control)
        || model.starts_with('-')
        || unprefixed_model.is_empty()
        || unprefixed_model.starts_with('-')
        || heterarchy_orchestration_sessions::is_retired_model_id(model)
        || effect.is_empty()
        || request.effect.chars().any(char::is_control)
        || effect.starts_with('-')
        || request.prompt.trim().is_empty()
        || request.prompt.contains('\0')
        || request.prompt.len() > MAX_RUNNER_PROMPT_BYTES
        || request.timeout_ms == Some(0)
    {
        return Err(RunnerClientError::InvalidRequest);
    }
    validate_optional_nonempty(request.binary_override.as_deref())?;
    validate_optional_nonempty(request.workspace_path.as_deref())?;
    validate_optional_nonempty(request.env_context.workspace_id.as_deref())?;
    validate_optional_nonempty(request.env_context.dag_run_id.as_deref())?;
    validate_optional_nonempty(request.env_context.dag_member_id.as_deref())?;
    validate_optional_nonempty(request.env_context.orchestration_backend_addr.as_deref())?;
    validate_optional_nonempty(request.env_context.bearer_file.as_deref())?;
    validate_attached_image_paths(&request.image_paths)
        .map_err(|_| RunnerClientError::InvalidRequest)
}

fn prepare_wire_run_request(
    request: &CliRunRequest,
) -> Result<Cow<'_, CliRunRequest>, RunnerClientError> {
    let catalog = active_model_catalog();
    prepare_wire_run_request_in(&catalog, request)
}

/// Validate a [`CliRunRequest`] and project its wire payload for `heterarchy-runner`,
/// normalizing image paths and translating custom catalog effect keys (e.g. `deep`)
/// into their configured CLI runner effort token (e.g. `xhigh`) using `catalog`.
///
/// # Errors
/// Returns [`RunnerClientError::InvalidRequest`] when request bounds or image paths are invalid.
pub fn prepare_wire_run_request_in<'a>(
    catalog: &ModelCatalog,
    request: &'a CliRunRequest,
) -> Result<Cow<'a, CliRunRequest>, RunnerClientError> {
    let canonical_images = validate_run_request(request)?;
    let resolved_effect = catalog.resolve_runner_effort(request.effect.trim());
    if canonical_images == request.image_paths && resolved_effect == request.effect {
        Ok(Cow::Borrowed(request))
    } else {
        let mut normalized = request.clone();
        normalized.image_paths = canonical_images;
        if resolved_effect != normalized.effect {
            resolved_effect.clone_into(&mut normalized.effect);
        }
        Ok(Cow::Owned(normalized))
    }
}

fn bounded_json<T: Serialize>(value: &T) -> Result<Vec<u8>, RunnerClientError> {
    struct BoundedBody {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedBody {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("bounded runner request exceeded"));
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
        limit: MAX_REQUEST_BYTES,
    };
    serde_json::to_writer(&mut body, value).map_err(|_| RunnerClientError::InvalidRequest)?;
    Ok(body.bytes)
}

fn valid_headers(headers: &HeaderMap) -> bool {
    headers.len() <= MAX_HEADERS
        && headers
            .iter()
            .map(|(name, value)| name.as_str().len() + value.as_bytes().len() + 4)
            .sum::<usize>()
            <= MAX_HEADER_BYTES
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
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
struct RunnerErrorEnvelope {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

fn parse_rejected_response(
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
) -> RunnerClientError {
    if is_json_content_type(headers)
        && let Ok(parsed) = serde_json::from_slice::<RunnerErrorEnvelope>(body)
    {
        return RunnerClientError::Rejected {
            status: status.as_u16(),
            code: parsed.code,
            message: parsed.message,
        };
    }
    RunnerClientError::Rejected {
        status: status.as_u16(),
        code: None,
        message: None,
    }
}

mod sse;

pub use sse::{RunnerActionKind, RunnerLiveEvent, RunnerRunStarted, RunnerStreamEvent};

#[cfg(test)]
mod tests;
