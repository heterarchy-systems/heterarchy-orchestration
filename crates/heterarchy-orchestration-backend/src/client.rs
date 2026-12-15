//! Lean bounded CLI HTTP client for the `profile`, `dag_run`, and `autonomy`
//! subcommands bundled into `heterarchy-orchestration-backend`.
//!
//! Full control-plane/Organization/Forge-read typed client methods live in the
//! dedicated `heterarchy-orchestration-client` workspace crate so server-only
//! compilation stays decoupled from the 24k-LOC test and control-plane client surface.

use std::{net::SocketAddr, time::Duration};

use hyper::header::HeaderValue;
use hyper::{Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use uuid::Uuid;

use crate::wire::{AgentProfileCreateRequest, AgentProfileCreateResponse, AgentProfileResponse};

mod autonomy_loop;
mod dag_run;
mod profiles;
pub mod transport;

pub use transport::{
    ExchangeLimits, LoopbackJsonTransport, MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES,
    MAX_REVIEW_RESPONSE_BYTES, ServiceCode,
};
use transport::{ServiceErrorDisposition, TransportFailure, classify_service_error, valid_profile};

/// Exact durable identity to resolve after an uncertain CLI mutation response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadbackTarget {
    /// Read the Profile receipt by the original creation/mutation nonce.
    ProfileRequest(Uuid),
    /// Observe the Workspace scope registry after an uncertain scope mutation.
    WorkspaceScopeMutation {
        workspace_id: Uuid,
        request_id: Uuid,
        expected_revision: u64,
    },
    /// Observe the reviewer assignment gate after an uncertain assignment request.
    ReviewerAssignment {
        workspace_id: Uuid,
        request_id: Uuid,
        correlation: Box<crate::wire::autonomy_loop::WorkCorrelationWire>,
    },
    /// Observe the reviewer assignment gate after an uncertain verdict submission.
    ReviewerVerdict {
        workspace_id: Uuid,
        request_id: Uuid,
        correlation: Box<crate::wire::autonomy_loop::WorkCorrelationWire>,
        expected_revision: u64,
    },
    /// Read the exact Launch Ledger attempt after an uncertain snapshot preparation.
    ExecutionSnapshot {
        workspace_id: Uuid,
        snapshot_id: Uuid,
        correlation: Box<crate::wire::autonomy_loop::WorkCorrelationWire>,
    },
    /// Inspect Workspace DAG runs after an uncertain run creation request.
    DagRunCreate {
        workspace_id: Uuid,
        request_id: Uuid,
    },
    /// Inspect the DAG-run snapshot after an uncertain member/turn/model mutation.
    DagRunMemberMutation {
        workspace_id: Uuid,
        dag_run_id: Uuid,
        member_id: Uuid,
    },
    /// Read the DAG-run event stream incrementally after an uncertain event post.
    DagRunEvent {
        workspace_id: Uuid,
        dag_run_id: Uuid,
        event_id: Uuid,
    },
    /// Inspect the DAG-run snapshot after an uncertain verification panel creation.
    DagRunVerificationPanel {
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request_id: Uuid,
    },
    /// Inspect the DAG-run snapshot after an uncertain verdict submission.
    DagRunVerdict {
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request_id: Uuid,
    },
    /// Inspect the DAG-run snapshot after an uncertain run-level state mutation.
    DagRunMutation {
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request_id: Option<Uuid>,
    },
}

/// Client failures retain recovery identity without retaining credentials or
/// untrusted response text. No variant triggers an automatic retry.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClientError {
    #[error("invalid Orchestration client configuration")]
    Configuration,
    #[error("invalid Orchestration client request")]
    InvalidRequest,
    #[error("Orchestration client admission is full")]
    Capacity,
    #[error("Orchestration query transport failed")]
    Unavailable,
    #[error("Orchestration response violates its bounded protocol")]
    Protocol,
    #[error("Orchestration mutation outcome is unknown; resolve its durable identity")]
    UnknownOutcome { readback: ReadbackTarget },
    #[error("Orchestration mutation requires canonical readback")]
    ReadbackRequired { readback: ReadbackTarget },
    #[error("Orchestration rejected the request")]
    Rejected { status: u16, code: ServiceCode },
}

/// Bounded loopback CLI HTTP client (`profile`, `dag_run`, `autonomy`).
#[derive(Debug, Clone)]
pub struct OrchestrationHttpClient {
    transport: LoopbackJsonTransport,
}

impl OrchestrationHttpClient {
    /// Select one trusted loopback endpoint and a deadline capped at five seconds.
    ///
    /// # Errors
    /// Rejects a remote/zero-port endpoint or a zero deadline.
    pub fn new(authority: SocketAddr, timeout: Duration) -> Result<Self, ClientError> {
        let transport =
            LoopbackJsonTransport::new(authority, timeout).map_err(map_transport_failure)?;
        Ok(Self { transport })
    }

    /// Construct a CLI client sharing an existing bounded [`LoopbackJsonTransport`].
    #[must_use]
    pub const fn from_transport(transport: LoopbackJsonTransport) -> Self {
        Self { transport }
    }

    /// Create/replay one Profile using the caller's existing credential.
    ///
    /// # Errors
    /// Returns bounded admission, typed rejection or a durable readback identity.
    pub async fn create_profile(
        &self,
        authorization: &HeaderValue,
        request: &AgentProfileCreateRequest,
    ) -> Result<AgentProfileCreateResponse, ClientError> {
        let nonce = canonical_identity(&request.request_id)?;
        heterarchy_orchestration_sessions::validate_persona_skill_id(
            request.persona_skill_id.as_deref(),
        )
        .map_err(|_| ClientError::InvalidRequest)?;
        if let Some(pref) = &request.execution_preference {
            pref.to_execution_preference()
                .map_err(|_| ClientError::InvalidRequest)?;
        }
        let readback = ReadbackTarget::ProfileRequest(nonce);
        let response: AgentProfileCreateResponse = self
            .call(
                authorization,
                Method::POST,
                "/internal/v1/agent-profiles".to_owned(),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.profile.request_id != nonce
            || (response.created && response.profile.provider_family != "unbound")
            || !valid_profile(&response.profile)
        {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Read an exact Profile ID.
    ///
    /// # Errors
    /// Returns typed rejection, bounded transport or response identity failure.
    pub async fn profile(
        &self,
        authorization: &HeaderValue,
        profile_id: Uuid,
    ) -> Result<AgentProfileResponse, ClientError> {
        require_identity(profile_id)?;
        let response: AgentProfileResponse = self
            .call::<_, ()>(
                authorization,
                Method::GET,
                format!("/internal/v1/agent-profiles/{profile_id}"),
                None,
                None,
            )
            .await?;
        if response.profile_id != profile_id || !valid_profile(&response) {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    async fn call<T: DeserializeOwned, B: Serialize>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        readback: Option<ReadbackTarget>,
    ) -> Result<T, ClientError> {
        let response_limit = if dag_run::is_dag_run_path(&path) {
            dag_run::MAX_DAG_RUN_RESPONSE_BYTES
        } else {
            MAX_RESPONSE_BYTES
        };
        self.call_with_custom_timeout(
            authorization,
            method,
            path,
            body,
            readback,
            ExchangeLimits {
                max_response_bytes: response_limit,
                timeout: self.transport.timeout(),
            },
        )
        .await
    }

    pub(super) async fn call_with_custom_timeout<T: DeserializeOwned, B: Serialize>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        readback: Option<ReadbackTarget>,
        limits: ExchangeLimits,
    ) -> Result<T, ClientError> {
        let request_limit = if dag_run::is_dag_run_path(&path) {
            crate::wire::dag_run::MAX_DAG_RUN_HTTP_BODY_BYTES
        } else {
            MAX_REQUEST_BYTES
        };
        let (status, response_body) = self
            .transport
            .perform_bounded_exchange_with_timeout(
                authorization,
                method,
                path,
                body,
                request_limit,
                limits,
            )
            .await
            .map_err(|failure| map_exchange_failure(failure, readback.as_ref()))?;
        if !status.is_success() {
            return Err(service_error(status, &response_body, readback));
        }
        let expected_status = status == StatusCode::OK
            || (status == StatusCode::CREATED && accepts_created_status(readback.as_ref()));
        if !expected_status {
            return Err(readback.map_or(ClientError::Protocol, |readback| {
                ClientError::UnknownOutcome { readback }
            }));
        }
        serde_json::from_slice(&response_body).map_err(|_| {
            readback.map_or(ClientError::Protocol, |readback| {
                ClientError::UnknownOutcome { readback }
            })
        })
    }

    pub(super) async fn call_with_conflict_outcome<T, B, F>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        readback: Option<ReadbackTarget>,
        is_domain_conflict: F,
    ) -> Result<(StatusCode, T), ClientError>
    where
        T: DeserializeOwned,
        B: Serialize,
        F: FnOnce(&T) -> bool,
    {
        let request_limit = if dag_run::is_dag_run_path(&path) {
            crate::wire::dag_run::MAX_DAG_RUN_HTTP_BODY_BYTES
        } else {
            MAX_REQUEST_BYTES
        };
        let (status, response_body) = self
            .transport
            .perform_bounded_exchange_with_timeout(
                authorization,
                method,
                path,
                body,
                request_limit,
                ExchangeLimits {
                    max_response_bytes: MAX_RESPONSE_BYTES,
                    timeout: self.transport.timeout(),
                },
            )
            .await
            .map_err(|failure| map_exchange_failure(failure, readback.as_ref()))?;
        if status == StatusCode::OK {
            let parsed = serde_json::from_slice::<T>(&response_body).map_err(|_| {
                readback.map_or(ClientError::Protocol, |readback| {
                    ClientError::UnknownOutcome { readback }
                })
            })?;
            return Ok((status, parsed));
        }
        if status == StatusCode::CONFLICT
            && let Ok(parsed) = serde_json::from_slice::<T>(&response_body)
            && is_domain_conflict(&parsed)
        {
            return Ok((status, parsed));
        }
        Err(service_error(status, &response_body, readback))
    }
}

fn canonical_identity(value: &str) -> Result<Uuid, ClientError> {
    transport::canonical_identity(value).map_err(map_transport_failure)
}

fn require_identity(value: Uuid) -> Result<(), ClientError> {
    transport::require_identity(value).map_err(map_transport_failure)
}

const fn map_transport_failure(failure: TransportFailure) -> ClientError {
    match failure {
        TransportFailure::Configuration => ClientError::Configuration,
        TransportFailure::InvalidRequest => ClientError::InvalidRequest,
        TransportFailure::Capacity => ClientError::Capacity,
        TransportFailure::Unavailable | TransportFailure::TimedOut => ClientError::Unavailable,
        TransportFailure::Protocol => ClientError::Protocol,
    }
}

fn map_exchange_failure(
    failure: TransportFailure,
    readback: Option<&ReadbackTarget>,
) -> ClientError {
    match failure {
        TransportFailure::Configuration
        | TransportFailure::InvalidRequest
        | TransportFailure::Capacity => map_transport_failure(failure),
        TransportFailure::Unavailable | TransportFailure::Protocol | TransportFailure::TimedOut => {
            readback.cloned().map_or_else(
                || map_transport_failure(failure),
                |readback| ClientError::UnknownOutcome { readback },
            )
        }
    }
}

const fn accepts_created_status(readback: Option<&ReadbackTarget>) -> bool {
    matches!(
        readback,
        Some(
            ReadbackTarget::ProfileRequest(_)
                | ReadbackTarget::DagRunCreate { .. }
                | ReadbackTarget::DagRunMemberMutation { .. }
                | ReadbackTarget::DagRunEvent { .. }
                | ReadbackTarget::DagRunVerificationPanel { .. }
                | ReadbackTarget::DagRunVerdict { .. }
        )
    )
}

fn service_error(status: StatusCode, body: &[u8], readback: Option<ReadbackTarget>) -> ClientError {
    match classify_service_error(status, body, readback.is_some()) {
        ServiceErrorDisposition::Capacity => ClientError::Capacity,
        ServiceErrorDisposition::ReadbackRequired => match readback {
            Some(readback) => ClientError::ReadbackRequired { readback },
            None => ClientError::Protocol,
        },
        ServiceErrorDisposition::UnknownOutcome => match readback {
            Some(readback) => ClientError::UnknownOutcome { readback },
            None => ClientError::Protocol,
        },
        ServiceErrorDisposition::Rejected { status, code } => {
            ClientError::Rejected { status, code }
        }
    }
}
