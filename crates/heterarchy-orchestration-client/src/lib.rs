//! Official bounded HTTP client for the full Orchestration control-plane,
//! Organization, Forge-read, Mission, Team, Leadership, Session, and Import surfaces.
//!
//! Extracted out of `heterarchy-orchestration-backend` into a dedicated workspace
//! crate so server-only builds stay lean and decoupled from the 24k-LOC typed client.

use std::{net::SocketAddr, time::Duration};

use heterarchy_orchestration_backend::client::{
    ClientError as CliClientError, OrchestrationHttpClient as CliHttpClient,
    ReadbackTarget as CliReadbackTarget,
    transport::{
        self, ExchangeLimits, LoopbackJsonTransport, ServiceErrorDisposition, TransportFailure,
        bounded_json_with_limit, classify_service_error, valid_session,
    },
};
use hyper::header::HeaderValue;
use hyper::{Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use uuid::Uuid;

pub use heterarchy_orchestration_backend::app_support;
pub use heterarchy_orchestration_backend::client::transport::{
    CLIENT_CONCURRENCY, MAX_HEADER_BYTES, MAX_HEADERS, MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES,
    MAX_REVIEW_RESPONSE_BYTES, ServiceCode,
};
pub use heterarchy_orchestration_backend::wire;

use crate::wire::profiles::{
    ProfileLifecycleRequest, ProfileMutationResponse, ProfileUpdateRequest,
    WorkspaceProfilesQueryRequest, WorkspaceProfilesQueryResponse,
};
use crate::wire::{
    AgentProfileCreateRequest, AgentProfileCreateResponse, AgentProfileResponse,
    AgentSessionCloseRequest, AgentSessionOpenReadbackResponse, AgentSessionOpenRequest,
    AgentSessionOpenResponse, AgentSessionResponse,
};

mod agent_request_admission;
mod agent_requests;
mod approval;
mod coordination;
mod departure;
mod forge_reads;
mod handoff;
mod leadership;
mod leadership_ballots;
mod leadership_lifecycle;
mod leadership_recalls;
mod leadership_reviews;
mod leadership_statements;
mod member_list;
mod membership;
mod mission_evaluation;
mod mission_evidence;
mod mission_t2_checkpoint;
mod node_assignment_admission;
mod node_chat;
mod node_team;
mod operations_import;
mod participation;
mod profile_sessions;
mod provisioning_operations;
mod reviewer_participation;
mod reviewer_qualification_rule;
mod team_commands;
mod team_expansion;
mod team_expansion_v3;
mod team_permanent_transfer;
mod teams;
mod temporary_dispatch;
mod temporary_dispatch_lifecycle;
#[cfg(test)]
mod tests;
mod work_credit;
mod workspace_chat;

/// Exact durable identity to resolve after an uncertain mutation response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadbackTarget {
    /// Observe the actor-bound durable receipt for an exact Mission intent.
    MissionEvaluationMutation(
        Box<crate::wire::mission_evaluation::MissionEvaluationMutationRequest>,
    ),
    /// Preserve the exact source-evidence workflow intent for actor-bound readback.
    MissionEvidenceMutation(Box<crate::wire::mission_evidence::MissionEvidenceMutationRequest>),
    /// Preserve the exact temporary-dispatch admission intent for readback.
    TemporaryDispatch(Box<crate::wire::temporary_dispatch::TemporaryDispatchReadbackIntent>),
    /// Preserve the original consent, withdrawal, or reservation request.
    TemporaryDispatchLifecycleMutation(
        Box<crate::wire::temporary_dispatch_lifecycle::TemporaryDispatchLifecycleMutationRequest>,
    ),
    /// Preserve the exact Team cap, expansion approval, and target slot intent.
    TeamExpansionMutation(Box<crate::wire::team_expansion::TeamExpansionMutationRequest>),
    /// Preserve the exact V3 approval plan and source Home evidence for readback.
    TeamExpansionDecisionV3(Box<crate::wire::team_expansion_v3::TeamExpansionDecisionV3Request>),
    /// Preserve the exact Orchestrator-authored permanent-transfer proposal.
    TeamPermanentTransferIntent(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferIntentRequest>,
    ),
    /// Preserve the exact proposal, predecessor and expected generation for renewal recovery.
    TeamPermanentTransferRenewal(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferRenewalRequest>,
    ),
    /// Preserve the exact intent, consent IDs and generation for readback.
    TeamPermanentTransferPreparation(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferPreparationRequest>,
    ),
    /// Preserve the exact first Source dispatch intent for query-only recovery.
    TeamPermanentTransferSourceDispatch(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferSourceDispatchRequest>,
    ),
    /// Preserve the exact current-reader Source readback selector after an
    /// uncertain receipt reconciliation; recovery never re-dispatches Source.
    TeamPermanentTransferSourceReadback(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferSourceReadbackRequest>,
    ),
    /// Preserve one exact source Leader consent or target Agent acceptance.
    TeamPermanentTransferConsent(
        Box<crate::wire::team_permanent_transfer::TeamPermanentTransferConsentRequest>,
    ),
    /// Preserve the original operator rule mutation for authorized readback.
    ReviewerQualificationRuleMutation(
        Box<crate::wire::reviewer_qualification_rule::ReviewerQualificationRuleMutationRequest>,
    ),
    ReviewerParticipationMutation(
        Box<crate::wire::reviewer_participation::ReviewerParticipationMutationRequest>,
    ),
    /// Complete immutable pre-offer intent for pure admission recovery.
    NodeAssignmentAdmission(
        Box<crate::wire::node_assignment_admission::NodeAssignmentAdmissionRequest>,
    ),
    /// Observe the exact Node-Team scope after an uncertain CAS. This query
    /// cannot prove mutation attribution and does not authorize a retry.
    NodeTeam(Box<crate::wire::node_team::NodeTeamQueryRequest>),
    /// Complete caller-controlled handoff intent; current state cannot replace its fences.
    MemberHandoff(Box<crate::wire::handoff::HandoffRequest>),
    /// Read the exact logical departure; an absent local receipt is not source retry authority.
    MemberDeparture {
        workspace_id: Uuid,
        activity_id: Uuid,
        agent_id: Uuid,
        session_id: Uuid,
        request_id: Uuid,
        expected_agent_revision: i64,
    },
    /// Read the exact logical-member registration after an uncertain source or commit.
    MemberRegistration {
        workspace_id: Uuid,
        activity_id: Uuid,
        session_id: Uuid,
        request_id: Uuid,
    },
    /// Read the exact terminal binding rejection after an uncertain settle.
    MemberBindingRejection {
        workspace_id: Uuid,
        activity_id: Uuid,
        session_id: Uuid,
        request_id: Uuid,
    },
    /// Observe the exact leadership scope after an uncertain advance.
    LeadershipScope {
        workspace_id: Uuid,
        activity_id: Option<Uuid>,
        team_id: Option<Uuid>,
    },
    /// Read the durable confirm intent after an uncertain fence/commit/recovery.
    LeadershipConfirmation {
        workspace_id: Uuid,
        activity_id: Option<Uuid>,
        team_id: Option<Uuid>,
        request_id: Uuid,
    },
    /// Read the full frozen Team mutation by its exact request identity.
    TeamMutation {
        workspace_id: Uuid,
        team_id: Uuid,
        request_id: Uuid,
    },
    /// Preserve the exact capped v2 Team create intent for owner-scoped readback.
    TeamCreateV2Mutation(Box<crate::wire::team_commands::TeamCreateV2Request>),
    /// Preserve the exact slot-backed v2 Team join intent for owner-scoped readback.
    TeamJoinV2Mutation(Box<crate::wire::team_commands::TeamJoinV2Request>),
    /// Observe presence after an uncertain CAS; the revision is not attribution proof.
    Presence {
        workspace_id: Uuid,
        activity_id: Uuid,
        agent_id: Uuid,
        session_id: Uuid,
        expected_revision: i64,
    },
    /// Observe the exact recipient/event receipt after an uncertain ACK.
    InboxReceipt {
        workspace_id: Uuid,
        activity_id: Uuid,
        agent_id: Uuid,
        session_id: Uuid,
        event_id: Uuid,
        expected_revision: i64,
    },
    /// Read the exact persisted review intent; current phase/revision are observations.
    LeadershipReview {
        workspace_id: Uuid,
        request_id: Uuid,
    },
    /// Read the immutable statement journal after an uncertain append reply.
    LeadershipStatement {
        workspace_id: Uuid,
        message_id: Uuid,
    },
    /// Read the exact frozen subject ballot; a mutation is never retried automatically.
    LeadershipBallot {
        workspace_id: Uuid,
        activity_id: Uuid,
        session_id: Uuid,
        election_id: Uuid,
    },
    /// Read the Profile receipt by the original creation/mutation nonce.
    ProfileRequest(Uuid),
    /// Re-present the exact Session open nonce to recover its server-issued ID.
    SessionRequest(Uuid),
    /// Read the named Session and its terminal revision.
    Session(Uuid),
    /// Resolve the immutable Profile/Session correspondence, including when
    /// the requested nonce aliases an existing link's original receipt.
    ProfileSession {
        request_id: Uuid,
        profile_id: Uuid,
        session_id: Uuid,
    },
    /// Read current policy and compare the intended result revision/configuration.
    /// A policy CAS has no replay nonce; revision alone cannot attribute a commit.
    WorkspacePolicy {
        workspace_id: Uuid,
        expected_revision: u64,
    },
    /// Read the exact approval request after an uncertain submission or
    /// decision exchange.
    ApprovalRequest {
        workspace_id: Uuid,
        request_id: Uuid,
    },
    /// Read the exact import progress after an uncertain operator mutation.
    OperationsImport(Box<OperationsImportReadback>),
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

impl From<CliReadbackTarget> for ReadbackTarget {
    fn from(value: CliReadbackTarget) -> Self {
        macro_rules! forward_cli_readback {
            ($val:expr, { $($variant:ident { $($field:ident),+ }),+ $(,)? }) => {
                match $val {
                    CliReadbackTarget::ProfileRequest(id) => Self::ProfileRequest(id),
                    $(
                        CliReadbackTarget::$variant { $($field),+ } => Self::$variant { $($field),+ },
                    )+
                }
            };
        }
        forward_cli_readback!(value, {
            WorkspaceScopeMutation { workspace_id, request_id, expected_revision },
            ReviewerAssignment { workspace_id, request_id, correlation },
            ReviewerVerdict { workspace_id, request_id, correlation, expected_revision },
            ExecutionSnapshot { workspace_id, snapshot_id, correlation },
            DagRunCreate { workspace_id, request_id },
            DagRunMemberMutation { workspace_id, dag_run_id, member_id },
            DagRunEvent { workspace_id, dag_run_id, event_id },
            DagRunVerificationPanel { workspace_id, dag_run_id, request_id },
            DagRunVerdict { workspace_id, dag_run_id, request_id },
            DagRunMutation { workspace_id, dag_run_id, request_id },
        })
    }
}

/// Original operator import mutation intent retained for durable readback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperationsImportReadback {
    Prepare(Box<crate::wire::operations_import::ImportPrepareRequest>),
    ImportNextPage {
        migration_id: Uuid,
        request: Box<crate::wire::operations_import::ImportStepRequest>,
    },
    VerifyNextPage {
        migration_id: Uuid,
        request: Box<crate::wire::operations_import::ImportStepRequest>,
    },
    Abort {
        migration_id: Uuid,
        request: Box<crate::wire::operations_import::ImportStepRequest>,
    },
    SealHandoff {
        migration_id: Uuid,
        request: Box<crate::wire::operations_import::ImportHandoffSealRequest>,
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

impl From<CliClientError> for ClientError {
    fn from(error: CliClientError) -> Self {
        match error {
            CliClientError::Configuration => Self::Configuration,
            CliClientError::InvalidRequest => Self::InvalidRequest,
            CliClientError::Capacity => Self::Capacity,
            CliClientError::Unavailable => Self::Unavailable,
            CliClientError::Protocol => Self::Protocol,
            CliClientError::UnknownOutcome { readback } => Self::UnknownOutcome {
                readback: readback.into(),
            },
            CliClientError::ReadbackRequired { readback } => Self::ReadbackRequired {
                readback: readback.into(),
            },
            CliClientError::Rejected { status, code } => Self::Rejected { status, code },
        }
    }
}

/// A loopback authority with four simultaneous bounded one-shot exchanges.
/// Credentials are supplied per call, never selected from a host service token.
#[derive(Debug, Clone)]
pub struct OrchestrationHttpClient {
    transport: LoopbackJsonTransport,
    cli: CliHttpClient,
}

impl OrchestrationHttpClient {
    /// Select one trusted loopback endpoint and a deadline capped at five seconds.
    ///
    /// # Errors
    /// Rejects a remote/zero-port endpoint or a zero deadline.
    pub fn new(authority: SocketAddr, timeout: Duration) -> Result<Self, ClientError> {
        let transport =
            LoopbackJsonTransport::new(authority, timeout).map_err(map_transport_failure)?;
        let cli = CliHttpClient::from_transport(transport.clone());
        Ok(Self { transport, cli })
    }

    /// Access the underlying CLI client sharing the exact same bounded concurrency semaphore.
    #[must_use]
    pub const fn cli(&self) -> &CliHttpClient {
        &self.cli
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
        self.cli
            .create_profile(authorization, request)
            .await
            .map_err(Into::into)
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
        self.cli
            .profile(authorization, profile_id)
            .await
            .map_err(Into::into)
    }

    /// Read the bounded source-fenced Profile projection for one Workspace.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or protocol failures.
    pub async fn workspace_profiles(
        &self,
        authorization: &HeaderValue,
        request: &WorkspaceProfilesQueryRequest,
    ) -> Result<WorkspaceProfilesQueryResponse, ClientError> {
        self.cli
            .workspace_profiles(authorization, request)
            .await
            .map_err(Into::into)
    }

    /// Read a bounded newest-first Profile page.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or protocol failures.
    pub async fn profile_list(
        &self,
        authorization: &HeaderValue,
        limit: u32,
    ) -> Result<Vec<AgentProfileResponse>, ClientError> {
        self.cli
            .profile_list(authorization, limit)
            .await
            .map_err(Into::into)
    }

    /// Update mutable Profile metadata under exact revision CAS and replay nonce.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or readback failures.
    pub async fn update_profile(
        &self,
        authorization: &HeaderValue,
        profile_id: Uuid,
        request: &ProfileUpdateRequest,
    ) -> Result<ProfileMutationResponse, ClientError> {
        self.cli
            .update_profile(authorization, profile_id, request)
            .await
            .map_err(Into::into)
    }

    /// Disable a Profile under exact revision CAS and replay nonce.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or readback failures.
    pub async fn disable_profile(
        &self,
        authorization: &HeaderValue,
        profile_id: Uuid,
        request: &ProfileLifecycleRequest,
    ) -> Result<ProfileMutationResponse, ClientError> {
        self.cli
            .disable_profile(authorization, profile_id, request)
            .await
            .map_err(Into::into)
    }

    /// Retire a Profile under exact revision CAS and replay nonce.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or readback failures.
    pub async fn retire_profile(
        &self,
        authorization: &HeaderValue,
        profile_id: Uuid,
        request: &ProfileLifecycleRequest,
    ) -> Result<ProfileMutationResponse, ClientError> {
        self.cli
            .retire_profile(authorization, profile_id, request)
            .await
            .map_err(Into::into)
    }

    /// Read a durable Profile mutation receipt by its original nonce.
    ///
    /// # Errors
    /// Propagates CLI client validation, transport, rejection, or protocol failures.
    pub async fn profile_mutation_receipt(
        &self,
        authorization: &HeaderValue,
        request_id: Uuid,
    ) -> Result<ProfileMutationResponse, ClientError> {
        self.cli
            .profile_mutation_receipt(authorization, request_id)
            .await
            .map_err(Into::into)
    }

    /// Open/replay one caller-bound logical Session.
    ///
    /// # Errors
    /// Returns bounded admission, typed rejection or the exact nonce for readback.
    pub async fn open_session(
        &self,
        authorization: &HeaderValue,
        request: &AgentSessionOpenRequest,
    ) -> Result<AgentSessionOpenResponse, ClientError> {
        let nonce = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::SessionRequest(nonce);
        let response: AgentSessionOpenResponse = self
            .call(
                authorization,
                Method::POST,
                "/internal/v1/sessions".to_owned(),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.session.request_id != nonce || !valid_session(&response.session) {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Read an exact caller-owned Session, including terminal state.
    ///
    /// # Errors
    /// Returns typed rejection, bounded transport or response identity failure.
    pub async fn session(
        &self,
        authorization: &HeaderValue,
        session_id: Uuid,
    ) -> Result<AgentSessionResponse, ClientError> {
        require_identity(session_id)?;
        let response: AgentSessionResponse = self
            .call::<_, ()>(
                authorization,
                Method::GET,
                format!("/internal/v1/sessions/{session_id}"),
                None,
                None,
            )
            .await?;
        if response.session_id != session_id || !valid_session(&response) {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Read the exact caller-owned Session-open nonce without replaying creation.
    ///
    /// # Errors
    /// Returns invalid identity, bounded transport, typed rejection, or response
    /// correlation/protocol failures.
    pub async fn session_open_readback(
        &self,
        authorization: &HeaderValue,
        request_id: Uuid,
    ) -> Result<Option<AgentSessionResponse>, ClientError> {
        require_identity(request_id)?;
        let response: AgentSessionOpenReadbackResponse = self
            .call::<_, ()>(
                authorization,
                Method::GET,
                format!("/internal/v1/session-open-requests/{request_id}"),
                None,
                None,
            )
            .await?;
        if response.request_id != request_id
            || response
                .session
                .as_ref()
                .is_some_and(|session| session.request_id != request_id || !valid_session(session))
        {
            return Err(ClientError::Protocol);
        }
        Ok(response.session)
    }

    /// Close one Session at its exact revision. A lost reply requires readback.
    ///
    /// # Errors
    /// Returns typed rejection or an uncertain outcome carrying the Session ID.
    pub async fn close_session(
        &self,
        authorization: &HeaderValue,
        session_id: Uuid,
        request: &AgentSessionCloseRequest,
    ) -> Result<AgentSessionResponse, ClientError> {
        require_identity(session_id)?;
        if request.expected_revision <= 0 {
            return Err(ClientError::InvalidRequest);
        }
        let closed_revision = request
            .expected_revision
            .checked_add(1)
            .ok_or(ClientError::InvalidRequest)?;
        let readback = ReadbackTarget::Session(session_id);
        let response: AgentSessionResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/internal/v1/sessions/{session_id}/close"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.session_id != session_id
            || !valid_session(&response)
            || response.state != "closed"
            || response.revision != closed_revision
        {
            return Err(ClientError::UnknownOutcome { readback });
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
        let response_limit = if mission_evidence::is_mission_evidence_path(&path) {
            mission_evidence::MAX_MISSION_EVIDENCE_RESPONSE_BYTES
        } else {
            MAX_RESPONSE_BYTES
        };
        self.call_with_response_limit(authorization, method, path, body, readback, response_limit)
            .await
    }

    pub(crate) async fn call_with_custom_timeout<T: DeserializeOwned, B: Serialize>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        readback: Option<ReadbackTarget>,
        limits: ExchangeLimits,
    ) -> Result<T, ClientError> {
        let request_limit = if mission_evidence::is_mission_evidence_path(&path) {
            mission_evidence::MAX_MISSION_EVIDENCE_REQUEST_BYTES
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

    async fn call_with_response_limit<T: DeserializeOwned, B: Serialize>(
        &self,
        authorization: &HeaderValue,
        method: Method,
        path: String,
        body: Option<&B>,
        readback: Option<ReadbackTarget>,
        max_response_bytes: usize,
    ) -> Result<T, ClientError> {
        self.call_with_custom_timeout(
            authorization,
            method,
            path,
            body,
            readback,
            ExchangeLimits {
                max_response_bytes,
                timeout: self.transport.timeout(),
            },
        )
        .await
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
                | ReadbackTarget::SessionRequest(_)
                | ReadbackTarget::ProfileSession { .. }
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
