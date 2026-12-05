//! App-global, non-authoritative catalog for reusable Agent Profile identity.
//!
//! This catalog deliberately does **not** own Workspace participation, Team
//! membership, leadership, vote identity, `WorkCredit`, assignments, Forge Agent
//! bindings, Writer Leases, or provider credentials. It is introduced ahead of
//! the later identity-mapping cutover so existing session/member/effect keys stay
//! authoritative until explicit migration proof exists.

use std::collections::BTreeMap;
use std::fmt;

use forge_domain::TimestampMillis;
use postgres::GenericClient;
use thiserror::Error;
use uuid::Uuid;

use crate::pg_worker::{PgWorker, PgWorkerError};

mod configuration;
mod deletion;
mod execution_preference;
mod home_acceptance;
mod resolver;
mod sql;
pub use configuration::{
    ProfileConfiguration, ProfileMutation, ProfileMutationCommand, ProfileMutationKind,
    ProfileMutationReceipt,
};
pub use deletion::{
    AgentProfileDeletionCommand, AgentProfileDeletionIntent, AgentProfileDeletionIntentPage,
    AgentProfileDeletionManifest, AgentProfileDeletionRuntimeEntry,
    AgentProfileDeletionRuntimeEntryPage, AgentProfileDeletionRuntimeTarget,
};
pub use execution_preference::{
    CliEngine, ExecutionPreference, RolePromptDigest, is_retired_model_id,
};
pub use home_acceptance::{
    HomeAcceptanceProfileAcquireOutcome, HomeAcceptanceProfileError, HomeAcceptanceProfileIntent,
    HomeAcceptanceProfileOperationsAdmission, HomeAcceptanceProfileOperationsResolution,
    HomeAcceptanceProfilePendingPage, HomeAcceptanceProfilePinRecord,
    HomeAcceptanceProfilePinReference, HomeAcceptanceProfileState,
};
pub use resolver::{
    AgentProfileResolutionClaim, AgentProfileResolutionClaimCommand,
    AgentProfileResolutionClaimKind, AgentProfileResolutionClaimTarget,
    AgentProfileResolverAvailability, AgentProfileResolverCandidate,
    AgentProfileResolverCandidates, MAX_AGENT_PROFILE_RESOLVER_CANDIDATES,
};
use sql::{
    ADVISORY_LOCK_SQL, AGENT_PROFILE_CAPABILITIES_TABLE_SQL,
    AGENT_PROFILE_LOGICAL_SESSIONS_TABLE_SQL, AGENT_PROFILE_MUTATION_CAPABILITIES_TABLE_SQL,
    AGENT_PROFILE_MUTATION_RECEIPTS_TABLE_SQL, AGENT_PROFILE_RUNTIME_SESSIONS_TABLE_SQL,
    AGENT_PROFILES_TABLE_SQL, COUNT_FORBIDDEN_PROFILE_COLUMNS_SQL, COUNT_LIVE_RUNTIME_SESSIONS_SQL,
    DELETE_PROFILE_CAPABILITIES_SQL, INSERT_LOGICAL_SESSION_LINK_SQL,
    INSERT_PROFILE_CAPABILITY_SQL, INSERT_PROFILE_MUTATION_CAPABILITY_SQL,
    INSERT_PROFILE_MUTATION_RECEIPT_SQL, INSERT_PROFILE_SQL, SCHEMA_MIGRATIONS_TABLE_SQL,
    SELECT_LOGICAL_SESSION_HISTORY_SQL, SELECT_LOGICAL_SESSION_LINK_BY_REQUEST_SQL,
    SELECT_LOGICAL_SESSION_LINK_BY_SESSION_SQL, SELECT_PROFILE_BY_ID_FOR_UPDATE_SQL,
    SELECT_PROFILE_BY_ID_SQL, SELECT_PROFILE_CAPABILITIES_BY_IDS_SQL,
    SELECT_PROFILE_CAPABILITIES_SQL, SELECT_PROFILE_ID_BY_REQUEST_SQL,
    SELECT_PROFILE_MUTATION_CAPABILITIES_SQL, SELECT_PROFILE_MUTATION_RECEIPT_SQL,
    SELECT_PROFILES_BY_IDS_SQL, SELECT_PROFILES_FOR_LIST_SQL, SELECT_RUNTIME_SESSION_BY_ID_SQL,
    SELECT_RUNTIME_SESSION_HISTORY_SQL, SELECT_RUNTIME_SESSION_ID_BY_REQUEST_SQL,
    SELECT_RUNTIME_SESSIONS_PAGE_SQL, SELECT_SCHEMA_VERSION_SQL, TABLE_EXISTS_SQL,
    UPDATE_PROFILE_SQL, UPSERT_SCHEMA_VERSION_SQL,
};

/// Advisory lock / application identifier for the global Agent Profile catalog.
pub const AGENT_PROFILE_APPLICATION_ID: i64 = 0x4846_4150;
/// Single canonical schema version for the non-authoritative Agent Profile catalog.
pub const AGENT_PROFILE_SCHEMA_VERSION: i64 = 1;
const SCHEMA_COMPONENT: &str = "agent_profiles";
const SCHEMA_VERSION_I32: i32 = 1;
const MAX_PROFILE_NAME_BYTES: usize = 128;
const MAX_PROVIDER_PREFERENCE_BYTES: usize = 128;
const MAX_PROVIDER_CONVERSATION_ID_BYTES: usize = 512;
const MAX_CAPABILITY_BYTES: usize = 64;
const MAX_CAPABILITIES: usize = 32;
/// Maximum logical Session links returned in one Profile history read.
pub const MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS: usize = 32;
/// Maximum provider Runtime Session rows returned in one Profile history read.
pub const MAX_AGENT_PROFILE_RUNTIME_SESSIONS: usize = 32;
const UUID_BYTES: usize = 16;

pub const MAX_PROFILES_PER_LIST: usize = 64;

/// Stable global Agent Profile identity. It is intentionally unrelated to
/// Workspace participant IDs, Forge Agent IDs, and provider conversation IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AgentProfileId(Uuid);

impl AgentProfileId {
    /// Construct a non-nil profile identity.
    ///
    /// # Errors
    /// Rejects the nil UUID.
    pub fn from_uuid(value: Uuid) -> Result<Self, AgentProfileError> {
        if value.is_nil() {
            return Err(AgentProfileError::InvalidIdentity("agent_profile_id"));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub const fn into_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for AgentProfileId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Provider family metadata recorded on a global Profile. `Unbound` means no
/// execution provider; `ChatGpt` remains historical metadata only. Neither value
/// grants provider effect authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentProfileProviderFamily {
    /// No execution provider is bound to this Profile.
    Unbound,
    /// Retained provider metadata from historical Profile records only.
    ChatGpt,
}

/// Durable Profile lifecycle. Runtime availability is intentionally not stored
/// here; BUSY/AVAILABLE/OFFLINE/ERROR are later derived projections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentProfileLifecycleState {
    Active,
    Disabled,
    Retired,
}

/// Reusable Agent Pool projection. This is scheduling metadata only and never
/// Workspace membership, vote, Writer Lease, or Forge effect authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentProfileOperationalState {
    Online,
    Busy,
    Offline,
    Error,
    Retired,
}

/// Provider Runtime Session lifecycle. Runtime Sessions are deliberately
/// separate from Orchestration logical Agent Sessions and Workspace membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentProfileRuntimeSessionState {
    Provisioning,
    Ready,
    Active,
    Suspending,
    Offline,
    Waking,
    Failed,
    Closed,
}

/// Stable provider Runtime Session identity under one durable Agent Profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AgentProfileRuntimeSessionId(Uuid);

impl AgentProfileRuntimeSessionId {
    /// Construct a non-nil Runtime Session identity.
    ///
    /// # Errors
    /// Rejects the nil UUID.
    pub fn from_uuid(value: Uuid) -> Result<Self, AgentProfileError> {
        if value.is_nil() {
            return Err(AgentProfileError::InvalidIdentity("runtime_session_id"));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub const fn into_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for AgentProfileRuntimeSessionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Exact monotonic provider Runtime Session revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AgentProfileRuntimeSessionRevision(i64);

impl AgentProfileRuntimeSessionRevision {
    /// Construct a positive revision.
    ///
    /// # Errors
    /// Rejects zero and negative revisions.
    pub fn new(value: i64) -> Result<Self, AgentProfileError> {
        if value <= 0 {
            return Err(AgentProfileError::InvalidRevision(value));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }
}

/// Durable provider Runtime Session record. Provider credentials are never
/// stored here; only bounded non-secret conversation identity is persisted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileRuntimeSession {
    id: AgentProfileRuntimeSessionId,
    request_id: Uuid,
    profile_id: AgentProfileId,
    provider_family: AgentProfileProviderFamily,
    provider_conversation_id: Option<String>,
    state: AgentProfileRuntimeSessionState,
    opened_at: TimestampMillis,
    last_seen_at: TimestampMillis,
    closed_at: Option<TimestampMillis>,
    revision: AgentProfileRuntimeSessionRevision,
}

impl AgentProfileRuntimeSession {
    #[must_use]
    pub const fn id(&self) -> AgentProfileRuntimeSessionId {
        self.id
    }

    #[must_use]
    pub const fn request_id(&self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub const fn profile_id(&self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn provider_family(&self) -> AgentProfileProviderFamily {
        self.provider_family
    }

    #[must_use]
    pub fn provider_conversation_id(&self) -> Option<&str> {
        self.provider_conversation_id.as_deref()
    }

    #[must_use]
    pub const fn state(&self) -> AgentProfileRuntimeSessionState {
        self.state
    }

    #[must_use]
    pub const fn opened_at(&self) -> TimestampMillis {
        self.opened_at
    }

    #[must_use]
    pub const fn last_seen_at(&self) -> TimestampMillis {
        self.last_seen_at
    }

    #[must_use]
    pub const fn closed_at(&self) -> Option<TimestampMillis> {
        self.closed_at
    }

    #[must_use]
    pub const fn revision(&self) -> AgentProfileRuntimeSessionRevision {
        self.revision
    }
}

/// Bounded newest-first provider Runtime Session history for one Profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileRuntimeSessionHistory {
    sessions: Vec<AgentProfileRuntimeSession>,
    truncated: bool,
}

/// One ascending, stable-identity page of all provider Runtime Sessions for a
/// Profile, including terminal rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileRuntimeSessionPage {
    sessions: Vec<AgentProfileRuntimeSession>,
    next_runtime_id: Option<AgentProfileRuntimeSessionId>,
}

/// Result of idempotently creating one provider Runtime Session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileRuntimeSessionCreateOutcome {
    session: AgentProfileRuntimeSession,
    created: bool,
}

impl AgentProfileRuntimeSessionCreateOutcome {
    #[must_use]
    pub fn session(&self) -> &AgentProfileRuntimeSession {
        &self.session
    }

    #[must_use]
    pub const fn created(&self) -> bool {
        self.created
    }
}

impl AgentProfileRuntimeSessionHistory {
    #[must_use]
    pub fn sessions(&self) -> &[AgentProfileRuntimeSession] {
        &self.sessions
    }

    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

impl AgentProfileRuntimeSessionPage {
    #[must_use]
    pub fn sessions(&self) -> &[AgentProfileRuntimeSession] {
        &self.sessions
    }

    /// Return the last row's ID when more rows exist, for use as the next
    /// `after_runtime_id` cursor.
    #[must_use]
    pub const fn next_runtime_id(&self) -> Option<AgentProfileRuntimeSessionId> {
        self.next_runtime_id
    }
}

/// Idempotent request to begin one provider Runtime Session. Creation starts
/// in `PROVISIONING`; exact provider conversation identity must be confirmed
/// before the Session can become `READY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateAgentProfileRuntimeSession {
    proposed_id: AgentProfileRuntimeSessionId,
    request_id: Uuid,
    profile_id: AgentProfileId,
    provider_family: AgentProfileProviderFamily,
    opened_at: TimestampMillis,
}

impl CreateAgentProfileRuntimeSession {
    /// Build a bounded create request.
    ///
    /// # Errors
    /// Rejects a nil request identity.
    pub fn new(
        proposed_id: AgentProfileRuntimeSessionId,
        request_id: Uuid,
        profile_id: AgentProfileId,
        provider_family: AgentProfileProviderFamily,
        opened_at: TimestampMillis,
    ) -> Result<Self, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity("runtime_request_id"));
        }
        Ok(Self {
            proposed_id,
            request_id,
            profile_id,
            provider_family,
            opened_at,
        })
    }
}

/// Audit origin for Profile creation. Origin grants no permission or role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentProfileCreationOrigin {
    UserManual,
    AgentRequest,
    Imported,
    SystemBootstrap,
}

/// Exact monotonic Profile revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AgentProfileRevision(i64);

impl AgentProfileRevision {
    /// Construct a positive revision.
    ///
    /// # Errors
    /// Rejects zero and negative revisions.
    pub fn new(value: i64) -> Result<Self, AgentProfileError> {
        if value <= 0 {
            return Err(AgentProfileError::InvalidRevision(value));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }
}

/// Validated idempotent request to create one global Profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAgentProfile {
    proposed_id: AgentProfileId,
    request_id: Uuid,
    stable_name: String,
    display_name: String,
    provider_family: AgentProfileProviderFamily,
    preferred_model: Option<String>,
    preferred_reasoning: Option<String>,
    base_capabilities: Vec<String>,
    execution_preference: Option<ExecutionPreference>,
    creation_origin: AgentProfileCreationOrigin,
    created_at: TimestampMillis,
}

impl CreateAgentProfile {
    /// Build a validated Profile request with no execution provider bound.
    /// Capability order is canonicalized and duplicate tags are rejected rather
    /// than silently merged.
    ///
    /// # Errors
    /// Rejects nil IDs, unbounded/empty text, excessive capabilities, and
    /// duplicate capability tags.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        proposed_id: AgentProfileId,
        request_id: Uuid,
        stable_name: String,
        display_name: String,
        preferred_model: Option<String>,
        preferred_reasoning: Option<String>,
        mut base_capabilities: Vec<String>,
        creation_origin: AgentProfileCreationOrigin,
        created_at: TimestampMillis,
    ) -> Result<Self, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity("request_id"));
        }
        validate_text("stable_name", &stable_name, MAX_PROFILE_NAME_BYTES)?;
        validate_text("display_name", &display_name, MAX_PROFILE_NAME_BYTES)?;
        validate_optional_text(
            "preferred_model",
            preferred_model.as_deref(),
            MAX_PROVIDER_PREFERENCE_BYTES,
        )?;
        if preferred_model.as_deref().is_some_and(is_retired_model_id) {
            return Err(AgentProfileError::InvalidIdentity("preferred_model"));
        }
        validate_optional_text(
            "preferred_reasoning",
            preferred_reasoning.as_deref(),
            MAX_PROVIDER_PREFERENCE_BYTES,
        )?;
        if base_capabilities.len() > MAX_CAPABILITIES {
            return Err(AgentProfileError::TooManyCapabilities {
                actual: base_capabilities.len(),
                maximum: MAX_CAPABILITIES,
            });
        }
        for capability in &base_capabilities {
            validate_text("capability", capability, MAX_CAPABILITY_BYTES)?;
        }
        base_capabilities.sort();
        if base_capabilities.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(AgentProfileError::DuplicateCapability);
        }
        Ok(Self {
            proposed_id,
            request_id,
            stable_name,
            display_name,
            provider_family: AgentProfileProviderFamily::Unbound,
            preferred_model,
            preferred_reasoning,
            base_capabilities,
            execution_preference: None,
            creation_origin,
            created_at,
        })
    }

    /// Attach or clear a reusable CLI execution preference on this create
    /// request.
    #[must_use]
    pub fn with_execution_preference(
        mut self,
        execution_preference: Option<ExecutionPreference>,
    ) -> Self {
        self.execution_preference = execution_preference;
        self
    }

    #[must_use]
    pub const fn execution_preference(&self) -> Option<&ExecutionPreference> {
        self.execution_preference.as_ref()
    }
}

/// Durable global Profile record. No scoped authority identifiers are present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfile {
    id: AgentProfileId,
    request_id: Uuid,
    stable_name: String,
    display_name: String,
    provider_family: AgentProfileProviderFamily,
    preferred_model: Option<String>,
    preferred_reasoning: Option<String>,
    base_capabilities: Vec<String>,
    execution_preference: Option<ExecutionPreference>,
    lifecycle_state: AgentProfileLifecycleState,
    creation_origin: AgentProfileCreationOrigin,
    created_at: TimestampMillis,
    updated_at: TimestampMillis,
    last_used_at: Option<TimestampMillis>,
    revision: AgentProfileRevision,
}

impl AgentProfile {
    #[must_use]
    pub const fn id(&self) -> AgentProfileId {
        self.id
    }

    #[must_use]
    pub const fn request_id(&self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub fn stable_name(&self) -> &str {
        &self.stable_name
    }

    #[must_use]
    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    #[must_use]
    pub const fn provider_family(&self) -> AgentProfileProviderFamily {
        self.provider_family
    }

    #[must_use]
    pub fn preferred_model(&self) -> Option<&str> {
        self.preferred_model.as_deref()
    }

    #[must_use]
    pub fn preferred_reasoning(&self) -> Option<&str> {
        self.preferred_reasoning.as_deref()
    }

    #[must_use]
    pub fn base_capabilities(&self) -> &[String] {
        &self.base_capabilities
    }

    #[must_use]
    pub const fn execution_preference(&self) -> Option<&ExecutionPreference> {
        self.execution_preference.as_ref()
    }

    #[must_use]
    pub const fn lifecycle_state(&self) -> AgentProfileLifecycleState {
        self.lifecycle_state
    }

    #[must_use]
    pub const fn creation_origin(&self) -> AgentProfileCreationOrigin {
        self.creation_origin
    }

    #[must_use]
    pub const fn created_at(&self) -> TimestampMillis {
        self.created_at
    }

    #[must_use]
    pub const fn updated_at(&self) -> TimestampMillis {
        self.updated_at
    }

    #[must_use]
    pub const fn last_used_at(&self) -> Option<TimestampMillis> {
        self.last_used_at
    }

    #[must_use]
    pub const fn revision(&self) -> AgentProfileRevision {
        self.revision
    }

    fn matches_create(&self, command: &CreateAgentProfile) -> bool {
        self.stable_name == command.stable_name
            && self.display_name == command.display_name
            && self.preferred_model == command.preferred_model
            && self.preferred_reasoning == command.preferred_reasoning
            && self.base_capabilities == command.base_capabilities
            && self.execution_preference == command.execution_preference
            && self.creation_origin == command.creation_origin
    }
}

/// Result of an idempotent Profile create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileCreateOutcome {
    profile: AgentProfile,
    created: bool,
}

/// Immutable link from one global Profile to one existing logical Agent
/// Session. It carries no Workspace participation or provider-runtime meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentProfileLogicalSessionLink {
    request_id: Uuid,
    profile_id: AgentProfileId,
    profile_revision: AgentProfileRevision,
    session_id: forge_domain::AgentSessionId,
    session_revision: forge_domain::AgentSessionRevision,
    linked_at: TimestampMillis,
}

/// Bounded logical Session history for one global Profile.
///
/// `truncated=true` is explicit evidence that additional historical links
/// exist; callers must not interpret the returned prefix as a complete
/// identity history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileLogicalSessionHistory {
    links: Vec<AgentProfileLogicalSessionLink>,
    truncated: bool,
}

impl AgentProfileLogicalSessionHistory {
    #[must_use]
    pub fn links(&self) -> &[AgentProfileLogicalSessionLink] {
        &self.links
    }

    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

impl AgentProfileLogicalSessionLink {
    #[must_use]
    pub const fn request_id(self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub const fn profile_id(self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn profile_revision(self) -> AgentProfileRevision {
        self.profile_revision
    }

    pub const fn session_id(self) -> forge_domain::AgentSessionId {
        self.session_id
    }

    pub const fn session_revision(self) -> forge_domain::AgentSessionRevision {
        self.session_revision
    }

    #[must_use]
    pub const fn linked_at(self) -> TimestampMillis {
        self.linked_at
    }
}

/// Result of idempotently linking an existing logical Session to a Profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentProfileLogicalSessionLinkOutcome {
    link: AgentProfileLogicalSessionLink,
    created: bool,
}

impl AgentProfileLogicalSessionLinkOutcome {
    #[must_use]
    pub const fn link(self) -> AgentProfileLogicalSessionLink {
        self.link
    }

    #[must_use]
    pub const fn created(self) -> bool {
        self.created
    }
}

impl AgentProfileCreateOutcome {
    #[must_use]
    pub fn profile(&self) -> &AgentProfile {
        &self.profile
    }

    #[must_use]
    pub const fn created(&self) -> bool {
        self.created
    }
}

/// PostgreSQL-backed app-global Profile catalog. This type has no method that can
/// create or mutate Workspace participation or Forge effect authority.
pub struct AgentProfileCatalog {
    worker: PgWorker,
}

impl fmt::Debug for AgentProfileCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentProfileCatalog")
            .finish_non_exhaustive()
    }
}

impl AgentProfileCatalog {
    /// Open the global Agent Profile catalog on PostgreSQL, initializing its
    /// schema if not yet created.
    ///
    /// # Errors
    /// Rejects invalid connection URLs, connectivity failures, damaged schemas,
    /// or unsupported schema versions.
    pub fn open(database_url: &str) -> Result<Self, AgentProfileError> {
        let worker = PgWorker::connect(database_url, "pg-agent-profiles")?;
        worker.exec(initialize_or_validate)?;
        Ok(Self { worker })
    }

    /// Create one Profile idempotently by request identity. A replay may
    /// propose a different random profile ID; the first committed ID remains
    /// authoritative when semantic Profile content is identical.
    ///
    /// # Errors
    /// Rejects conflicting replay content, reused profile IDs, or PostgreSQL
    /// transaction failures.
    pub fn create_profile(
        &mut self,
        command: &CreateAgentProfile,
    ) -> Result<AgentProfileCreateOutcome, AgentProfileError> {
        let command = command.clone();
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
            if let Some(receipt) =
                load_profile_mutation_receipt(&mut transaction, command.request_id)?
            {
                if receipt.kind != ProfileMutationKind::OriginalCreate
                    || !receipt.profile.matches_create(&command)
                {
                    return Err(AgentProfileError::ReplayConflict(command.request_id));
                }
                let existing = load_profile(&mut transaction, receipt.profile.id())?
                    .ok_or(AgentProfileError::ProfileMissing(receipt.profile.id()))?;
                commit_profile_transaction(transaction, Some(command.request_id), existing.id())?;
                return Ok(AgentProfileCreateOutcome {
                    profile: existing,
                    created: false,
                });
            }
            if profile_id_by_request(&mut transaction, command.request_id)?.is_some() {
                return Err(AgentProfileError::Corrupt(
                    "Agent Profile original create receipt missing",
                ));
            }
            if load_profile(&mut transaction, command.proposed_id)?.is_some() {
                return Err(AgentProfileError::ProfileIdConflict(command.proposed_id));
            }
            let profile = AgentProfile {
                id: command.proposed_id,
                request_id: command.request_id,
                stable_name: command.stable_name.clone(),
                display_name: command.display_name.clone(),
                provider_family: command.provider_family,
                preferred_model: command.preferred_model.clone(),
                preferred_reasoning: command.preferred_reasoning.clone(),
                base_capabilities: command.base_capabilities.clone(),
                execution_preference: command.execution_preference.clone(),
                lifecycle_state: AgentProfileLifecycleState::Active,
                creation_origin: command.creation_origin,
                created_at: command.created_at,
                updated_at: command.created_at,
                last_used_at: None,
                revision: AgentProfileRevision(1),
            };
            insert_profile(&mut transaction, &profile)?;
            insert_profile_mutation_receipt(
                &mut transaction,
                profile.request_id(),
                None,
                ProfileMutationKind::OriginalCreate,
                &profile,
            )?;
            let stored = load_profile_mutation_receipt(&mut transaction, profile.request_id())?
                .ok_or(AgentProfileError::Corrupt(
                    "Profile create receipt readback",
                ))?;
            if stored.kind != ProfileMutationKind::OriginalCreate || stored.profile != profile {
                return Err(AgentProfileError::Corrupt(
                    "Profile create receipt readback",
                ));
            }
            commit_profile_transaction(transaction, Some(command.request_id), profile.id())?;
            Ok(AgentProfileCreateOutcome {
                profile,
                created: true,
            })
        })
    }

    /// Administratively retire one local Profile from fresh admission. This
    /// preserves durable history and does not delete provider conversations or
    /// change Forge authority. Idempotent on an already retired Profile.
    ///
    /// # Errors
    /// Rejects unknown Profiles, stale revisions, and live provider Runtime
    /// Sessions that must be closed before retirement.
    pub fn retire_profile(
        &mut self,
        profile_id: AgentProfileId,
        expected_revision: AgentProfileRevision,
        observed_at: forge_domain::TimestampMillis,
    ) -> Result<AgentProfile, AgentProfileError> {
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
            let profile = load_profile_for_update(&mut transaction, profile_id)?
                .ok_or(AgentProfileError::ProfileMissing(profile_id))?;
            let retired = prepare_profile_retirement(
                &mut transaction,
                &profile,
                expected_revision,
                observed_at,
            )?;
            if retired.revision() != profile.revision() {
                update_profile(&mut transaction, &retired, profile.revision())?;
            }
            commit_profile_transaction(transaction, None, profile_id)?;
            Ok(retired)
        })
    }

    /// Apply one validated Profile configuration or lifecycle mutation and
    /// persist its immutable snapshot receipt in the same transaction.
    ///
    /// # Errors
    /// Rejects missing or stale Profiles, inactive metadata updates, unsafe
    /// retirement, conflicting request replay, or an unconfirmed commit.
    pub fn mutate_profile(
        &mut self,
        command: &ProfileMutationCommand,
    ) -> Result<ProfileMutationReceipt, AgentProfileError> {
        let command = command.clone();
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
            if let Some(receipt) =
                load_profile_mutation_receipt(&mut transaction, command.request_id())?
            {
                if receipt.matches_command(&command) {
                    let committed = receipt.into_public(true);
                    commit_profile_transaction(
                        transaction,
                        Some(command.request_id()),
                        command.profile_id(),
                    )?;
                    return Ok(committed);
                }
                return Err(AgentProfileError::ProfileMutationReplayConflict(
                    command.request_id(),
                ));
            }
            let current = load_profile_for_update(&mut transaction, command.profile_id())?
                .ok_or(AgentProfileError::ProfileMissing(command.profile_id()))?;
            let updated = apply_profile_mutation(&mut transaction, &current, &command)?;
            update_profile(&mut transaction, &updated, current.revision())?;
            insert_profile_mutation_receipt(
                &mut transaction,
                command.request_id(),
                Some(command.expected_revision()),
                command.kind(),
                &updated,
            )?;
            let stored = load_profile_mutation_receipt(&mut transaction, command.request_id())?
                .ok_or(AgentProfileError::Corrupt(
                    "Profile mutation insert readback",
                ))?;
            if !stored.matches_command(&command) || stored.profile != updated {
                return Err(AgentProfileError::Corrupt(
                    "Profile mutation insert readback",
                ));
            }
            let receipt = ProfileMutationReceipt::committed(
                command.request_id(),
                updated,
                Some(command.expected_revision()),
                command.kind(),
                false,
            );
            commit_profile_transaction(
                transaction,
                Some(command.request_id()),
                command.profile_id(),
            )?;
            Ok(receipt)
        })
    }

    /// Read an immutable Profile mutation receipt without mutating the catalog.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn mutation_receipt(
        &self,
        request_id: Uuid,
    ) -> Result<Option<ProfileMutationReceipt>, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity(
                "profile_mutation_request_id",
            ));
        }
        self.worker.exec(move |client| {
            Ok(load_profile_mutation_receipt(client, request_id)?
                .map(|receipt| receipt.into_public(false)))
        })
    }

    /// Read back an exact historical Runtime Session create request. Fresh
    /// provider `RuntimeSession` creation is retired.
    ///
    /// # Errors
    /// Returns an exact historical replay or `ProviderRetired` for a fresh create.
    pub fn create_runtime_session(
        &mut self,
        command: &CreateAgentProfileRuntimeSession,
    ) -> Result<AgentProfileRuntimeSessionCreateOutcome, AgentProfileError> {
        let command = *command;
        self.worker.exec(move |client| {
            if let Some(existing) = runtime_session_by_request(client, command.request_id)? {
                if existing.profile_id != command.profile_id
                    || existing.provider_family != command.provider_family
                    || existing.opened_at != command.opened_at
                {
                    return Err(AgentProfileError::RuntimeSessionReplayConflict(
                        command.request_id,
                    ));
                }
                return Ok(AgentProfileRuntimeSessionCreateOutcome {
                    session: existing,
                    created: false,
                });
            }
            Err(AgentProfileError::ProviderRetired)
        })
    }

    /// Read back an exact historical `PROVISIONING -> READY` confirmation.
    /// Fresh provider confirmation is retired and performs no writes.
    ///
    /// # Errors
    /// Returns an exact historical replay or `ProviderRetired` for a transition.
    pub fn confirm_runtime_session_ready(
        &mut self,
        id: AgentProfileRuntimeSessionId,
        expected_revision: AgentProfileRuntimeSessionRevision,
        provider_conversation_id: &str,
        observed_at: TimestampMillis,
    ) -> Result<AgentProfileRuntimeSession, AgentProfileError> {
        let _ = (expected_revision, observed_at);
        let conversation_id = provider_conversation_id.to_owned();
        self.worker.exec(move |client| {
            let current = load_runtime_session(client, id)?
                .ok_or(AgentProfileError::RuntimeSessionMissing(id))?;
            if current.state == AgentProfileRuntimeSessionState::Ready
                && current.provider_conversation_id.as_deref() == Some(conversation_id.as_str())
            {
                return Ok(current);
            }
            Err(AgentProfileError::ProviderRetired)
        })
    }

    /// Read back an exact already-stored lifecycle state. Fresh provider state
    /// transitions are retired and perform no writes.
    ///
    /// # Errors
    /// Returns the row when state and revision already match; otherwise returns
    /// `ProviderRetired` without changing historical state.
    pub fn transition_runtime_session(
        &mut self,
        id: AgentProfileRuntimeSessionId,
        expected_revision: AgentProfileRuntimeSessionRevision,
        target: AgentProfileRuntimeSessionState,
        observed_at: TimestampMillis,
    ) -> Result<AgentProfileRuntimeSession, AgentProfileError> {
        let _ = observed_at;
        self.worker.exec(move |client| {
            let current = load_runtime_session(client, id)?
                .ok_or(AgentProfileError::RuntimeSessionMissing(id))?;
            if current.state == target && current.revision == expected_revision {
                return Ok(current);
            }
            Err(AgentProfileError::ProviderRetired)
        })
    }

    /// Read back an exact historical ready result for a wake. Fresh provider
    /// wake completion is retired and performs no writes.
    ///
    /// # Errors
    /// Returns an exact existing ready row or `ProviderRetired` without writes.
    pub fn confirm_existing_runtime_wake_observed(
        &mut self,
        id: AgentProfileRuntimeSessionId,
        expected_revision: AgentProfileRuntimeSessionRevision,
        exact_provider_conversation_id: &str,
        observed_at: TimestampMillis,
    ) -> Result<AgentProfileRuntimeSession, AgentProfileError> {
        let _ = (expected_revision, observed_at);
        let conversation_id = exact_provider_conversation_id.to_owned();
        self.worker.exec(move |client| {
            let current = load_runtime_session(client, id)?
                .ok_or(AgentProfileError::RuntimeSessionMissing(id))?;
            if current.state == AgentProfileRuntimeSessionState::Ready
                && current.provider_conversation_id.as_deref() == Some(conversation_id.as_str())
            {
                return Ok(current);
            }
            Err(AgentProfileError::ProviderRetired)
        })
    }

    /// Resolve one exact provider Runtime Session.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL failures.
    pub fn runtime_session(
        &self,
        id: AgentProfileRuntimeSessionId,
    ) -> Result<Option<AgentProfileRuntimeSession>, AgentProfileError> {
        self.worker
            .exec(move |client| load_runtime_session(client, id))
    }

    /// Read bounded newest-first provider Runtime Session history.
    ///
    /// # Errors
    /// Returns missing Profile, corrupt-row, or PostgreSQL errors.
    pub fn runtime_session_history(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<AgentProfileRuntimeSessionHistory, AgentProfileError> {
        self.worker.exec(move |client| {
            if load_profile(client, profile_id)?.is_none() {
                return Err(AgentProfileError::ProfileMissing(profile_id));
            }
            runtime_session_history(client, profile_id)
        })
    }

    /// Read one bounded ascending Runtime Session inventory page for a Profile.
    ///
    /// # Errors
    /// Returns missing Profile, an invalid page bound, corrupt-row, or
    /// PostgreSQL errors.
    pub fn runtime_sessions_page(
        &self,
        profile_id: AgentProfileId,
        after_runtime_id: Option<AgentProfileRuntimeSessionId>,
        limit: u32,
    ) -> Result<AgentProfileRuntimeSessionPage, AgentProfileError> {
        let page_size = match usize::try_from(limit) {
            Ok(page_size) if (1..=MAX_AGENT_PROFILE_RUNTIME_SESSIONS).contains(&page_size) => {
                page_size
            }
            _ => {
                return Err(AgentProfileError::RuntimeSessionPageLimit {
                    actual: limit,
                    maximum: MAX_AGENT_PROFILE_RUNTIME_SESSIONS,
                });
            }
        };
        self.worker.exec(move |client| {
            if load_profile(client, profile_id)?.is_none() {
                return Err(AgentProfileError::ProfileMissing(profile_id));
            }
            runtime_sessions_page(client, profile_id, after_runtime_id, page_size)
        })
    }

    /// Derive the reusable Agent Pool operational state from administrative
    /// lifecycle plus provider Runtime Session state.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn operational_state(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<Option<AgentProfileOperationalState>, AgentProfileError> {
        self.worker.exec(move |client| {
            let Some(profile) = load_profile(client, profile_id)? else {
                return Ok(None);
            };
            Ok(Some(derive_operational_state(&profile)))
        })
    }

    /// Resolve one Profile and derive its operational state from the same
    /// decoded Profile row.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors. A missing Profile is `None`.
    pub fn resolve_with_operational_state(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<Option<(AgentProfile, AgentProfileOperationalState)>, AgentProfileError> {
        self.worker.exec(move |client| {
            let Some(profile) = load_profile(client, profile_id)? else {
                return Ok(None);
            };
            let state = derive_operational_state(&profile);
            Ok(Some((profile, state)))
        })
    }

    /// Batch-resolve a slice of Profiles and derive each Profile's operational
    /// state from the same decoded rows (`4` queries total regardless of batch size).
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors. Missing Profiles are omitted.
    pub fn resolve_many_with_operational_state(
        &self,
        profile_ids: &[AgentProfileId],
    ) -> Result<
        BTreeMap<AgentProfileId, (AgentProfile, AgentProfileOperationalState)>,
        AgentProfileError,
    > {
        if profile_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let ids = profile_ids.to_vec();
        self.worker.exec(move |client| {
            let profiles = load_profiles_by_ids(client, &ids)?;
            Ok(profiles
                .into_iter()
                .map(|profile| {
                    let id = profile.id();
                    let state = derive_operational_state(&profile);
                    (id, (profile, state))
                })
                .collect())
        })
    }

    /// Resolve one Profile by its global stable identity.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn resolve(&self, id: AgentProfileId) -> Result<Option<AgentProfile>, AgentProfileError> {
        self.worker.exec(move |client| load_profile(client, id))
    }

    /// Read a bounded, newest-first page of the app-global Profile catalog.
    ///
    /// # Errors
    /// Returns out-of-bounds limits, invalid stored identities, and storage
    /// failures.
    pub fn list_profiles(&self, limit: usize) -> Result<Vec<AgentProfile>, AgentProfileError> {
        if limit == 0 || limit > MAX_PROFILES_PER_LIST {
            return Err(AgentProfileError::InvalidIdentity("profile list limit"));
        }
        let sql_limit = i64::try_from(limit)
            .map_err(|_| AgentProfileError::InvalidIdentity("profile list limit"))?;
        self.worker
            .exec(move |client| load_profiles_for_list(client, sql_limit))
    }

    /// Persist an immutable Profile-to-logical-Session identity link after the
    /// caller has resolved the Session from the authoritative Session catalog.
    ///
    /// # Errors
    /// Rejects missing/inactive Profiles for new links, request replay conflicts,
    /// cross-Profile Session reuse, or PostgreSQL transaction failures.
    pub(crate) fn link_verified_logical_session(
        &mut self,
        request_id: Uuid,
        profile_id: AgentProfileId,
        session_id: forge_domain::AgentSessionId,
        session_revision: forge_domain::AgentSessionRevision,
        linked_at: TimestampMillis,
    ) -> Result<AgentProfileLogicalSessionLinkOutcome, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity("link_request_id"));
        }
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
            let profile = load_profile_for_update(&mut transaction, profile_id)?
                .ok_or(AgentProfileError::ProfileMissing(profile_id))?;
            if let Some(existing) = logical_session_link_by_request(&mut transaction, request_id)? {
                if existing.profile_id != profile_id || existing.session_id != session_id {
                    return Err(AgentProfileError::LogicalSessionReplayConflict(request_id));
                }
                transaction.commit().map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile catalog query",
                        &error,
                    ))
                })?;
                return Ok(AgentProfileLogicalSessionLinkOutcome {
                    link: existing,
                    created: false,
                });
            }
            if let Some(existing) = logical_session_link_by_session(&mut transaction, session_id)? {
                if existing.profile_id != profile_id {
                    return Err(AgentProfileError::LogicalSessionProfileConflict {
                        session_id,
                        existing_profile_id: existing.profile_id,
                        requested_profile_id: profile_id,
                    });
                }
                transaction.commit().map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile catalog query",
                        &error,
                    ))
                })?;
                return Ok(AgentProfileLogicalSessionLinkOutcome {
                    link: existing,
                    created: false,
                });
            }
            if profile.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Err(AgentProfileError::ProfileNotActive {
                    profile_id,
                    lifecycle_state: profile.lifecycle_state(),
                });
            }
            let req_bytes = request_id.into_bytes();
            let prof_bytes = profile_id.into_uuid().into_bytes();
            let sess_bytes = session_id.into_uuid().into_bytes();
            let prof_rev = profile.revision().get();
            let sess_rev = session_revision.get();
            let linked_at_ms = linked_at.get();
            transaction
                .execute(
                    INSERT_LOGICAL_SESSION_LINK_SQL,
                    &[
                        &req_bytes.as_slice(),
                        &prof_bytes.as_slice(),
                        &prof_rev,
                        &sess_bytes.as_slice(),
                        &sess_rev,
                        &linked_at_ms,
                    ],
                )
                .map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile catalog query",
                        &error,
                    ))
                })?;
            let link = AgentProfileLogicalSessionLink {
                request_id,
                profile_id,
                profile_revision: profile.revision(),
                session_id,
                session_revision,
                linked_at,
            };
            transaction.commit().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
            Ok(AgentProfileLogicalSessionLinkOutcome {
                link,
                created: true,
            })
        })
    }

    /// Persist an immutable Profile-to-Session link from a Session record that
    /// the caller already resolved through the trusted Session authority.
    ///
    /// # Errors
    /// Rejects missing Profiles, request replay conflicts, cross-Profile
    /// Session reuse, or PostgreSQL transaction failures.
    pub fn link_resolved_logical_session(
        &mut self,
        request_id: Uuid,
        profile_id: AgentProfileId,
        session: &forge_domain::RegisteredAgentSession,
        linked_at: TimestampMillis,
    ) -> Result<AgentProfileLogicalSessionLinkOutcome, AgentProfileError> {
        self.link_verified_logical_session(
            request_id,
            profile_id,
            session.id(),
            session.revision(),
            linked_at,
        )
    }

    /// Resolve the global Profile link for one logical Session, if linked.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL failures.
    pub fn logical_session_link(
        &self,
        session_id: forge_domain::AgentSessionId,
    ) -> Result<Option<AgentProfileLogicalSessionLink>, AgentProfileError> {
        self.worker
            .exec(move |client| logical_session_link_by_session(client, session_id))
    }

    /// Read a bounded newest-first logical Session history for one Profile.
    ///
    /// # Errors
    /// Returns missing/corrupt Profile state or PostgreSQL errors.
    pub fn logical_session_history(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<AgentProfileLogicalSessionHistory, AgentProfileError> {
        self.worker.exec(move |client| {
            if load_profile(client, profile_id)?.is_none() {
                return Err(AgentProfileError::ProfileMissing(profile_id));
            }
            let query_limit = i64::try_from(MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS + 1)
                .map_err(|_| AgentProfileError::Corrupt("logical Session history limit"))?;
            let prof_bytes = profile_id.into_uuid().into_bytes();
            let rows = client
                .query(
                    SELECT_LOGICAL_SESSION_HISTORY_SQL,
                    &[&prof_bytes.as_slice(), &query_limit],
                )
                .map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile catalog query",
                        &error,
                    ))
                })?;
            let mut links = Vec::new();
            for row in rows {
                if links.len() >= MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS {
                    return Ok(AgentProfileLogicalSessionHistory {
                        links,
                        truncated: true,
                    });
                }
                let raw = RawLogicalSessionLink {
                    request_id: row.get(0),
                    profile_id: row.get(1),
                    profile_revision: row.get(2),
                    session_id: row.get(3),
                    session_revision: row.get(4),
                    linked_at: row.get(5),
                };
                links.push(decode_logical_session_link(&raw)?);
            }
            Ok(AgentProfileLogicalSessionHistory {
                links,
                truncated: false,
            })
        })
    }
}

fn validate_text(
    field: &'static str,
    value: &str,
    maximum: usize,
) -> Result<(), AgentProfileError> {
    let actual = value.len();
    if actual == 0 || actual > maximum {
        return Err(AgentProfileError::InvalidText {
            field,
            actual,
            maximum,
        });
    }
    Ok(())
}

fn validate_optional_text(
    field: &'static str,
    value: Option<&str>,
    maximum: usize,
) -> Result<(), AgentProfileError> {
    if let Some(value) = value {
        validate_text(field, value, maximum)?;
    }
    Ok(())
}

fn initialize_or_validate(client: &mut postgres::Client) -> Result<(), AgentProfileError> {
    let mut transaction = client.transaction().map_err(|error| {
        AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
            "profile catalog query",
            &error,
        ))
    })?;
    transaction
        .execute(ADVISORY_LOCK_SQL, &[&AGENT_PROFILE_APPLICATION_ID])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    transaction
        .batch_execute(SCHEMA_MIGRATIONS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    let existing_version = transaction
        .query_opt(SELECT_SCHEMA_VERSION_SQL, &[&SCHEMA_COMPONENT])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .map(|row| row.get::<_, i32>(0));

    match existing_version {
        None => {
            if table_exists(&mut transaction, "agent_profiles")? {
                return Err(AgentProfileError::Schema(
                    "agent_profiles exists without schema version metadata",
                ));
            }
            create_schema(&mut transaction)?;
            let now_ms = current_unix_millis();
            transaction
                .execute(
                    UPSERT_SCHEMA_VERSION_SQL,
                    &[&SCHEMA_COMPONENT, &SCHEMA_VERSION_I32, &now_ms],
                )
                .map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile catalog query",
                        &error,
                    ))
                })?;
            validate_schema(&mut transaction)?;
        }
        Some(SCHEMA_VERSION_I32) => {
            validate_schema(&mut transaction)?;
        }
        Some(other) => {
            return Err(AgentProfileError::UnsupportedSchemaVersion(other));
        }
    }

    transaction.commit().map_err(|error| {
        AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
            "profile catalog query",
            &error,
        ))
    })?;
    Ok(())
}

fn create_schema(client: &mut impl GenericClient) -> Result<(), AgentProfileError> {
    client
        .batch_execute(AGENT_PROFILES_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    client
        .batch_execute(AGENT_PROFILE_CAPABILITIES_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    client
        .batch_execute(AGENT_PROFILE_LOGICAL_SESSIONS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    client
        .batch_execute(AGENT_PROFILE_RUNTIME_SESSIONS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    resolver::create_schema(client)?;
    deletion::create_schema(client)?;
    deletion::create_manifest_schema(client)?;
    client
        .batch_execute(AGENT_PROFILE_MUTATION_RECEIPTS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    client
        .batch_execute(AGENT_PROFILE_MUTATION_CAPABILITIES_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    home_acceptance::schema::create_schema(client).map_err(AgentProfileError::from)?;
    execution_preference::create_schema(client)?;
    Ok(())
}

fn validate_schema(client: &mut impl GenericClient) -> Result<(), AgentProfileError> {
    for table in [
        "agent_profiles",
        "agent_profile_capabilities",
        "agent_profile_logical_sessions",
        "agent_profile_runtime_sessions",
        "agent_profile_mutation_receipts",
        "agent_profile_mutation_capabilities",
    ] {
        validate_table_exists(client, table)?;
    }
    resolver::validate_schema(client)?;
    deletion::validate_schema(client)?;
    validate_profile_authority_boundary(client)?;
    home_acceptance::schema::validate_schema(client)?;
    execution_preference::validate_schema(client)?;
    Ok(())
}

fn validate_profile_authority_boundary(
    client: &mut impl GenericClient,
) -> Result<(), AgentProfileError> {
    let forbidden_columns: i64 = client
        .query_one(COUNT_FORBIDDEN_PROFILE_COLUMNS_SQL, &[])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .get(0);
    if forbidden_columns != 0 {
        return Err(AgentProfileError::Schema(
            "agent_profiles contains scoped authority columns",
        ));
    }
    Ok(())
}

fn table_exists(
    client: &mut impl GenericClient,
    name: &'static str,
) -> Result<bool, AgentProfileError> {
    Ok(client
        .query_one(TABLE_EXISTS_SQL, &[&name])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .get(0))
}

fn validate_table_exists(
    client: &mut impl GenericClient,
    name: &'static str,
) -> Result<(), AgentProfileError> {
    if !table_exists(client, name)? {
        return Err(AgentProfileError::Schema(name));
    }
    Ok(())
}

fn current_unix_millis() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

fn profile_id_by_request(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<AgentProfileId>, AgentProfileError> {
    let req_bytes = request_id.into_bytes();
    let raw: Option<Vec<u8>> = client
        .query_opt(SELECT_PROFILE_ID_BY_REQUEST_SQL, &[&req_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .map(|row| row.get(0));
    raw.map(|bytes| decode_profile_id(&bytes, "profile_id"))
        .transpose()
}

fn logical_session_link_by_request(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<AgentProfileLogicalSessionLink>, AgentProfileError> {
    load_logical_session_link(
        client,
        SELECT_LOGICAL_SESSION_LINK_BY_REQUEST_SQL,
        request_id.as_bytes(),
    )
}

fn logical_session_link_by_session(
    client: &mut impl GenericClient,
    session_id: forge_domain::AgentSessionId,
) -> Result<Option<AgentProfileLogicalSessionLink>, AgentProfileError> {
    load_logical_session_link(
        client,
        SELECT_LOGICAL_SESSION_LINK_BY_SESSION_SQL,
        session_id.into_uuid().as_bytes(),
    )
}

fn load_logical_session_link(
    client: &mut impl GenericClient,
    sql: &str,
    key: &[u8],
) -> Result<Option<AgentProfileLogicalSessionLink>, AgentProfileError> {
    let raw: Option<RawLogicalSessionLink> = client
        .query_opt(sql, &[&key])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .map(|row| RawLogicalSessionLink {
            request_id: row.get(0),
            profile_id: row.get(1),
            profile_revision: row.get(2),
            session_id: row.get(3),
            session_revision: row.get(4),
            linked_at: row.get(5),
        });
    raw.as_ref().map(decode_logical_session_link).transpose()
}

#[derive(Debug)]
struct RawLogicalSessionLink {
    request_id: Vec<u8>,
    profile_id: Vec<u8>,
    profile_revision: i64,
    session_id: Vec<u8>,
    session_revision: i64,
    linked_at: i64,
}

fn decode_logical_session_link(
    raw: &RawLogicalSessionLink,
) -> Result<AgentProfileLogicalSessionLink, AgentProfileError> {
    Ok(AgentProfileLogicalSessionLink {
        request_id: decode_uuid("link_request_id", &raw.request_id)?,
        profile_id: decode_profile_id(&raw.profile_id, "profile_id")?,
        profile_revision: AgentProfileRevision::new(raw.profile_revision)?,
        session_id: forge_domain::AgentSessionId::from_uuid(decode_uuid(
            "session_id",
            &raw.session_id,
        )?),
        session_revision: forge_domain::AgentSessionRevision::new(raw.session_revision)
            .map_err(|_| AgentProfileError::Corrupt("logical Session link revision"))?,
        linked_at: TimestampMillis::new(raw.linked_at)?,
    })
}

#[cfg(test)]
fn insert_historical_runtime_session(
    client: &mut impl GenericClient,
    session: &AgentProfileRuntimeSession,
) -> Result<(), AgentProfileError> {
    let provider_family: i64 = match session.provider_family {
        AgentProfileProviderFamily::ChatGpt => 1,
        AgentProfileProviderFamily::Unbound => return Err(AgentProfileError::ProviderRetired),
    };
    let id_bytes = session.id.into_uuid().into_bytes();
    let req_bytes = session.request_id.into_bytes();
    let prof_bytes = session.profile_id.into_uuid().into_bytes();
    let state = encode_runtime_state(session.state);
    let opened_at = session.opened_at.get();
    let last_seen_at = session.last_seen_at.get();
    let closed_at = session.closed_at.map(TimestampMillis::get);
    let revision = session.revision.get();
    client
        .execute(
            "INSERT INTO agent_profile_runtime_sessions(
                runtime_session_id, request_id, profile_id, provider_family,
                provider_conversation_id, state, opened_at_ms, last_seen_at_ms,
                closed_at_ms, revision
             ) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            &[
                &id_bytes.as_slice(),
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
                &provider_family,
                &session.provider_conversation_id,
                &state,
                &opened_at,
                &last_seen_at,
                &closed_at,
                &revision,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    Ok(())
}

#[cfg(test)]
struct HistoricalRuntimeFixture {
    profile_id: AgentProfileId,
    runtime_id: AgentProfileRuntimeSessionId,
    request_id: Uuid,
    conversation_id: Option<String>,
    state: AgentProfileRuntimeSessionState,
    opened_at: TimestampMillis,
    last_seen_at: TimestampMillis,
    closed_at: Option<TimestampMillis>,
    revision: i64,
}

#[cfg(test)]
fn seed_historical_runtime_session(
    catalog: &mut AgentProfileCatalog,
    fixture: HistoricalRuntimeFixture,
) -> Result<AgentProfileRuntimeSession, AgentProfileError> {
    catalog.worker.exec(move |client| {
        let profile = load_profile(client, fixture.profile_id)?
            .ok_or(AgentProfileError::ProfileMissing(fixture.profile_id))?;
        if profile.provider_family() != AgentProfileProviderFamily::ChatGpt {
            let mut transaction = client
                .transaction()
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            let prof_bytes = fixture.profile_id.into_uuid().into_bytes();
            transaction
                .execute(
                    "UPDATE agent_profiles SET provider_family = 1 WHERE profile_id = $1",
                    &[&prof_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            transaction
                .execute(
                    "UPDATE agent_profile_mutation_receipts SET provider_family = 1 WHERE profile_id = $1",
                    &[&prof_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            transaction
                .commit()
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
        }
        let session = AgentProfileRuntimeSession {
            id: fixture.runtime_id,
            request_id: fixture.request_id,
            profile_id: fixture.profile_id,
            provider_family: AgentProfileProviderFamily::ChatGpt,
            provider_conversation_id: fixture.conversation_id,
            state: fixture.state,
            opened_at: fixture.opened_at,
            last_seen_at: fixture.last_seen_at,
            closed_at: fixture.closed_at,
            revision: AgentProfileRuntimeSessionRevision::new(fixture.revision)?,
        };
        insert_historical_runtime_session(client, &session)?;
        Ok(session)
    })
}

fn runtime_session_by_request(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<AgentProfileRuntimeSession>, AgentProfileError> {
    let req_bytes = request_id.into_bytes();
    let id: Option<Vec<u8>> = client
        .query_opt(
            SELECT_RUNTIME_SESSION_ID_BY_REQUEST_SQL,
            &[&req_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .map(|row| row.get(0));
    id.map(|raw| {
        AgentProfileRuntimeSessionId::from_uuid(decode_uuid("runtime_session_id", &raw)?).and_then(
            |id| {
                load_runtime_session(client, id)?
                    .ok_or(AgentProfileError::RuntimeSessionMissing(id))
            },
        )
    })
    .transpose()
}

#[derive(Debug)]
struct RawRuntimeSession {
    id: Vec<u8>,
    request_id: Vec<u8>,
    profile_id: Vec<u8>,
    provider_family: i64,
    provider_conversation_id: Option<String>,
    state: i64,
    opened_at: i64,
    last_seen_at: i64,
    closed_at: Option<i64>,
    revision: i64,
}

fn raw_runtime_session_from_row(row: &postgres::Row) -> RawRuntimeSession {
    RawRuntimeSession {
        id: row.get(0),
        request_id: row.get(1),
        profile_id: row.get(2),
        provider_family: row.get(3),
        provider_conversation_id: row.get(4),
        state: row.get(5),
        opened_at: row.get(6),
        last_seen_at: row.get(7),
        closed_at: row.get(8),
        revision: row.get(9),
    }
}

fn load_runtime_session(
    client: &mut impl GenericClient,
    id: AgentProfileRuntimeSessionId,
) -> Result<Option<AgentProfileRuntimeSession>, AgentProfileError> {
    let id_bytes = id.into_uuid().into_bytes();
    let raw = client
        .query_opt(SELECT_RUNTIME_SESSION_BY_ID_SQL, &[&id_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .as_ref()
        .map(raw_runtime_session_from_row);
    raw.as_ref().map(decode_runtime_session).transpose()
}

fn decode_runtime_session(
    raw: &RawRuntimeSession,
) -> Result<AgentProfileRuntimeSession, AgentProfileError> {
    validate_optional_text(
        "provider_conversation_id",
        raw.provider_conversation_id.as_deref(),
        MAX_PROVIDER_CONVERSATION_ID_BYTES,
    )?;
    let state = decode_runtime_state(raw.state)?;
    let opened_at = TimestampMillis::new(raw.opened_at)?;
    let last_seen_at = TimestampMillis::new(raw.last_seen_at)?;
    let closed_at = raw.closed_at.map(TimestampMillis::new).transpose()?;
    if last_seen_at.get() < opened_at.get()
        || (state == AgentProfileRuntimeSessionState::Closed) != closed_at.is_some()
        || (runtime_state_requires_identity(state) && raw.provider_conversation_id.is_none())
    {
        return Err(AgentProfileError::Corrupt("provider Runtime Session state"));
    }
    Ok(AgentProfileRuntimeSession {
        id: AgentProfileRuntimeSessionId::from_uuid(decode_uuid("runtime_session_id", &raw.id)?)?,
        request_id: decode_uuid("runtime_request_id", &raw.request_id)?,
        profile_id: decode_profile_id(&raw.profile_id, "runtime_profile_id")?,
        provider_family: decode_provider(raw.provider_family)?,
        provider_conversation_id: raw.provider_conversation_id.clone(),
        state,
        opened_at,
        last_seen_at,
        closed_at,
        revision: AgentProfileRuntimeSessionRevision::new(raw.revision)?,
    })
}

fn runtime_session_history(
    client: &mut impl GenericClient,
    profile_id: AgentProfileId,
) -> Result<AgentProfileRuntimeSessionHistory, AgentProfileError> {
    let limit = i64::try_from(MAX_AGENT_PROFILE_RUNTIME_SESSIONS + 1)
        .map_err(|_| AgentProfileError::Corrupt("runtime Session history bound"))?;
    let prof_bytes = profile_id.into_uuid().into_bytes();
    let rows = client
        .query(
            SELECT_RUNTIME_SESSION_HISTORY_SQL,
            &[&prof_bytes.as_slice(), &limit],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    let raw_sessions: Vec<RawRuntimeSession> =
        rows.iter().map(raw_runtime_session_from_row).collect();
    let truncated = raw_sessions.len() > MAX_AGENT_PROFILE_RUNTIME_SESSIONS;
    let mut sessions =
        Vec::with_capacity(raw_sessions.len().min(MAX_AGENT_PROFILE_RUNTIME_SESSIONS));
    for raw in raw_sessions.iter().take(MAX_AGENT_PROFILE_RUNTIME_SESSIONS) {
        let session = decode_runtime_session(raw)?;
        if session.profile_id() != profile_id {
            return Err(AgentProfileError::Corrupt(
                "Runtime Session history crossed Profile scope",
            ));
        }
        sessions.push(session);
    }
    Ok(AgentProfileRuntimeSessionHistory {
        sessions,
        truncated,
    })
}

fn runtime_sessions_page(
    client: &mut impl GenericClient,
    profile_id: AgentProfileId,
    after_runtime_id: Option<AgentProfileRuntimeSessionId>,
    page_size: usize,
) -> Result<AgentProfileRuntimeSessionPage, AgentProfileError> {
    let lookahead_limit = i64::try_from(page_size + 1)
        .map_err(|_| AgentProfileError::Corrupt("runtime Session page bound"))?;
    let prof_bytes = profile_id.into_uuid().into_bytes();
    let after_runtime_id = after_runtime_id.map(|id| id.into_uuid().as_bytes().to_vec());
    let mut rows: Vec<RawRuntimeSession> = client
        .query(
            SELECT_RUNTIME_SESSIONS_PAGE_SQL,
            &[
                &prof_bytes.as_slice(),
                &after_runtime_id.as_deref(),
                &lookahead_limit,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .iter()
        .map(raw_runtime_session_from_row)
        .collect();
    let has_more = rows.len() > page_size;
    let next_runtime_id = if has_more {
        Some(AgentProfileRuntimeSessionId::from_uuid(decode_uuid(
            "runtime_session_id",
            &rows[page_size - 1].id,
        )?)?)
    } else {
        None
    };
    rows.truncate(page_size);
    let sessions = rows
        .iter()
        .map(|row| {
            let session = decode_runtime_session(row)?;
            if session.profile_id() != profile_id {
                return Err(AgentProfileError::Corrupt(
                    "Runtime Session page crossed Profile scope",
                ));
            }
            Ok(session)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(AgentProfileRuntimeSessionPage {
        sessions,
        next_runtime_id,
    })
}

const fn runtime_state_requires_identity(state: AgentProfileRuntimeSessionState) -> bool {
    matches!(
        state,
        AgentProfileRuntimeSessionState::Ready
            | AgentProfileRuntimeSessionState::Active
            | AgentProfileRuntimeSessionState::Suspending
            | AgentProfileRuntimeSessionState::Offline
            | AgentProfileRuntimeSessionState::Waking
    )
}

#[derive(Debug)]
struct StoredProfileMutationReceipt {
    request_id: Uuid,
    profile: AgentProfile,
    expected_revision: Option<AgentProfileRevision>,
    kind: ProfileMutationKind,
}

impl StoredProfileMutationReceipt {
    fn matches_command(&self, command: &ProfileMutationCommand) -> bool {
        if self.profile.id() != command.profile_id()
            || self.kind != command.kind()
            || self.expected_revision != Some(command.expected_revision())
        {
            return false;
        }
        match command.operation() {
            ProfileMutation::Update(configuration) => {
                self.profile.display_name() == configuration.display_name()
                    && self.profile.preferred_model() == configuration.preferred_model()
                    && self.profile.preferred_reasoning() == configuration.preferred_reasoning()
                    && self.profile.base_capabilities() == configuration.capabilities()
                    && self.profile.execution_preference() == configuration.execution_preference()
            }
            ProfileMutation::Disable | ProfileMutation::Retire => true,
        }
    }

    fn into_public(self, replayed: bool) -> ProfileMutationReceipt {
        ProfileMutationReceipt::committed(
            self.request_id,
            self.profile,
            self.expected_revision,
            self.kind,
            replayed,
        )
    }
}

#[derive(Debug)]
struct RawProfileMutationReceipt {
    request_id: Vec<u8>,
    profile_id: Vec<u8>,
    operation_kind: i64,
    expected_revision: Option<i64>,
    creation_request_id: Vec<u8>,
    stable_name: String,
    display_name: String,
    provider_family: i64,
    preferred_model: Option<String>,
    preferred_reasoning: Option<String>,
    lifecycle_state: i64,
    creation_origin: i64,
    created_at: i64,
    updated_at: i64,
    last_used_at: Option<i64>,
    revision: i64,
}

fn load_profile_mutation_receipt(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<StoredProfileMutationReceipt>, AgentProfileError> {
    let Some(raw) = load_raw_profile_mutation_receipt(client, request_id)? else {
        return Ok(None);
    };
    decode_profile_mutation_receipt(client, request_id, raw).map(Some)
}

fn load_raw_profile_mutation_receipt(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<RawProfileMutationReceipt>, AgentProfileError> {
    let req_bytes = request_id.into_bytes();
    Ok(client
        .query_opt(
            SELECT_PROFILE_MUTATION_RECEIPT_SQL,
            &[&req_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .map(|row| RawProfileMutationReceipt {
            request_id: row.get(0),
            profile_id: row.get(1),
            operation_kind: row.get(2),
            expected_revision: row.get(3),
            creation_request_id: row.get(4),
            stable_name: row.get(5),
            display_name: row.get(6),
            provider_family: row.get(7),
            preferred_model: row.get(8),
            preferred_reasoning: row.get(9),
            lifecycle_state: row.get(10),
            creation_origin: row.get(11),
            created_at: row.get(12),
            updated_at: row.get(13),
            last_used_at: row.get(14),
            revision: row.get(15),
        }))
}

fn decode_profile_mutation_receipt(
    client: &mut impl GenericClient,
    request_id: Uuid,
    raw: RawProfileMutationReceipt,
) -> Result<StoredProfileMutationReceipt, AgentProfileError> {
    let stored_request_id = decode_uuid("profile_mutation_request_id", &raw.request_id)?;
    if stored_request_id != request_id {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation receipt request identity",
        ));
    }
    let profile_id = decode_profile_id(&raw.profile_id, "profile_mutation_profile_id")?;
    let kind = ProfileMutationKind::decode(raw.operation_kind)?;
    let expected_revision = raw
        .expected_revision
        .map(AgentProfileRevision::new)
        .transpose()?;
    if (kind == ProfileMutationKind::OriginalCreate) != expected_revision.is_none() {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation receipt revision shape",
        ));
    }
    let creation_request_id = decode_uuid(
        "profile_mutation_creation_request_id",
        &raw.creation_request_id,
    )?;
    validate_text("stable_name", &raw.stable_name, MAX_PROFILE_NAME_BYTES)?;
    validate_text("display_name", &raw.display_name, MAX_PROFILE_NAME_BYTES)?;
    validate_optional_text(
        "preferred_model",
        raw.preferred_model.as_deref(),
        MAX_PROVIDER_PREFERENCE_BYTES,
    )?;
    validate_optional_text(
        "preferred_reasoning",
        raw.preferred_reasoning.as_deref(),
        MAX_PROVIDER_PREFERENCE_BYTES,
    )?;
    let mut capabilities = Vec::new();
    let req_bytes = request_id.into_bytes();
    let rows = client
        .query(
            SELECT_PROFILE_MUTATION_CAPABILITIES_SQL,
            &[&req_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    for row in rows {
        if capabilities.len() >= MAX_CAPABILITIES {
            return Err(AgentProfileError::Corrupt(
                "Profile mutation capability count exceeded bound",
            ));
        }
        let capability: String = row.get(0);
        validate_text("capability", &capability, MAX_CAPABILITY_BYTES)?;
        if capabilities.last() == Some(&capability) {
            return Err(AgentProfileError::Corrupt(
                "duplicate Profile mutation capability",
            ));
        }
        capabilities.push(capability);
    }
    let execution_preference = execution_preference::load_for_mutation_receipt(client, request_id)?;
    let profile = AgentProfile {
        id: profile_id,
        request_id: creation_request_id,
        stable_name: raw.stable_name,
        display_name: raw.display_name,
        provider_family: decode_profile_provider(raw.provider_family)?,
        preferred_model: raw.preferred_model,
        preferred_reasoning: raw.preferred_reasoning,
        base_capabilities: capabilities,
        execution_preference,
        lifecycle_state: decode_lifecycle(raw.lifecycle_state)?,
        creation_origin: decode_origin(raw.creation_origin)?,
        created_at: TimestampMillis::new(raw.created_at)?,
        updated_at: TimestampMillis::new(raw.updated_at)?,
        last_used_at: raw.last_used_at.map(TimestampMillis::new).transpose()?,
        revision: AgentProfileRevision::new(raw.revision)?,
    };
    if profile.updated_at().get() < profile.created_at().get()
        || profile
            .last_used_at()
            .is_some_and(|value| value.get() < profile.created_at().get())
    {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation receipt timestamp ordering",
        ));
    }
    Ok(StoredProfileMutationReceipt {
        request_id: stored_request_id,
        profile,
        expected_revision,
        kind,
    })
}

fn insert_profile_mutation_receipt(
    client: &mut impl GenericClient,
    request_id: Uuid,
    expected_revision: Option<AgentProfileRevision>,
    kind: ProfileMutationKind,
    profile: &AgentProfile,
) -> Result<(), AgentProfileError> {
    insert_profile_mutation_receipt_base(client, request_id, expected_revision, kind, profile)?;
    if let Some(preference) = profile.execution_preference() {
        execution_preference::insert_for_mutation_receipt(client, request_id, preference)?;
    }
    Ok(())
}

fn insert_profile_mutation_receipt_base(
    client: &mut impl GenericClient,
    request_id: Uuid,
    expected_revision: Option<AgentProfileRevision>,
    kind: ProfileMutationKind,
    profile: &AgentProfile,
) -> Result<(), AgentProfileError> {
    if request_id.is_nil() {
        return Err(AgentProfileError::InvalidIdentity(
            "profile_mutation_request_id",
        ));
    }
    if (kind == ProfileMutationKind::OriginalCreate) != expected_revision.is_none() {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation receipt insert revision shape",
        ));
    }
    let req_bytes = request_id.into_bytes();
    let prof_bytes = profile.id().into_uuid().into_bytes();
    let creation_req_bytes = profile.request_id().into_bytes();
    let kind_encoded = kind.encode();
    let expected_rev = expected_revision.map(AgentProfileRevision::get);
    let stable_name = profile.stable_name();
    let display_name = profile.display_name();
    let provider_family = encode_profile_provider(profile.provider_family());
    let preferred_model = profile.preferred_model();
    let preferred_reasoning = profile.preferred_reasoning();
    let lifecycle_state = encode_lifecycle(profile.lifecycle_state());
    let creation_origin = encode_origin(profile.creation_origin());
    let created_at = profile.created_at().get();
    let updated_at = profile.updated_at().get();
    let last_used_at = profile.last_used_at().map(TimestampMillis::get);
    let revision = profile.revision().get();
    client
        .execute(
            INSERT_PROFILE_MUTATION_RECEIPT_SQL,
            &[
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
                &kind_encoded,
                &expected_rev,
                &creation_req_bytes.as_slice(),
                &stable_name,
                &display_name,
                &provider_family,
                &preferred_model,
                &preferred_reasoning,
                &lifecycle_state,
                &creation_origin,
                &created_at,
                &updated_at,
                &last_used_at,
                &revision,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    insert_profile_mutation_capabilities(client, request_id, profile.base_capabilities())
}

fn insert_profile_mutation_capabilities(
    client: &mut impl GenericClient,
    request_id: Uuid,
    capabilities: &[String],
) -> Result<(), AgentProfileError> {
    let req_bytes = request_id.into_bytes();
    for capability in capabilities {
        client
            .execute(
                INSERT_PROFILE_MUTATION_CAPABILITY_SQL,
                &[&req_bytes.as_slice(), capability],
            )
            .map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
    }
    Ok(())
}

fn commit_profile_transaction(
    transaction: postgres::Transaction<'_>,
    request_id: Option<Uuid>,
    profile_id: AgentProfileId,
) -> Result<(), AgentProfileError> {
    transaction.commit().map_err(|source| match request_id {
        Some(request_id) => AgentProfileError::ProfileMutationCommitUnconfirmed {
            request_id,
            profile_id,
            detail: crate::pg_worker::redact_pg_error("transaction commit", &source),
        },
        None => AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
            "transaction commit",
            &source,
        )),
    })
}

fn apply_profile_mutation(
    client: &mut impl GenericClient,
    current: &AgentProfile,
    command: &ProfileMutationCommand,
) -> Result<AgentProfile, AgentProfileError> {
    if current.revision() != command.expected_revision() {
        return Err(AgentProfileError::ProfileRevisionConflict {
            profile_id: command.profile_id(),
            expected: command.expected_revision().get(),
            actual: current.revision().get(),
        });
    }
    match command.operation() {
        ProfileMutation::Update(configuration) => {
            if current.lifecycle_state() != AgentProfileLifecycleState::Active {
                return Err(AgentProfileError::ProfileNotActive {
                    profile_id: current.id(),
                    lifecycle_state: current.lifecycle_state(),
                });
            }
            ensure_profile_observation(current, command.observed_at())?;
            Ok(AgentProfile {
                display_name: configuration.display_name().to_owned(),
                preferred_model: configuration.preferred_model().map(str::to_owned),
                preferred_reasoning: configuration.preferred_reasoning().map(str::to_owned),
                base_capabilities: configuration.capabilities().to_vec(),
                execution_preference: configuration.execution_preference().cloned(),
                updated_at: command.observed_at(),
                revision: next_profile_revision(current.revision())?,
                ..current.clone()
            })
        }
        ProfileMutation::Disable => {
            if current.lifecycle_state() == AgentProfileLifecycleState::Retired {
                return Err(AgentProfileError::ProfileNotActive {
                    profile_id: current.id(),
                    lifecycle_state: current.lifecycle_state(),
                });
            }
            if current.lifecycle_state() == AgentProfileLifecycleState::Disabled {
                return Ok(current.clone());
            }
            ensure_profile_observation(current, command.observed_at())?;
            Ok(AgentProfile {
                lifecycle_state: AgentProfileLifecycleState::Disabled,
                updated_at: command.observed_at(),
                revision: next_profile_revision(current.revision())?,
                ..current.clone()
            })
        }
        ProfileMutation::Retire => prepare_profile_retirement(
            client,
            current,
            command.expected_revision(),
            command.observed_at(),
        ),
    }
}

fn ensure_profile_observation(
    current: &AgentProfile,
    observed_at: TimestampMillis,
) -> Result<(), AgentProfileError> {
    if observed_at.get() < current.updated_at().get() {
        return Err(AgentProfileError::ProfileClockRegression {
            profile_id: current.id(),
            expected_at_least: current.updated_at().get(),
            observed: observed_at.get(),
        });
    }
    Ok(())
}

fn next_profile_revision(
    current: AgentProfileRevision,
) -> Result<AgentProfileRevision, AgentProfileError> {
    current
        .get()
        .checked_add(1)
        .ok_or(AgentProfileError::InvalidRevision(i64::MAX))
        .and_then(AgentProfileRevision::new)
}

fn prepare_profile_retirement(
    client: &mut impl GenericClient,
    profile: &AgentProfile,
    expected_revision: AgentProfileRevision,
    observed_at: TimestampMillis,
) -> Result<AgentProfile, AgentProfileError> {
    if profile.lifecycle_state() == AgentProfileLifecycleState::Retired {
        return Ok(profile.clone());
    }
    if profile.revision() != expected_revision {
        return Err(AgentProfileError::ProfileRevisionConflict {
            profile_id: profile.id(),
            expected: expected_revision.get(),
            actual: profile.revision().get(),
        });
    }
    ensure_profile_observation(profile, observed_at)?;
    let prof_bytes = profile.id().into_uuid().into_bytes();
    let live_runtimes: i64 = client
        .query_one(COUNT_LIVE_RUNTIME_SESSIONS_SQL, &[&prof_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .get(0);
    if live_runtimes > 0 {
        return Err(AgentProfileError::LiveRuntimeSessions(profile.id()));
    }
    let retired = AgentProfile {
        lifecycle_state: AgentProfileLifecycleState::Retired,
        updated_at: observed_at,
        revision: next_profile_revision(profile.revision())?,
        ..profile.clone()
    };
    Ok(retired)
}

fn update_profile(
    client: &mut impl GenericClient,
    profile: &AgentProfile,
    expected_revision: AgentProfileRevision,
) -> Result<(), AgentProfileError> {
    home_acceptance::ensure_unpinned(client, profile.id())?;
    let display_name = profile.display_name();
    let preferred_model = profile.preferred_model();
    let preferred_reasoning = profile.preferred_reasoning();
    let lifecycle_state = encode_lifecycle(profile.lifecycle_state());
    let updated_at = profile.updated_at().get();
    let revision = profile.revision().get();
    let prof_bytes = profile.id().into_uuid().into_bytes();
    let expected_rev = expected_revision.get();
    let changed = client
        .execute(
            UPDATE_PROFILE_SQL,
            &[
                &display_name,
                &preferred_model,
                &preferred_reasoning,
                &lifecycle_state,
                &updated_at,
                &revision,
                &prof_bytes.as_slice(),
                &expected_rev,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    if changed != 1 {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation update readback",
        ));
    }
    client
        .execute(DELETE_PROFILE_CAPABILITIES_SQL, &[&prof_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    for capability in profile.base_capabilities() {
        client
            .execute(
                INSERT_PROFILE_CAPABILITY_SQL,
                &[&prof_bytes.as_slice(), capability],
            )
            .map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
    }
    execution_preference::replace_for_profile(
        client,
        profile.id(),
        profile.execution_preference(),
    )?;
    let readback = load_profile(client, profile.id())?
        .ok_or(AgentProfileError::ProfileMissing(profile.id()))?;
    if readback != *profile {
        return Err(AgentProfileError::Corrupt(
            "Profile mutation update readback",
        ));
    }
    Ok(())
}

fn insert_profile(
    client: &mut impl GenericClient,
    profile: &AgentProfile,
) -> Result<(), AgentProfileError> {
    let prof_bytes = profile.id.into_uuid().into_bytes();
    let req_bytes = profile.request_id.into_bytes();
    let provider_family = encode_profile_provider(profile.provider_family);
    let lifecycle_state = encode_lifecycle(profile.lifecycle_state);
    let creation_origin = encode_origin(profile.creation_origin);
    let created_at = profile.created_at.get();
    let updated_at = profile.updated_at.get();
    let last_used_at = profile.last_used_at.map(TimestampMillis::get);
    let revision = profile.revision.get();
    client
        .execute(
            INSERT_PROFILE_SQL,
            &[
                &prof_bytes.as_slice(),
                &req_bytes.as_slice(),
                &profile.stable_name,
                &profile.display_name,
                &provider_family,
                &profile.preferred_model,
                &profile.preferred_reasoning,
                &lifecycle_state,
                &creation_origin,
                &created_at,
                &updated_at,
                &last_used_at,
                &revision,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    for capability in &profile.base_capabilities {
        client
            .execute(
                INSERT_PROFILE_CAPABILITY_SQL,
                &[&prof_bytes.as_slice(), capability],
            )
            .map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile catalog query",
                    &error,
                ))
            })?;
    }
    if let Some(preference) = profile.execution_preference() {
        execution_preference::insert_for_profile(client, profile.id, preference)?;
    }
    Ok(())
}

struct RawProfileRow {
    profile_id: Vec<u8>,
    request_id: Vec<u8>,
    stable_name: String,
    display_name: String,
    provider_family: i64,
    preferred_model: Option<String>,
    preferred_reasoning: Option<String>,
    lifecycle_state: i64,
    creation_origin: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    last_used_at_ms: Option<i64>,
    revision: i64,
}

fn raw_profile_from_row(row: &postgres::Row) -> RawProfileRow {
    RawProfileRow {
        profile_id: row.get(0),
        request_id: row.get(1),
        stable_name: row.get(2),
        display_name: row.get(3),
        provider_family: row.get(4),
        preferred_model: row.get(5),
        preferred_reasoning: row.get(6),
        lifecycle_state: row.get(7),
        creation_origin: row.get(8),
        created_at_ms: row.get(9),
        updated_at_ms: row.get(10),
        last_used_at_ms: row.get(11),
        revision: row.get(12),
    }
}

fn push_base_capability(
    capabilities: &mut Vec<String>,
    capability: String,
) -> Result<(), AgentProfileError> {
    if capabilities.len() >= MAX_CAPABILITIES {
        return Err(AgentProfileError::Corrupt(
            "agent profile capability count exceeded bound",
        ));
    }
    validate_text("capability", &capability, MAX_CAPABILITY_BYTES)?;
    capabilities.push(capability);
    Ok(())
}

fn decode_raw_profile_row(
    raw: RawProfileRow,
    base_capabilities: Vec<String>,
    execution_preference: Option<ExecutionPreference>,
) -> Result<AgentProfile, AgentProfileError> {
    let profile_id = decode_profile_id(&raw.profile_id, "profile_id")?;
    let request_id = decode_uuid("request_id", &raw.request_id)?;
    validate_text("stable_name", &raw.stable_name, MAX_PROFILE_NAME_BYTES)?;
    validate_text("display_name", &raw.display_name, MAX_PROFILE_NAME_BYTES)?;
    validate_optional_text(
        "preferred_model",
        raw.preferred_model.as_deref(),
        MAX_PROVIDER_PREFERENCE_BYTES,
    )?;
    validate_optional_text(
        "preferred_reasoning",
        raw.preferred_reasoning.as_deref(),
        MAX_PROVIDER_PREFERENCE_BYTES,
    )?;
    Ok(AgentProfile {
        id: profile_id,
        request_id,
        stable_name: raw.stable_name,
        display_name: raw.display_name,
        provider_family: decode_profile_provider(raw.provider_family)?,
        preferred_model: raw.preferred_model,
        preferred_reasoning: raw.preferred_reasoning,
        base_capabilities,
        execution_preference,
        lifecycle_state: decode_lifecycle(raw.lifecycle_state)?,
        creation_origin: decode_origin(raw.creation_origin)?,
        created_at: TimestampMillis::new(raw.created_at_ms)?,
        updated_at: TimestampMillis::new(raw.updated_at_ms)?,
        last_used_at: raw.last_used_at_ms.map(TimestampMillis::new).transpose()?,
        revision: AgentProfileRevision::new(raw.revision)?,
    })
}

fn encode_profile_id_bytes(profile_ids: &[AgentProfileId]) -> Vec<Vec<u8>> {
    profile_ids
        .iter()
        .map(|profile_id| profile_id.into_uuid().into_bytes().to_vec())
        .collect()
}

fn load_base_capabilities_by_ids(
    client: &mut impl GenericClient,
    profile_id_bytes: &[Vec<u8>],
) -> Result<BTreeMap<AgentProfileId, Vec<String>>, AgentProfileError> {
    let mut capabilities_by_profile: BTreeMap<AgentProfileId, Vec<String>> = BTreeMap::new();
    let rows = client
        .query(SELECT_PROFILE_CAPABILITIES_BY_IDS_SQL, &[&profile_id_bytes])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    for row in rows {
        let raw_id: Vec<u8> = row.get(0);
        let profile_id = decode_profile_id(&raw_id, "profile_id")?;
        let capability: String = row.get(1);
        push_base_capability(
            capabilities_by_profile.entry(profile_id).or_default(),
            capability,
        )?;
    }
    Ok(capabilities_by_profile)
}

fn assemble_profiles_batch(
    client: &mut impl GenericClient,
    raw_rows: Vec<RawProfileRow>,
) -> Result<Vec<AgentProfile>, AgentProfileError> {
    if raw_rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut ordered = Vec::with_capacity(raw_rows.len());
    let mut profile_ids = Vec::with_capacity(raw_rows.len());
    for raw in raw_rows {
        let profile_id = decode_profile_id(&raw.profile_id, "profile_id")?;
        profile_ids.push(profile_id);
        ordered.push((profile_id, raw));
    }
    let id_bytes = encode_profile_id_bytes(&profile_ids);
    let mut capabilities_by_profile = load_base_capabilities_by_ids(client, &id_bytes)?;
    let mut preferences_by_profile = execution_preference::load_for_profiles(client, &id_bytes)?;
    let mut profiles = Vec::with_capacity(ordered.len());
    for (profile_id, raw) in ordered {
        let base_capabilities = capabilities_by_profile
            .remove(&profile_id)
            .unwrap_or_default();
        let execution_preference = preferences_by_profile.remove(&profile_id);
        profiles.push(decode_raw_profile_row(
            raw,
            base_capabilities,
            execution_preference,
        )?);
    }
    Ok(profiles)
}

fn load_profiles_for_list(
    client: &mut impl GenericClient,
    sql_limit: i64,
) -> Result<Vec<AgentProfile>, AgentProfileError> {
    let raw_rows: Vec<RawProfileRow> = client
        .query(SELECT_PROFILES_FOR_LIST_SQL, &[&sql_limit])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .iter()
        .map(raw_profile_from_row)
        .collect();
    assemble_profiles_batch(client, raw_rows)
}

fn load_profiles_by_ids(
    client: &mut impl GenericClient,
    profile_ids: &[AgentProfileId],
) -> Result<Vec<AgentProfile>, AgentProfileError> {
    if profile_ids.is_empty() {
        return Ok(Vec::new());
    }
    let id_bytes = encode_profile_id_bytes(profile_ids);
    let raw_rows: Vec<RawProfileRow> = client
        .query(SELECT_PROFILES_BY_IDS_SQL, &[&id_bytes])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .iter()
        .map(raw_profile_from_row)
        .collect();
    assemble_profiles_batch(client, raw_rows)
}

fn load_profile(
    client: &mut impl GenericClient,
    id: AgentProfileId,
) -> Result<Option<AgentProfile>, AgentProfileError> {
    load_profile_with_sql(client, SELECT_PROFILE_BY_ID_SQL, id)
}

fn load_profile_for_update(
    client: &mut impl GenericClient,
    id: AgentProfileId,
) -> Result<Option<AgentProfile>, AgentProfileError> {
    load_profile_with_sql(client, SELECT_PROFILE_BY_ID_FOR_UPDATE_SQL, id)
}

fn load_profile_with_sql(
    client: &mut impl GenericClient,
    sql: &str,
    id: AgentProfileId,
) -> Result<Option<AgentProfile>, AgentProfileError> {
    let id_bytes = id.into_uuid().into_bytes();
    let raw = client
        .query_opt(sql, &[&id_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?
        .as_ref()
        .map(raw_profile_from_row);
    let Some(raw) = raw else {
        return Ok(None);
    };
    let mut capabilities = Vec::new();
    let rows = client
        .query(SELECT_PROFILE_CAPABILITIES_SQL, &[&id_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile catalog query",
                &error,
            ))
        })?;
    for row in rows {
        let capability: String = row.get(0);
        push_base_capability(&mut capabilities, capability)?;
    }
    let execution_preference = execution_preference::load_for_profile(client, id)?;
    decode_raw_profile_row(raw, capabilities, execution_preference).map(Some)
}

fn derive_operational_state(profile: &AgentProfile) -> AgentProfileOperationalState {
    if profile.lifecycle_state() == AgentProfileLifecycleState::Retired {
        return AgentProfileOperationalState::Retired;
    }
    // ChatGPT RuntimeSession states are preserved as historical evidence. No
    // provider adapter is registered to make Unbound or historical rows runnable.
    AgentProfileOperationalState::Offline
}

fn decode_profile_id(
    bytes: &[u8],
    field: &'static str,
) -> Result<AgentProfileId, AgentProfileError> {
    AgentProfileId::from_uuid(decode_uuid(field, bytes)?)
}

fn decode_uuid(field: &'static str, bytes: &[u8]) -> Result<Uuid, AgentProfileError> {
    if bytes.len() != UUID_BYTES {
        return Err(AgentProfileError::InvalidUuidLength {
            field,
            actual: bytes.len(),
            expected: UUID_BYTES,
        });
    }
    Uuid::from_slice(bytes).map_err(|source| AgentProfileError::Uuid { field, source })
}

const fn encode_profile_provider(value: AgentProfileProviderFamily) -> i64 {
    match value {
        AgentProfileProviderFamily::Unbound => 0,
        AgentProfileProviderFamily::ChatGpt => 1,
    }
}

fn decode_profile_provider(value: i64) -> Result<AgentProfileProviderFamily, AgentProfileError> {
    match value {
        0 => Ok(AgentProfileProviderFamily::Unbound),
        1 => Ok(AgentProfileProviderFamily::ChatGpt),
        _ => Err(AgentProfileError::Corrupt("invalid provider_family")),
    }
}

fn decode_provider(value: i64) -> Result<AgentProfileProviderFamily, AgentProfileError> {
    match value {
        1 => Ok(AgentProfileProviderFamily::ChatGpt),
        _ => Err(AgentProfileError::Corrupt("invalid provider_family")),
    }
}

const fn encode_lifecycle(value: AgentProfileLifecycleState) -> i64 {
    match value {
        AgentProfileLifecycleState::Active => 1,
        AgentProfileLifecycleState::Disabled => 2,
        AgentProfileLifecycleState::Retired => 3,
    }
}

fn decode_lifecycle(value: i64) -> Result<AgentProfileLifecycleState, AgentProfileError> {
    match value {
        1 => Ok(AgentProfileLifecycleState::Active),
        2 => Ok(AgentProfileLifecycleState::Disabled),
        3 => Ok(AgentProfileLifecycleState::Retired),
        _ => Err(AgentProfileError::Corrupt("invalid lifecycle_state")),
    }
}

const fn encode_runtime_state(value: AgentProfileRuntimeSessionState) -> i64 {
    match value {
        AgentProfileRuntimeSessionState::Provisioning => 1,
        AgentProfileRuntimeSessionState::Ready => 2,
        AgentProfileRuntimeSessionState::Active => 3,
        AgentProfileRuntimeSessionState::Suspending => 4,
        AgentProfileRuntimeSessionState::Offline => 5,
        AgentProfileRuntimeSessionState::Waking => 6,
        AgentProfileRuntimeSessionState::Failed => 7,
        AgentProfileRuntimeSessionState::Closed => 8,
    }
}

fn decode_runtime_state(value: i64) -> Result<AgentProfileRuntimeSessionState, AgentProfileError> {
    match value {
        1 => Ok(AgentProfileRuntimeSessionState::Provisioning),
        2 => Ok(AgentProfileRuntimeSessionState::Ready),
        3 => Ok(AgentProfileRuntimeSessionState::Active),
        4 => Ok(AgentProfileRuntimeSessionState::Suspending),
        5 => Ok(AgentProfileRuntimeSessionState::Offline),
        6 => Ok(AgentProfileRuntimeSessionState::Waking),
        7 => Ok(AgentProfileRuntimeSessionState::Failed),
        8 => Ok(AgentProfileRuntimeSessionState::Closed),
        _ => Err(AgentProfileError::Corrupt(
            "invalid provider Runtime Session state",
        )),
    }
}

const fn encode_origin(value: AgentProfileCreationOrigin) -> i64 {
    match value {
        AgentProfileCreationOrigin::UserManual => 1,
        AgentProfileCreationOrigin::AgentRequest => 2,
        AgentProfileCreationOrigin::Imported => 3,
        AgentProfileCreationOrigin::SystemBootstrap => 4,
    }
}

fn decode_origin(value: i64) -> Result<AgentProfileCreationOrigin, AgentProfileError> {
    match value {
        1 => Ok(AgentProfileCreationOrigin::UserManual),
        2 => Ok(AgentProfileCreationOrigin::AgentRequest),
        3 => Ok(AgentProfileCreationOrigin::Imported),
        4 => Ok(AgentProfileCreationOrigin::SystemBootstrap),
        _ => Err(AgentProfileError::Corrupt("invalid creation_origin")),
    }
}

/// Fail-closed Agent Profile validation and persistence errors.
#[derive(Debug, Error)]
pub enum AgentProfileError {
    #[error("PostgreSQL profile store error: {0}")]
    Postgres(String),
    #[error("PostgreSQL profile store URL is invalid")]
    InvalidDatabaseUrl,
    #[error("Agent Profile catalog schema version {0} is unsupported")]
    UnsupportedSchemaVersion(i32),
    #[error("provider RuntimeSession support is retired")]
    ProviderRetired,
    #[error(transparent)]
    Timestamp(#[from] forge_domain::TimestampMillisError),
    #[error("Agent Profile identity field is invalid: {0}")]
    InvalidIdentity(&'static str),
    #[error("Agent Profile revision must be positive, got {0}")]
    InvalidRevision(i64),
    #[error(
        "Agent Profile revision conflict for {profile_id:?}: expected {expected}, actual {actual}"
    )]
    ProfileRevisionConflict {
        profile_id: AgentProfileId,
        expected: i64,
        actual: i64,
    },
    #[error(
        "Agent Profile deletion timestamp regressed for {profile_id:?}: expected at least {expected_at_least}, observed {observed}"
    )]
    ProfileClockRegression {
        profile_id: AgentProfileId,
        expected_at_least: i64,
        observed: i64,
    },
    #[error(
        "Agent Profile has live provider Runtime Sessions; close them before retirement: {0:?}"
    )]
    LiveRuntimeSessions(AgentProfileId),
    #[error("Agent Profile is pinned by an unresolved Home acceptance")]
    HomeAcceptanceProfilePinned,
    #[error("Home Profile acceptance conflicts with current Profile owner state")]
    HomeAcceptanceProfileConflict,
    #[error("Home Profile acceptance pending-page bound is invalid")]
    HomeAcceptanceProfilePageLimit,
    #[error("Home Profile acceptance {acceptance_id} commit is unconfirmed: {detail}")]
    HomeAcceptanceProfileCommitUnconfirmed { acceptance_id: Uuid, detail: String },
    #[error("Home Profile acceptance {acceptance_id} committed but catalog readback is required")]
    HomeAcceptanceProfileReadbackRequired {
        acceptance_id: Uuid,
        #[source]
        source: Box<AgentProfileError>,
    },
    #[error("Agent Profile text field {field} has {actual} bytes; expected 1..={maximum}")]
    InvalidText {
        field: &'static str,
        actual: usize,
        maximum: usize,
    },
    #[error("Agent Profile has {actual} capabilities; maximum is {maximum}")]
    TooManyCapabilities { actual: usize, maximum: usize },
    #[error("Agent Profile capability tags must be unique")]
    DuplicateCapability,
    #[error("Agent Profile Runtime Session identity already exists: {0}")]
    RuntimeSessionIdConflict(AgentProfileRuntimeSessionId),
    #[error("Agent Profile Runtime Session was not found: {0}")]
    RuntimeSessionMissing(AgentProfileRuntimeSessionId),
    #[error("Agent Profile Runtime Session create request {0} conflicts with committed replay")]
    RuntimeSessionReplayConflict(Uuid),
    #[error("retired Agent Profile cannot create a new Runtime Session: {0}")]
    RuntimeSessionProfileRetired(AgentProfileId),
    #[error(
        "Agent Profile {profile_id:?} is not active for fresh admission (state: {lifecycle_state:?})"
    )]
    ProfileNotActive {
        profile_id: AgentProfileId,
        lifecycle_state: AgentProfileLifecycleState,
    },
    #[error("Agent Profile deletion request {0} conflicts with its committed request")]
    ProfileDeletionRequestReplayConflict(Uuid),
    #[error("Agent Profile deletion intent is missing: {0}")]
    ProfileDeletionIntentMissing(Uuid),
    #[error("Agent Profile {profile_id} already has deletion request {request_id}")]
    ProfileDeletionAlreadyRequested {
        profile_id: AgentProfileId,
        request_id: Uuid,
    },
    #[error("Agent Profile deletion manifest is missing: {0}")]
    ProfileDeletionManifestMissing(Uuid),
    #[error("Agent Profile deletion manifest replay conflicts for request {0}")]
    ProfileDeletionManifestReplayConflict(Uuid),
    #[error("Profile deletion targets are frozen for new conversation identities: {0}")]
    ProfileDeletionTargetsFrozen(AgentProfileId),
    #[error(
        "Agent Profile deletion intent page limit must be between 1 and {maximum}, got {actual}"
    )]
    ProfileDeletionIntentPageLimit { actual: u32, maximum: usize },
    #[error(
        "Agent Profile deletion runtime entry page limit must be between 1 and {maximum}, got {actual}"
    )]
    ProfileDeletionEntryPageLimit { actual: u32, maximum: usize },
    #[error(
        "Agent Profile Runtime Session revision conflict: expected {expected:?}, actual {actual:?}"
    )]
    RuntimeSessionRevisionConflict {
        expected: AgentProfileRuntimeSessionRevision,
        actual: AgentProfileRuntimeSessionRevision,
    },
    #[error("Agent Profile Runtime Session transition is invalid: {from:?} -> {to:?}")]
    RuntimeSessionTransition {
        from: AgentProfileRuntimeSessionState,
        to: AgentProfileRuntimeSessionState,
    },
    #[error("Agent Profile Runtime Session provider conversation identity is required")]
    RuntimeSessionIdentityRequired,
    #[error("Agent Profile Runtime Session provider conversation identity is already in use")]
    RuntimeSessionConversationConflict,
    #[error("Agent Profile Runtime Session observation time regressed")]
    RuntimeSessionClockRegression,
    #[error("Agent Profile Runtime Session revision overflow")]
    RuntimeSessionRevisionOverflow,
    #[error(
        "Agent Profile Runtime Session page limit must be between 1 and {maximum}, got {actual}"
    )]
    RuntimeSessionPageLimit { actual: u32, maximum: usize },
    #[error("Agent Profile resolution claim request {0} conflicts with its committed binding")]
    ResolutionClaimReplayConflict(Uuid),
    #[error("Agent Profile resolution claim conflicts with active Profile reservation: {0}")]
    ResolutionClaimConflict(AgentProfileId),
    #[error("Agent Profile resolution claim batch has {0} entries; maximum is 4")]
    ResolutionClaimBatchBound(usize),
    #[error("Agent Profile resolution claim batch contains a duplicate slot or Profile")]
    ResolutionClaimBatchConflict,
    #[error("Agent Profile catalog is missing or has invalid schema object {0}")]
    Schema(&'static str),
    #[error("Agent Profile catalog integrity check failed")]
    Integrity,
    #[error("Agent Profile identity already exists: {0}")]
    ProfileIdConflict(AgentProfileId),
    #[error("Agent Profile was not found: {0}")]
    ProfileMissing(AgentProfileId),
    #[error("Agent Profile create request {0} conflicts with the committed replay binding")]
    ReplayConflict(Uuid),
    #[error("Agent Profile mutation request {0} conflicts with the committed replay binding")]
    ProfileMutationReplayConflict(Uuid),
    #[error(
        "Agent Profile mutation {request_id} for {profile_id} commit is unconfirmed; read back the same request identity: {detail}"
    )]
    ProfileMutationCommitUnconfirmed {
        request_id: Uuid,
        profile_id: AgentProfileId,
        detail: String,
    },
    #[error("Agent Profile logical Session link request {0} conflicts with its committed binding")]
    LogicalSessionReplayConflict(Uuid),
    #[error(
        "logical Session {session_id} is already linked to Profile {existing_profile_id}, not requested Profile {requested_profile_id}"
    )]
    LogicalSessionProfileConflict {
        session_id: forge_domain::AgentSessionId,
        existing_profile_id: AgentProfileId,
        requested_profile_id: AgentProfileId,
    },
    #[error("Agent Profile persisted UUID field {field} has {actual} bytes; expected {expected}")]
    InvalidUuidLength {
        field: &'static str,
        actual: usize,
        expected: usize,
    },
    #[error("Agent Profile persisted UUID field {field} is invalid")]
    Uuid {
        field: &'static str,
        #[source]
        source: uuid::Error,
    },
    #[error("Agent Profile persisted state is corrupt: {0}")]
    Corrupt(&'static str),
}

impl From<PgWorkerError> for AgentProfileError {
    fn from(error: PgWorkerError) -> Self {
        match error {
            PgWorkerError::InvalidDatabaseUrl => Self::InvalidDatabaseUrl,
            other => Self::Postgres(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_postgres::TestPostgresSchema;
    use std::error::Error;

    fn database(_name: &str) -> Result<(String, TestPostgresSchema), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        Ok((schema.database_url().to_owned(), schema))
    }

    fn database_with_cleanup(name: &str) -> Result<(String, TestPostgresSchema), Box<dyn Error>> {
        database(name)
    }

    fn command(
        proposed: u128,
        request: u128,
        stable_name: &str,
    ) -> Result<CreateAgentProfile, Box<dyn Error>> {
        Ok(CreateAgentProfile::new(
            AgentProfileId::from_uuid(Uuid::from_u128(proposed))?,
            Uuid::from_u128(request),
            stable_name.to_owned(),
            format!("{stable_name} display"),
            Some("gpt-6-luna".to_owned()),
            Some("max".to_owned()),
            vec!["backend".to_owned(), "rust".to_owned()],
            AgentProfileCreationOrigin::UserManual,
            TimestampMillis::new(10)?,
        )?)
    }

    fn configuration(display_name: &str) -> Result<ProfileConfiguration, Box<dyn Error>> {
        Ok(ProfileConfiguration::new(
            display_name.to_owned(),
            Some("gpt-6-luna".to_owned()),
            Some("max".to_owned()),
            vec!["backend".to_owned(), "rust".to_owned()],
        )?)
    }

    fn mutation_command(
        profile: &AgentProfile,
        request: u128,
        operation: ProfileMutation,
        observed_at: i64,
    ) -> Result<ProfileMutationCommand, Box<dyn Error>> {
        Ok(ProfileMutationCommand::new(
            Uuid::from_u128(request),
            profile.id(),
            profile.revision(),
            operation,
            TimestampMillis::new(observed_at)?,
        )?)
    }

    fn historical_chatgpt_profile(
        profile_id: AgentProfileId,
        request_id: Uuid,
        stable_name: &str,
    ) -> Result<AgentProfile, Box<dyn Error>> {
        Ok(AgentProfile {
            id: profile_id,
            request_id,
            stable_name: stable_name.to_owned(),
            display_name: format!("{stable_name} display"),
            provider_family: AgentProfileProviderFamily::ChatGpt,
            preferred_model: Some("gpt-6-luna".to_owned()),
            preferred_reasoning: Some("max".to_owned()),
            base_capabilities: vec!["backend".to_owned(), "rust".to_owned()],
            execution_preference: None,
            lifecycle_state: AgentProfileLifecycleState::Active,
            creation_origin: AgentProfileCreationOrigin::UserManual,
            created_at: TimestampMillis::new(10)?,
            updated_at: TimestampMillis::new(10)?,
            last_used_at: None,
            revision: AgentProfileRevision::new(1)?,
        })
    }

    #[test]
    fn fresh_runtime_session_creation_is_rejected_without_persisting_a_row()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("retired-runtime-session-create")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let profile = catalog.create_profile(&command(0xF711, 0xF712, "unbound-profile")?)?;
        let runtime_id = AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xF713))?;
        let create = CreateAgentProfileRuntimeSession::new(
            runtime_id,
            Uuid::from_u128(0xF714),
            profile.profile().id(),
            AgentProfileProviderFamily::ChatGpt,
            TimestampMillis::new(30)?,
        )?;

        assert!(matches!(
            catalog.create_runtime_session(&create),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.runtime_session(runtime_id)?, None);
        assert_eq!(
            catalog
                .runtime_session_history(profile.profile().id())?
                .sessions(),
            []
        );
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn legacy_provider_deletion_intent_and_manifest_writes_are_retired()
    -> Result<(), Box<dyn Error>> {
        let (url, _schema) = database("legacy-provider-deletion-writes")?;
        let mut catalog = AgentProfileCatalog::open(&url)?;
        let active = historical_chatgpt_profile(
            AgentProfileId::from_uuid(Uuid::from_u128(0xF731))?,
            Uuid::from_u128(0xF732),
            "legacy-active-profile",
        )?;
        let disabled = historical_chatgpt_profile(
            AgentProfileId::from_uuid(Uuid::from_u128(0xF733))?,
            Uuid::from_u128(0xF734),
            "legacy-disabled-profile",
        )?;
        let existing_intent_id = Uuid::from_u128(0xF735);
        let active_seed = active.clone();
        let disabled_seed = disabled.clone();
        catalog
            .worker
            .exec(move |client| -> Result<(), AgentProfileError> {
                let mut transaction = client
                    .transaction()
                    .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
                for profile in [&active_seed, &disabled_seed] {
                    insert_profile(&mut transaction, profile)?;
                    insert_profile_mutation_receipt(
                        &mut transaction,
                        profile.request_id(),
                        None,
                        ProfileMutationKind::OriginalCreate,
                        profile,
                    )?;
                }
                let disabled_bytes = disabled_seed.id().into_uuid().into_bytes();
                let intent_bytes = existing_intent_id.into_bytes();
                transaction
                .execute(
                    "UPDATE agent_profiles SET lifecycle_state = 2, updated_at_ms = 20, revision = 2
                     WHERE profile_id = $1",
                    &[&disabled_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
                transaction
                    .execute(
                        "INSERT INTO agent_profile_deletion_requests(
                        request_id, profile_id, expected_profile_revision,
                        barrier_profile_revision, requested_at_ms
                     ) VALUES($1, $2, 1, 2, 20)",
                        &[&intent_bytes.as_slice(), &disabled_bytes.as_slice()],
                    )
                    .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
                transaction
                    .commit()
                    .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
                Ok(())
            })?;

        let fresh_request_id = Uuid::from_u128(0xF736);
        assert!(matches!(
            catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
                fresh_request_id,
                active.id(),
                active.revision(),
                TimestampMillis::new(11)?,
            )?),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.profile_deletion_intent(fresh_request_id)?, None);
        assert!(matches!(
            catalog.freeze_profile_deletion_targets(
                existing_intent_id,
                AgentProfileRevision::new(2)?,
                TimestampMillis::new(30)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.profile_deletion_manifest(existing_intent_id)?, None);
        Ok(())
    }

    #[test]
    fn new_profiles_and_create_receipts_use_unbound_provider_metadata() -> Result<(), Box<dyn Error>>
    {
        let (path, root) = database("unbound-profile-metadata")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xF721, 0xF722, "new-unbound-profile")?)?;
        assert!(created.created());
        assert_eq!(
            created.profile().provider_family(),
            AgentProfileProviderFamily::Unbound
        );
        let receipt = catalog
            .mutation_receipt(created.profile().request_id())?
            .ok_or("new Profile create receipt missing")?;
        assert_eq!(
            receipt.profile().provider_family(),
            AgentProfileProviderFamily::Unbound
        );
        let profile_id = created.profile().id();
        drop(catalog);

        let reopened = AgentProfileCatalog::open(&path)?;
        assert_eq!(
            reopened
                .resolve(profile_id)?
                .map(|profile| profile.provider_family()),
            Some(AgentProfileProviderFamily::Unbound)
        );
        assert_eq!(
            reopened
                .mutation_receipt(Uuid::from_u128(0xF722))?
                .map(|receipt| receipt.profile().provider_family()),
            Some(AgentProfileProviderFamily::Unbound)
        );
        drop(reopened);
        drop(root);
        Ok(())
    }

    fn prepare_ready_runtime(
        catalog: &mut AgentProfileCatalog,
        profile_id: AgentProfileId,
    ) -> Result<(AgentProfileRuntimeSessionId, AgentProfileRuntimeSession), Box<dyn Error>> {
        let runtime_id = AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xA010))?;
        let ready = seed_historical_runtime_session(
            catalog,
            HistoricalRuntimeFixture {
                profile_id,
                runtime_id,
                request_id: Uuid::from_u128(0xA011),
                conversation_id: Some("conversation-a".to_owned()),
                state: AgentProfileRuntimeSessionState::Ready,
                opened_at: TimestampMillis::new(20)?,
                last_seen_at: TimestampMillis::new(21)?,
                closed_at: None,
                revision: 2,
            },
        )?;
        let replay = catalog.create_runtime_session(&CreateAgentProfileRuntimeSession::new(
            AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xA012))?,
            Uuid::from_u128(0xA011),
            profile_id,
            AgentProfileProviderFamily::ChatGpt,
            TimestampMillis::new(20)?,
        )?)?;
        assert!(!replay.created());
        assert_eq!(replay.session(), &ready);
        let replay_ready = catalog.confirm_runtime_session_ready(
            runtime_id,
            AgentProfileRuntimeSessionRevision::new(1)?,
            "conversation-a",
            TimestampMillis::new(21)?,
        )?;
        assert_eq!(replay_ready.revision(), ready.revision());
        assert_eq!(
            catalog.operational_state(profile_id)?,
            Some(AgentProfileOperationalState::Offline)
        );
        Ok((runtime_id, ready))
    }

    fn resolved_profile_and_state(
        catalog: &AgentProfileCatalog,
        profile_id: AgentProfileId,
    ) -> Result<Option<(AgentProfile, AgentProfileOperationalState)>, AgentProfileError> {
        let Some(profile) = catalog.resolve(profile_id)? else {
            return Ok(None);
        };
        let state = catalog
            .operational_state(profile_id)?
            .ok_or(AgentProfileError::ProfileMissing(profile_id))?;
        Ok(Some((profile, state)))
    }

    fn assert_combined_profile_state(
        catalog: &AgentProfileCatalog,
        profile_id: AgentProfileId,
        expected_state: AgentProfileOperationalState,
    ) -> Result<(), Box<dyn Error>> {
        let existing = resolved_profile_and_state(catalog, profile_id)?;
        assert_eq!(
            existing.as_ref().map(|(_, state)| *state),
            Some(expected_state)
        );
        assert_eq!(
            catalog.resolve_with_operational_state(profile_id)?,
            existing
        );
        Ok(())
    }

    #[test]
    fn historical_runtime_states_project_unavailable_and_reject_fresh_transitions()
    -> Result<(), Box<dyn Error>> {
        let (path, _root) = database_with_cleanup("profile-state-projection")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xA101, 0xA102, "state-projection")?)?;
        let profile_id = created.profile().id();
        let initial = resolved_profile_and_state(&catalog, profile_id)?;
        assert_eq!(
            initial,
            Some((
                created.profile().clone(),
                AgentProfileOperationalState::Offline,
            ))
        );
        assert_eq!(catalog.resolve_with_operational_state(profile_id)?, initial);

        let (ready_id, ready) = prepare_ready_runtime(&mut catalog, profile_id)?;
        let failed_id = AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xA103))?;
        let failed = seed_historical_runtime_session(
            &mut catalog,
            HistoricalRuntimeFixture {
                profile_id,
                runtime_id: failed_id,
                request_id: Uuid::from_u128(0xA104),
                conversation_id: None,
                state: AgentProfileRuntimeSessionState::Failed,
                opened_at: TimestampMillis::new(30)?,
                last_seen_at: TimestampMillis::new(31)?,
                closed_at: None,
                revision: 1,
            },
        )?;
        assert_eq!(failed.state(), AgentProfileRuntimeSessionState::Failed);
        assert_combined_profile_state(&catalog, profile_id, AgentProfileOperationalState::Offline)?;
        assert!(matches!(
            catalog.transition_runtime_session(
                ready_id,
                ready.revision(),
                AgentProfileRuntimeSessionState::Active,
                TimestampMillis::new(32)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert!(matches!(
            catalog.transition_runtime_session(
                failed_id,
                failed.revision(),
                AgentProfileRuntimeSessionState::Closed,
                TimestampMillis::new(33)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.runtime_session(ready_id)?, Some(ready));
        assert_eq!(catalog.runtime_session(failed_id)?, Some(failed));
        assert!(matches!(
            catalog.retire_profile(
            profile_id,
            created.profile().revision(),
            TimestampMillis::new(34)?,
            ),
            Err(AgentProfileError::LiveRuntimeSessions(id)) if id == profile_id
        ));

        let no_runtime_profile = catalog
            .create_profile(&command(0xA106, 0xA107, "retired-without-runtime")?)?
            .profile()
            .clone();
        let _retired = catalog.retire_profile(
            no_runtime_profile.id(),
            no_runtime_profile.revision(),
            TimestampMillis::new(35)?,
        )?;
        assert_combined_profile_state(
            &catalog,
            no_runtime_profile.id(),
            AgentProfileOperationalState::Retired,
        )?;

        let missing_id = AgentProfileId::from_uuid(Uuid::from_u128(0xA105))?;
        let missing = resolved_profile_and_state(&catalog, missing_id)?;
        assert_eq!(missing, None);
        assert_eq!(catalog.resolve_with_operational_state(missing_id)?, missing);
        drop(catalog);
        Ok(())
    }

    #[test]
    fn retired_profile_state_short_circuits_runtime_session_storage() -> Result<(), Box<dyn Error>>
    {
        let (path, schema) = database_with_cleanup("retired-profile-state-short-circuit")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xA111, 0xA112, "retired-state")?)?;
        let profile_id = created.profile().id();
        let _retired = catalog.retire_profile(
            profile_id,
            created.profile().revision(),
            TimestampMillis::new(11)?,
        )?;
        schema.exec_sql("DROP TABLE agent_profile_runtime_sessions CASCADE")?;

        assert_combined_profile_state(&catalog, profile_id, AgentProfileOperationalState::Retired)?;
        drop(catalog);
        Ok(())
    }

    #[test]
    fn profile_state_projection_preserves_corrupt_profile_decode_failure()
    -> Result<(), Box<dyn Error>> {
        let (path, _schema) = database_with_cleanup("corrupt-profile-state-projection")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xA121, 0xA122, "corrupt-state")?)?;
        let profile_id = created.profile().id();
        let profile_bytes = profile_id.into_uuid().into_bytes();
        catalog.worker.exec(move |client| -> Result<(), AgentProfileError> {
            client
                .batch_execute(
                    "ALTER TABLE agent_profiles DROP CONSTRAINT agent_profiles_lifecycle_state_check",
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            client
                .execute(
                    "UPDATE agent_profiles SET lifecycle_state = 99 WHERE profile_id = $1",
                    &[&profile_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            Ok(())
        })?;

        assert!(matches!(
            resolved_profile_and_state(&catalog, profile_id),
            Err(AgentProfileError::Corrupt("invalid lifecycle_state"))
        ));
        assert!(matches!(
            catalog.resolve_with_operational_state(profile_id),
            Err(AgentProfileError::Corrupt("invalid lifecycle_state"))
        ));
        drop(catalog);
        Ok(())
    }

    #[test]
    #[ignore = "manual isolated-catalog read workload measurement"]
    fn profile_catalog_read_workload_1_32_256() -> Result<(), Box<dyn Error>> {
        let (path, _root) = database_with_cleanup("profile-read-workload")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let mut profile_ids = Vec::with_capacity(256);
        for index in 0..256_u128 {
            let create = command(
                0xA300 + index,
                0xA600 + index,
                &format!("read-workload-{index}"),
            )?;
            let created = catalog.create_profile(&create)?;
            profile_ids.push(created.profile().id());
        }

        for count in [1, 32, 256] {
            let selected = &profile_ids[..count];
            for _ in 0..2 {
                for profile_id in selected {
                    std::hint::black_box(
                        resolved_profile_and_state(&catalog, *profile_id)?
                            .ok_or(AgentProfileError::ProfileMissing(*profile_id))?,
                    );
                    std::hint::black_box(
                        catalog
                            .resolve_with_operational_state(*profile_id)?
                            .ok_or(AgentProfileError::ProfileMissing(*profile_id))?,
                    );
                }
            }
            let old_started = std::time::Instant::now();
            for _ in 0..20 {
                for profile_id in selected {
                    std::hint::black_box(
                        resolved_profile_and_state(&catalog, *profile_id)?
                            .ok_or(AgentProfileError::ProfileMissing(*profile_id))?,
                    );
                }
            }
            let old_elapsed_us = old_started.elapsed().as_micros();
            let combined_started = std::time::Instant::now();
            for _ in 0..20 {
                for profile_id in selected {
                    std::hint::black_box(
                        catalog
                            .resolve_with_operational_state(*profile_id)?
                            .ok_or(AgentProfileError::ProfileMissing(*profile_id))?,
                    );
                }
            }
            eprintln!(
                "profile_catalog_read_workload profiles={count} iterations=20 old_elapsed_us={old_elapsed_us} combined_elapsed_us={}",
                combined_started.elapsed().as_micros()
            );
        }

        drop(catalog);
        Ok(())
    }

    #[test]
    fn native_runtime_mutations_are_retired_and_historical_rows_remain_readable()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("runtime-state")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let profile = catalog.create_profile(&command(0xA001, 0xA002, "reusable-agent")?)?;
        let profile_id = profile.profile().id();
        assert_eq!(
            catalog.operational_state(profile_id)?,
            Some(AgentProfileOperationalState::Offline)
        );
        let fresh_id = AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xA020))?;
        let fresh = CreateAgentProfileRuntimeSession::new(
            fresh_id,
            Uuid::from_u128(0xA021),
            profile_id,
            AgentProfileProviderFamily::ChatGpt,
            TimestampMillis::new(30)?,
        )?;
        assert!(matches!(
            catalog.create_runtime_session(&fresh),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.runtime_session(fresh_id)?, None);

        let (runtime_id, ready) = prepare_ready_runtime(&mut catalog, profile_id)?;
        let replay = catalog.create_runtime_session(&CreateAgentProfileRuntimeSession::new(
            AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xA022))?,
            Uuid::from_u128(0xA011),
            profile_id,
            AgentProfileProviderFamily::ChatGpt,
            TimestampMillis::new(20)?,
        )?)?;
        assert!(!replay.created());
        assert_eq!(replay.session(), &ready);
        assert!(matches!(
            catalog.confirm_runtime_session_ready(
                runtime_id,
                AgentProfileRuntimeSessionRevision::new(1)?,
                "conversation-a",
                TimestampMillis::new(31)?,
            ),
            Ok(session) if session == ready
        ));
        assert_eq!(
            catalog.confirm_existing_runtime_wake_observed(
                runtime_id,
                AgentProfileRuntimeSessionRevision::new(1)?,
                "conversation-a",
                TimestampMillis::new(32)?,
            )?,
            ready
        );
        assert!(matches!(
            catalog.transition_runtime_session(
                runtime_id,
                ready.revision(),
                AgentProfileRuntimeSessionState::Active,
                TimestampMillis::new(33)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert!(matches!(
            catalog.transition_runtime_session(
                runtime_id,
                ready.revision(),
                AgentProfileRuntimeSessionState::Closed,
                TimestampMillis::new(34)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.runtime_session(runtime_id)?, Some(ready.clone()));
        assert!(matches!(
            catalog.retire_profile(
                profile_id,
                profile.profile().revision(),
                TimestampMillis::new(35)?,
            ),
            Err(AgentProfileError::LiveRuntimeSessions(id)) if id == profile_id
        ));
        let history = catalog.runtime_session_history(profile_id)?;
        assert_eq!(history.sessions(), [ready]);
        assert!(!history.truncated());
        drop(catalog);
        drop(root);
        Ok(())
    }

    fn inventory_ready_runtime(
        catalog: &mut AgentProfileCatalog,
        profile: AgentProfileId,
        runtime: u128,
        request: u128,
        conversation: &str,
        opened_at: i64,
        confirmed_at: i64,
    ) -> Result<AgentProfileRuntimeSession, Box<dyn Error>> {
        let id = AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(runtime))?;
        Ok(seed_historical_runtime_session(
            catalog,
            HistoricalRuntimeFixture {
                profile_id: profile,
                runtime_id: id,
                request_id: Uuid::from_u128(request),
                conversation_id: Some(conversation.to_owned()),
                state: AgentProfileRuntimeSessionState::Ready,
                opened_at: TimestampMillis::new(opened_at)?,
                last_seen_at: TimestampMillis::new(confirmed_at)?,
                closed_at: None,
                revision: 2,
            },
        )?)
    }

    fn seed_runtime_inventory(
        catalog: &mut AgentProfileCatalog,
        profile_id: AgentProfileId,
        other_profile_id: AgentProfileId,
    ) -> Result<(), Box<dyn Error>> {
        for index in 0..2_u128 {
            let _ = inventory_ready_runtime(
                catalog,
                other_profile_id,
                0xE080 + index,
                0xE280 + index,
                &format!("other-profile-conversation-{index}"),
                10 + i64::try_from(index)?,
                20 + i64::try_from(index)?,
            )?;
        }
        for index in 0..35_u128 {
            let (state, last_seen_at, closed_at) = match index {
                0 => (
                    AgentProfileRuntimeSessionState::Closed,
                    300 + i64::try_from(index)?,
                    Some(300 + i64::try_from(index)?),
                ),
                1 => (
                    AgentProfileRuntimeSessionState::Failed,
                    300 + i64::try_from(index)?,
                    None,
                ),
                _ => (
                    AgentProfileRuntimeSessionState::Ready,
                    200 + i64::try_from(index)?,
                    None,
                ),
            };
            let _ = seed_historical_runtime_session(
                catalog,
                HistoricalRuntimeFixture {
                    profile_id,
                    runtime_id: AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(
                        0xE100 + index,
                    ))?,
                    request_id: Uuid::from_u128(0xE300 + index),
                    conversation_id: Some(format!("primary-profile-conversation-{index}")),
                    state,
                    opened_at: TimestampMillis::new(100 + i64::try_from(index)?)?,
                    last_seen_at: TimestampMillis::new(last_seen_at)?,
                    closed_at: closed_at.map(TimestampMillis::new).transpose()?,
                    revision: 3,
                },
            )?;
        }
        Ok(())
    }

    fn assert_runtime_inventory_page_contract(
        catalog: &AgentProfileCatalog,
        profile_id: AgentProfileId,
    ) -> Result<(), Box<dyn Error>> {
        let first = catalog.runtime_sessions_page(profile_id, None, 32)?;
        assert_eq!(first.sessions().len(), 32);
        assert_eq!(
            first.sessions()[0].id().into_uuid(),
            Uuid::from_u128(0xE100)
        );
        assert!(
            first
                .sessions()
                .windows(2)
                .all(|pair| pair[0].id() < pair[1].id())
        );
        let cursor = first.next_runtime_id().ok_or("missing next-page cursor")?;
        assert_eq!(
            Some(cursor),
            first.sessions().last().map(AgentProfileRuntimeSession::id)
        );

        let second = catalog.runtime_sessions_page(profile_id, Some(cursor), 32)?;
        assert_eq!(second.sessions().len(), 3);
        assert_eq!(second.next_runtime_id(), None);
        assert!(
            second
                .sessions()
                .windows(2)
                .all(|pair| pair[0].id() < pair[1].id())
        );

        let sessions = first
            .sessions()
            .iter()
            .chain(second.sessions())
            .collect::<Vec<_>>();
        assert_eq!(sessions.len(), 35);
        assert!(
            sessions
                .iter()
                .all(|session| session.profile_id() == profile_id)
        );
        assert_eq!(sessions[0].state(), AgentProfileRuntimeSessionState::Closed);
        assert_eq!(
            sessions[0].provider_conversation_id(),
            Some("primary-profile-conversation-0")
        );
        assert_eq!(sessions[1].state(), AgentProfileRuntimeSessionState::Failed);
        assert_eq!(
            sessions[1].provider_conversation_id(),
            Some("primary-profile-conversation-1")
        );
        assert!(matches!(
            catalog.runtime_sessions_page(profile_id, None, 0),
            Err(AgentProfileError::RuntimeSessionPageLimit { .. })
        ));
        Ok(())
    }

    #[test]
    fn runtime_session_inventory_pages_all_states_by_profile_and_uuid() -> Result<(), Box<dyn Error>>
    {
        let (path, root) = database("runtime-inventory-page")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let profile_id = catalog
            .create_profile(&command(0xE101, 0xE201, "runtime-inventory-primary")?)?
            .profile()
            .id();
        let other_profile_id = catalog
            .create_profile(&command(0xE102, 0xE202, "runtime-inventory-other")?)?
            .profile()
            .id();

        seed_runtime_inventory(&mut catalog, profile_id, other_profile_id)?;
        assert_runtime_inventory_page_contract(&catalog, profile_id)?;

        drop(catalog);
        drop(root);
        Ok(())
    }

    fn assert_retired_deletion_clock(
        catalog: &mut AgentProfileCatalog,
    ) -> Result<(), Box<dyn Error>> {
        let other = catalog
            .create_profile(&command(0xD560, 0xD561, "retired-deletion")?)?
            .profile()
            .clone();
        let retired =
            catalog.retire_profile(other.id(), other.revision(), TimestampMillis::new(23)?)?;
        let retired_intent = catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
            Uuid::from_u128(0xD564),
            retired.id(),
            retired.revision(),
            TimestampMillis::new(100)?,
        )?)?;
        assert_eq!(
            retired_intent.barrier_profile_revision(),
            retired.revision()
        );
        assert!(matches!(
            catalog.freeze_profile_deletion_targets(
                retired_intent.request_id(),
                retired.revision(),
                TimestampMillis::new(50)?,
            ),
            Err(AgentProfileError::ProfileClockRegression {
                profile_id: id,
                expected_at_least: 100,
                observed: 50,
            }) if id == retired.id()
        ));
        let retired_manifest = catalog.freeze_profile_deletion_targets(
            retired_intent.request_id(),
            retired.revision(),
            TimestampMillis::new(120)?,
        )?;
        assert_eq!(retired_manifest.frozen_at(), TimestampMillis::new(120)?);
        assert!(matches!(
            catalog.finish_profile_deletion(
                retired_intent.request_id(),
                TimestampMillis::new(50)?,
            ),
            Err(AgentProfileError::ProfileClockRegression {
                profile_id: id,
                expected_at_least: 120,
                observed: 50,
            }) if id == retired.id()
        ));
        let retired_completed = catalog
            .finish_profile_deletion(retired_intent.request_id(), TimestampMillis::new(121)?)?;
        assert_eq!(
            retired_completed.completed_at(),
            Some(TimestampMillis::new(121)?)
        );
        assert_eq!(
            catalog.profile_deletion_manifest(retired_intent.request_id())?,
            Some(retired_completed)
        );
        assert_eq!(catalog.resolve(retired.id())?, Some(retired));
        Ok(())
    }

    #[test]
    fn deletion_intent_disables_admission_and_replays_after_reopen() -> Result<(), Box<dyn Error>> {
        let (path, root) = database("deletion-intent-replay")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let profile = catalog
            .create_profile(&command(0xD501, 0xD502, "deletion")?)?
            .profile()
            .clone();
        let request_id = Uuid::from_u128(0xD530);
        let deletion = AgentProfileDeletionCommand::new(
            request_id,
            profile.id(),
            profile.revision(),
            TimestampMillis::new(40)?,
        )?;
        assert!(matches!(
            catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
                request_id,
                profile.id(),
                profile.revision(),
                TimestampMillis::new(9)?,
            )?),
            Err(AgentProfileError::ProfileClockRegression { .. })
        ));
        assert!(catalog.profile_deletion_intent(request_id)?.is_none());
        let intent = catalog.begin_profile_deletion(&deletion)?;
        let disabled = catalog.resolve(profile.id())?.ok_or("missing Profile")?;
        assert_eq!(
            disabled.lifecycle_state(),
            AgentProfileLifecycleState::Disabled
        );
        assert_eq!(disabled.revision(), intent.barrier_profile_revision());
        assert!(catalog.resolver_candidates("rust")?.candidates().is_empty());
        let target = AgentProfileResolutionClaimTarget::new(
            AgentProfileResolutionClaimKind::WakeNewRuntime,
            profile.id(),
            disabled.revision(),
            None,
        )?;
        let claim = AgentProfileResolutionClaimCommand::new(
            Uuid::from_u128(0xD550),
            Uuid::from_u128(0xD551),
            0,
            target,
            TimestampMillis::new(41)?,
        )?;
        assert!(matches!(
            catalog.reserve_resolution_claims(&[claim]),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert!(matches!(
            catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
                Uuid::from_u128(0xD570),
                profile.id(),
                disabled.revision(),
                TimestampMillis::new(45)?,
            )?),
            Err(AgentProfileError::ProfileDeletionAlreadyRequested { .. })
        ));
        assert!(
            matches!(catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
            request_id, profile.id(), disabled.revision(), TimestampMillis::new(45)?,
        )?), Err(AgentProfileError::ProfileDeletionRequestReplayConflict(id)) if id == request_id)
        );
        assert_retired_deletion_clock(&mut catalog)?;
        drop(catalog);
        let mut reopened = AgentProfileCatalog::open(&path)?;
        let replay = reopened.begin_profile_deletion(&AgentProfileDeletionCommand::new(
            request_id,
            profile.id(),
            profile.revision(),
            TimestampMillis::new(99)?,
        )?)?;
        assert_eq!(replay, intent);
        assert_eq!(replay.requested_at(), TimestampMillis::new(40)?);
        assert_eq!(reopened.profile_deletion_intent(request_id)?, Some(intent));
        assert_eq!(
            reopened.profile_deletion_intent_for_profile(profile.id())?,
            Some(intent)
        );
        drop(reopened);
        drop(root);
        Ok(())
    }

    #[test]
    fn retired_provider_history_cannot_start_deletion_or_reconcile_a_new_wake()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("deletion-wake-observation")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let profile = catalog
            .create_profile(&command(0xD601, 0xD602, "deletion-wake")?)?
            .profile()
            .clone();
        let ready = inventory_ready_runtime(
            &mut catalog,
            profile.id(),
            0xD610,
            0xD611,
            "deletion-wake-conversation",
            20,
            21,
        )?;
        let deletion_request_id = Uuid::from_u128(0xD630);
        let deletion = AgentProfileDeletionCommand::new(
            deletion_request_id,
            profile.id(),
            profile.revision(),
            TimestampMillis::new(40)?,
        )?;
        assert!(matches!(
            catalog.begin_profile_deletion(&deletion),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.profile_deletion_intent(deletion_request_id)?, None);
        assert!(matches!(
            catalog.transition_runtime_session(
                ready.id(),
                ready.revision(),
                AgentProfileRuntimeSessionState::Waking,
                TimestampMillis::new(41)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert!(matches!(
            catalog.transition_runtime_session(
                ready.id(),
                ready.revision(),
                AgentProfileRuntimeSessionState::Closed,
                TimestampMillis::new(42)?,
            ),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert_eq!(catalog.runtime_session(ready.id())?, Some(ready));
        drop(catalog);
        drop(root);
        Ok(())
    }

    struct DeletionManifestFixture {
        profile_id: AgentProfileId,
        intent: AgentProfileDeletionIntent,
        manifest: AgentProfileDeletionManifest,
    }

    fn stage_deletion_manifest_fixture(
        catalog: &mut AgentProfileCatalog,
    ) -> Result<DeletionManifestFixture, Box<dyn Error>> {
        let profile = catalog
            .create_profile(&command(0xD901, 0xD902, "manifest-finalization")?)?
            .profile()
            .clone();
        let intent = catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
            Uuid::from_u128(0xD830),
            profile.id(),
            profile.revision(),
            TimestampMillis::new(100)?,
        )?)?;
        let disabled = catalog.resolve(profile.id())?.ok_or("Profile missing")?;
        let manifest = catalog.freeze_profile_deletion_targets(
            intent.request_id(),
            disabled.revision(),
            TimestampMillis::new(120)?,
        )?;
        Ok(DeletionManifestFixture {
            profile_id: profile.id(),
            intent,
            manifest,
        })
    }

    fn assert_frozen_manifest_snapshot(
        catalog: &mut AgentProfileCatalog,
        fixture: &DeletionManifestFixture,
    ) -> Result<(), Box<dyn Error>> {
        assert_eq!(fixture.manifest.runtime_entry_count(), 0);
        assert_eq!(fixture.manifest.linked_target_count(), 0);
        assert_eq!(fixture.manifest.no_linked_target_count(), 0);
        assert_eq!(fixture.manifest.completed_at(), None);
        assert_eq!(
            catalog.freeze_profile_deletion_targets(
                fixture.intent.request_id(),
                fixture.manifest.profile_revision_at_freeze(),
                TimestampMillis::new(121)?,
            )?,
            fixture.manifest
        );
        let page =
            catalog.profile_deletion_runtime_entries_page(fixture.intent.request_id(), None, 32)?;
        assert!(page.entries().is_empty());
        assert_eq!(page.next_runtime_id(), None);
        Ok(())
    }

    #[test]
    fn unbound_empty_deletion_manifest_finalizes_locally_and_replays() -> Result<(), Box<dyn Error>>
    {
        let (path, root) = database("deletion-manifest-finalization")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let fixture = stage_deletion_manifest_fixture(&mut catalog)?;
        assert_frozen_manifest_snapshot(&mut catalog, &fixture)?;
        drop(catalog);

        let mut reopened = AgentProfileCatalog::open(&path)?;
        assert_eq!(
            reopened.profile_deletion_manifest(fixture.intent.request_id())?,
            Some(fixture.manifest)
        );
        let completed = reopened
            .finish_profile_deletion(fixture.intent.request_id(), TimestampMillis::new(200)?)?;
        assert_eq!(completed.completed_at(), Some(TimestampMillis::new(200)?));
        assert_eq!(
            reopened
                .resolve(fixture.profile_id)?
                .ok_or("Profile tombstone missing")?
                .lifecycle_state(),
            AgentProfileLifecycleState::Retired
        );
        assert!(
            reopened
                .runtime_sessions_page(fixture.profile_id, None, 32)?
                .sessions()
                .is_empty()
        );
        assert_eq!(
            reopened
                .finish_profile_deletion(fixture.intent.request_id(), TimestampMillis::new(201)?,)?,
            completed
        );
        drop(reopened);
        drop(root);
        Ok(())
    }

    #[test]
    fn disable_after_local_deletion_intent_preserves_intent_and_manifest()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("disable-during-deletion")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let fixture = stage_deletion_manifest_fixture(&mut catalog)?;
        let profile = catalog
            .resolve(fixture.profile_id)?
            .ok_or("Profile missing")?;
        let intent_before = catalog
            .profile_deletion_intent(fixture.intent.request_id())?
            .ok_or("deletion intent missing")?;
        let manifest_before = catalog
            .profile_deletion_manifest(fixture.intent.request_id())?
            .ok_or("deletion manifest missing")?;
        let receipt = catalog.mutate_profile(&mutation_command(
            &profile,
            0xD8F0,
            ProfileMutation::Disable,
            130,
        )?)?;
        assert_eq!(
            receipt.profile().lifecycle_state(),
            AgentProfileLifecycleState::Disabled
        );
        assert_eq!(
            catalog.profile_deletion_intent(fixture.intent.request_id())?,
            Some(intent_before)
        );
        assert_eq!(
            catalog.profile_deletion_manifest(fixture.intent.request_id())?,
            Some(manifest_before)
        );
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn deletion_intent_inventory_pages_all_rows_after_reopen() -> Result<(), Box<dyn Error>> {
        let (path, root) = database("deletion-intent-page")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let mut profile_ids = Vec::new();
        for index in 0..33_u128 {
            let profile = catalog
                .create_profile(&command(
                    0xE100 + index,
                    0xE200 + index,
                    &format!("deletion-page-{index}"),
                )?)?
                .profile()
                .clone();
            profile_ids.push(profile.id());
            let intent = catalog.begin_profile_deletion(&AgentProfileDeletionCommand::new(
                Uuid::from_u128(0xE400 + index),
                profile.id(),
                profile.revision(),
                TimestampMillis::new(20)?,
            )?)?;
            if index == 0 {
                let retired = catalog.retire_profile(
                    profile.id(),
                    intent.barrier_profile_revision(),
                    TimestampMillis::new(30)?,
                )?;
                assert_eq!(
                    retired.lifecycle_state(),
                    AgentProfileLifecycleState::Retired
                );
            }
        }

        let first = catalog.profile_deletion_intents_page(None, 32)?;
        assert_eq!(first.intents().len(), 32);
        assert_eq!(first.intents()[0].request_id(), Uuid::from_u128(0xE400));
        assert_eq!(first.intents()[0].profile_id(), profile_ids[0]);
        assert!(
            first
                .intents()
                .windows(2)
                .all(|pair| pair[0].request_id() < pair[1].request_id())
        );
        let cursor = first
            .next_request_id()
            .ok_or("missing intent page cursor")?;
        assert_eq!(
            Some(cursor),
            first.intents().last().map(|intent| intent.request_id())
        );
        drop(catalog);

        let reopened = AgentProfileCatalog::open(&path)?;
        let second = reopened.profile_deletion_intents_page(Some(cursor), 32)?;
        assert_eq!(second.intents().len(), 1);
        assert_eq!(second.intents()[0].request_id(), Uuid::from_u128(0xE420));
        assert_eq!(second.next_request_id(), None);
        let all = first
            .intents()
            .iter()
            .chain(second.intents())
            .collect::<Vec<_>>();
        assert_eq!(all.len(), 33);
        assert!(
            all.windows(2)
                .all(|pair| pair[0].request_id() < pair[1].request_id())
        );
        assert_eq!(
            reopened
                .resolve(profile_ids[0])?
                .map(|profile| profile.lifecycle_state()),
            Some(AgentProfileLifecycleState::Retired)
        );
        assert!(matches!(
            reopened.profile_deletion_intents_page(None, 0),
            Err(AgentProfileError::ProfileDeletionIntentPageLimit { .. })
        ));
        assert!(matches!(
            reopened.profile_deletion_intents_page(None, 33),
            Err(AgentProfileError::ProfileDeletionIntentPageLimit { .. })
        ));
        assert!(matches!(
            reopened.profile_deletion_intents_page(Some(Uuid::nil()), 1),
            Err(AgentProfileError::InvalidIdentity(
                "profile_deletion_request_cursor"
            ))
        ));
        drop(reopened);
        drop(root);
        Ok(())
    }

    #[test]
    fn create_replay_and_reopen_keep_first_global_identity() -> Result<(), Box<dyn Error>> {
        let (path, root) = database("replay")?;
        let first_command = command(0xA101, 0xA201, "luna-rust-01")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let first = catalog.create_profile(&first_command)?;
        assert!(first.created());
        assert_eq!(first.profile().revision().get(), 1);
        assert_eq!(
            first.profile().lifecycle_state(),
            AgentProfileLifecycleState::Active
        );
        assert_eq!(first.profile().base_capabilities(), ["backend", "rust"]);

        let replay = catalog.create_profile(&command(0xA102, 0xA201, "luna-rust-01")?)?;
        assert!(!replay.created());
        assert_eq!(replay.profile().id(), first.profile().id());
        drop(catalog);

        let reopened = AgentProfileCatalog::open(&path)?;
        let readback = reopened
            .resolve(first.profile().id())?
            .ok_or("profile missing after reopen")?;
        assert_eq!(&readback, first.profile());
        drop(reopened);
        drop(root);
        Ok(())
    }

    #[test]
    fn original_create_replay_uses_immutable_content_after_configuration_update()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("profile-configuration-replay")?;
        let first_command = command(0xF101, 0xF201, "configuration-replay")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let first = catalog.create_profile(&first_command)?;
        let update = mutation_command(
            first.profile(),
            0xF202,
            ProfileMutation::Update(configuration("updated display")?),
            20,
        )?;
        let updated = catalog.mutate_profile(&update)?;
        assert_eq!(updated.profile().revision().get(), 2);
        assert!(!updated.replayed());
        drop(catalog);

        let mut reopened = AgentProfileCatalog::open(&path)?;
        let replay = reopened.create_profile(&command(0xF102, 0xF201, "configuration-replay")?)?;
        assert!(!replay.created());
        assert_eq!(replay.profile().id(), first.profile().id());
        assert_eq!(replay.profile().display_name(), "updated display");
        assert_eq!(replay.profile().revision().get(), 2);
        assert!(matches!(
            reopened.create_profile(&CreateAgentProfile::new(
                AgentProfileId::from_uuid(Uuid::from_u128(0xF103))?,
                Uuid::from_u128(0xF201),
                "configuration-replay".to_owned(),
                "changed create content".to_owned(),
                Some("gpt-6-luna".to_owned()),
                Some("max".to_owned()),
                vec!["backend".to_owned(), "rust".to_owned()],
                AgentProfileCreationOrigin::UserManual,
                TimestampMillis::new(10)?,
            )?),
            Err(AgentProfileError::ReplayConflict(id)) if id == Uuid::from_u128(0xF201)
        ));
        drop(reopened);
        drop(root);
        Ok(())
    }

    #[test]
    fn mutation_receipts_replay_exact_snapshots_and_reject_identity_drift()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("profile-mutation-receipts")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xF301, 0xF401, "mutation-receipt")?)?;
        let update = mutation_command(
            created.profile(),
            0xF402,
            ProfileMutation::Update(configuration("receipt update")?),
            20,
        )?;
        let update_receipt = catalog.mutate_profile(&update)?;
        let disabled = mutation_command(
            update_receipt.profile(),
            0xF403,
            ProfileMutation::Disable,
            30,
        )?;
        let disabled_receipt = catalog.mutate_profile(&disabled)?;
        assert_eq!(
            disabled_receipt.profile().lifecycle_state(),
            AgentProfileLifecycleState::Disabled
        );

        let replay = catalog.mutate_profile(&update)?;
        assert!(replay.replayed());
        assert_eq!(replay.profile(), update_receipt.profile());
        assert_eq!(
            catalog
                .mutation_receipt(update.request_id())?
                .map(|value| value.replayed()),
            Some(false)
        );
        assert!(matches!(
            catalog.mutate_profile(&mutation_command(
                created.profile(),
                0xF402,
                ProfileMutation::Update(configuration("different payload")?),
                99,
            )?),
            Err(AgentProfileError::ProfileMutationReplayConflict(id))
                if id == Uuid::from_u128(0xF402)
        ));
        assert!(matches!(
            catalog.mutate_profile(&ProfileMutationCommand::new(
                Uuid::from_u128(0xF402),
                created.profile().id(),
                AgentProfileRevision::new(2)?,
                ProfileMutation::Update(configuration("receipt update")?),
                TimestampMillis::new(99)?,
            )?),
            Err(AgentProfileError::ProfileMutationReplayConflict(id))
                if id == Uuid::from_u128(0xF402)
        ));
        assert!(matches!(
            catalog.mutate_profile(&ProfileMutationCommand::new(
                Uuid::from_u128(0xF402),
                created.profile().id(),
                created.profile().revision(),
                ProfileMutation::Disable,
                TimestampMillis::new(99)?,
            )?),
            Err(AgentProfileError::ProfileMutationReplayConflict(id))
                if id == Uuid::from_u128(0xF402)
        ));
        let other_profile = catalog
            .create_profile(&command(0xF304, 0xF404, "other-mutation-profile")?)?
            .profile()
            .clone();
        assert!(matches!(
            catalog.mutate_profile(&ProfileMutationCommand::new(
                Uuid::from_u128(0xF402),
                other_profile.id(),
                other_profile.revision(),
                ProfileMutation::Update(configuration("receipt update")?),
                TimestampMillis::new(99)?,
            )?),
            Err(AgentProfileError::ProfileMutationReplayConflict(id))
                if id == Uuid::from_u128(0xF402)
        ));
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn retire_receipt_replay_stays_the_original_snapshot_after_retirement()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("profile-retire-receipt-replay")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xF701, 0xF801, "retire-receipt")?)?;
        let command = mutation_command(created.profile(), 0xF802, ProfileMutation::Retire, 20)?;
        let first = catalog.mutate_profile(&command)?;
        assert!(!first.replayed());
        assert_eq!(
            first.profile().lifecycle_state(),
            AgentProfileLifecycleState::Retired
        );
        let replay = catalog.mutate_profile(&command)?;
        assert!(replay.replayed());
        assert_eq!(replay.profile(), first.profile());
        assert_eq!(
            catalog
                .mutation_receipt(command.request_id())?
                .map(|value| value.profile().clone()),
            Some(first.profile().clone())
        );
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn profile_mutation_safety_preserves_history_and_blocks_invalid_transitions()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("profile-mutation-safety")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xF501, 0xF601, "mutation-safety")?)?;
        let stale = ProfileMutationCommand::new(
            Uuid::from_u128(0xF602),
            created.profile().id(),
            AgentProfileRevision::new(2)?,
            ProfileMutation::Update(configuration("stale")?),
            TimestampMillis::new(20)?,
        )?;
        assert!(matches!(
            catalog.mutate_profile(&stale),
            Err(AgentProfileError::ProfileRevisionConflict { .. })
        ));
        assert_eq!(catalog.mutation_receipt(stale.request_id())?, None);

        let runtime = seed_historical_runtime_session(
            &mut catalog,
            HistoricalRuntimeFixture {
                profile_id: created.profile().id(),
                runtime_id: AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xF604))?,
                request_id: Uuid::from_u128(0xF605),
                conversation_id: None,
                state: AgentProfileRuntimeSessionState::Provisioning,
                opened_at: TimestampMillis::new(21)?,
                last_seen_at: TimestampMillis::new(21)?,
                closed_at: None,
                revision: 1,
            },
        )?;
        let disable = mutation_command(created.profile(), 0xF603, ProfileMutation::Disable, 22)?;
        let disabled = catalog.mutate_profile(&disable)?;
        assert_eq!(
            catalog.runtime_session(runtime.id())?,
            Some(runtime.clone())
        );
        assert!(matches!(
            catalog.create_runtime_session(&CreateAgentProfileRuntimeSession::new(
                AgentProfileRuntimeSessionId::from_uuid(Uuid::from_u128(0xF608))?,
                Uuid::from_u128(0xF609),
                created.profile().id(),
                AgentProfileProviderFamily::ChatGpt,
                TimestampMillis::new(23)?,
            )?),
            Err(AgentProfileError::ProviderRetired)
        ));
        assert!(matches!(
            catalog.mutate_profile(&mutation_command(
                &disabled.profile().clone(),
                0xF606,
                ProfileMutation::Update(configuration("blocked")?),
                30,
            )?),
            Err(AgentProfileError::ProfileNotActive { .. })
        ));
        assert!(matches!(
            catalog.mutate_profile(&mutation_command(
                &disabled.profile().clone(),
                0xF607,
                ProfileMutation::Retire,
                31,
            )?),
            Err(AgentProfileError::LiveRuntimeSessions(id)) if id == created.profile().id()
        ));
        assert_eq!(catalog.mutation_receipt(Uuid::from_u128(0xF607))?, None);
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn same_request_with_different_profile_content_is_replay_conflict() -> Result<(), Box<dyn Error>>
    {
        let (path, root) = database("replay-conflict")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let _created = catalog.create_profile(&command(0xB101, 0xB201, "luna-rust-01")?)?;
        let conflict = catalog.create_profile(&command(0xB102, 0xB201, "astra-review-01")?);
        assert!(matches!(
            conflict,
            Err(AgentProfileError::ReplayConflict(_))
        ));
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn profile_catalog_has_no_scoped_authority_columns() -> Result<(), Box<dyn Error>> {
        let (path, _schema) = database("authority-boundary")?;
        let catalog = AgentProfileCatalog::open(&path)?;
        let columns: Vec<String> =
            catalog
                .worker
                .exec(|client| -> Result<Vec<String>, AgentProfileError> {
                    let rows = client
                        .query(
                            "SELECT column_name FROM information_schema.columns
                     WHERE table_schema = current_schema() AND table_name = 'agent_profiles'",
                            &[],
                        )
                        .map_err(|error| {
                            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                                "profile catalog query",
                                &error,
                            ))
                        })?;
                    Ok(rows.into_iter().map(|row| row.get(0)).collect())
                })?;
        for forbidden in [
            "workspace_id",
            "team_id",
            "participant_id",
            "session_id",
            "agent_id",
            "assignment_id",
            "writer_lease_id",
            "vote_id",
            "work_credit",
        ] {
            assert!(!columns.iter().any(|column| column == forbidden));
        }
        Ok(())
    }

    #[test]
    fn duplicate_capability_and_nil_id_are_rejected_before_persistence()
    -> Result<(), Box<dyn Error>> {
        assert!(matches!(
            AgentProfileId::from_uuid(Uuid::nil()),
            Err(AgentProfileError::InvalidIdentity("agent_profile_id"))
        ));
        let duplicate = CreateAgentProfile::new(
            AgentProfileId::from_uuid(Uuid::from_u128(0xC101))?,
            Uuid::from_u128(0xC201),
            "duplicate-capability".to_owned(),
            "Duplicate Capability".to_owned(),
            None,
            None,
            vec!["rust".to_owned(), "rust".to_owned()],
            AgentProfileCreationOrigin::AgentRequest,
            TimestampMillis::new(1)?,
        );
        assert!(matches!(
            duplicate,
            Err(AgentProfileError::DuplicateCapability)
        ));
        Ok(())
    }

    #[test]
    fn logical_session_history_is_bounded_newest_first_and_reports_truncation()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("session-history-bound")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let created = catalog.create_profile(&command(0xD101, 0xD201, "history-profile")?)?;
        let profile_id = created.profile().id();
        let base_request = 0xD300_u128;
        let base_session = 0xD400_u128;
        for index in 0..=MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS {
            let offset = u128::try_from(index)?;
            let session_id =
                forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(base_session + offset));
            let _link = catalog.link_verified_logical_session(
                Uuid::from_u128(base_request + offset),
                profile_id,
                session_id,
                forge_domain::AgentSessionRevision::new(1)?,
                TimestampMillis::new(100 + i64::try_from(index)?)?,
            )?;
        }

        let history = catalog.logical_session_history(profile_id)?;
        assert_eq!(
            history.links().len(),
            MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS
        );
        assert!(history.truncated());
        assert_eq!(
            history.links()[0].session_id(),
            forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(
                base_session + u128::try_from(MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS)?
            ))
        );
        assert_eq!(
            history.links().last().map(|link| link.session_id()),
            Some(forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(
                base_session + 1
            )))
        );

        let request_id = Uuid::from_u128(base_request + 1);
        let session_id = forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(base_session + 1));
        let before = catalog
            .logical_session_link(session_id)?
            .ok_or("link missing")?;
        let retired = catalog.retire_profile(
            profile_id,
            created.profile().revision(),
            TimestampMillis::new(200)?,
        )?;
        assert_eq!(
            retired.lifecycle_state(),
            AgentProfileLifecycleState::Retired
        );
        let request_replay = catalog.link_verified_logical_session(
            request_id,
            profile_id,
            session_id,
            forge_domain::AgentSessionRevision::new(1)?,
            TimestampMillis::new(101)?,
        )?;
        assert!(!request_replay.created());
        assert_eq!(request_replay.link(), before);
        let session_replay = catalog.link_verified_logical_session(
            Uuid::from_u128(base_request + 100),
            profile_id,
            session_id,
            forge_domain::AgentSessionRevision::new(1)?,
            TimestampMillis::new(101)?,
        )?;
        assert!(!session_replay.created());
        assert_eq!(session_replay.link(), before);
        assert!(matches!(
            catalog.link_verified_logical_session(
                Uuid::from_u128(base_request + 101),
                profile_id,
                forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(base_session + 101)),
                forge_domain::AgentSessionRevision::new(1)?,
                TimestampMillis::new(201)?,
            ),
            Err(AgentProfileError::ProfileNotActive {
                profile_id: id,
                lifecycle_state: AgentProfileLifecycleState::Retired,
            }) if id == profile_id
        ));
        let history_after_retirement = catalog.logical_session_history(profile_id)?;
        assert_eq!(history_after_retirement.links(), history.links());
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn invalid_url_and_unsupported_schema_version_are_rejected_fail_closed()
    -> Result<(), Box<dyn Error>> {
        assert!(matches!(
            AgentProfileCatalog::open("sqlite:///tmp/nope.sqlite3"),
            Err(AgentProfileError::InvalidDatabaseUrl)
        ));
        let (url, schema) = database("foreign")?;
        schema.exec_sql("CREATE TABLE agent_profiles(profile_id BYTEA PRIMARY KEY);")?;
        assert!(matches!(
            AgentProfileCatalog::open(&url),
            Err(AgentProfileError::Schema(_))
        ));

        let (url_v2, schema_v2) = database("unsupported-version")?;
        let catalog = AgentProfileCatalog::open(&url_v2)?;
        drop(catalog);
        schema_v2.exec_sql(
            "UPDATE orchestration_schema_migrations SET schema_version = 2 WHERE component = 'agent_profiles'",
        )?;
        assert!(matches!(
            AgentProfileCatalog::open(&url_v2),
            Err(AgentProfileError::UnsupportedSchemaVersion(2))
        ));
        Ok(())
    }

    #[test]
    fn execution_preference_lifecycle_matrix() -> Result<(), Box<dyn Error>> {
        let (path, root) = database("execution-preference-matrix")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        let default_created =
            catalog.create_profile(&command(0xE901, 0xE902, "default-unbound-profile")?)?;
        assert_eq!(
            catalog
                .resolve(default_created.profile().id())?
                .and_then(|p| p.execution_preference().cloned()),
            None,
            "default profile has None execution_preference (no implicit fallback)"
        );

        assert!(RolePromptDigest::new([0_u8; 32]).is_err());
        let malformed_unicode = format!("aé{}", "0".repeat(61));
        assert_eq!(malformed_unicode.len(), 64);
        assert!(RolePromptDigest::from_hex(&malformed_unicode).is_err());
        assert!(CliEngine::parse("unknown-cli").is_err());
        let prompt_digest = RolePromptDigest::new([0xab_u8; 32])?;
        assert_eq!(
            RolePromptDigest::from_hex(&prompt_digest.to_hex())?,
            prompt_digest
        );

        let codex_pref = ExecutionPreference::new(
            CliEngine::Codex,
            "gpt-6-luna".to_owned(),
            Some("max".to_owned()),
            vec!["verify".to_owned(), "rust".to_owned()],
            Some(prompt_digest),
        )?;
        assert_eq!(codex_pref.capabilities(), ["rust", "verify"]);

        let created = catalog.create_profile(
            &command(0xE911, 0xE912, "codex-worker")?
                .with_execution_preference(Some(codex_pref.clone())),
        )?;
        assert!(created.created());
        assert_eq!(created.profile().execution_preference(), Some(&codex_pref));

        let agy_pref = ExecutionPreference::new(
            CliEngine::Agy,
            "claude-sonnet-5-5-medium".to_owned(),
            Some("medium".to_owned()),
            vec!["review".to_owned()],
            None,
        )?;
        let update_cmd = mutation_command(
            created.profile(),
            0xE913,
            ProfileMutation::Update(
                configuration("Codex->Agy Worker")?
                    .with_execution_preference(Some(agy_pref.clone())),
            ),
            20,
        )?;
        let updated = catalog.mutate_profile(&update_cmd)?;
        assert!(!updated.replayed());
        assert_eq!(updated.profile().execution_preference(), Some(&agy_pref));

        let replayed = catalog.mutate_profile(&update_cmd)?;
        assert!(replayed.replayed());
        assert_eq!(replayed.profile().execution_preference(), Some(&agy_pref));

        let conflicting_replay = mutation_command(
            created.profile(),
            0xE913,
            ProfileMutation::Update(configuration("Codex->Agy Worker")?),
            20,
        )?;
        assert!(matches!(
            catalog.mutate_profile(&conflicting_replay),
            Err(AgentProfileError::ProfileMutationReplayConflict(id)) if id == Uuid::from_u128(0xE913)
        ));

        let create_receipt = catalog
            .mutation_receipt(Uuid::from_u128(0xE912))?
            .ok_or("create receipt missing")?;
        assert_eq!(
            create_receipt.profile().execution_preference(),
            Some(&codex_pref),
            "immutable OriginalCreate receipt retains original execution_preference"
        );

        let clear_cmd = mutation_command(
            updated.profile(),
            0xE914,
            ProfileMutation::Update(configuration("Cleared Execution Preference")?),
            30,
        )?;
        let cleared = catalog.mutate_profile(&clear_cmd)?;
        assert_eq!(cleared.profile().execution_preference(), None);
        drop(catalog);
        drop(root);
        Ok(())
    }

    #[test]
    fn batched_profile_list_and_resolve_many_preserve_order_preferences_and_missing()
    -> Result<(), Box<dyn Error>> {
        let (path, root) = database("batched-profile-list-resolve")?;
        let mut catalog = AgentProfileCatalog::open(&path)?;
        assert!(catalog.list_profiles(10)?.is_empty());
        assert!(catalog.resolve_many_with_operational_state(&[])?.is_empty());

        let missing_id = AgentProfileId::from_uuid(Uuid::from_u128(0xEAFF))?;
        assert!(
            catalog
                .resolve_many_with_operational_state(&[missing_id])?
                .is_empty()
        );

        let pref_a = ExecutionPreference::new(
            CliEngine::Codex,
            "gpt-6-luna".to_owned(),
            Some("max".to_owned()),
            vec!["z-cap".to_owned(), "a-cap".to_owned()],
            Some(RolePromptDigest::new([0x55_u8; 32])?),
        )?;
        let id_low_tie = AgentProfileId::from_uuid(Uuid::from_u128(0xEA01))?;
        let id_high_tie = AgentProfileId::from_uuid(Uuid::from_u128(0xEA02))?;
        let id_oldest = AgentProfileId::from_uuid(Uuid::from_u128(0xEA03))?;

        let first = catalog.create_profile(
            &CreateAgentProfile::new(
                id_oldest,
                Uuid::from_u128(0xEB01),
                "oldest".to_owned(),
                "Oldest Display".to_owned(),
                None,
                None,
                vec!["docs".to_owned()],
                AgentProfileCreationOrigin::UserManual,
                TimestampMillis::new(10)?,
            )?
            .with_execution_preference(Some(pref_a)),
        )?;
        let second = catalog.create_profile(&CreateAgentProfile::new(
            id_low_tie,
            Uuid::from_u128(0xEB02),
            "tie-low".to_owned(),
            "Tie Low Display".to_owned(),
            Some("gpt-6-luna".to_owned()),
            None,
            vec!["backend".to_owned(), "audit".to_owned()],
            AgentProfileCreationOrigin::UserManual,
            TimestampMillis::new(20)?,
        )?)?;
        let third = catalog.create_profile(&CreateAgentProfile::new(
            id_high_tie,
            Uuid::from_u128(0xEB03),
            "tie-high".to_owned(),
            "Tie High Display".to_owned(),
            None,
            Some("high".to_owned()),
            Vec::new(),
            AgentProfileCreationOrigin::UserManual,
            TimestampMillis::new(20)?,
        )?)?;

        let all_listed = catalog.list_profiles(10)?;
        assert_eq!(
            all_listed,
            vec![
                third.profile().clone(),
                second.profile().clone(),
                first.profile().clone(),
            ]
        );
        assert_eq!(
            catalog.list_profiles(2)?,
            vec![third.profile().clone(), second.profile().clone()]
        );

        let batch = catalog.resolve_many_with_operational_state(&[
            id_oldest,
            missing_id,
            id_high_tie,
            id_oldest,
        ])?;
        assert_eq!(batch.len(), 2);
        assert_eq!(
            batch.get(&id_oldest),
            catalog.resolve_with_operational_state(id_oldest)?.as_ref()
        );
        assert_eq!(
            batch.get(&id_high_tie),
            catalog
                .resolve_with_operational_state(id_high_tie)?
                .as_ref()
        );

        drop(catalog);
        drop(root);
        Ok(())
    }

    fn assert_retired_models_rejected_on_write() -> Result<(), Box<dyn Error>> {
        for retired in [
            "gpt-5.6-sol",
            "gpt-5.6-terra",
            "gpt-6-sol",
            "gpt-6-sol-xhigh",
            "gemini-3.8-flash",
            "gemini-3-8-flash-high",
        ] {
            let engine = if retired.starts_with("gemini-") {
                CliEngine::Agy
            } else {
                CliEngine::Codex
            };
            assert!(
                ExecutionPreference::new(engine, retired.to_owned(), None, Vec::new(), None)
                    .is_err(),
                "ExecutionPreference must reject retired {retired}"
            );
            assert!(
                CreateAgentProfile::new(
                    AgentProfileId::from_uuid(Uuid::from_u128(0xEC01))?,
                    Uuid::from_u128(0xEC02),
                    "retired-check".to_owned(),
                    "Retired Check".to_owned(),
                    Some(retired.to_owned()),
                    None,
                    Vec::new(),
                    AgentProfileCreationOrigin::UserManual,
                    TimestampMillis::new(10)?,
                )
                .is_err(),
                "CreateAgentProfile must reject retired {retired}"
            );
            assert!(
                ProfileConfiguration::new(
                    "Retired Update".to_owned(),
                    Some(retired.to_owned()),
                    None,
                    Vec::new(),
                )
                .is_err(),
                "ProfileConfiguration must reject retired {retired}"
            );
        }
        Ok(())
    }

    #[test]
    fn retired_models_rejected_on_write_while_historical_rows_read_losslessly()
    -> Result<(), Box<dyn Error>> {
        assert_retired_models_rejected_on_write()?;

        // Active successors remain valid.
        for (engine, active) in [
            (CliEngine::Codex, "gpt-6.1-sol"),
            (CliEngine::Codex, "gpt-6.2-sol"),
            (CliEngine::Agy, "gemini-4-argon"),
            (CliEngine::Claude, "claude-fable-5-2"),
        ] {
            let pref = ExecutionPreference::new(engine, active.to_owned(), None, Vec::new(), None)?;
            assert_eq!(pref.preferred_model(), active);
        }

        // Historical rows with retired models still deserialize losslessly.
        let (db_url, _schema) = database("retired-historical-read")?;
        let mut catalog = AgentProfileCatalog::open(&db_url)?;
        let profile_id = AgentProfileId::from_uuid(Uuid::from_u128(0xEC10))?;
        let active_pref = ExecutionPreference::new(
            CliEngine::Codex,
            "gpt-6.1-sol".to_owned(),
            Some("high".to_owned()),
            vec!["rust".to_owned()],
            None,
        )?;
        let create = CreateAgentProfile::new(
            profile_id,
            Uuid::from_u128(0xEC11),
            "legacy-profile".to_owned(),
            "Legacy Profile".to_owned(),
            Some("gpt-6.1-sol".to_owned()),
            Some("high".to_owned()),
            vec!["rust".to_owned()],
            AgentProfileCreationOrigin::UserManual,
            TimestampMillis::new(10)?,
        )?
        .with_execution_preference(Some(active_pref));
        catalog.create_profile(&create)?;
        let profile_bytes = profile_id.into_uuid().into_bytes();
        catalog.worker.exec(move |client| -> Result<(), AgentProfileError> {
            client
                .execute(
                    "UPDATE agent_profiles SET preferred_model = 'gpt-6-sol' WHERE profile_id = $1",
                    &[&profile_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            client
                .execute(
                    "UPDATE agent_profile_execution_preferences SET preferred_model = 'gpt-6-sol' WHERE profile_id = $1",
                    &[&profile_bytes.as_slice()],
                )
                .map_err(|error| AgentProfileError::Postgres(crate::pg_worker::redact_pg_error("profile catalog query", &error)))?;
            Ok(())
        })?;
        drop(catalog);

        let reopened = AgentProfileCatalog::open(&db_url)?;
        let loaded = reopened
            .list_profiles(10)?
            .into_iter()
            .find(|profile| profile.id() == profile_id)
            .ok_or("missing historical profile")?;
        assert_eq!(loaded.preferred_model(), Some("gpt-6-sol"));
        assert_eq!(
            loaded
                .execution_preference()
                .map(ExecutionPreference::preferred_model),
            Some("gpt-6-sol")
        );
        Ok(())
    }
}
