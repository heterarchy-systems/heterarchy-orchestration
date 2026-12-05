//! Orchestration-owned app-global PostgreSQL Agent identity catalogs and native
//! Forge logical-session authority binding.
//!
//! Logical Sessions remain the authority used by existing Workspace
//! participation. The Global Agent Profile catalog stores reusable Agent
//! identity metadata separately from Workspace membership and Forge effect
//! authority.

use forge_control::{
    AgentSessionAuthority, AgentSessionAuthorityFailure, AgentSessionResolveRequest, ControlError,
    ForgeControl,
};
use forge_domain::{
    AgentSessionId, AgentSessionOpenOutcome, AgentSessionRevision, AuthenticatedPrincipal,
    OpenAgentSession, RegisteredAgentSession, TimestampMillis,
};
use forge_persistence::GlobalRegistry;
use forge_workspace::LocationService;
use std::sync::Mutex;

mod catalog;
mod identity_mapping;
mod pg_worker;
mod profile_catalog;
mod static_sql;
pub mod test_postgres;

pub use catalog::{
    AGENT_SESSION_APPLICATION_ID, AGENT_SESSION_SCHEMA_VERSION, AgentSessionCatalog,
    AgentSessionCatalogError, HomeAcceptanceOperationsAdmission,
    HomeAcceptanceOperationsResolution, HomeAcceptanceSessionAcquireOutcome,
    HomeAcceptanceSessionError, HomeAcceptanceSessionHoldReference, HomeAcceptanceSessionIntent,
    HomeAcceptanceSessionPendingPage, HomeAcceptanceSessionRecord, HomeAcceptanceSessionResolution,
    HomeAcceptanceSessionState,
};
pub use identity_mapping::{AgentIdentityMappingError, link_existing_logical_session};
pub use pg_worker::{PgUrlError, parse_postgres_url};
pub use profile_catalog::MAX_AGENT_PROFILE_RUNTIME_SESSIONS;
pub use profile_catalog::{
    AGENT_PROFILE_APPLICATION_ID, AGENT_PROFILE_SCHEMA_VERSION, AgentProfile, AgentProfileCatalog,
    AgentProfileCreateOutcome, AgentProfileCreationOrigin, AgentProfileDeletionCommand,
    AgentProfileDeletionIntent, AgentProfileDeletionIntentPage, AgentProfileDeletionManifest,
    AgentProfileDeletionRuntimeEntry, AgentProfileDeletionRuntimeEntryPage,
    AgentProfileDeletionRuntimeTarget, AgentProfileError, AgentProfileId,
    AgentProfileLifecycleState, AgentProfileLogicalSessionLink,
    AgentProfileLogicalSessionLinkOutcome, AgentProfileOperationalState,
    AgentProfileProviderFamily, AgentProfileRevision, AgentProfileRuntimeSession,
    AgentProfileRuntimeSessionCreateOutcome, AgentProfileRuntimeSessionHistory,
    AgentProfileRuntimeSessionId, AgentProfileRuntimeSessionPage,
    AgentProfileRuntimeSessionRevision, AgentProfileRuntimeSessionState, CliEngine,
    CreateAgentProfile, CreateAgentProfileRuntimeSession, ExecutionPreference,
    ProfileConfiguration, ProfileMutation, ProfileMutationCommand, ProfileMutationKind,
    ProfileMutationReceipt, RolePromptDigest, is_retired_model_id,
};
pub use profile_catalog::{
    AgentProfileLogicalSessionHistory, MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS,
};
pub use profile_catalog::{
    AgentProfileResolutionClaim, AgentProfileResolutionClaimCommand,
    AgentProfileResolutionClaimKind, AgentProfileResolutionClaimTarget,
    AgentProfileResolverAvailability, AgentProfileResolverCandidate,
    AgentProfileResolverCandidates, MAX_AGENT_PROFILE_RESOLVER_CANDIDATES,
};
pub use profile_catalog::{
    HomeAcceptanceProfileAcquireOutcome, HomeAcceptanceProfileError, HomeAcceptanceProfileIntent,
    HomeAcceptanceProfileOperationsAdmission, HomeAcceptanceProfileOperationsResolution,
    HomeAcceptanceProfilePendingPage, HomeAcceptanceProfilePinRecord,
    HomeAcceptanceProfilePinReference, HomeAcceptanceProfileState,
};

/// Authoritative PostgreSQL logical session catalog binding; no cached session decisions.
#[derive(Debug)]
pub struct SessionCatalogAuthority {
    catalog: Mutex<AgentSessionCatalog>,
}

impl SessionCatalogAuthority {
    /// Open or initialize an authoritative PostgreSQL logical session catalog.
    ///
    /// # Errors
    /// Rejects invalid connection URLs, connectivity failures, damaged schemas,
    /// or unsupported schema versions.
    pub fn new(database_url: &str) -> Result<Self, AgentSessionCatalogError> {
        let catalog = AgentSessionCatalog::open(database_url)?;
        Ok(Self {
            catalog: Mutex::new(catalog),
        })
    }

    /// Open an already-initialized PostgreSQL logical session catalog without
    /// creating tables or mutating schema state. Returns `Ok(None)` when the
    /// session catalog has not been initialized yet.
    ///
    /// # Errors
    /// Rejects invalid URLs, connectivity failures, damaged schemas, or
    /// unsupported schema versions.
    pub fn open_existing(database_url: &str) -> Result<Option<Self>, AgentSessionCatalogError> {
        Ok(
            AgentSessionCatalog::open_existing(database_url)?.map(|catalog| Self {
                catalog: Mutex::new(catalog),
            }),
        )
    }

    /// Close one issued session in this authority's catalog.
    ///
    /// # Errors
    /// Returns not-found for a missing session or foreign principal, conflict
    /// for a stale revision/terminal transition, and persistence failures separately.
    pub fn close(
        &self,
        id: AgentSessionId,
        principal: AuthenticatedPrincipal,
        expected_revision: AgentSessionRevision,
        observed_at: TimestampMillis,
    ) -> Result<RegisteredAgentSession, ControlError> {
        let mut guard = self
            .catalog
            .lock()
            .map_err(|_| AgentSessionAuthorityFailure::Unavailable.into_control_error())?;
        guard
            .close(id, principal, expected_revision, observed_at)
            .map_err(|error| map_catalog_error(&error))
    }
}

impl AgentSessionAuthority for SessionCatalogAuthority {
    fn open(&self, request: &OpenAgentSession) -> Result<AgentSessionOpenOutcome, ControlError> {
        let mut guard = self
            .catalog
            .lock()
            .map_err(|_| AgentSessionAuthorityFailure::Unavailable.into_control_error())?;
        guard
            .open_session(request)
            .map_err(|error| map_catalog_error(&error))
    }

    fn resolve(
        &self,
        request: AgentSessionResolveRequest,
    ) -> Result<Option<RegisteredAgentSession>, ControlError> {
        let guard = self
            .catalog
            .lock()
            .map_err(|_| AgentSessionAuthorityFailure::Unavailable.into_control_error())?;
        guard
            .resolve(request.session_id, request.principal)
            .map_err(|error| map_catalog_error(&error))
    }
}

/// Native host composition with an already owned Location service and PostgreSQL session catalog.
///
/// # Errors
/// Returns session catalog initialization errors when the PostgreSQL URL or schema is invalid.
pub fn control_with_location_service(
    locations: LocationService<GlobalRegistry>,
    database_url: &str,
) -> Result<ForgeControl, AgentSessionCatalogError> {
    Ok(ForgeControl::with_session_authority(
        locations,
        Box::new(SessionCatalogAuthority::new(database_url)?),
    ))
}

// The native authority boundary carries only stable redacted session failures.
// Detailed PostgreSQL errors remain available from the owned catalog API.
fn map_catalog_error(error: &AgentSessionCatalogError) -> ControlError {
    match error {
        AgentSessionCatalogError::SessionMissing(_)
        | AgentSessionCatalogError::ForeignPrincipal(_) => AgentSessionAuthorityFailure::NotFound,
        AgentSessionCatalogError::SessionIdConflict(_)
        | AgentSessionCatalogError::RevisionConflict(_)
        | AgentSessionCatalogError::HomeAcceptancePending(_)
        | AgentSessionCatalogError::Transition(_) => AgentSessionAuthorityFailure::Conflict,
        AgentSessionCatalogError::HomeAcceptance(source)
            if matches!(
                source.as_ref(),
                HomeAcceptanceSessionError::Conflict
                    | HomeAcceptanceSessionError::InvalidIntent(_)
                    | HomeAcceptanceSessionError::InvalidResolution(_)
                    | HomeAcceptanceSessionError::PageSize
            ) =>
        {
            AgentSessionAuthorityFailure::Conflict
        }
        AgentSessionCatalogError::HomeAcceptance(source)
            if matches!(
                source.as_ref(),
                HomeAcceptanceSessionError::Session(source)
                    if matches!(
                        source.as_ref(),
                        AgentSessionCatalogError::SessionMissing(_)
                            | AgentSessionCatalogError::ForeignPrincipal(_)
                    )
            ) =>
        {
            AgentSessionAuthorityFailure::NotFound
        }
        AgentSessionCatalogError::HomeAcceptance(source)
            if matches!(
                source.as_ref(),
                HomeAcceptanceSessionError::Session(source)
                    if matches!(
                        source.as_ref(),
                        AgentSessionCatalogError::SessionIdConflict(_)
                            | AgentSessionCatalogError::RevisionConflict(_)
                            | AgentSessionCatalogError::HomeAcceptancePending(_)
                            | AgentSessionCatalogError::Transition(_)
                    )
            ) =>
        {
            AgentSessionAuthorityFailure::Conflict
        }
        _ => AgentSessionAuthorityFailure::Unavailable,
    }
    .into_control_error()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_postgres::TestPostgresSchema;
    use forge_control::{ControlErrorCode, ForgeControlWorker};
    use forge_domain::{AgentSessionOpenRequestId, AgentSessionState};
    use uuid::Uuid;

    #[test]
    fn open_existing_does_not_initialize_an_empty_schema() -> Result<(), Box<dyn std::error::Error>>
    {
        let schema = TestPostgresSchema::create()?;
        assert!(SessionCatalogAuthority::open_existing(schema.database_url())?.is_none());
        // Verify opening read-only left the schema empty.
        assert!(AgentSessionCatalog::open_existing(schema.database_url())?.is_none());
        Ok(())
    }

    #[test]
    fn owned_close_fences_an_existing_forge_worker_and_replay_stays_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root =
            std::env::temp_dir().join(format!("orchestration-session-binding-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let registry = GlobalRegistry::open(root.join("registry.sqlite3"))?;
        let authority = SessionCatalogAuthority::new(schema.database_url())?;
        let control =
            control_with_location_service(LocationService::new(registry), schema.database_url())?;
        let (client, mut worker) = ForgeControlWorker::start(control)?;
        let principal = AuthenticatedPrincipal::TrustedStdio;
        let nonce = AgentSessionOpenRequestId::from_uuid(Uuid::now_v7());
        let first = client.agent_session_open(OpenAgentSession::new(
            AgentSessionId::from_uuid(Uuid::now_v7()),
            nonce,
            principal,
            TimestampMillis::new(10)?,
        ))?;
        let id = first.session().id();
        let resolved = client.agent_session_resolve(AgentSessionResolveRequest {
            session_id: id,
            principal,
        })?;
        assert_eq!(resolved, *first.session());
        let closed = authority.close(
            id,
            principal,
            first.session().revision(),
            TimestampMillis::new(11)?,
        )?;
        assert!(matches!(
            client.agent_session_resolve(AgentSessionResolveRequest {
                session_id: id,
                principal
            }),
            Err(error) if error.code() == ControlErrorCode::AgentSessionClosed
        ));
        let replay = client.agent_session_open(OpenAgentSession::new(
            AgentSessionId::from_uuid(Uuid::now_v7()),
            nonce,
            principal,
            TimestampMillis::new(12)?,
        ))?;
        assert!(!replay.created());
        assert_eq!(replay.session(), &closed);
        assert_eq!(closed.state(), AgentSessionState::Closed);
        drop(client);
        worker.shutdown()?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
