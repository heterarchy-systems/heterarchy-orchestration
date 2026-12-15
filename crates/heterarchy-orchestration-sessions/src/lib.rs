//! Orchestration-owned app-global PostgreSQL Agent identity catalogs and native
//! Forge logical-session authority binding.
//!
//! Logical Sessions remain the authority used by existing Workspace
//! participation. The Global Agent Profile catalog stores reusable Agent
//! identity metadata separately from Workspace membership and Forge effect
//! authority.

use forge_domain::{
    AgentSessionId, AgentSessionOpenOutcome, AgentSessionRevision, AuthenticatedPrincipal,
    OpenAgentSession, RegisteredAgentSession, TimestampMillis,
};
use forge_wire::control::{
    AgentSessionAuthority, AgentSessionAuthorityFailure, AgentSessionResolveRequest, ControlError,
};
use std::sync::Mutex;

mod catalog;
mod identity_mapping;
mod pg_worker;
mod profile_catalog;
mod static_sql;
pub mod test_postgres;

pub use catalog::{
    AGENT_SESSION_APPLICATION_ID, AGENT_SESSION_SCHEMA_VERSION, AgentSessionCatalog,
    AgentSessionCatalogError,
};
pub use identity_mapping::{AgentIdentityMappingError, link_existing_logical_session};
pub use pg_worker::{PgUrlError, parse_postgres_url};
pub use profile_catalog::{
    AGENT_PROFILE_APPLICATION_ID, AGENT_PROFILE_SCHEMA_VERSION, AgentProfile, AgentProfileCatalog,
    AgentProfileCreateOutcome, AgentProfileCreationOrigin, AgentProfileError, AgentProfileId,
    AgentProfileLifecycleState, AgentProfileLogicalSessionLink,
    AgentProfileLogicalSessionLinkOutcome, AgentProfileOperationalState,
    AgentProfileProviderFamily, AgentProfileRevision, CliEngine, CreateAgentProfile,
    ExecutionPreference, MAX_PERSONA_SKILL_ID_BYTES, ProfileConfiguration, ProfileMutation,
    ProfileMutationCommand, ProfileMutationKind, ProfileMutationReceipt, RolePromptDigest,
    is_retired_model_id, is_valid_persona_skill_id, validate_persona_skill_id,
};
pub use profile_catalog::{
    AgentProfileLogicalSessionHistory, MAX_AGENT_PROFILE_LOGICAL_SESSION_LINKS,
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

// The native authority boundary carries only stable redacted session failures.
// Detailed PostgreSQL errors remain available from the owned catalog API.
fn map_catalog_error(error: &AgentSessionCatalogError) -> ControlError {
    match error {
        AgentSessionCatalogError::SessionMissing(_)
        | AgentSessionCatalogError::ForeignPrincipal(_) => AgentSessionAuthorityFailure::NotFound,
        AgentSessionCatalogError::SessionIdConflict(_)
        | AgentSessionCatalogError::RevisionConflict(_)
        | AgentSessionCatalogError::Transition(_) => AgentSessionAuthorityFailure::Conflict,
        _ => AgentSessionAuthorityFailure::Unavailable,
    }
    .into_control_error()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_postgres::TestPostgresSchema;
    use forge_domain::{AgentSessionOpenRequestId, AgentSessionState, DirectTokenId};
    use forge_wire::control::ControlErrorCode;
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
    fn owned_close_fences_authority_resolve_and_replay_stays_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let authority = SessionCatalogAuthority::new(schema.database_url())?;
        let principal = AuthenticatedPrincipal::TrustedStdio;
        let foreign_principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
        let nonce = AgentSessionOpenRequestId::from_uuid(Uuid::now_v7());
        let first = authority.open(&OpenAgentSession::new(
            AgentSessionId::from_uuid(Uuid::now_v7()),
            nonce,
            principal,
            TimestampMillis::new(10)?,
        ))?;
        let id = first.session().id();
        let resolved = authority.resolve(AgentSessionResolveRequest {
            session_id: id,
            principal,
        })?;
        assert_eq!(resolved.as_ref(), Some(first.session()));
        assert_eq!(
            authority.resolve(AgentSessionResolveRequest {
                session_id: id,
                principal: foreign_principal,
            })?,
            None
        );
        let closed = authority.close(
            id,
            principal,
            first.session().revision(),
            TimestampMillis::new(11)?,
        )?;
        assert_eq!(closed.state(), AgentSessionState::Closed);
        assert_eq!(
            authority.resolve(AgentSessionResolveRequest {
                session_id: id,
                principal,
            })?,
            Some(closed.clone())
        );
        // Stale revision close fails closed with Conflict.
        let stale_close = authority.close(
            id,
            principal,
            first.session().revision(),
            TimestampMillis::new(12)?,
        );
        assert!(matches!(
            stale_close,
            Err(error) if error.code() == ControlErrorCode::AgentSessionConflict
        ));
        let replay = authority.open(&OpenAgentSession::new(
            AgentSessionId::from_uuid(Uuid::now_v7()),
            nonce,
            principal,
            TimestampMillis::new(12)?,
        ))?;
        assert!(!replay.created());
        assert_eq!(replay.session(), &closed);
        Ok(())
    }
}
