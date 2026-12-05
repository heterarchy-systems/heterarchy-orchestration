//! Durable logical Session holds for exact Home accept-and-take requests.

mod model;
mod repository;
pub(super) mod schema;

#[cfg(test)]
mod tests;

pub use model::{
    HomeAcceptanceOperationsAdmission, HomeAcceptanceOperationsResolution,
    HomeAcceptanceSessionHoldReference, HomeAcceptanceSessionIntent, HomeAcceptanceSessionRecord,
    HomeAcceptanceSessionResolution, HomeAcceptanceSessionState,
};

use forge_domain::{
    AgentSessionId, AuthenticatedPrincipal, OrchestrationIssuerId, TimestampMillis,
};
use forge_persistence::HomeHandoffAcceptanceOutcomeRecord;
use postgres::GenericClient;
use thiserror::Error;
use uuid::Uuid;

use super::{AgentSessionCatalog, AgentSessionCatalogError};
use crate::pg_worker::PgWorkerError;
use repository::{acquire, get, pending, resolve};

const MAX_PENDING_PAGE_SIZE: u16 = 64;

/// One native acquire result. Resolved means a prior exact Aborted outcome
/// fenced this request before its delayed acquisition arrived.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HomeAcceptanceSessionAcquireOutcome {
    Held {
        record: HomeAcceptanceSessionRecord,
        created: bool,
    },
    Resolved(HomeAcceptanceSessionRecord),
}

/// Bounded page of unresolved Session holds, scoped to the selected issuer.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeAcceptanceSessionPendingPage {
    records: Vec<HomeAcceptanceSessionRecord>,
    next_after: Option<Uuid>,
}

impl HomeAcceptanceSessionPendingPage {
    pub fn records(&self) -> &[HomeAcceptanceSessionRecord] {
        &self.records
    }

    #[must_use]
    pub const fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

/// Typed Session-owner persistence and recovery failures.
#[derive(Debug, Error)]
pub enum HomeAcceptanceSessionError {
    #[error("PostgreSQL Home Session hold error: {0}")]
    Postgres(String),
    #[error("Agent Session catalog readback failed")]
    Catalog(#[source] Box<AgentSessionCatalogError>),
    #[error("logical Session does not match the requested Home hold")]
    Session(#[source] Box<AgentSessionCatalogError>),
    #[error(transparent)]
    Snapshot(#[from] forge_domain::HomeHandoffTakeRequestSnapshotError),
    #[error("invalid Home Session hold intent: {0}")]
    InvalidIntent(&'static str),
    #[error("invalid Home Session hold resolution: {0}")]
    InvalidResolution(&'static str),
    #[error("Home Session hold request conflicts with prior history")]
    Conflict,
    #[error("Home Session hold record is corrupt: {0}")]
    Corrupt(&'static str),
    #[error("Home Session catalog schema is missing or damaged at {0}")]
    Schema(&'static str),
    #[error("Home Session hold page size must be between 1 and {MAX_PENDING_PAGE_SIZE}")]
    PageSize,
    #[error("Home Session hold clock could not establish a valid local transition")]
    Clock,
    #[error(
        "Home acceptance {acceptance_id} may have committed; exact Session hold readback is required: {detail}"
    )]
    CommitUnconfirmed { acceptance_id: Uuid, detail: String },
    #[error("Home acceptance {acceptance_id} committed but Session catalog readback failed")]
    ReadbackRequired {
        acceptance_id: Uuid,
        #[source]
        source: Box<AgentSessionCatalogError>,
    },
}

impl From<PgWorkerError> for HomeAcceptanceSessionError {
    fn from(error: PgWorkerError) -> Self {
        Self::Postgres(error.to_string())
    }
}

impl From<AgentSessionCatalogError> for HomeAcceptanceSessionError {
    fn from(error: AgentSessionCatalogError) -> Self {
        Self::Catalog(Box::new(error))
    }
}

fn catalog_error(error: AgentSessionCatalogError) -> HomeAcceptanceSessionError {
    HomeAcceptanceSessionError::Catalog(Box::new(error))
}

/// Native catalog acquire/get/resolve API. Callers authenticate the configured
/// issuer and consume actual Source and Operations owner reads before settling.
impl AgentSessionCatalog {
    /// Commit one exact acceptance intent and pin its currently Open Session.
    ///
    /// A prior exact Held row replays without resampling time. A prior
    /// resolution replays as Resolved and cannot reopen the pin. The principal
    /// and issuer arguments come from the authenticated runtime/configuration,
    /// not from an untrusted request body.
    ///
    /// # Errors
    /// Rejects foreign issuer/principal, changed intent, closed/stale Session,
    /// schema damage, and uncertain commit or readback.
    pub fn acquire_home_acceptance_session<C>(
        &mut self,
        intent: &HomeAcceptanceSessionIntent,
        authenticated_principal: AuthenticatedPrincipal,
        configured_issuer: OrchestrationIssuerId,
        sample_clock: C,
    ) -> Result<HomeAcceptanceSessionAcquireOutcome, AgentSessionCatalogError>
    where
        C: FnOnce() -> Result<TimestampMillis, HomeAcceptanceSessionError>,
    {
        if configured_issuer != intent.issuer() || authenticated_principal != intent.principal() {
            return Err(HomeAcceptanceSessionError::Conflict.into_catalog_error());
        }
        acquire(
            self,
            intent,
            authenticated_principal,
            configured_issuer,
            sample_clock,
        )
        .map_err(HomeAcceptanceSessionError::into_catalog_error)
    }

    /// Resolve an exact Source terminal after Operations has durably settled
    /// admission/absence for this acceptance. This is a trusted native owner
    /// boundary; DTO fields do not authenticate the external catalog reads.
    /// The configured issuer, immutable intent, Source terminal and Operations
    /// resolution must agree. Recovery may settle after the original Session
    /// closes; it never releases by timeout, missing Source row or clock expiry.
    ///
    /// # Errors
    /// Rejects changed Source/Operations evidence, stale identity, incompatible
    /// local hold, schema damage and uncertain commit/readback outcomes.
    pub fn resolve_home_acceptance_session<C>(
        &mut self,
        intent: &HomeAcceptanceSessionIntent,
        configured_issuer: OrchestrationIssuerId,
        source_terminal: &HomeHandoffAcceptanceOutcomeRecord,
        operations: HomeAcceptanceOperationsResolution,
        sample_clock: C,
    ) -> Result<HomeAcceptanceSessionRecord, AgentSessionCatalogError>
    where
        C: FnOnce() -> Result<TimestampMillis, HomeAcceptanceSessionError>,
    {
        if configured_issuer != intent.issuer() {
            return Err(HomeAcceptanceSessionError::Conflict.into_catalog_error());
        }
        resolve(self, intent, source_terminal, operations, sample_clock)
            .map_err(HomeAcceptanceSessionError::into_catalog_error)
    }

    /// Read exact acceptance history only for its original issuer and principal.
    /// Missing history remains None; callers cannot turn absence into release.
    ///
    /// # Errors
    /// Rejects foreign owner identities, corrupt rows and persistence errors.
    pub fn home_acceptance_session(
        &self,
        acceptance_id: Uuid,
        configured_issuer: OrchestrationIssuerId,
        authenticated_principal: AuthenticatedPrincipal,
    ) -> Result<Option<HomeAcceptanceSessionRecord>, AgentSessionCatalogError> {
        get(
            self,
            acceptance_id,
            configured_issuer,
            Some(authenticated_principal),
        )
        .map_err(HomeAcceptanceSessionError::into_catalog_error)
    }

    /// Read exact acceptance history for the configured issuer during local
    /// crash recovery before a caller principal is attached.
    ///
    /// # Errors
    /// Rejects foreign issuer ownership, corrupt rows and persistence errors.
    pub fn home_acceptance_session_for_recovery(
        &self,
        acceptance_id: Uuid,
        configured_issuer: OrchestrationIssuerId,
    ) -> Result<Option<HomeAcceptanceSessionRecord>, AgentSessionCatalogError> {
        get(self, acceptance_id, configured_issuer, None)
            .map_err(HomeAcceptanceSessionError::into_catalog_error)
    }

    /// Read one bounded ascending page of unresolved Session holds for one
    /// configured issuer.
    ///
    /// # Errors
    /// Rejects invalid page bounds, corrupt rows and persistence errors.
    pub fn pending_home_acceptance_sessions(
        &self,
        configured_issuer: OrchestrationIssuerId,
        after: Option<Uuid>,
        limit: u16,
    ) -> Result<HomeAcceptanceSessionPendingPage, AgentSessionCatalogError> {
        pending(self, configured_issuer, after, limit)
            .map_err(HomeAcceptanceSessionError::into_catalog_error)
    }
}

pub(super) fn ensure_session_unpinned(
    client: &mut impl GenericClient,
    session_id: AgentSessionId,
) -> Result<(), AgentSessionCatalogError> {
    repository::ensure_unpinned(client, session_id)
}

impl HomeAcceptanceSessionError {
    fn into_catalog_error(self) -> AgentSessionCatalogError {
        AgentSessionCatalogError::HomeAcceptance(Box::new(self))
    }
}
