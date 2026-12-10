//! Governance authority resolution for one Team/participation scope.
//!
//! Exactly one authority governs a scope: a native Organization registry row
//! (profile-first) or a verified legacy import (session-bound). A registered
//! Organization that also carries legacy governance state is corrupt and
//! fails closed; it never falls back to the legacy leadership machinery.

use forge_domain::WorkspaceId;

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, params};

use super::types::{OrganizationError, OrganizationId, OrganizationState};

const SELECT_REGISTRY_STATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.state,l.workspace_id IS NOT NULL FROM ops_org_registry AS r LEFT JOIN ops_org_workspace_links AS l ON l.organization_id=r.organization_id WHERE r.organization_id=?1",
)
.as_str();
const EXISTS_REGISTRY_ROW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_registry WHERE organization_id=?1)",
)
.as_str();
const EXISTS_VERIFIED_IMPORT_ROW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_imports WHERE workspace_id=?1 AND phase=2)",
)
.as_str();
const EXISTS_LEGACY_LEADERSHIP_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_leadership WHERE workspace_id=?1)",
)
.as_str();
const EXISTS_SCOPE_USE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_imports WHERE workspace_id=?1) OR EXISTS(SELECT 1 FROM ops_teams WHERE workspace_id=?1) OR EXISTS(SELECT 1 FROM ops_workspace_participations WHERE workspace_id=?1) OR EXISTS(SELECT 1 FROM ops_leadership WHERE workspace_id=?1) OR EXISTS(SELECT 1 FROM ops_workspace_scope_registry WHERE workspace_id=?1) OR EXISTS(SELECT 1 FROM ops_org_registry WHERE organization_id=?1)",
)
.as_str();

/// The single authority that governs one scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GovernanceAuthority {
    /// An ACTIVE native Organization governs through profile-first tables.
    Profile,
    /// A verified legacy Workspace import governs through session-bound tables.
    LegacySession,
}

/// Proof that the current transaction observed an ACTIVE native Organization.
/// Profile-only participation may be created only under this proof.
#[derive(Debug, Clone, Copy)]
pub(super) struct ProfileGoverned {
    organization_id: OrganizationId,
}

impl ProfileGoverned {
    pub(super) const fn organization_id(self) -> OrganizationId {
        self.organization_id
    }
}

/// Resolve the governing authority of `scope`; `None` when neither exists.
///
/// # Errors
/// Fails closed when a registered Organization also carries a verified
/// import or legacy leadership state, or on storage failure.
pub(crate) fn governance_authority(
    connection: &Connection,
    scope: WorkspaceId,
) -> Result<Option<GovernanceAuthority>, OperationsError> {
    let scope_bytes = scope.into_uuid();
    let registered: Option<(String, bool)> = connection
        .query_row(
            SELECT_REGISTRY_STATE_SQL,
            params![scope_bytes.as_bytes()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((state, linked)) = registered {
        ensure_no_legacy_governance(connection, scope)?;
        return Ok(match (OrganizationState::decode(&state)?, linked) {
            (OrganizationState::Active, true) => Some(GovernanceAuthority::Profile),
            (OrganizationState::Active, false) | (OrganizationState::Archived, _) => None,
        });
    }
    if crate::teams::workspace_import_verified(connection, scope)? {
        return Ok(Some(GovernanceAuthority::LegacySession));
    }
    Ok(None)
}

fn ensure_no_legacy_governance(
    connection: &Connection,
    scope: WorkspaceId,
) -> Result<(), OperationsError> {
    let scope_bytes = scope.into_uuid();
    let imported: bool = connection.query_row(
        EXISTS_VERIFIED_IMPORT_ROW_SQL,
        params![scope_bytes.as_bytes()],
        |row| row.get(0),
    )?;
    let legacy_leadership: bool = connection.query_row(
        EXISTS_LEGACY_LEADERSHIP_SQL,
        params![scope_bytes.as_bytes()],
        |row| row.get(0),
    )?;
    if imported || legacy_leadership {
        return Err(OperationsError::Corrupt(
            "native organization carries legacy governance state",
        ));
    }
    Ok(())
}

/// Require an ACTIVE native Organization as the governing authority.
pub(super) fn require_profile_authority(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<ProfileGoverned, OrganizationError> {
    match governance_authority(connection, organization_id.scope())? {
        Some(GovernanceAuthority::Profile) => Ok(ProfileGoverned { organization_id }),
        Some(GovernanceAuthority::LegacySession) | None => {
            Err(OrganizationError::OrganizationNotFound)
        }
    }
}

/// Team read gate: a verified legacy import or an ACTIVE native Organization.
/// Legacy mutation gates stay on the verified import alone. A verified import
/// answers first, so legacy reads never depend on Organization state;
/// Organization creation and import preparation keep the two disjoint.
pub(crate) fn ensure_team_read_scope(
    connection: &Connection,
    scope: WorkspaceId,
) -> Result<(), OperationsError> {
    if crate::teams::workspace_import_verified(connection, scope)?
        || governance_authority(connection, scope)? == Some(GovernanceAuthority::Profile)
    {
        Ok(())
    } else {
        Err(OperationsError::Conflict(
            "team workspace import not verified",
        ))
    }
}

/// Whether `organization_id` currently holds active, linked Profile authority.
pub(super) fn has_profile_authority(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<bool, OperationsError> {
    Ok(governance_authority(connection, organization_id.scope())?
        == Some(GovernanceAuthority::Profile))
}

/// Whether `scope` has a native Organization registry row in any state.
pub(crate) fn is_registered_organization(
    connection: &Connection,
    scope: WorkspaceId,
) -> Result<bool, OperationsError> {
    Ok(connection.query_row(
        EXISTS_REGISTRY_ROW_SQL,
        params![scope.into_uuid().as_bytes()],
        |row| row.get(0),
    )?)
}

/// A fresh native Organization identity must not already be used by any
/// legacy or native governance state. The returned proof belongs to the
/// creating transaction, which establishes the registry row.
pub(super) fn ensure_unused_scope(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<ProfileGoverned, OrganizationError> {
    let used: bool = connection.query_row(
        EXISTS_SCOPE_USE_SQL,
        params![organization_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    if used {
        return Err(OrganizationError::ScopeConflict);
    }
    Ok(ProfileGoverned { organization_id })
}
