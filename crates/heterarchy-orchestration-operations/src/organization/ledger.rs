//! One consistent read of an Organization, its capacity and its Teams.

use crate::pg_db::Connection;

use super::authority::governance_authority;
use super::registry::{load_organization, organization_capacity};
use super::teams::load_team_views;
use super::types::{OrganizationError, OrganizationId, OrganizationLedger};

/// Read the ledger of a registered Organization in any state.
pub(super) fn read_ledger(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<OrganizationLedger, OrganizationError> {
    // Fails closed when the registry row coexists with legacy governance.
    governance_authority(connection, organization_id.scope())?;
    let organization = load_organization(connection, organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    Ok(OrganizationLedger {
        capacity: organization_capacity(connection, organization_id)?,
        teams: load_team_views(connection, organization_id)?,
        organization,
    })
}
