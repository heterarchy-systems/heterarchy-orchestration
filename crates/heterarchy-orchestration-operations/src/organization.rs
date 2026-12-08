//! Native, profile-first Organizations.
//!
//! An Organization is a first-class governance scope with no Forge Workspace
//! or project dependency. Its identity keys the shared Team, membership and
//! participation tables; its registry, settings, leadership, request and
//! `DagRun` staffing rows live in Organization-owned tables. Authority over a
//! scope is resolved once: a registered Organization never falls back to the
//! session-bound legacy leadership machinery.

/// Closed text enums stored as UPPERCASE labels. The `@projection` form has
/// no storage decoder, for values that are derived and never stored.
macro_rules! label_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        label_enum!(@projection $(#[$meta])* $name { $($variant => $label),+ });

        impl $name {
            pub(in crate::organization) fn decode(value: &str) -> Result<Self, OperationsError> {
                Self::parse(value).ok_or(OperationsError::Corrupt(stringify!($name)))
            }
        }
    };
    (@projection $(#[$meta:meta])* $name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label),+
                }
            }

            /// Parse an UPPERCASE wire or storage label.
            #[must_use]
            pub fn parse(value: &str) -> Option<Self> {
                match value {
                    $($label => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

mod authority;
pub mod governance;
mod ledger;
pub mod mission;
mod registry;
mod requests;
pub(crate) mod schema;
mod staffing;
mod teams;
#[cfg(test)]
mod tests;
mod types;

use std::collections::BTreeMap;

use forge_domain::WorkspaceId;
use uuid::Uuid;

use crate::pg_db::Transaction;
use crate::{OperationsCatalog, OperationsError};

pub(crate) use authority::{ensure_team_read_scope, is_registered_organization};
pub(crate) use staffing::EXISTS_ORGANIZATION_STAFFING_SQL;
pub use staffing::{
    BindDagRunOrganizationStaffingCommand, DagRunOrganizationStaffingRecord, DagRunTeamRef,
    OrganizationStaffingCoordinatorKind, OrganizationStaffingMember, OrganizationStaffingRole,
    OrganizationTeamStaffingRead, OrganizationTeamStaffingSnapshot,
};
pub use types::{
    AddOrganizationTeamMemberCommand, CreateOrganizationCommand, CreateOrganizationTeamCommand,
    MAX_ORGANIZATION_AGENTS, MAX_ORGANIZATION_DISPLAY_NAME_CHARS, MAX_ORGANIZATION_PURPOSE_CHARS,
    MAX_ORGANIZATION_TEAM_MEMBERS, MAX_ORGANIZATION_TEAM_ROLE_CHARS, MAX_ORGANIZATION_TEAMS,
    MAX_ORGANIZATIONS_PER_READ, OrganizationCapacity, OrganizationCreateReceipt, OrganizationError,
    OrganizationId, OrganizationLedger, OrganizationRecord, OrganizationState,
    OrganizationTeamLeader, OrganizationTeamLeadership, OrganizationTeamLeadershipBasis,
    OrganizationTeamLeadershipState, OrganizationTeamMemberInput, OrganizationTeamReceipt,
    OrganizationTeamView, RemoveOrganizationTeamMemberCommand, RetireOrganizationTeamCommand,
};

/// A policy input the service built itself was refused: an invariant
/// breach, never a client error.
fn invariant<E>(label: &'static str) -> impl Fn(E) -> OperationsError {
    move |_| OperationsError::Corrupt(label)
}

/// A stored, non-negative millisecond time as the policy's unsigned clock.
fn time(value: i64) -> Result<u64, OperationsError> {
    u64::try_from(value).map_err(|_| OperationsError::Corrupt("organization time"))
}

fn commit_read(transaction: Transaction<'_>) -> Result<(), OperationsError> {
    transaction.commit().map_err(OperationsError::Database)
}

fn commit_mutation(
    transaction: Transaction<'_>,
    organization_id: OrganizationId,
    request_id: Uuid,
) -> Result<(), OperationsError> {
    transaction
        .commit()
        .map_err(|source| OperationsError::OperationCommitUnconfirmed {
            workspace_id: organization_id.scope(),
            request_id,
            source,
        })
}

impl OperationsCatalog {
    /// Create a native Organization with an existing Agent Profile as its
    /// Orchestrator. Exact replays of the request id return the stored
    /// Organization.
    ///
    /// # Errors
    /// Rejects invalid text, request-id reuse, identities already used by any
    /// legacy or native governance state, and storage failures.
    pub fn create_organization(
        &mut self,
        command: &CreateOrganizationCommand,
    ) -> Result<OrganizationCreateReceipt, OrganizationError> {
        registry::create_organization(&mut self.connection, command)
    }

    /// Every registered Organization, oldest first, bounded by
    /// [`MAX_ORGANIZATIONS_PER_READ`].
    ///
    /// # Errors
    /// Fails on corrupt registry rows or storage failures.
    pub fn list_organizations(&self) -> Result<Vec<OrganizationRecord>, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let organizations = registry::list_organizations(&transaction)?;
        commit_read(transaction)?;
        Ok(organizations)
    }

    /// One consistent ledger snapshot of a registered Organization.
    ///
    /// # Errors
    /// `OrganizationNotFound` for unregistered identities; fails closed on
    /// corrupt or mixed governance state.
    pub fn organization_ledger(
        &self,
        organization_id: OrganizationId,
    ) -> Result<OrganizationLedger, OrganizationError> {
        let transaction = self.connection.unchecked_transaction()?;
        let ledger = ledger::read_ledger(&transaction, organization_id)?;
        commit_read(transaction)?;
        Ok(ledger)
    }

    /// Whether any Organization command already recorded `request_id`.
    ///
    /// # Errors
    /// Storage failures.
    pub fn organization_request_recorded(&self, request_id: Uuid) -> Result<bool, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let recorded = requests::request_recorded(&transaction, request_id)?;
        commit_read(transaction)?;
        Ok(recorded)
    }

    /// Whether `scope` is a registered native Organization in any state.
    ///
    /// # Errors
    /// Storage failures.
    pub fn is_native_organization(&self, scope: WorkspaceId) -> Result<bool, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let registered = is_registered_organization(&transaction, scope)?;
        commit_read(transaction)?;
        Ok(registered)
    }

    /// Form an Organization Team from existing Agent Profiles. The Team starts
    /// ACTIVE and LEADERLESS.
    ///
    /// # Errors
    /// Closed Organization failures for caps, Home Team exclusivity, the
    /// Orchestrator as member, request-id reuse and invalid input.
    pub fn create_organization_team(
        &mut self,
        command: &CreateOrganizationTeamCommand,
    ) -> Result<OrganizationTeamReceipt, OrganizationError> {
        teams::create_team(&mut self.connection, command)
    }

    /// Add one Agent Profile to an ACTIVE Organization Team at the expected
    /// Team revision.
    ///
    /// # Errors
    /// Closed Organization failures, including stale revisions and caps.
    pub fn add_organization_team_member(
        &mut self,
        command: &AddOrganizationTeamMemberCommand,
    ) -> Result<OrganizationTeamReceipt, OrganizationError> {
        teams::add_member(&mut self.connection, command)
    }

    /// Remove one joined member at the expected Team revision. Removing the
    /// Team Leader vacates leadership.
    ///
    /// # Errors
    /// Closed Organization failures, including stale revisions.
    pub fn remove_organization_team_member(
        &mut self,
        command: &RemoveOrganizationTeamMemberCommand,
    ) -> Result<OrganizationTeamReceipt, OrganizationError> {
        teams::remove_member(&mut self.connection, command)
    }

    /// Retire an ACTIVE Organization Team at the expected Team revision,
    /// releasing its members and vacating its leadership.
    ///
    /// # Errors
    /// Closed Organization failures, including stale revisions.
    pub fn retire_organization_team(
        &mut self,
        command: &RetireOrganizationTeamCommand,
    ) -> Result<OrganizationTeamReceipt, OrganizationError> {
        teams::retire_team(&mut self.connection, command)
    }

    /// Consistent read of one Organization Team for `DagRun` staffing.
    ///
    /// # Errors
    /// Fails closed on corrupt or mixed governance state.
    pub fn organization_team_staffing_snapshot(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
    ) -> Result<OrganizationTeamStaffingRead, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let read = staffing::staffing_snapshot(&transaction, organization_id, team_id)?;
        commit_read(transaction)?;
        Ok(read)
    }

    /// Durably bind an existing `DagRun` to the observed Organization Team
    /// roster. An identical binding replays; a drifted Team is stale.
    ///
    /// # Errors
    /// Stale Team/leadership/Organization revisions or roster, a conflicting
    /// legacy or Organization binding, and storage failures.
    pub fn bind_dag_run_organization_staffing(
        &mut self,
        command: &BindDagRunOrganizationStaffingCommand,
    ) -> Result<DagRunOrganizationStaffingRecord, OrganizationError> {
        let transaction = self
            .connection
            .transaction_with_behavior(crate::pg_db::TransactionBehavior::Immediate)?;
        let record = staffing::bind_staffing(&transaction, command)?;
        transaction
            .commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: self.destination,
                source,
            })?;
        Ok(record)
    }

    /// The Organization staffing binding of one `DagRun`, if any. Tests only;
    /// production reads the Team projection through [`Self::get_dag_run_team_ref`].
    #[cfg(test)]
    fn get_dag_run_organization_staffing(
        &self,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunOrganizationStaffingRecord>, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let record = staffing::staffing_record(&transaction, dag_run_id)?;
        commit_read(transaction)?;
        Ok(record)
    }

    /// The Team projection of one `DagRun` from either binding kind.
    ///
    /// # Errors
    /// Storage or decoding failures.
    pub fn get_dag_run_team_ref(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunTeamRef>, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let team = staffing::team_ref(&transaction, workspace_id, dag_run_id)?;
        commit_read(transaction)?;
        Ok(team)
    }

    /// Bulk Team projection of `DagRuns` in one run Workspace.
    ///
    /// # Errors
    /// Storage or decoding failures.
    pub fn list_dag_run_team_refs(
        &self,
        workspace_id: WorkspaceId,
        dag_run_ids: &[Uuid],
    ) -> Result<BTreeMap<Uuid, DagRunTeamRef>, OperationsError> {
        let transaction = self.connection.unchecked_transaction()?;
        let teams = staffing::team_refs(&transaction, workspace_id, dag_run_ids)?;
        commit_read(transaction)?;
        Ok(teams)
    }
}
