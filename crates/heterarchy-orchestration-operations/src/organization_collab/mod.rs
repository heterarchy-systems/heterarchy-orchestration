//! Domain-agnostic 2-tier Organization collaboration session persistence.
//!
//! Stores top-level collaboration sessions, staffed child `(organization_id, team_id)`
//! `DagRun` links (preserving `ops_org_dag_run_staffing` and `MERIT_SELECTED`
//! mission-evidence compatibility), audience-separated external packets
//! (`CEO_DISPATCH`, `EXECUTIVE_REPORT`, `PEER_HANDOFF`, `PEER_REJECTION`,
//! `CEO_ARBITRATION`), and fail-closed `ceo_full_delegation` receipts.

pub(crate) mod schema;
mod store;
#[cfg(test)]
mod tests;
mod types;

use uuid::Uuid;

use crate::organization::OrganizationId;
use crate::{OperationsCatalog, OperationsError};

pub use types::{
    AppendOrganizationCollabDelegationReceiptCommand, AppendOrganizationCollabPacketCommand,
    CreateOrganizationCollabSessionCommand, DEFAULT_MAX_PEER_REJECTION_ROUNDS,
    DEFAULT_ORG_COLLAB_LIST_LIMIT, DelegatedDecisionTriggerReason,
    MAX_ORG_COLLAB_ACCEPTANCE_JSON_BYTES, MAX_ORG_COLLAB_BODY_BYTES,
    MAX_ORG_COLLAB_COMMIT_OID_BYTES, MAX_ORG_COLLAB_DISPLAY_NAME_BYTES, MAX_ORG_COLLAB_LIST_LIMIT,
    MAX_ORG_COLLAB_SELECTED_TEAMS, MAX_ORG_COLLAB_SUMMARY_BYTES, MAX_ORG_COLLAB_TITLE_BYTES,
    MAX_ORG_COLLAB_WORKTREE_REF_BYTES, MAX_PEER_REJECTION_ROUNDS, OrganizationCollabCreateReceipt,
    OrganizationCollabDelegationReceiptRecord, OrganizationCollabError,
    OrganizationCollabInspection, OrganizationCollabPacketKind, OrganizationCollabPacketRecord,
    OrganizationCollabSelectionMode, OrganizationCollabSessionRecord, OrganizationCollabState,
    OrganizationCollabTeamRunRecord, OrganizationCollabUnitKind,
    RecordOrganizationCollabTeamRunCommand, SettleOrganizationCollabTeamRunCommand,
    TransitionOrganizationCollabSessionCommand,
};

impl OperationsCatalog {
    /// Create a new 2-tier Organization collaboration session or replay an
    /// exact `(organization_id, request_id)` submission idempotently.
    ///
    /// # Errors
    /// Rejects invalid inputs, inactive/unlinked Organizations, Workspace
    /// mismatches, conflicting request-id reuse, and storage errors.
    pub fn create_org_collab_session(
        &mut self,
        command: &CreateOrganizationCollabSessionCommand,
    ) -> Result<OrganizationCollabCreateReceipt, OrganizationCollabError> {
        store::create_session(&mut self.connection, command)
    }

    /// Read one 2-tier Organization collaboration session record.
    ///
    /// # Errors
    /// Fails closed on corrupt stored rows or database errors.
    pub fn get_org_collab_session(
        &self,
        organization_id: OrganizationId,
        collab_session_id: Uuid,
    ) -> Result<Option<OrganizationCollabSessionRecord>, OperationsError> {
        store::get_session(&self.connection, organization_id, collab_session_id)
    }

    /// Read a consistent full snapshot of one collaboration session, its child
    /// team runs (joined with authoritative `ops_dag_runs.state`), official
    /// external packets, and delegated decision receipts.
    ///
    /// # Errors
    /// Fails closed on corrupt stored rows or database errors.
    pub fn get_org_collab_inspection(
        &self,
        organization_id: OrganizationId,
        collab_session_id: Uuid,
    ) -> Result<Option<OrganizationCollabInspection>, OperationsError> {
        store::get_inspection(&self.connection, organization_id, collab_session_id)
    }

    /// List collaboration sessions of one Organization, newest first, bounded
    /// by `1..=MAX_ORG_COLLAB_LIST_LIMIT`.
    ///
    /// # Errors
    /// Fails closed on corrupt stored rows or database errors.
    pub fn list_org_collab_sessions(
        &self,
        organization_id: OrganizationId,
        limit: usize,
    ) -> Result<Vec<OrganizationCollabSessionRecord>, OperationsError> {
        store::list_sessions(&self.connection, organization_id, limit)
    }

    /// List open `HUMAN_REVIEW` collaboration sessions awaiting Owner review.
    ///
    /// # Errors
    /// Fails closed on corrupt stored rows or database errors.
    pub fn list_open_org_collab_human_reviews(
        &self,
        organization_id: OrganizationId,
        limit: usize,
    ) -> Result<Vec<OrganizationCollabSessionRecord>, OperationsError> {
        store::list_open_human_review_sessions(&self.connection, organization_id, limit)
    }

    /// Transition a collaboration session's lifecycle state and rejection counter.
    ///
    /// # Errors
    /// Rejects missing sessions, illegal terminal or backward transitions,
    /// `HUMAN_REVIEW` transitions missing `human_review_reason` or
    /// `owner_inbox_item_id`, and out-of-range counters.
    pub fn transition_org_collab_session(
        &mut self,
        command: &TransitionOrganizationCollabSessionCommand,
    ) -> Result<OrganizationCollabSessionRecord, OrganizationCollabError> {
        store::transition_session(&mut self.connection, command)
    }

    /// Record a staffed child `(organization_id, team_id)` `DagRun` inside a
    /// collaboration session, verifying `ops_org_dag_run_staffing` ownership.
    ///
    /// # Errors
    /// Rejects unstaffed `dag_run_id` values, terminal/missing sessions,
    /// invalid inputs, and storage errors.
    pub fn record_org_collab_team_run(
        &mut self,
        command: &RecordOrganizationCollabTeamRunCommand,
    ) -> Result<OrganizationCollabTeamRunRecord, OrganizationCollabError> {
        store::record_team_run(&mut self.connection, command)
    }

    /// Record settlement metadata (`promoted_commit_oid`, `settled_at_ms`) for
    /// a child team run after its convergence completes.
    ///
    /// # Errors
    /// Rejects missing team runs, invalid inputs, and storage errors.
    pub fn settle_org_collab_team_run(
        &mut self,
        command: &SettleOrganizationCollabTeamRunCommand,
    ) -> Result<OrganizationCollabTeamRunRecord, OrganizationCollabError> {
        store::settle_team_run(&mut self.connection, command)
    }

    /// Append one official external collaboration packet (`CEO_DISPATCH`,
    /// `EXECUTIVE_REPORT`, `PEER_HANDOFF`, `PEER_REJECTION`, `CEO_ARBITRATION`).
    ///
    /// # Errors
    /// Rejects invalid endpoint shapes, unstaffed `source_dag_run_id`, missing
    /// sessions, and storage errors.
    pub fn append_org_collab_packet(
        &mut self,
        command: &AppendOrganizationCollabPacketCommand,
    ) -> Result<OrganizationCollabPacketRecord, OrganizationCollabError> {
        store::append_packet(&mut self.connection, command)
    }

    /// Append one CEO delegated arbitration/sign-off receipt, failing closed
    /// unless the session explicitly enabled `ceo_full_delegation = true` and
    /// the action stays within configured workspace sandbox permissions.
    ///
    /// # Errors
    /// Rejects disabled `ceo_full_delegation`, outside-sandbox actions, missing
    /// sessions, invalid inputs, and storage errors.
    pub fn append_org_collab_delegation_receipt(
        &mut self,
        command: &AppendOrganizationCollabDelegationReceiptCommand,
    ) -> Result<OrganizationCollabDelegationReceiptRecord, OrganizationCollabError> {
        store::append_delegation_receipt(&mut self.connection, command)
    }
}
