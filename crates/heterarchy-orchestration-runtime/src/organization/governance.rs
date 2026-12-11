//! Transport-neutral Organization Team governance (recall and the
//! merit-based successor selection): a thin facade over the Operations
//! owner, which decides every gate, the clock sample and the single
//! transaction of each command.

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::OperationsError;
use heterarchy_orchestration_operations::organization::OrganizationId;
use heterarchy_orchestration_operations::organization::governance::{
    OpenOwnerDecisionRead, OrganizationGovernanceReceipt, OrganizationGovernanceRequest,
    OrganizationMotionView, OrganizationSuccessorSelectionView, OrganizationTeamGovernance,
};
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::{OrchestrationRuntime, RuntimeError};

impl OrchestrationRuntime {
    /// Execute or replay one local-operator governance command. `now` is the
    /// trusted clock; Operations samples it once, after its lock, and only
    /// for a fresh request.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn execute_organization_governance(
        &self,
        request: &OrganizationGovernanceRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> OrganizationOutcome<OrganizationGovernanceReceipt> {
        split_organization_result(
            self.catalog()?
                .execute_organization_governance(request, now),
        )
    }

    /// The governance state of one Organization Team; `now` decides whether
    /// a recall lockout is still in force.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization or Team is the inner
    /// error.
    pub fn organization_team_governance(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        now: TimestampMillis,
    ) -> OrganizationOutcome<OrganizationTeamGovernance> {
        split_organization_result(self.catalog()?.organization_team_governance(
            organization_id,
            team_id,
            now,
        ))
    }

    /// One motion of one Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization, Team or motion is
    /// the inner error.
    pub fn organization_motion(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        motion_id: Uuid,
    ) -> OrganizationOutcome<OrganizationMotionView> {
        split_organization_result(self.catalog()?.organization_motion(
            organization_id,
            team_id,
            motion_id,
        ))
    }

    /// One successor selection of one Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization, Team or selection
    /// is the inner error.
    pub fn organization_successor_selection(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        selection_id: Uuid,
    ) -> OrganizationOutcome<OrganizationSuccessorSelectionView> {
        split_organization_result(self.catalog()?.organization_successor_selection(
            organization_id,
            team_id,
            selection_id,
        ))
    }

    /// Every OPEN Team and Orchestrator owner decision across ACTIVE
    /// workspace-linked Organizations, oldest first.
    ///
    /// # Errors
    /// Bounds, corrupt store rows, or infrastructure failures.
    pub fn open_owner_decisions(&self) -> Result<Vec<OpenOwnerDecisionRead>, RuntimeError> {
        Ok(self.catalog()?.open_owner_decisions()?)
    }
}
