//! Transport-neutral Organization Mission operations: a thin facade over the
//! Operations owner, which decides every gate, the clock sample and the
//! single transaction of each command.

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::OperationsError;
use heterarchy_orchestration_operations::organization::OrganizationId;
use heterarchy_orchestration_operations::organization::mission::{
    OrganizationMissionReceipt, OrganizationMissionRequest, OrganizationMissionView,
    OrganizationTeamMissions,
};
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::OrchestrationRuntime;

impl OrchestrationRuntime {
    /// Execute or replay one local-operator Mission command. `now` is the
    /// trusted clock; Operations samples it once, after its lock, and only
    /// for a fresh request.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn execute_organization_mission(
        &self,
        request: &OrganizationMissionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> OrganizationOutcome<OrganizationMissionReceipt> {
        split_organization_result(self.catalog()?.execute_organization_mission(request, now))
    }

    /// The newest Missions of one Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization or Team is the inner
    /// error.
    pub fn organization_team_missions(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
    ) -> OrganizationOutcome<OrganizationTeamMissions> {
        split_organization_result(
            self.catalog()?
                .organization_team_missions(organization_id, team_id),
        )
    }

    /// One Mission of one Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization, Team or Mission is
    /// the inner error.
    pub fn organization_mission(
        &self,
        organization_id: OrganizationId,
        team_id: Uuid,
        mission_id: Uuid,
    ) -> OrganizationOutcome<OrganizationMissionView> {
        split_organization_result(self.catalog()?.organization_mission(
            organization_id,
            team_id,
            mission_id,
        ))
    }
}
