//! Transport-neutral native Organization operations.
//!
//! Operations owns Organization storage, caps and idempotency. This facade
//! adds what Operations cannot decide on its own: Agent Profile existence and
//! the Organization model policy, both read from the Agent Profile catalog
//! under the profiles-before-operations lock order. Authorization (local
//! operator only in this slice) stays with the transport.

mod governance;
mod mission;
mod orchestrator;
mod staffing;
pub mod succession;

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_operations::organization::{
    AddOrganizationTeamMemberCommand, ArchiveOrganizationCommand, CreateOrganizationCommand,
    CreateOrganizationTeamCommand, OrganizationArchiveReceipt, OrganizationCreateReceipt,
    OrganizationError, OrganizationId, OrganizationLedger, OrganizationRecord,
    OrganizationTeamReceipt, RemoveOrganizationTeamMemberCommand, RetireOrganizationTeamCommand,
    WorkspaceOrganizationRead,
};
use heterarchy_orchestration_operations::situation_board::WorkspaceSituationBoardRead;
use heterarchy_orchestration_operations::{OperationsCatalog, OperationsError};
use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;
use heterarchy_orchestration_sessions::{
    AgentProfileCatalog, AgentProfileId, AgentProfileLifecycleState, ExecutionPreference,
};
use uuid::Uuid;

use crate::{OrchestrationRuntime, RuntimeError};

pub use orchestrator::{OrchestratorAdvanced, OrchestratorDriverStep, OrchestratorDriverStepped};
pub use staffing::{OrganizationTeamDagRunStaffing, OrganizationTeamDagRunStaffingSnapshot};

/// Domain outcome of one Organization operation. Infrastructure failures are
/// lifted into the outer [`RuntimeError`].
pub type OrganizationOutcome<T> = Result<Result<T, OrganizationError>, RuntimeError>;

pub(crate) fn split_organization_result<T>(
    outcome: Result<T, OrganizationError>,
) -> OrganizationOutcome<T> {
    match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(OrganizationError::Operations(error)) => Err(RuntimeError::from(error)),
        Err(domain) => Ok(Err(domain)),
    }
}

/// A profile is admissible into an Organization while it exists and is not
/// retired.
fn ensure_profile_admissible(
    profiles: &AgentProfileCatalog,
    profile_id: AgentProfileId,
) -> Result<Option<heterarchy_orchestration_sessions::AgentProfile>, RuntimeError> {
    Ok(profiles
        .resolve(profile_id)
        .map_err(crate::profile_error_to_runtime)?
        .filter(|profile| profile.lifecycle_state() != AgentProfileLifecycleState::Retired))
}

/// Every new member profile must exist; with a non-empty Organization model
/// policy, each member's preferred model must be known and allowed. Same rule
/// as Workspace Team admission.
fn admit_member_profiles(
    profiles: &AgentProfileCatalog,
    catalog: &OperationsCatalog,
    organization_id: OrganizationId,
    members: &[AgentProfileId],
) -> Result<Result<(), OrganizationError>, RuntimeError> {
    let excluded = catalog.get_workspace_excluded_models(organization_id.scope())?;
    for &profile_id in members {
        let Some(profile) = ensure_profile_admissible(profiles, profile_id)? else {
            return Ok(Err(OrganizationError::ProfileNotFound));
        };
        if excluded.is_empty() {
            continue;
        }
        let model = profile
            .execution_preference()
            .map(ExecutionPreference::preferred_model)
            .or_else(|| profile.preferred_model());
        if model.is_none_or(|model| is_model_excluded_in_set(model, &excluded)) {
            return Ok(Err(OrganizationError::TeamModelForbidden));
        }
    }
    Ok(Ok(()))
}

impl OrchestrationRuntime {
    /// Create or replay one native Organization.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn create_organization(
        &self,
        command: &CreateOrganizationCommand,
    ) -> OrganizationOutcome<OrganizationCreateReceipt> {
        let profiles = self.profile_catalog_guard()?;
        let mut catalog = self.catalog()?;
        let profile_admissible =
            ensure_profile_admissible(&profiles, command.orchestrator_profile_id)?.is_some();
        split_organization_result(
            catalog.create_organization_with_profile_admission(command, profile_admissible),
        )
    }

    /// The ACTIVE Organization linked to `workspace_id` with its activity, or
    /// none.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn workspace_organization(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<WorkspaceOrganizationRead, RuntimeError> {
        Ok(self.catalog()?.workspace_organization(workspace_id)?)
    }

    /// Single-snapshot Situation Board catalog read for `workspace_id`.
    ///
    /// # Errors
    /// Infrastructure, corruption, or active-item bound failures.
    pub fn workspace_situation_board(
        &self,
        workspace_id: WorkspaceId,
        now_ms: TimestampMillis,
    ) -> Result<WorkspaceSituationBoardRead, RuntimeError> {
        self.catalog()?
            .read_workspace_situation_board(workspace_id, now_ms)
            .map_err(|error| match error {
                error @ OperationsError::Bounds(_) => RuntimeError::persistence(error),
                other => RuntimeError::from(other),
            })
    }

    /// Archive an idle native Organization.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn archive_organization(
        &self,
        command: &ArchiveOrganizationCommand,
    ) -> OrganizationOutcome<OrganizationArchiveReceipt> {
        split_organization_result(self.catalog()?.archive_organization(command))
    }

    /// Every registered Organization, oldest first.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn list_organizations(&self) -> Result<Vec<OrganizationRecord>, RuntimeError> {
        Ok(self.catalog()?.list_organizations()?)
    }

    /// One consistent Organization ledger snapshot.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization is the inner error.
    pub fn organization_ledger(
        &self,
        organization_id: OrganizationId,
    ) -> OrganizationOutcome<OrganizationLedger> {
        split_organization_result(self.catalog()?.organization_ledger(organization_id))
    }

    /// Form an Organization Team from existing Agent Profiles.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn create_organization_team(
        &self,
        command: &CreateOrganizationTeamCommand,
    ) -> OrganizationOutcome<OrganizationTeamReceipt> {
        let members: Vec<AgentProfileId> = command
            .members
            .iter()
            .map(|member| member.profile_id)
            .collect();
        self.with_member_admission(
            command.organization_id,
            command.request_id,
            &members,
            |catalog| catalog.create_organization_team(command),
        )
    }

    /// Add one Agent Profile to an Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn add_organization_team_member(
        &self,
        command: &AddOrganizationTeamMemberCommand,
    ) -> OrganizationOutcome<OrganizationTeamReceipt> {
        self.with_member_admission(
            command.organization_id,
            command.request_id,
            &[command.member.profile_id],
            |catalog| catalog.add_organization_team_member(command),
        )
    }

    /// Remove one joined member from an Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn remove_organization_team_member(
        &self,
        command: &RemoveOrganizationTeamMemberCommand,
    ) -> OrganizationOutcome<OrganizationTeamReceipt> {
        split_organization_result(self.catalog()?.remove_organization_team_member(command))
    }

    /// Retire an Organization Team.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn retire_organization_team(
        &self,
        command: &RetireOrganizationTeamCommand,
    ) -> OrganizationOutcome<OrganizationTeamReceipt> {
        split_organization_result(self.catalog()?.retire_organization_team(command))
    }

    /// Hold the Profile and Operations owners through admission so a profile
    /// or policy change cannot race the roster decision. Exact replays skip
    /// admission and return the recorded outcome.
    fn with_member_admission(
        &self,
        organization_id: OrganizationId,
        request_id: Uuid,
        members: &[AgentProfileId],
        commit: impl FnOnce(
            &mut OperationsCatalog,
        ) -> Result<OrganizationTeamReceipt, OrganizationError>,
    ) -> OrganizationOutcome<OrganizationTeamReceipt> {
        let profiles = self.profile_catalog_guard()?;
        let mut catalog = self.catalog()?;
        if catalog.has_active_organization_authority(organization_id)?
            && !catalog.organization_request_recorded(request_id)?
            && let Err(rejected) =
                admit_member_profiles(&profiles, &catalog, organization_id, members)?
        {
            return Ok(Err(rejected));
        }
        split_organization_result(commit(&mut catalog))
    }
}
