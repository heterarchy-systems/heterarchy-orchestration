//! Organization Team staffing of a `DagRun`.
//!
//! The Organization registry selects this path; it never consults the
//! session-bound legacy leadership. Every joined member is staffed, because
//! Organization members are profile-only and have no Session mappings. Run
//! participant ids are synthesized from the launch request id and the
//! participation id, so a replayed launch derives the same ids.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::organization::{
    BindDagRunOrganizationStaffingCommand, DagRunOrganizationStaffingRecord, DagRunTeamRef,
    OrganizationId, OrganizationRecord, OrganizationStaffingCoordinatorKind,
    OrganizationStaffingMember, OrganizationStaffingRole, OrganizationTeamStaffingRead,
    OrganizationTeamStaffingSnapshot, OrganizationTeamView,
};
use heterarchy_orchestration_operations::{TeamMemberRecord, WorkspaceParticipationId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::dag_run_dispatcher::{
    HydratedStaffingProfile, RawTeamStaffingCandidate, hydrate_staffing_candidate,
};
use crate::{OrchestrationRuntime, RuntimeError, TeamDagRunStaffingContext};

/// Domain-separated `UUIDv5` namespace for run-local participant ids of
/// Organization-staffed `DagRun` members.
const ORGANIZATION_RUN_PARTICIPANT_NAMESPACE: Uuid =
    Uuid::from_u128(0x5d2b_8e07_19c4_4f6a_b3e1_7a90_c4d2_2e58);

/// A ready Organization Team roster for one launch and the exact binding it
/// must durably record once the run exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamDagRunStaffing {
    pub context: TeamDagRunStaffingContext,
    pub organization_id: OrganizationId,
    pub coordinator_kind: OrganizationStaffingCoordinatorKind,
    pub coordinator_participation_id: WorkspaceParticipationId,
    pub team_revision: u64,
    pub team_leadership_revision: u64,
    pub organization_revision: u64,
    pub roster: Vec<OrganizationStaffingMember>,
}

impl OrganizationTeamDagRunStaffing {
    /// The binding command for the created run.
    #[must_use]
    pub fn bind_command(
        &self,
        dag_run_id: Uuid,
        run_workspace_id: WorkspaceId,
        bound_at_ms: i64,
    ) -> BindDagRunOrganizationStaffingCommand {
        BindDagRunOrganizationStaffingCommand {
            dag_run_id,
            run_workspace_id,
            organization_id: self.organization_id,
            team_id: self.context.team_id,
            coordinator_kind: self.coordinator_kind,
            coordinator_participation_id: self.coordinator_participation_id,
            team_revision: self.team_revision,
            team_leadership_revision: self.team_leadership_revision,
            organization_revision: self.organization_revision,
            members: self.roster.clone(),
            bound_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationTeamDagRunStaffingSnapshot {
    OrganizationNotFound,
    ProjectMismatch,
    TeamNotFound,
    TeamNotActive,
    /// Neither an ACTIVE Team Leader nor the Orchestrator profile resolves.
    CoordinatorRequired,
    Ready(Box<OrganizationTeamDagRunStaffing>),
}

fn run_participant_id(request_id: Uuid, participation_id: WorkspaceParticipationId) -> Uuid {
    let mut name = Vec::with_capacity(32);
    name.extend_from_slice(request_id.as_bytes());
    name.extend_from_slice(participation_id.into_uuid().as_bytes());
    Uuid::new_v5(&ORGANIZATION_RUN_PARTICIPANT_NAMESPACE, &name)
}

fn raw_candidate(
    request_id: Uuid,
    participation_id: WorkspaceParticipationId,
    profile_id: AgentProfileId,
    team_role: Option<String>,
    persona_skill_id: Option<String>,
) -> RawTeamStaffingCandidate {
    RawTeamStaffingCandidate {
        participation_id: Some(participation_id.into_uuid()),
        participant_id: run_participant_id(request_id, participation_id),
        profile_id: Some(profile_id),
        team_role,
        persona_skill_id,
    }
}

fn member_role(
    members: &[TeamMemberRecord],
    participation_id: WorkspaceParticipationId,
) -> Option<String> {
    members
        .iter()
        .find(|member| member.participation_id() == participation_id)
        .and_then(|member| member.role().map(str::to_owned))
}

fn member_persona_skill_id(
    members: &[TeamMemberRecord],
    participation_id: WorkspaceParticipationId,
) -> Option<String> {
    members
        .iter()
        .find(|member| member.participation_id() == participation_id)
        .and_then(|member| member.persona_skill_id().map(str::to_owned))
}

impl OrchestrationRuntime {
    /// Resolve an Organization Team for `DagRun` launch staffing. The
    /// coordinator is the ACTIVE Team Leader, otherwise the Orchestrator as
    /// an external non-member coordinator.
    ///
    /// Acquires the Operations and Agent Profile catalogs sequentially.
    ///
    /// # Errors
    /// Catalog failures or corrupt Organization state.
    pub fn resolve_organization_team_dag_run_staffing(
        &self,
        organization_id: OrganizationId,
        run_workspace_id: WorkspaceId,
        team_id: Uuid,
        request_id: Uuid,
    ) -> Result<OrganizationTeamDagRunStaffingSnapshot, RuntimeError> {
        let read = self
            .catalog()?
            .organization_team_staffing_snapshot_for_workspace(
                organization_id,
                run_workspace_id,
                team_id,
            )?;
        let snapshot = match read {
            OrganizationTeamStaffingRead::OrganizationNotFound => {
                return Ok(OrganizationTeamDagRunStaffingSnapshot::OrganizationNotFound);
            }
            OrganizationTeamStaffingRead::ProjectMismatch => {
                return Ok(OrganizationTeamDagRunStaffingSnapshot::ProjectMismatch);
            }
            OrganizationTeamStaffingRead::TeamNotFound => {
                return Ok(OrganizationTeamDagRunStaffingSnapshot::TeamNotFound);
            }
            OrganizationTeamStaffingRead::TeamNotActive => {
                return Ok(OrganizationTeamDagRunStaffingSnapshot::TeamNotActive);
            }
            OrganizationTeamStaffingRead::Ready(snapshot) => *snapshot,
        };
        let OrganizationTeamStaffingSnapshot { organization, team } = snapshot;
        let mut profile_ids: BTreeSet<AgentProfileId> = team
            .members()
            .iter()
            .filter_map(TeamMemberRecord::profile_id)
            .filter_map(|id| AgentProfileId::from_uuid(id).ok())
            .collect();
        let leader = team.leadership().leader();
        if let Some(leader) = leader {
            profile_ids.insert(leader.profile_id);
        }
        profile_ids.insert(organization.orchestrator_profile_id());
        let profiles = self.load_staffing_profiles(&profile_ids)?;

        let coordinator = match leader {
            Some(leader) if profiles.contains_key(&leader.profile_id) => Some((
                OrganizationStaffingCoordinatorKind::TeamLeader,
                leader.participation_id,
                leader.profile_id,
            )),
            _ if profiles.contains_key(&organization.orchestrator_profile_id()) => Some((
                OrganizationStaffingCoordinatorKind::Orchestrator,
                organization.orchestrator_participation_id(),
                organization.orchestrator_profile_id(),
            )),
            _ => None,
        };
        let Some((coordinator_kind, coordinator_participation_id, coordinator_profile_id)) =
            coordinator
        else {
            return Ok(OrganizationTeamDagRunStaffingSnapshot::CoordinatorRequired);
        };

        Ok(OrganizationTeamDagRunStaffingSnapshot::Ready(Box::new(
            staff_team(
                request_id,
                &organization,
                &team,
                &profiles,
                (
                    coordinator_kind,
                    coordinator_participation_id,
                    coordinator_profile_id,
                ),
            )?,
        )))
    }

    /// Durably bind a created `DagRun` to its Organization Team roster.
    ///
    /// # Errors
    /// Infrastructure failures; a drifted Team or conflicting binding is the
    /// inner error.
    pub fn bind_dag_run_organization_staffing(
        &self,
        command: &BindDagRunOrganizationStaffingCommand,
    ) -> OrganizationOutcome<DagRunOrganizationStaffingRecord> {
        split_organization_result(self.catalog()?.bind_dag_run_organization_staffing(command))
    }

    /// Team projection of one `DagRun` from either binding kind.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn get_dag_run_team_ref(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunTeamRef>, RuntimeError> {
        Ok(self
            .catalog()?
            .get_dag_run_team_ref(workspace_id, dag_run_id)?)
    }

    /// Bulk Team projection of `DagRun`s in one run Workspace.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn list_dag_run_team_refs(
        &self,
        workspace_id: WorkspaceId,
        dag_run_ids: &[Uuid],
    ) -> Result<std::collections::BTreeMap<Uuid, DagRunTeamRef>, RuntimeError> {
        Ok(self
            .catalog()?
            .list_dag_run_team_refs(workspace_id, dag_run_ids)?)
    }
}

/// Staff every joined member except the coordinator as a Worker, with run
/// participant ids derived from the launch request.
fn staff_team(
    request_id: Uuid,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
    profiles: &BTreeMap<AgentProfileId, HydratedStaffingProfile>,
    (coordinator_kind, coordinator_participation_id, coordinator_profile_id): (
        OrganizationStaffingCoordinatorKind,
        WorkspaceParticipationId,
        AgentProfileId,
    ),
) -> Result<OrganizationTeamDagRunStaffing, RuntimeError> {
    let coordinator_raw = raw_candidate(
        request_id,
        coordinator_participation_id,
        coordinator_profile_id,
        member_role(team.members(), coordinator_participation_id),
        member_persona_skill_id(team.members(), coordinator_participation_id),
    );
    let mut roster = vec![OrganizationStaffingMember {
        participation_id: coordinator_participation_id,
        participant_id: coordinator_raw.participant_id,
        role: OrganizationStaffingRole::Coordinator,
    }];
    let mut active_members = Vec::with_capacity(team.members().len());
    for member in team.members() {
        let participation_id = member.participation_id();
        if participation_id == coordinator_participation_id {
            continue;
        }
        let profile_id = member
            .profile_id()
            .map(AgentProfileId::from_uuid)
            .transpose()
            .map_err(crate::profile_error_to_runtime)?
            .ok_or(RuntimeError::Conflict)?;
        let raw = raw_candidate(
            request_id,
            participation_id,
            profile_id,
            member.role().map(str::to_owned),
            member.persona_skill_id().map(str::to_owned),
        );
        roster.push(OrganizationStaffingMember {
            participation_id,
            participant_id: raw.participant_id,
            role: OrganizationStaffingRole::Worker,
        });
        active_members.push(hydrate_staffing_candidate(raw, profiles));
    }

    let team_leadership_revision = team.leadership().revision();
    let context = TeamDagRunStaffingContext {
        team_id: team.team().team_id(),
        team_name: team.team().name().to_owned(),
        team_purpose: team.team().purpose().to_owned(),
        leadership_revision: i64::try_from(team_leadership_revision)
            .map_err(|_| RuntimeError::InvalidInput)?,
        leader: hydrate_staffing_candidate(coordinator_raw, profiles),
        active_members,
        external_workspace_participants: Vec::new(),
    };
    Ok(OrganizationTeamDagRunStaffing {
        context,
        organization_id: organization.organization_id(),
        coordinator_kind,
        coordinator_participation_id,
        team_revision: team.team().revision(),
        team_leadership_revision,
        organization_revision: organization.revision(),
        roster,
    })
}
