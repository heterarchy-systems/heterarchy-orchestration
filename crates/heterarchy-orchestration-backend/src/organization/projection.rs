//! Organization records to wire shapes, with Agent Profile display names.

use heterarchy_orchestration_operations::organization::{
    MAX_ORGANIZATION_AGENTS, MAX_ORGANIZATION_TEAM_MEMBERS, MAX_ORGANIZATION_TEAMS,
    OrganizationActivity, OrganizationCapacity, OrganizationLedger, OrganizationRecord,
    OrganizationTeamLeadership, OrganizationTeamReceipt, OrganizationTeamView,
    WorkspaceOrganizationRead,
};
use heterarchy_orchestration_runtime::{OrchestrationRuntime, RuntimeError};

use crate::teams::scoped::{
    resolve_member_profile_decorations, team_member_wire_with_persona, team_wire,
};
use crate::wire::organization::{
    OrganizationActivityWire, OrganizationCapacityWire, OrganizationLedgerResponse,
    OrganizationOrchestratorWire, OrganizationTeamLeadershipWire, OrganizationTeamResponse,
    OrganizationTeamWire, OrganizationWire, WorkspaceOrganizationResponse,
};

pub(super) fn organization_wire(
    runtime: &OrchestrationRuntime,
    organization: &OrganizationRecord,
) -> Result<OrganizationWire, RuntimeError> {
    let profile_id = organization.orchestrator_profile_id().into_uuid();
    let display_name = runtime
        .agent_profile(profile_id)?
        .map(|profile| profile.display_name);
    Ok(OrganizationWire {
        organization_id: organization.organization_id().into_uuid(),
        display_name: organization.display_name().to_owned(),
        purpose: organization.purpose().to_owned(),
        state: organization.state().as_str().to_owned(),
        revision: organization.revision(),
        orchestrator: OrganizationOrchestratorWire {
            profile_id,
            participation_id: organization.orchestrator_participation_id().into_uuid(),
            display_name,
        },
        created_at_ms: organization.created_at_ms(),
        updated_at_ms: organization.updated_at_ms(),
        workspace_id: organization
            .workspace_id()
            .map(forge_domain::WorkspaceId::into_uuid),
    })
}

const fn activity_wire(activity: OrganizationActivity) -> OrganizationActivityWire {
    OrganizationActivityWire {
        running_runs: activity.running_runs,
        open_missions: activity.open_missions,
        open_governance: activity.open_governance,
        dispatched_turns: activity.dispatched_turns,
    }
}

pub(super) fn workspace_organization_response(
    runtime: &OrchestrationRuntime,
    read: &WorkspaceOrganizationRead,
) -> Result<WorkspaceOrganizationResponse, RuntimeError> {
    Ok(WorkspaceOrganizationResponse {
        workspace_id: read.workspace_id.into_uuid(),
        organization: read
            .organization
            .as_ref()
            .map(|organization| organization_wire(runtime, organization))
            .transpose()?,
        activity: read.activity.map(activity_wire),
    })
}

const fn capacity_wire(capacity: OrganizationCapacity) -> OrganizationCapacityWire {
    OrganizationCapacityWire {
        teams_used: capacity.teams_used,
        teams_limit: MAX_ORGANIZATION_TEAMS,
        agents_used: capacity.agents_used,
        agents_limit: MAX_ORGANIZATION_AGENTS,
        team_members_limit: MAX_ORGANIZATION_TEAM_MEMBERS,
    }
}

pub(super) fn leadership_wire(
    leadership: &OrganizationTeamLeadership,
) -> OrganizationTeamLeadershipWire {
    let leader = leadership.leader();
    OrganizationTeamLeadershipWire {
        state: leadership.state().as_str().to_owned(),
        leader_participation_id: leader.map(|leader| leader.participation_id.into_uuid()),
        leader_profile_id: leader.map(|leader| leader.profile_id.into_uuid()),
        revision: leadership.revision(),
        basis: leadership.basis().as_str().to_owned(),
        updated_at_ms: leadership.updated_at_ms(),
    }
}

fn team_view_wire(
    runtime: &OrchestrationRuntime,
    view: &OrganizationTeamView,
) -> Result<OrganizationTeamWire, RuntimeError> {
    let decorations = resolve_member_profile_decorations(runtime, view.members())?;
    Ok(OrganizationTeamWire {
        team: team_wire(view.team()),
        max_members: view.max_members(),
        leadership: leadership_wire(view.leadership()),
        members: view
            .members()
            .iter()
            .map(|member| {
                let decoration = member
                    .profile_id()
                    .and_then(|profile| decorations.get(&profile));
                let name = decoration.map(|d| d.display_name.as_str());
                let persona_skill_id = member
                    .persona_skill_id()
                    .or_else(|| decoration.and_then(|d| d.persona_skill_id.as_deref()));
                team_member_wire_with_persona(member, name, persona_skill_id)
            })
            .collect(),
    })
}

pub(super) fn ledger_response(
    runtime: &OrchestrationRuntime,
    ledger: &OrganizationLedger,
) -> Result<OrganizationLedgerResponse, RuntimeError> {
    Ok(OrganizationLedgerResponse {
        organization: organization_wire(runtime, &ledger.organization)?,
        capacity: capacity_wire(ledger.capacity),
        teams: ledger
            .teams
            .iter()
            .map(|team| team_view_wire(runtime, team))
            .collect::<Result<_, _>>()?,
    })
}

pub(super) fn team_response(
    runtime: &OrchestrationRuntime,
    receipt: &OrganizationTeamReceipt,
) -> Result<OrganizationTeamResponse, RuntimeError> {
    Ok(OrganizationTeamResponse {
        team: team_view_wire(runtime, &receipt.team)?,
        capacity: capacity_wire(receipt.capacity),
        replayed: receipt.replayed,
    })
}
