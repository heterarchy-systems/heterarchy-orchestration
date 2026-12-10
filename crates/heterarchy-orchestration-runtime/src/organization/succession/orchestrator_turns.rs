//! The prompt inputs of the four Organization-level turn kinds, read from
//! the Orchestrator vote or selection round the turn belongs to. Every
//! actor is a team leader, and a turn's `team_id` is the team it leads.
//! The Organization's and the teams' names come from one ledger read, which
//! also lists a team retired since the turn was planned. A statement cites,
//! and its verifier judges it against, the record of the candidate's own
//! team. A ballot prompt carries every recorded opinion and never a ballot.

use heterarchy_orchestration_operations::OperationsCatalog;
use heterarchy_orchestration_operations::organization::governance::{
    MistakeFact, OrchestratorSignalFacts, PendingTurn, RecallOrigin, TurnScope, TurnSubjectKind,
};
use heterarchy_orchestration_operations::organization::{
    OrganizationError, OrganizationLedger, OrganizationTeamView,
};
use heterarchy_orchestration_sessions::AgentProfileCatalog;
use uuid::Uuid;

use super::{
    PromptInputs, PromptMistake, PromptMistakeFact, PromptOrchestratorGrounds,
    PromptOrchestratorRecall, PromptOrganization, PromptTeam, corrupt_turn, profile_name,
    prompt_opinions, prompt_statement, split_organization_result, team_record,
};
use crate::RuntimeError;

fn organization(ledger: &OrganizationLedger) -> PromptOrganization {
    PromptOrganization {
        name: ledger.organization.display_name().to_owned(),
        purpose: ledger.organization.purpose().to_owned(),
    }
}

/// A team's name and purpose from the ledger.
fn team_identity(
    ledger: &OrganizationLedger,
    team_id: Uuid,
) -> Result<(String, String), OrganizationError> {
    let team = ledger
        .teams
        .iter()
        .map(OrganizationTeamView::team)
        .find(|team| team.team_id() == team_id)
        .ok_or(OrganizationError::TeamNotFound)?;
    Ok((team.name().to_owned(), team.purpose().to_owned()))
}

/// A team's name, purpose and newest missions.
fn prompt_team(
    catalog: &OperationsCatalog,
    ledger: &OrganizationLedger,
    team_id: Uuid,
) -> Result<PromptTeam, OrganizationError> {
    let (name, purpose) = team_identity(ledger, team_id)?;
    Ok(PromptTeam {
        name,
        purpose,
        missions: team_record(catalog, ledger.organization.organization_id(), team_id)?,
    })
}

/// The facts of the signal that opened the vote.
fn signal_grounds(
    profiles: &AgentProfileCatalog,
    facts: OrchestratorSignalFacts,
) -> Result<PromptOrchestratorGrounds, RuntimeError> {
    Ok(match facts {
        OrchestratorSignalFacts::PoorDirectResult(facts) => {
            PromptOrchestratorGrounds::PoorDirectResult {
                team_id: facts.team_id,
                team_name: facts.team_name,
                mission_id: facts.mission_id,
                accepted_stars: facts.accepted_stars,
                total_stars: facts.total_stars,
                obligations: facts.obligations,
            }
        }
        OrchestratorSignalFacts::VerifierStandingLost { mistakes, .. } => {
            PromptOrchestratorGrounds::VerifierStandingLost {
                mistakes: mistakes
                    .into_iter()
                    .map(|mistake| {
                        Ok(PromptMistake {
                            selection_id: mistake.selection_id,
                            team_id: mistake.team_id,
                            leader_name: profile_name(
                                profiles,
                                mistake.leader.profile_id.into_uuid(),
                            )?,
                            fact: match mistake.fact {
                                MistakeFact::Recalled => PromptMistakeFact::Recalled,
                                MistakeFact::Replaced => PromptMistakeFact::Replaced,
                            },
                        })
                    })
                    .collect::<Result<_, RuntimeError>>()?,
            }
        }
    })
}

/// An opinion or ballot turn of the vote `motion_id`: the grounds, the
/// Orchestrator it concerns, the elector's team, and for a ballot every
/// recorded opinion under its author's name.
fn vote_inputs(
    catalog: &OperationsCatalog,
    profiles: &AgentProfileCatalog,
    pending: &PendingTurn,
    motion_id: Uuid,
    member: String,
) -> Result<Result<PromptInputs, OrganizationError>, RuntimeError> {
    let organization_id = pending.organization_id;
    let read = catalog
        .organization_ledger(organization_id)
        .and_then(|ledger| {
            Ok((
                organization(&ledger),
                team_identity(&ledger, pending.team_id)?,
                catalog.organization_orchestrator_motion(organization_id, motion_id)?,
            ))
        });
    let (organization, (team_name, team_purpose), motion) = match read {
        Ok(read) => read,
        Err(error) => return split_organization_result(Err(error)),
    };
    let proceedings = motion.proceedings;
    let grounds = match proceedings.origin {
        RecallOrigin::Signal => {
            signal_grounds(profiles, proceedings.signal.ok_or_else(corrupt_turn)?.facts)?
        }
        RecallOrigin::OwnerRequest => PromptOrchestratorGrounds::Owner {
            grounds: proceedings.owner_grounds,
        },
    };
    let recall = PromptOrchestratorRecall {
        organization,
        team_name,
        team_purpose,
        orchestrator_name: profile_name(profiles, motion.subject.profile_id.into_uuid())?,
        grounds,
    };
    Ok(Ok(
        if pending.subject_kind == TurnSubjectKind::OrchestratorBallot {
            PromptInputs::OrchestratorBallot {
                recall,
                member,
                opinions: prompt_opinions(profiles, motion.opinions)?,
            }
        } else {
            PromptInputs::OrchestratorOpinion { recall, member }
        },
    ))
}

/// A statement turn: the Organization, its current Orchestrator and the
/// record of the team the actor leads, which the statement may cite.
fn statement_inputs(
    catalog: &OperationsCatalog,
    profiles: &AgentProfileCatalog,
    pending: &PendingTurn,
    member: String,
) -> Result<Result<PromptInputs, OrganizationError>, RuntimeError> {
    let read = catalog
        .organization_ledger(pending.organization_id)
        .and_then(|ledger| {
            let team = prompt_team(catalog, &ledger, pending.team_id)?;
            Ok((ledger, team))
        });
    let (ledger, team) = match read {
        Ok(read) => read,
        Err(error) => return split_organization_result(Err(error)),
    };
    let orchestrator = ledger.organization.orchestrator_profile_id().into_uuid();
    Ok(Ok(PromptInputs::OrchestratorStatement {
        organization: organization(&ledger),
        orchestrator: profile_name(profiles, orchestrator)?,
        team,
        member,
    }))
}

/// A verifier turn of the round `selection_id`: the statement (the turn's
/// subject) and the record of the team its candidate leads.
fn verdict_inputs(
    catalog: &OperationsCatalog,
    profiles: &AgentProfileCatalog,
    pending: &PendingTurn,
    selection_id: Uuid,
) -> Result<Result<PromptInputs, OrganizationError>, RuntimeError> {
    let organization_id = pending.organization_id;
    let read = catalog
        .organization_ledger(organization_id)
        .and_then(|ledger| {
            Ok((
                ledger,
                catalog.organization_orchestrator_selection(organization_id, selection_id)?,
            ))
        });
    let (ledger, selection) = match read {
        Ok(read) => read,
        Err(error) => return split_organization_result(Err(error)),
    };
    let statement = selection
        .statements
        .into_iter()
        .find(|statement| statement.turn_id == pending.subject_id)
        .ok_or_else(corrupt_turn)?;
    let team_id = selection
        .members
        .iter()
        .find(|member| member.leader.participation_id == statement.candidate.participation_id)
        .ok_or_else(corrupt_turn)?
        .team_id;
    let team = match prompt_team(catalog, &ledger, team_id) {
        Ok(team) => team,
        Err(error) => return split_organization_result(Err(error)),
    };
    Ok(Ok(PromptInputs::OrchestratorVerdict {
        organization: organization(&ledger),
        team,
        statement: prompt_statement(profiles, statement)?,
    }))
}

/// The prompt inputs of an Organization-level turn; a kind that does not
/// belong to the turn's scope is corrupt.
pub(super) fn prompt_inputs(
    catalog: &OperationsCatalog,
    profiles: &AgentProfileCatalog,
    pending: &PendingTurn,
    member: String,
) -> Result<Result<PromptInputs, OrganizationError>, RuntimeError> {
    match (pending.scope, pending.subject_kind) {
        (
            TurnScope::OrchestratorMotion(motion_id),
            TurnSubjectKind::OrchestratorOpinion | TurnSubjectKind::OrchestratorBallot,
        ) => vote_inputs(catalog, profiles, pending, motion_id, member),
        (TurnScope::OrchestratorSelection(_), TurnSubjectKind::OrchestratorStatement) => {
            statement_inputs(catalog, profiles, pending, member)
        }
        (TurnScope::OrchestratorSelection(selection_id), TurnSubjectKind::OrchestratorVerdict) => {
            verdict_inputs(catalog, profiles, pending, selection_id)
        }
        _ => Err(corrupt_turn()),
    }
}
