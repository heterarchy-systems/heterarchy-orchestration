//! Organization Team governance internal HTTP routes: the owner's recall
//! request, the reads of a Team's governance and of one motion with its
//! agents' proceedings, `advance`, and the system-run successor selection
//! (`succession`). The Organization-level replacement of the Orchestrator
//! has its own routes (`orchestrator`).
//!
//! Local operator only. `recalls/open` maps one body onto one Operations
//! command executed in a single transaction with the trusted server clock;
//! its body is the motion, the Team leadership read in the same
//! transaction, and the replay flag. Every read response is assembled from
//! one Operations read. `advance` only runs the Team's due driver steps
//! (release, signals, recall, selection) after the global signal scan; it
//! carries no result and cannot create or alter an act. Turn claims, turn
//! records and the signal scan are never exposed. Malformed identities
//! fail with `INVALID_IDENTITY`, unknown enum labels with `INVALID_INPUT`,
//! both before any catalog work.

mod orchestrator;
mod projection;
mod succession;

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::{get, post},
};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::organization::OrganizationId;
use heterarchy_orchestration_operations::organization::governance::{
    OpenOwnerDecisionDetail, OpenOwnerDecisionRead, OrganizationGovernanceCommand,
    OrganizationGovernanceRejection, OrganizationGovernanceRequest, OrganizationMotionView,
};
use heterarchy_orchestration_runtime::organization::succession::{
    GovernanceDecided, GovernanceOpened,
};
use heterarchy_orchestration_runtime::{OrchestrationRuntime, RuntimeError};
use uuid::Uuid;

use super::mission::trusted_now;
use super::{OrganizationReply, observed_at, organization_path, project, reply};
use crate::org_governance_driver::advance_tracked;
use crate::teams::scoped::resolve_profile_names;
use crate::wire::organization_governance::{
    OpenOwnerDecisionItemWire, OpenOwnerDecisionsResponse, OrganizationGovernanceAdvanceRequest,
    OrganizationGovernanceAdvanceResponse, OrganizationGovernanceAdvanceWire,
    OrganizationGovernanceDecidedWire, OrganizationGovernanceOpenedWire,
    OrganizationGovernanceResponse, OrganizationMotionReadResponse, OrganizationRecallOpenRequest,
    OrganizationTeamGovernanceResponse,
};
use crate::{ApiError, BackendState, canonical_uuid};

const PREFIX: &str = "/internal/v1/organizations/{organization_id}/teams/{team_id}/governance";

pub(super) fn routes() -> Router<BackendState> {
    let path = |suffix: &str| format!("{PREFIX}{suffix}");
    Router::new()
        .route(
            "/internal/v1/organizations/owner-decisions/open",
            get(open_owner_decisions),
        )
        .route(PREFIX, get(team_governance))
        .route(&path("/recalls/open"), post(open_recall))
        .route(&path("/advance"), post(advance))
        .route(&path("/motions/{motion_id}"), get(read))
        .merge(succession::routes())
        .merge(orchestrator::routes())
}

/// Status, code and message of one governance rejection.
pub(super) const fn error_parts(
    rejection: OrganizationGovernanceRejection,
) -> (StatusCode, &'static str, &'static str) {
    use OrganizationGovernanceRejection as R;
    let status = match rejection {
        R::MotionNotFound | R::SelectionNotFound | R::OwnerDecisionNotFound => {
            StatusCode::NOT_FOUND
        }
        _ => StatusCode::CONFLICT,
    };
    (status, code(rejection), message(rejection))
}

const fn code(rejection: OrganizationGovernanceRejection) -> &'static str {
    use OrganizationGovernanceRejection as R;
    match rejection {
        R::MotionNotFound => "MOTION_NOT_FOUND",
        R::IdentityConflict => "IDENTITY_CONFLICT",
        R::StaleLeadershipRevision => "STALE_LEADERSHIP_REVISION",
        R::MotionAlreadyOpen => "MOTION_ALREADY_OPEN",
        R::RecallNotApplicable => "RECALL_NOT_APPLICABLE",
        R::RecallLockedOut => "RECALL_LOCKED_OUT",
        R::ElectorateInsufficient => "ELECTORATE_INSUFFICIENT",
        R::RecallReviewOpen => "RECALL_REVIEW_OPEN",
        R::SelectionNotFound => "SELECTION_NOT_FOUND",
        R::OwnerDecisionNotFound => "OWNER_DECISION_NOT_FOUND",
        R::OwnerDecisionNotOpen => "OWNER_DECISION_NOT_OPEN",
        R::OwnerDecisionNotResolvable => "OWNER_DECISION_NOT_RESOLVABLE",
        R::StaleSeatRevision => "STALE_SEAT_REVISION",
        R::NoTeamLeader => "NO_TEAM_LEADER",
        R::ReplacementPending => "REPLACEMENT_PENDING",
        R::OrchestratorGovernanceOpen => "ORCHESTRATOR_GOVERNANCE_OPEN",
        R::NotAListedCandidate => "NOT_A_LISTED_CANDIDATE",
        R::StaleOption => "STALE_OPTION",
    }
}

const fn message(rejection: OrganizationGovernanceRejection) -> &'static str {
    use OrganizationGovernanceRejection as R;
    match rejection {
        R::MotionNotFound => "The motion does not exist in this Team.",
        R::IdentityConflict => "The client-chosen motion id is already used.",
        R::StaleLeadershipRevision => "The Team leadership changed since the expected revision.",
        R::MotionAlreadyOpen => "The Team already has an open motion.",
        R::RecallNotApplicable => "A recall needs an active Team Leader.",
        R::RecallLockedOut => "A recall that missed its quorum locks new recalls of this Team.",
        R::ElectorateInsufficient => "Fewer than two members are eligible to vote.",
        R::RecallReviewOpen => "The owner is already reviewing a recall of this Team Leader.",
        R::SelectionNotFound => "The successor selection does not exist in this Team.",
        R::OwnerDecisionNotFound => "The owner decision does not exist in this Team.",
        R::OwnerDecisionNotOpen => "The owner decision was already resolved or superseded.",
        R::OwnerDecisionNotResolvable => {
            "This resolution does not answer this kind of owner decision."
        }
        R::StaleSeatRevision => "The Orchestrator seat changed since the expected revision.",
        R::NoTeamLeader => "The Organization has no active Team Leader.",
        R::ReplacementPending => "The Orchestrator is already being replaced.",
        R::OrchestratorGovernanceOpen => {
            "A vote, selection or owner decision on the Orchestrator is already open."
        }
        R::NotAListedCandidate => "The participation is not a candidate this decision lists.",
        R::StaleOption => "The candidate is no longer a valid option.",
    }
}

type GovernanceReply = OrganizationReply<OrganizationGovernanceResponse>;

/// Path scope of every governance command.
struct Scope {
    organization: OrganizationId,
    team: Uuid,
}

impl Scope {
    fn new(organization: &str, team: &str) -> Result<Self, ApiError> {
        Ok(Self {
            organization: organization_path(organization)?,
            team: canonical_uuid(team)?,
        })
    }

    fn request(
        self,
        request_id: Uuid,
        motion_id: Uuid,
        command: OrganizationGovernanceCommand,
    ) -> OrganizationGovernanceRequest {
        OrganizationGovernanceRequest {
            request_id,
            organization_id: self.organization,
            team_id: self.team,
            motion_id,
            command,
        }
    }
}

/// The display names of the Agent Profiles a motion's recall records name.
fn motion_names(
    runtime: &OrchestrationRuntime,
    motion: &OrganizationMotionView,
) -> Result<projection::ProfileNames, RuntimeError> {
    resolve_profile_names(runtime, projection::named_profiles(motion))
}

async fn execute(
    state: BackendState,
    principal: AuthenticatedPrincipal,
    status: StatusCode,
    request: OrganizationGovernanceRequest,
) -> Result<GovernanceReply, ApiError> {
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.execute_organization_governance(&request, trusted_now),
                |receipt| {
                    let names = motion_names(runtime, &receipt.motion)?;
                    projection::governance_response(&receipt, &names)
                },
            )
        })
        .await?;
    Ok(reply(status, outcome))
}

async fn open_recall(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationRecallOpenRequest>,
) -> Result<GovernanceReply, ApiError> {
    let request = Scope::new(&organization, &team)?.request(
        canonical_uuid(&body.request_id)?,
        canonical_uuid(&body.motion_id)?,
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: body.expected_leadership_revision,
            grounds: body.grounds,
        },
    );
    execute(state, principal, StatusCode::CREATED, request).await
}

async fn team_governance(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationTeamGovernanceResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let now = observed_at()?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_team_governance(scope.organization, scope.team, now),
                |governance| projection::team_governance_response(&governance),
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn read(
    State(state): State<BackendState>,
    Path((organization, team, motion)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationMotionReadResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let motion_id = canonical_uuid(&motion)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_motion(scope.organization, scope.team, motion_id),
                |motion| {
                    let names = motion_names(runtime, &motion)?;
                    Ok(OrganizationMotionReadResponse {
                        motion: projection::motion_wire(&motion, &names)?,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

fn opened_wire(opened: GovernanceOpened) -> OrganizationGovernanceOpenedWire {
    let (kind, id) = match opened {
        GovernanceOpened::Recall { motion_id } => ("RECALL", motion_id),
        GovernanceOpened::SuccessorSelection { selection_id } => {
            ("SUCCESSOR_SELECTION", selection_id)
        }
        GovernanceOpened::OwnerDecision { decision_id } => ("OWNER_DECISION", decision_id),
    };
    OrganizationGovernanceOpenedWire {
        kind: kind.to_owned(),
        id,
    }
}

fn decided_wire(decided: GovernanceDecided) -> OrganizationGovernanceDecidedWire {
    let (kind, outcome) = match decided {
        GovernanceDecided::Recall(outcome) => ("RECALL", outcome.as_str()),
        GovernanceDecided::SuccessorSelection(outcome) => ("SUCCESSOR_SELECTION", outcome.as_str()),
    };
    OrganizationGovernanceDecidedWire {
        kind: kind.to_owned(),
        outcome: outcome.to_owned(),
    }
}

/// Run the Team's due governance steps now: the global signal scan, then
/// the Team's steps in the contract's order. The response carries what
/// they did and the Team governance read after them.
async fn advance(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationGovernanceAdvanceRequest>,
) -> Result<OrganizationReply<OrganizationGovernanceAdvanceResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let request_id = canonical_uuid(&body.request_id)?;
    state.run_operator_mutation(principal, |_| Ok(())).await?;
    let advanced = match advance_tracked(&state, scope.organization, scope.team).await? {
        Ok(advanced) => advanced,
        Err(error) => return Ok(OrganizationReply::Rejected(error)),
    };
    let now = observed_at()?;
    let outcome = state
        .run_catalog(move |runtime| {
            project(
                runtime.organization_team_governance(scope.organization, scope.team, now),
                |governance| {
                    Ok(OrganizationGovernanceAdvanceResponse {
                        advance: OrganizationGovernanceAdvanceWire {
                            request_id,
                            leader_released: advanced.leader_released,
                            opened: advanced.opened.map(opened_wire),
                            launched_turn_ids: advanced.launched,
                            skipped_turn_ids: advanced.skipped,
                            decided: advanced.decided.map(decided_wire),
                        },
                        governance: projection::team_governance_response(&governance)?,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

fn open_owner_decisions_response(
    runtime: &OrchestrationRuntime,
    reads: &[OpenOwnerDecisionRead],
) -> Result<OpenOwnerDecisionsResponse, RuntimeError> {
    let mut profile_ids = Vec::new();
    for item in reads {
        match &item.detail {
            OpenOwnerDecisionDetail::Team { leader, .. } => {
                if let Some(leader) = leader {
                    profile_ids.push(leader.profile_id.into_uuid());
                }
            }
            OpenOwnerDecisionDetail::Orchestrator { decision } => {
                orchestrator::projection::decision_profiles(decision, &mut profile_ids);
            }
        }
    }
    let names = resolve_profile_names(runtime, profile_ids)?;
    let mut decisions = Vec::with_capacity(reads.len());
    for item in reads {
        let organization = super::projection::organization_wire(runtime, &item.organization)?;
        let wire = match &item.detail {
            OpenOwnerDecisionDetail::Team {
                team_id,
                team_name,
                decision,
                review,
                leader,
            } => OpenOwnerDecisionItemWire {
                organization,
                team_id: Some(*team_id),
                team_name: Some(team_name.clone()),
                team_decision: Some(projection::owner_decision_wire(decision)),
                review: review.as_deref().map(projection::review_wire).transpose()?,
                leader: leader.map(|actor| projection::named_wire(actor, &names)),
                orchestrator_decision: None,
            },
            OpenOwnerDecisionDetail::Orchestrator { decision } => OpenOwnerDecisionItemWire {
                organization,
                team_id: None,
                team_name: None,
                team_decision: None,
                review: None,
                leader: None,
                orchestrator_decision: Some(orchestrator::projection::decision_wire(
                    decision, &names,
                )?),
            },
        };
        decisions.push(wire);
    }
    Ok(OpenOwnerDecisionsResponse { decisions })
}

async fn open_owner_decisions(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<OpenOwnerDecisionsResponse>, ApiError> {
    let response = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let decisions = runtime.open_owner_decisions()?;
            open_owner_decisions_response(runtime, &decisions)
        })
        .await?;
    Ok(Json(response))
}
