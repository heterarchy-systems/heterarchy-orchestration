//! Organization governance read models to wire shapes. Pure mapping: every
//! value comes from the one Operations read of the request, and the names
//! of the Agent Profiles a recall record names, resolved by the route. A
//! recall signal's stored facts that do not parse as their closed type
//! fail the read; they are never passed through.

use std::collections::HashMap;

use heterarchy_orchestration_operations::WorkspaceParticipationId;
use heterarchy_orchestration_operations::organization::governance::{
    MotionBallotView, MotionParticipant, MotionRosterEntry, MotionTally,
    OrganizationGovernanceReceipt, OrganizationMotionSummary, OrganizationMotionView,
    OrganizationOwnerDecisionView, OrganizationSuccessorSelectionSummary,
    OrganizationSuccessorSelectionView, OrganizationTeamGovernance, RecallBallotActView,
    RecallExclusionView, RecallOpinionView, RecallProceedingsView, RecallReviewView,
    RecallSignalView, SuccessorSelectionMember, SuccessorStatementView, SuccessorTurnView,
    successor_policy,
};
use heterarchy_orchestration_runtime::RuntimeError;
use uuid::Uuid;

use super::super::projection::leadership_wire;
use crate::wire::organization_governance::{
    OrganizationGovernanceActorWire, OrganizationGovernanceNamedActorWire,
    OrganizationGovernanceResponse, OrganizationGovernanceTurnWire, OrganizationMotionBallotWire,
    OrganizationMotionRosterEntryWire, OrganizationMotionSummaryWire, OrganizationMotionTallyWire,
    OrganizationMotionWire, OrganizationOwnerDecisionWire, OrganizationRecallBallotActWire,
    OrganizationRecallExclusionWire, OrganizationRecallOpinionWire,
    OrganizationRecallProceedingsWire, OrganizationRecallReviewWire,
    OrganizationRecallSignalFactsWire, OrganizationRecallSignalWire,
    OrganizationSuccessorJudgmentWire, OrganizationSuccessorPolicyWire,
    OrganizationSuccessorSelectionMemberWire, OrganizationSuccessorSelectionSummaryWire,
    OrganizationSuccessorSelectionWire, OrganizationSuccessorStatementSectionsWire,
    OrganizationSuccessorStatementWire, OrganizationSuccessorWaitingWire,
    OrganizationTeamGovernanceResponse, OrganizationTeamGovernanceWire,
};

pub(super) fn label(value: &'static str) -> String {
    value.to_owned()
}

fn roster_wire(entry: &MotionRosterEntry) -> OrganizationMotionRosterEntryWire {
    OrganizationMotionRosterEntryWire {
        participation_id: entry.participation_id.into_uuid(),
        profile_id: entry.profile_id.into_uuid(),
        joined_at_ms: entry.joined_at_ms,
        joined: entry.joined,
        position: label(entry.position.as_str()),
        eligibility: label(entry.eligibility.as_str()),
        performance_disposition_id: entry.performance.map(|source| source.disposition_id),
        accepted_weight: entry.performance.map(|source| source.accepted_weight),
        obligation_weight: entry.performance.map(|source| source.obligation_weight),
    }
}

fn ballot_wire(ballot: &MotionBallotView) -> OrganizationMotionBallotWire {
    OrganizationMotionBallotWire {
        voter_participation_id: ballot.voter_participation_id.into_uuid(),
        voter_profile_id: ballot.voter_profile_id.into_uuid(),
        sequence: ballot.sequence,
        choice: label(ballot.choice.as_str()),
        recorded_at_ms: ballot.recorded_at_ms,
    }
}

/// Display names by Agent Profile id.
pub(super) type ProfileNames = HashMap<Uuid, String>;

/// The Agent Profiles a motion's recall records name.
pub(super) fn named_profiles(motion: &OrganizationMotionView) -> Vec<Uuid> {
    let opinions = motion.opinions.iter().map(|opinion| opinion.author);
    let acts = motion.ballot_acts.iter().map(|act| act.voter);
    let exclusions = motion.exclusions.iter().map(|exclusion| exclusion.member);
    opinions
        .chain(acts)
        .chain(exclusions)
        .map(|participant| participant.profile_id.into_uuid())
        .collect()
}

pub(super) fn named_wire(
    participant: MotionParticipant,
    names: &ProfileNames,
) -> OrganizationGovernanceNamedActorWire {
    let profile_id = participant.profile_id.into_uuid();
    OrganizationGovernanceNamedActorWire {
        participation_id: participant.participation_id.into_uuid(),
        profile_id,
        display_name: names.get(&profile_id).cloned(),
    }
}

fn signal_wire(signal: &RecallSignalView) -> Result<OrganizationRecallSignalWire, RuntimeError> {
    let facts = signal.facts().map_err(RuntimeError::from)?;
    Ok(OrganizationRecallSignalWire {
        signal_id: signal.signal_id,
        kind: label(signal.kind.as_str()),
        grounds_key: signal.grounds_key,
        leader_participation_id: signal.leader_participation_id.into_uuid(),
        leadership_revision: signal.leadership_revision,
        facts: OrganizationRecallSignalFactsWire {
            mission_id: facts.mission_id,
            disposition_id: facts.disposition_id,
            plan_id: facts.plan_id,
            plan_revision: facts.plan_revision,
            accepted_stars: facts.accepted_stars,
            total_stars: facts.total_stars,
            obligations: facts.obligations,
            plan_started_at_ms: facts.plan_started_at_ms,
            decided_at_ms: facts.decided_at_ms,
        },
        detected_at_ms: signal.detected_at_ms,
        state: label(signal.state.as_str()),
        motion_id: signal.motion_id,
        decision_id: signal.decision_id,
        close_reason: signal.close_reason.map(|reason| label(reason.as_str())),
        retry_after_ms: signal.retry_after_ms,
        closed_at_ms: signal.closed_at_ms,
    })
}

fn proceedings_wire(
    proceedings: &RecallProceedingsView,
) -> Result<OrganizationRecallProceedingsWire, RuntimeError> {
    Ok(OrganizationRecallProceedingsWire {
        origin: label(proceedings.origin.as_str()),
        signal: proceedings.signal.as_ref().map(signal_wire).transpose()?,
        owner_grounds: proceedings.owner_grounds.clone(),
        phase: label(proceedings.phase.as_str()),
        opinions_deadline_ms: proceedings.opinions_deadline_ms,
        ballots_deadline_ms: proceedings.ballots_deadline_ms,
        ballots_started_at_ms: proceedings.ballots_started_at_ms,
        void_cause: proceedings.void_cause.map(|cause| label(cause.as_str())),
    })
}

pub(super) fn opinion_wire(
    opinion: &RecallOpinionView,
    names: &ProfileNames,
) -> OrganizationRecallOpinionWire {
    OrganizationRecallOpinionWire {
        author: named_wire(opinion.author, names),
        turn_id: opinion.turn_id,
        opinion: opinion.opinion.clone(),
        recorded_at_ms: opinion.recorded_at_ms,
    }
}

pub(super) fn ballot_act_wire(
    act: &RecallBallotActView,
    names: &ProfileNames,
) -> OrganizationRecallBallotActWire {
    OrganizationRecallBallotActWire {
        voter: named_wire(act.voter, names),
        turn_id: act.turn_id,
        kind: label(act.kind.as_str()),
        reason: act.reason.clone(),
        invalid_code: act.invalid_code.map(|code| label(code.as_str())),
        recorded_at_ms: act.recorded_at_ms,
    }
}

pub(super) const fn tally_wire(tally: MotionTally) -> OrganizationMotionTallyWire {
    OrganizationMotionTallyWire {
        yes_count: tally.yes_count,
        no_count: tally.no_count,
        abstain_count: tally.abstain_count,
        absent_count: tally.absent_count,
    }
}

pub(super) fn exclusion_wire(
    exclusion: &RecallExclusionView,
    names: &ProfileNames,
) -> OrganizationRecallExclusionWire {
    OrganizationRecallExclusionWire {
        member: named_wire(exclusion.member, names),
        reason: label(exclusion.reason.as_str()),
    }
}

/// The fixed successor qualification thresholds.
pub(super) const fn successor_policy_wire() -> OrganizationSuccessorPolicyWire {
    OrganizationSuccessorPolicyWire {
        min_accepted: successor_policy::MIN_ACCEPTED_OBLIGATIONS,
        min_high_difficulty_accepted: successor_policy::MIN_HIGH_DIFFICULTY_ACCEPTED,
        high_difficulty_stars: successor_policy::HIGH_DIFFICULTY_STARS,
        min_rate_percent: successor_policy::MIN_RATE_PERCENT,
        max_stars: successor_policy::MAX_OBLIGATION_STARS,
        min_members_for_leader: successor_policy::MIN_MEMBERS_FOR_LEADER,
    }
}

/// The motion with its recall proceedings; `names` are the display names
/// of `named_profiles(motion)`.
pub(super) fn motion_wire(
    motion: &OrganizationMotionView,
    names: &ProfileNames,
) -> Result<OrganizationMotionWire, RuntimeError> {
    Ok(OrganizationMotionWire {
        motion_id: motion.motion_id,
        organization_id: motion.organization_id.into_uuid(),
        team_id: motion.team_id,
        kind: label(motion.kind.as_str()),
        state: label(motion.state.as_str()),
        revision: motion.revision,
        leadership_revision_at_open: motion.leadership_revision_at_open,
        leadership_revision_after: motion.leadership_revision_after,
        incumbent_participation_id: motion
            .incumbent
            .map(|incumbent| incumbent.participation_id.into_uuid()),
        incumbent_profile_id: motion
            .incumbent
            .map(|incumbent| incumbent.profile_id.into_uuid()),
        nominee_participation_id: motion
            .nominee
            .map(|nominee| nominee.participation_id.into_uuid()),
        nominee_profile_id: motion.nominee.map(|nominee| nominee.profile_id.into_uuid()),
        registered_member_count: motion.registered_member_count,
        incumbent_included: motion.incumbent_included,
        electorate_count: motion.electorate_count,
        required_quorum: motion.required_quorum,
        minimum_yes_votes: motion.minimum_yes_votes,
        opened_at_ms: motion.opened_at_ms,
        deadline_at_ms: motion.deadline_at_ms,
        closed_at_ms: motion.closed_at_ms,
        outcome: motion.outcome.map(|outcome| label(outcome.as_str())),
        void_reason: motion.void_reason.map(|reason| label(reason.as_str())),
        lockout_until_ms: motion.lockout_until_ms,
        tally: motion.tally.map(tally_wire),
        roster: motion.roster.iter().map(roster_wire).collect(),
        ballots: motion.ballots.iter().map(ballot_wire).collect(),
        proceedings: motion
            .proceedings
            .as_ref()
            .map(proceedings_wire)
            .transpose()?,
        opinions: motion
            .opinions
            .iter()
            .map(|opinion| opinion_wire(opinion, names))
            .collect(),
        ballot_acts: motion
            .ballot_acts
            .iter()
            .map(|act| ballot_act_wire(act, names))
            .collect(),
        exclusions: motion
            .exclusions
            .iter()
            .map(|exclusion| exclusion_wire(exclusion, names))
            .collect(),
        turns: motion.turns.iter().map(turn_wire).collect(),
        invalid_count: motion.invalid_count,
    })
}

fn summary_wire(summary: &OrganizationMotionSummary) -> OrganizationMotionSummaryWire {
    OrganizationMotionSummaryWire {
        motion_id: summary.motion_id,
        kind: label(summary.kind.as_str()),
        state: label(summary.state.as_str()),
        outcome: summary.outcome.map(|outcome| label(outcome.as_str())),
        void_reason: summary.void_reason.map(|reason| label(reason.as_str())),
        opened_at_ms: summary.opened_at_ms,
        deadline_at_ms: summary.deadline_at_ms,
        closed_at_ms: summary.closed_at_ms,
        lockout_until_ms: summary.lockout_until_ms,
    }
}

pub(super) fn governance_response(
    receipt: &OrganizationGovernanceReceipt,
    names: &ProfileNames,
) -> Result<OrganizationGovernanceResponse, RuntimeError> {
    Ok(OrganizationGovernanceResponse {
        motion: motion_wire(&receipt.motion, names)?,
        leadership: leadership_wire(&receipt.leadership),
        replayed: receipt.replayed,
    })
}

pub(super) fn review_wire(
    review: &RecallReviewView,
) -> Result<OrganizationRecallReviewWire, RuntimeError> {
    Ok(OrganizationRecallReviewWire {
        decision_id: review.decision_id,
        cause: label(review.cause.as_str()),
        leader_participation_id: review.leader_participation_id.into_uuid(),
        leadership_revision: review.leadership_revision,
        signal: signal_wire(&review.signal)?,
        prior_motion_id: review.prior_motion_id,
        prior_decision_id: review.prior_decision_id,
    })
}

pub(super) fn team_governance_response(
    governance: &OrganizationTeamGovernance,
) -> Result<OrganizationTeamGovernanceResponse, RuntimeError> {
    Ok(OrganizationTeamGovernanceResponse {
        team_id: governance.team_id,
        leadership: leadership_wire(&governance.leadership),
        governance: OrganizationTeamGovernanceWire {
            open_motion: governance.open_motion.as_ref().map(summary_wire),
            recall_locked_until_ms: governance.recall_locked_until_ms,
            open_selection: governance
                .open_selection
                .as_ref()
                .map(selection_summary_wire),
            owner_decision: governance.owner_decision.as_ref().map(owner_decision_wire),
            successor_standing: label(governance.successor_standing.as_str()),
            successor_waiting: governance.successor_waiting.map(|waiting| {
                OrganizationSuccessorWaitingWire {
                    reason: label(waiting.reason.as_str()),
                    reopen_at_ms: waiting.reopen_at_ms,
                }
            }),
            successor_policy: successor_policy_wire(),
            owner_review: governance
                .owner_review
                .as_ref()
                .map(review_wire)
                .transpose()?,
            pending_signals: governance
                .pending_signals
                .iter()
                .map(signal_wire)
                .collect::<Result<_, _>>()?,
        },
        motions: governance.motions.iter().map(summary_wire).collect(),
        selections: governance
            .selections
            .iter()
            .map(selection_summary_wire)
            .collect(),
    })
}

pub(super) fn actor_wire(actor: MotionParticipant) -> OrganizationGovernanceActorWire {
    OrganizationGovernanceActorWire {
        participation_id: actor.participation_id.into_uuid(),
        profile_id: actor.profile_id.into_uuid(),
    }
}

pub(super) fn owner_decision_wire(
    decision: &OrganizationOwnerDecisionView,
) -> OrganizationOwnerDecisionWire {
    OrganizationOwnerDecisionWire {
        decision_id: decision.decision_id,
        kind: label(decision.kind.as_str()),
        state: label(decision.state.as_str()),
        leadership_revision_at_open: decision.leadership_revision_at_open,
        opening_selection_id: decision.opening_selection_id,
        opened_at_ms: decision.opened_at_ms,
        resolution: decision
            .resolution
            .map(|resolution| label(resolution.as_str())),
        closed_at_ms: decision.closed_at_ms,
        allowed_resolutions: decision
            .kind
            .allowed()
            .iter()
            .map(|resolution| label(resolution.as_str()))
            .collect(),
    }
}

fn selection_member_wire(
    member: &SuccessorSelectionMember,
) -> OrganizationSuccessorSelectionMemberWire {
    OrganizationSuccessorSelectionMemberWire {
        participation_id: member.member.participation_id.into_uuid(),
        profile_id: member.member.profile_id.into_uuid(),
        joined_at_ms: member.joined_at_ms,
        accepted_count: member.accepted_count,
        high_difficulty_accepted_count: member.high_difficulty_accepted_count,
        accepted_weight: member.accepted_weight,
        assigned_weight: member.assigned_weight,
        disqualified_reason: member
            .disqualified_reason
            .map(|reason| label(reason.as_str())),
        standing: member.standing.map(|standing| label(standing.as_str())),
        tied: member.tied,
        selected: member.selected,
    }
}

pub(super) fn statement_wire(
    statement: &SuccessorStatementView,
) -> OrganizationSuccessorStatementWire {
    OrganizationSuccessorStatementWire {
        turn_id: statement.turn_id,
        candidate: actor_wire(statement.candidate),
        state: label(statement.state.as_str()),
        invalid_reason: statement
            .invalid_reason
            .map(|reason| label(reason.as_str())),
        decline_reason: statement.decline_reason.clone(),
        sections: statement.sections.as_ref().map(|sections| {
            OrganizationSuccessorStatementSectionsWire {
                goal: sections.goal.clone(),
                plan: sections.plan.clone(),
                risks: sections.risks.clone(),
                handover: sections.handover.clone(),
                citations: sections.citations.clone(),
            }
        }),
        recorded_at_ms: statement.recorded_at_ms,
        judgments: statement
            .judgments
            .iter()
            .map(|judgment| OrganizationSuccessorJudgmentWire {
                criterion: label(judgment.criterion.as_str()),
                judgment: label(judgment.judgment.as_str()),
                evidence: judgment.evidence.clone(),
            })
            .collect(),
    }
}

pub(super) fn turn_wire(turn: &SuccessorTurnView) -> OrganizationGovernanceTurnWire {
    OrganizationGovernanceTurnWire {
        turn_id: turn.turn_id,
        subject_kind: label(turn.subject_kind.as_str()),
        subject_id: turn.subject_id,
        actor: actor_wire(turn.actor),
        attempt: turn.attempt,
        state: label(turn.state.as_str()),
        engine: turn.engine.clone(),
        model: turn.model.clone(),
        run_id: turn.run_id,
        failure_code: turn.failure_code.clone(),
        created_at_ms: turn.created_at_ms,
        finished_at_ms: turn.finished_at_ms,
        release_count: turn.release_count,
        last_release_code: turn.last_release_code.clone(),
    }
}

pub(super) fn selection_wire(
    selection: &OrganizationSuccessorSelectionView,
) -> OrganizationSuccessorSelectionWire {
    OrganizationSuccessorSelectionWire {
        selection_id: selection.selection_id,
        organization_id: selection.organization_id.into_uuid(),
        team_id: selection.team_id,
        round: selection.round,
        state: label(selection.state.as_str()),
        phase: label(selection.phase.as_str()),
        leadership_revision_at_open: selection.leadership_revision_at_open,
        leadership_revision_after: selection.leadership_revision_after,
        excluded: selection.excluded.map(actor_wire),
        verifier: actor_wire(selection.verifier),
        opened_at_ms: selection.opened_at_ms,
        statements_deadline_ms: selection.statements_deadline_ms,
        verification_deadline_ms: selection.verification_deadline_ms,
        verification_started_at_ms: selection.verification_started_at_ms,
        closed_at_ms: selection.closed_at_ms,
        outcome: selection.outcome.map(|outcome| label(outcome.as_str())),
        not_selected_reason: selection
            .not_selected_reason
            .map(|reason| label(reason.as_str())),
        void_reason: selection.void_reason.map(|reason| label(reason.as_str())),
        selected: selection.selected.map(actor_wire),
        members: selection
            .members
            .iter()
            .map(selection_member_wire)
            .collect(),
        statements: selection.statements.iter().map(statement_wire).collect(),
        turns: selection.turns.iter().map(turn_wire).collect(),
    }
}

fn selection_summary_wire(
    summary: &OrganizationSuccessorSelectionSummary,
) -> OrganizationSuccessorSelectionSummaryWire {
    OrganizationSuccessorSelectionSummaryWire {
        selection_id: summary.selection_id,
        round: summary.round,
        state: label(summary.state.as_str()),
        phase: label(summary.phase.as_str()),
        outcome: summary.outcome.map(|outcome| label(outcome.as_str())),
        not_selected_reason: summary
            .not_selected_reason
            .map(|reason| label(reason.as_str())),
        void_reason: summary.void_reason.map(|reason| label(reason.as_str())),
        selected_participation_id: summary
            .selected_participation_id
            .map(WorkspaceParticipationId::into_uuid),
        opened_at_ms: summary.opened_at_ms,
        statements_deadline_ms: summary.statements_deadline_ms,
        verification_deadline_ms: summary.verification_deadline_ms,
        closed_at_ms: summary.closed_at_ms,
    }
}
