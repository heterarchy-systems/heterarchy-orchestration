//! Orchestrator governance read models to wire shapes. Pure mapping: every
//! value comes from the one Operations read of the request, and the names
//! of the Agent Profiles it names (`*_profiles`), resolved by the route.
//! Signal facts arrive typed: stored facts that do not parse fail the
//! Operations read. A Team name the wire requires that no longer resolves
//! fails the read; it is never sent as `null`.

use heterarchy_orchestration_operations::organization::governance::{
    ElectorView, OrchestratorDecided, OrchestratorDecisionView, OrchestratorMotionView,
    OrchestratorOpened, OrchestratorSeated, OrchestratorSelectionMember, OrchestratorSelectionView,
    OrchestratorSignalFacts, OrchestratorSignalView, OrganizationOrchestratorGovernance,
    recall_policy, successor_policy,
};
use heterarchy_orchestration_operations::{OperationsError, WorkspaceParticipationId};
use heterarchy_orchestration_runtime::RuntimeError;
use uuid::Uuid;

use super::super::projection::{
    ProfileNames, actor_wire, ballot_act_wire, exclusion_wire, label, named_wire, opinion_wire,
    statement_wire, successor_policy_wire, tally_wire, turn_wire,
};
use crate::wire::organization_governance::OrganizationGovernanceOpenedWire;
use crate::wire::organization_orchestrator::{
    OrchestratorAppointmentCandidateWire, OrchestratorAppointmentWire, OrchestratorDecidedWire,
    OrchestratorDecisionSummaryWire, OrchestratorDecisionWire, OrchestratorElectorWire,
    OrchestratorGovernanceResponse, OrchestratorHistoryWire, OrchestratorLeaderWire,
    OrchestratorMotionSummaryWire, OrchestratorMotionWire, OrchestratorPolicyWire,
    OrchestratorPoorDirectResultFactsWire, OrchestratorProceedingsWire,
    OrchestratorReplacementClosedByWire, OrchestratorReplacementWire, OrchestratorRetentionWire,
    OrchestratorReviewWire, OrchestratorSeatHistoryWire, OrchestratorSeatWire,
    OrchestratorSeatedWire, OrchestratorSelectionMemberWire, OrchestratorSelectionSummaryWire,
    OrchestratorSelectionWire, OrchestratorSignalFactsWire, OrchestratorSignalWire,
    OrchestratorStalledWire, OrchestratorStandingLostFactsWire, OrchestratorVerifierMistakeWire,
};

const LABEL: &str = "orchestrator governance team name";

fn team_name(name: Option<&String>) -> Result<String, RuntimeError> {
    name.cloned()
        .ok_or_else(|| RuntimeError::from(OperationsError::Corrupt(LABEL)))
}

/// The Agent Profiles a signal's facts name.
fn signal_profiles(signal: &OrchestratorSignalView, profiles: &mut Vec<Uuid>) {
    if let OrchestratorSignalFacts::VerifierStandingLost { mistakes, .. } = &signal.facts {
        profiles.extend(
            mistakes
                .iter()
                .map(|mistake| mistake.leader.profile_id.into_uuid()),
        );
    }
}

/// The Agent Profiles a vote names.
pub(super) fn motion_profiles(motion: &OrchestratorMotionView, profiles: &mut Vec<Uuid>) {
    profiles.push(motion.subject.profile_id.into_uuid());
    let electors = motion.electorate.iter().map(|elector| elector.elector);
    let opinions = motion.opinions.iter().map(|opinion| opinion.author);
    let acts = motion.ballot_acts.iter().map(|act| act.voter);
    let exclusions = motion.exclusions.iter().map(|exclusion| exclusion.member);
    profiles.extend(
        electors
            .chain(opinions)
            .chain(acts)
            .chain(exclusions)
            .map(|participant| participant.profile_id.into_uuid()),
    );
    if let Some(signal) = &motion.proceedings.signal {
        signal_profiles(signal, profiles);
    }
}

/// The Agent Profiles a round names.
pub(super) fn selection_profiles(selection: &OrchestratorSelectionView, profiles: &mut Vec<Uuid>) {
    let members = selection.members.iter().map(|member| member.leader);
    profiles.extend(
        selection
            .verifier
            .into_iter()
            .chain(selection.selected)
            .chain(members)
            .map(|participant| participant.profile_id.into_uuid()),
    );
}

/// The Agent Profiles a decision names.
pub(in crate::organization::governance) fn decision_profiles(
    decision: &OrchestratorDecisionView,
    profiles: &mut Vec<Uuid>,
) {
    profiles.extend(
        decision
            .appointed
            .map(|appointed| appointed.profile_id.into_uuid()),
    );
    if let Some(review) = &decision.review {
        if let Some(signal) = &review.signal {
            signal_profiles(signal, profiles);
        }
        if let Some(motion) = &review.prior_motion {
            motion_profiles(motion, profiles);
        }
    }
    if let Some(appointment) = &decision.appointment {
        profiles.extend(
            appointment
                .candidates
                .iter()
                .map(|candidate| candidate.member.leader.profile_id.into_uuid()),
        );
    }
}

/// The Agent Profiles the governance read names.
pub(super) fn governance_profiles(governance: &OrganizationOrchestratorGovernance) -> Vec<Uuid> {
    let mut profiles = vec![governance.orchestrator.actor.profile_id.into_uuid()];
    let leaders = governance.leaders.iter().map(|leader| leader.leader);
    let seats = governance.history.seats.iter().map(|seat| seat.actor);
    profiles.extend(
        leaders
            .chain(seats)
            .map(|participant| participant.profile_id.into_uuid()),
    );
    for signal in &governance.pending_signals {
        signal_profiles(signal, &mut profiles);
    }
    if let Some(motion) = &governance.motion {
        motion_profiles(motion, &mut profiles);
    }
    if let Some(selection) = &governance.selection {
        selection_profiles(selection, &mut profiles);
    }
    if let Some(decision) = &governance.owner_decision {
        decision_profiles(decision, &mut profiles);
    }
    profiles
}

fn signal_wire(signal: &OrchestratorSignalView, names: &ProfileNames) -> OrchestratorSignalWire {
    let facts = match &signal.facts {
        OrchestratorSignalFacts::PoorDirectResult(facts) => {
            OrchestratorSignalFactsWire::PoorDirectResult(OrchestratorPoorDirectResultFactsWire {
                team_id: facts.team_id,
                team_name: facts.team_name.clone(),
                leadership_revision: facts.leadership_revision,
                mission_id: facts.mission_id,
                disposition_id: facts.disposition_id,
                plan_id: facts.plan_id,
                plan_revision: facts.plan_revision,
                accepted_stars: facts.accepted_stars,
                total_stars: facts.total_stars,
                obligations: facts.obligations,
                plan_started_at_ms: facts.plan_started_at_ms,
                decided_at_ms: facts.decided_at_ms,
            })
        }
        OrchestratorSignalFacts::VerifierStandingLost {
            baseline_ms,
            mistakes,
        } => OrchestratorSignalFactsWire::VerifierStandingLost(OrchestratorStandingLostFactsWire {
            baseline_ms: *baseline_ms,
            mistakes: mistakes
                .iter()
                .map(|mistake| OrchestratorVerifierMistakeWire {
                    selection_id: mistake.selection_id,
                    team_id: mistake.team_id,
                    leader: named_wire(mistake.leader, names),
                    selection_opened_at_ms: mistake.selection_opened_at_ms,
                    fact: label(mistake.fact.as_str()),
                    fact_id: mistake.fact_id,
                    fact_at_ms: mistake.fact_at_ms,
                })
                .collect(),
        }),
    };
    OrchestratorSignalWire {
        signal_id: signal.signal_id,
        kind: label(signal.kind.as_str()),
        grounds_key: signal.grounds_key,
        seat_revision: signal.seat_revision,
        orchestrator_participation_id: signal.orchestrator_participation_id.into_uuid(),
        facts,
        detected_at_ms: signal.detected_at_ms,
        state: label(signal.state.as_str()),
        motion_id: signal.motion_id,
        decision_id: signal.decision_id,
        close_reason: signal.close_reason.map(|reason| label(reason.as_str())),
        retry_after_ms: signal.retry_after_ms,
        closed_at_ms: signal.closed_at_ms,
    }
}

fn elector_wire(elector: &ElectorView, names: &ProfileNames) -> OrchestratorElectorWire {
    OrchestratorElectorWire {
        elector: named_wire(elector.elector, names),
        team_id: elector.team_id,
        team_name: elector.team_name.clone(),
        leadership_revision_at_open: elector.leadership_revision_at_open,
        standing: label(elector.standing.as_str()),
        still_leader: elector.still_leader,
    }
}

pub(super) fn motion_wire(
    motion: &OrchestratorMotionView,
    names: &ProfileNames,
) -> OrchestratorMotionWire {
    let proceedings = &motion.proceedings;
    OrchestratorMotionWire {
        motion_id: motion.motion_id,
        organization_id: motion.organization_id.into_uuid(),
        seat_revision: motion.seat_revision,
        subject: named_wire(motion.subject, names),
        state: label(motion.state.as_str()),
        opened_at_ms: motion.opened_at_ms,
        closed_at_ms: motion.closed_at_ms,
        electorate_count: motion.electorate_count,
        required_quorum: motion.required_quorum,
        minimum_yes: motion.minimum_yes,
        outcome: motion.outcome.map(|outcome| label(outcome.as_str())),
        void_reason: motion.void_reason.map(|reason| label(reason.as_str())),
        tally: motion.tally.map(tally_wire),
        invalid_count: motion.invalid_count,
        electorate: motion
            .electorate
            .iter()
            .map(|elector| elector_wire(elector, names))
            .collect(),
        proceedings: OrchestratorProceedingsWire {
            origin: label(proceedings.origin.as_str()),
            signal: proceedings
                .signal
                .as_ref()
                .map(|signal| signal_wire(signal, names)),
            owner_grounds: proceedings.owner_grounds.clone(),
            phase: label(proceedings.phase.as_str()),
            opinions_deadline_ms: proceedings.opinions_deadline_ms,
            ballots_deadline_ms: proceedings.ballots_deadline_ms,
            ballots_started_at_ms: proceedings.ballots_started_at_ms,
            void_cause: proceedings.void_cause.map(|cause| label(cause.as_str())),
        },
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
    }
}

fn member_wire(
    member: &OrchestratorSelectionMember,
    names: &ProfileNames,
) -> Result<OrchestratorSelectionMemberWire, RuntimeError> {
    Ok(OrchestratorSelectionMemberWire {
        leader: named_wire(member.leader, names),
        team_id: member.team_id,
        team_name: team_name(member.team_name.as_ref())?,
        leadership_revision_at_open: member.leadership_revision_at_open,
        joined_at_ms: member.joined_at_ms,
        accepted_count: member.accepted_count,
        high_difficulty_accepted_count: member.high_difficulty_accepted_count,
        accepted_weight: member.accepted_weight,
        assigned_weight: member.assigned_weight,
        disqualified_reason: member
            .disqualified_reason
            .map(|reason| label(reason.as_str())),
        eligibility: label(member.eligibility.as_str()),
        fixed_role: member.fixed_role.map(|role| label(role.as_str())),
        candidacy: member.candidacy.map(|candidacy| label(candidacy.as_str())),
        verifier_pool: member.verifier_pool.map(|pool| label(pool.as_str())),
        may_verify: member.may_verify,
        result: member.result.map(|result| label(result.as_str())),
        rank: member.rank,
        tied: member.tied,
        selected: member.selected,
    })
}

pub(super) fn selection_wire(
    selection: &OrchestratorSelectionView,
    names: &ProfileNames,
) -> Result<OrchestratorSelectionWire, RuntimeError> {
    Ok(OrchestratorSelectionWire {
        selection_id: selection.selection_id,
        organization_id: selection.organization_id.into_uuid(),
        replacement_id: selection.replacement_id,
        seat_revision: selection.seat_revision,
        round: selection.round,
        state: label(selection.state.as_str()),
        phase: label(selection.phase.as_str()),
        verifier: selection
            .verifier
            .map(|verifier| named_wire(verifier, names)),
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
        selected: selection
            .selected
            .map(|selected| named_wire(selected, names)),
        counts_as_failed_round: selection.counts_as_failed_round,
        members: selection
            .members
            .iter()
            .map(|member| member_wire(member, names))
            .collect::<Result<_, _>>()?,
        statements: selection.statements.iter().map(statement_wire).collect(),
        turns: selection.turns.iter().map(turn_wire).collect(),
    })
}

pub(in crate::organization::governance) fn decision_wire(
    decision: &OrchestratorDecisionView,
    names: &ProfileNames,
) -> Result<OrchestratorDecisionWire, RuntimeError> {
    Ok(OrchestratorDecisionWire {
        decision_id: decision.decision_id,
        kind: label(decision.kind.as_str()),
        cause: label(decision.cause.as_str()),
        state: label(decision.state.as_str()),
        seat_revision: decision.seat_revision,
        opened_at_ms: decision.opened_at_ms,
        closed_at_ms: decision.closed_at_ms,
        resolution: decision
            .resolution
            .map(|resolution| label(resolution.as_str())),
        appointed: decision
            .appointed
            .map(|appointed| named_wire(appointed, names)),
        counts_as_retention: decision.counts_as_retention,
        allowed_resolutions: decision
            .allowed_resolutions
            .iter()
            .map(|resolution| label(resolution.as_str()))
            .collect(),
        review: decision
            .review
            .as_ref()
            .map(|review| OrchestratorReviewWire {
                signal: review
                    .signal
                    .as_ref()
                    .map(|signal| signal_wire(signal, names)),
                owner_grounds: review.owner_grounds.clone(),
                prior_motion: review
                    .prior_motion
                    .as_ref()
                    .map(|motion| motion_wire(motion, names)),
                prior_decision_id: review.prior_decision_id,
            }),
        appointment: decision
            .appointment
            .as_ref()
            .map(|appointment| {
                Ok::<_, RuntimeError>(OrchestratorAppointmentWire {
                    selection_id: appointment.selection_id,
                    candidates: appointment
                        .candidates
                        .iter()
                        .map(|candidate| {
                            Ok(OrchestratorAppointmentCandidateWire {
                                member: member_wire(&candidate.member, names)?,
                                statement: statement_wire(&candidate.statement),
                            })
                        })
                        .collect::<Result<_, RuntimeError>>()?,
                })
            })
            .transpose()?,
        stalled: decision.stalled.map(|stalled| OrchestratorStalledWire {
            failed_rounds: stalled.failed_rounds,
            last_selection_id: stalled.last_selection_id,
        }),
    })
}

fn history_wire(
    governance: &OrganizationOrchestratorGovernance,
    names: &ProfileNames,
) -> OrchestratorHistoryWire {
    let history = &governance.history;
    OrchestratorHistoryWire {
        seats: history
            .seats
            .iter()
            .map(|seat| OrchestratorSeatHistoryWire {
                seat_revision: seat.seat_revision,
                actor: named_wire(seat.actor, names),
                seated_at_ms: seat.seated_at_ms,
                ended_at_ms: seat.ended_at_ms,
                basis: label(seat.basis.as_str()),
                basis_ref: seat.basis_ref,
            })
            .collect(),
        motions: history
            .motions
            .iter()
            .map(|motion| OrchestratorMotionSummaryWire {
                motion_id: motion.motion_id,
                seat_revision: motion.seat_revision,
                origin: label(motion.origin.as_str()),
                outcome: label(motion.outcome.as_str()),
                void_reason: motion.void_reason.map(|reason| label(reason.as_str())),
                opened_at_ms: motion.opened_at_ms,
                closed_at_ms: motion.closed_at_ms,
            })
            .collect(),
        selections: history
            .selections
            .iter()
            .map(|selection| OrchestratorSelectionSummaryWire {
                selection_id: selection.selection_id,
                replacement_id: selection.replacement_id,
                seat_revision: selection.seat_revision,
                round: selection.round,
                outcome: label(selection.outcome.as_str()),
                not_selected_reason: selection
                    .not_selected_reason
                    .map(|reason| label(reason.as_str())),
                void_reason: selection.void_reason.map(|reason| label(reason.as_str())),
                selected_participation_id: selection
                    .selected_participation_id
                    .map(WorkspaceParticipationId::into_uuid),
                counts_as_failed_round: selection.counts_as_failed_round,
                opened_at_ms: selection.opened_at_ms,
                closed_at_ms: selection.closed_at_ms,
            })
            .collect(),
        decisions: history
            .decisions
            .iter()
            .map(|decision| OrchestratorDecisionSummaryWire {
                decision_id: decision.decision_id,
                kind: label(decision.kind.as_str()),
                cause: label(decision.cause.as_str()),
                state: label(decision.state.as_str()),
                resolution: decision
                    .resolution
                    .map(|resolution| label(resolution.as_str())),
                counts_as_retention: decision.counts_as_retention,
                opened_at_ms: decision.opened_at_ms,
                closed_at_ms: decision.closed_at_ms,
            })
            .collect(),
    }
}

/// The `GET …/governance` body; `names` are the display names of
/// `governance_profiles(governance)`.
pub(super) fn governance_wire(
    governance: &OrganizationOrchestratorGovernance,
    names: &ProfileNames,
) -> Result<OrchestratorGovernanceResponse, RuntimeError> {
    let seat = &governance.orchestrator;
    let policy = &governance.policy;
    Ok(OrchestratorGovernanceResponse {
        organization_id: governance.organization_id.into_uuid(),
        orchestrator: OrchestratorSeatWire {
            actor: named_wire(seat.actor, names),
            seat_revision: seat.seat_revision,
            seated_at_ms: seat.seated_at_ms,
            standing: label(seat.standing.as_str()),
            retention: seat.retention.map(|retention| OrchestratorRetentionWire {
                source: label(retention.source.as_str()),
                id: retention.id,
                at_ms: retention.at_ms,
            }),
            verifier_mistakes: seat.verifier_mistakes,
            verifier_baseline_ms: seat.verifier_baseline_ms,
        },
        policy: OrchestratorPolicyWire {
            leader_count: policy.leader_count,
            counted_leader_count: policy.counted_leader_count,
            vote_possible: policy.vote_possible,
            required_quorum: policy.required_quorum,
            minimum_yes: policy.minimum_yes,
            opinions_window_ms: recall_policy::OPINIONS_WINDOW_MS,
            ballots_window_ms: recall_policy::BALLOTS_WINDOW_MS,
            verifier_mistakes_before_replacement:
                successor_policy::VERIFIER_MISTAKES_BEFORE_REPLACEMENT,
            failed_rounds_before_owner: successor_policy::FAILED_ROUNDS_BEFORE_OWNER,
            successor_policy: successor_policy_wire(),
        },
        leaders: governance
            .leaders
            .iter()
            .map(|leader| {
                Ok(OrchestratorLeaderWire {
                    team_id: leader.team_id,
                    team_name: team_name(leader.team_name.as_ref())?,
                    leader: named_wire(leader.leader, names),
                    leadership_revision: leader.leadership_revision,
                    standing: label(leader.standing.as_str()),
                    candidate_block: leader.candidate_block.map(|block| label(block.as_str())),
                    disqualified_reason: leader
                        .disqualified_reason
                        .map(|reason| label(reason.as_str())),
                })
            })
            .collect::<Result<_, RuntimeError>>()?,
        pending_signals: governance
            .pending_signals
            .iter()
            .map(|signal| signal_wire(signal, names))
            .collect(),
        replacement: governance
            .replacement
            .map(|replacement| OrchestratorReplacementWire {
                replacement_id: replacement.replacement_id,
                seat_revision: replacement.seat_revision,
                state: label(replacement.state.as_str()),
                cause_kind: label(replacement.cause_kind.as_str()),
                cause_id: replacement.cause_id,
                failed_rounds: replacement.failed_rounds,
                opened_at_ms: replacement.opened_at_ms,
                closed_at_ms: replacement.closed_at_ms,
                closed_by: replacement.closed_by.map(|(kind, id)| {
                    OrchestratorReplacementClosedByWire {
                        kind: label(kind.as_str()),
                        id,
                    }
                }),
            }),
        motion: governance
            .motion
            .as_ref()
            .map(|motion| motion_wire(motion, names)),
        selection: governance
            .selection
            .as_ref()
            .map(|selection| selection_wire(selection, names))
            .transpose()?,
        owner_decision: governance
            .owner_decision
            .as_ref()
            .map(|decision| decision_wire(decision, names))
            .transpose()?,
        history: history_wire(governance, names),
    })
}

pub(super) fn opened_wire(opened: OrchestratorOpened) -> OrganizationGovernanceOpenedWire {
    OrganizationGovernanceOpenedWire {
        kind: label(opened.kind.as_str()),
        id: opened.id,
    }
}

pub(super) fn decided_wire(decided: OrchestratorDecided) -> OrchestratorDecidedWire {
    let (kind, id, outcome) = match decided {
        OrchestratorDecided::Motion { motion_id, outcome } => {
            ("MOTION", motion_id, outcome.as_str())
        }
        OrchestratorDecided::Selection {
            selection_id,
            outcome,
        } => ("SELECTION", selection_id, outcome.as_str()),
    };
    OrchestratorDecidedWire {
        kind: label(kind),
        id,
        outcome: label(outcome),
    }
}

pub(super) fn seated_wire(seated: OrchestratorSeated) -> OrchestratorSeatedWire {
    OrchestratorSeatedWire {
        seat_revision: seated.seat_revision,
        actor: actor_wire(seated.actor),
    }
}
