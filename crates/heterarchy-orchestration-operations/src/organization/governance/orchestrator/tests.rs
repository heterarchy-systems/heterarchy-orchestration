//! Contract tests of the Orchestrator's replacement: leaders seated through
//! the merit loop, work from real DECIDED Missions, an injected clock and
//! raw replies carrying the token the claim handed out.

use std::error::Error;

use heterarchy_orchestration_policy::organization_governance::recall::{
    BALLOTS_WINDOW_MS, NOT_RUN_RETRY_BASE_MS,
};
use heterarchy_orchestration_policy::organization_governance::succession::{
    REOPEN_AFTER_MS, SuccessorCriterion,
};
use serde_json::json;
use uuid::Uuid;

use super::super::super::OrganizationTeamStaffingRead;
use super::super::super::mission::MissionVerdictInput;
use super::super::super::mission::tests::{mission_id, obligation_id};
use super::super::super::tests::{TestResult, at, team_cmd};
use super::super::super::types::OrganizationTeamLeadershipState;
use super::super::super::{ArchiveOrganizationCommand, OrganizationActivity};
use super::super::succession::tests::{
    RECALL_AT, decline_text, dispatch, opened as team_selection_opened, qualified,
    recall as team_recall, verdict_text, work,
};
use super::super::tests::{Fixture, HOUR, ballot_text, clock, opinion_text};
use super::super::{
    BallotChoice, ClaimOutcome, DispatchedTurn, OwnerDecisionState, PendingTurn, SelectionOutcome,
    SelectionPhase, SelectionState, TurnRecorded, TurnSubjectKind,
};
use super::*;
use crate::WorkspaceParticipationId;
use crate::pg_db::params;

mod boundaries;

/// After every seating Mission of the fixtures.
const NOW: i64 = 2 * HOUR;
const BALLOTS_WINDOW: i64 = 900_000;
const _: () = assert!(BALLOTS_WINDOW_MS == 900_000);
const NOT_RUN_RETRY: i64 = 300_000;
const _: () = assert!(NOT_RUN_RETRY_BASE_MS == 300_000);
const REOPEN: i64 = 3_600_000;
const _: () = assert!(REOPEN_AFTER_MS == 3_600_000);

fn rejection<T>(outcome: &Result<T, OrganizationError>) -> Option<Rejection> {
    match outcome {
        Err(OrganizationError::Governance(rejection)) => Some(*rejection),
        _ => None,
    }
}

/// Team `team` of `members`, led by the first, seated through the merit loop
/// with Mission `team`; with `failed`, the leader also has the successor
/// qualification's work (Mission `100 + team`) and `failed` failed
/// obligations. Team 1 is the fixture's own Team.
fn led_team(
    fx: &mut Fixture,
    team: u128,
    members: &[u128],
    failed: Option<usize>,
) -> Result<Uuid, Box<dyn Error>> {
    let view = if team == 1 {
        fx.m.team.clone()
    } else {
        fx.m.catalog
            .create_organization_team(&team_cmd(fx.org(), team, 8, members)?)?
            .team
    };
    let team_id = view.team().team_id();
    let home = std::mem::replace(&mut fx.m.team, view);
    let leader = *members.first().ok_or("leader")?;
    fx.seat(team, leader)?;
    if let Some(failed) = failed {
        work(fx, 100 + team, &[(leader, &qualified(failed))])?;
    }
    fx.m.team = home;
    Ok(team_id)
}

/// Run `body` with the Team `team_id` as the fixture's Team.
fn on_team<T>(
    fx: &mut Fixture,
    team_id: Uuid,
    body: impl FnOnce(&mut Fixture) -> Result<T, Box<dyn Error>>,
) -> Result<T, Box<dyn Error>> {
    let OrganizationTeamStaffingRead::Ready(snapshot) =
        fx.m.catalog
            .organization_team_staffing_snapshot(fx.org(), team_id)?
    else {
        return Err("team snapshot".into());
    };
    let home = std::mem::replace(&mut fx.m.team, snapshot.team);
    let result = body(fx);
    fx.m.team = home;
    result
}

/// Mission `mission` of the fixture's Team, started at `start_at` with no
/// candidate and decided at `start_at + 20_000`: two 1-star obligations of
/// members 12 and 13, both unfulfilled.
fn poor_direct_result(fx: &mut Fixture, mission: u128, start_at: i64) -> TestResult {
    let obligations = [(mission * 100 + 1, 12, 1), (mission * 100 + 2, 13, 1)];
    fx.m.create(mission)?;
    let mut plan = fx.m.plan(mission, 0, &obligations, &[])?;
    plan.t1_submission_cutoff_ms = start_at + 10_000;
    plan.t2_checkpoint_ms = start_at + 20_000;
    fx.m.publish(mission, plan)?;
    fx.m.start(mission, 1, start_at)?;
    let verifier = fx.m.orchestrator();
    for (obligation, _, _) in &obligations {
        fx.m.verdict(
            mission,
            *obligation,
            0,
            MissionVerdictInput::ConfirmedUnfulfilled,
            verifier,
            start_at + 11_000,
        )?;
    }
    let fact_revision =
        fx.m.view(mission_id(mission))?
            .plan
            .ok_or("plan")?
            .fact_revision;
    let leadership = fx.leadership()?.revision();
    fx.m.evaluate_with(mission, fact_revision, leadership, None, start_at + 20_000)?;
    Ok(())
}

fn governance(fx: &Fixture) -> Result<OrganizationOrchestratorGovernance, OrganizationError> {
    fx.m.catalog.organization_orchestrator_governance(fx.org())
}

fn ask_at(
    fx: &mut Fixture,
    expected_seat_revision: u64,
    now: i64,
) -> Result<OrchestratorRecallReceipt, OrganizationError> {
    fx.m.next_request += 1;
    let request = OpenOrchestratorRecallRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        expected_seat_revision,
        grounds: Some("  Missed the last two plans.  ".to_owned()),
    };
    fx.m.catalog.open_orchestrator_recall(&request, clock(now))
}

/// The owner asks for a vote on the current seat.
fn ask(fx: &mut Fixture, now: i64) -> Result<OrchestratorRecallReceipt, Box<dyn Error>> {
    let revision = governance(fx)?.orchestrator.seat_revision;
    Ok(ask_at(fx, revision, now)?)
}

fn advance(fx: &mut Fixture, now: i64) -> Result<OrchestratorStep, OrganizationError> {
    let org = fx.org();
    fx.m.catalog.orchestrator_step(org, clock(now))
}

fn pending(fx: &mut Fixture, now: i64) -> Result<Vec<PendingTurn>, OrganizationError> {
    let org = fx.org();
    fx.m.catalog
        .plan_orchestrator_turns(org, clock(now))
        .map(|plan| plan.pending)
}

fn claimed(fx: &mut Fixture, turn_id: Uuid, now: i64) -> Result<DispatchedTurn, Box<dyn Error>> {
    match fx
        .m
        .catalog
        .claim_governance_turn(turn_id, &dispatch(turn_id), clock(now))?
    {
        ClaimOutcome::Claimed(turn) => Ok(*turn),
        other => Err(format!("expected a claimed turn, got {other:?}").into()),
    }
}

/// Every elector gives an opinion, then votes `choice`, all at `now`.
fn vote(fx: &mut Fixture, choice: BallotChoice, now: i64) -> TestResult {
    for kind in [
        TurnSubjectKind::OrchestratorOpinion,
        TurnSubjectKind::OrchestratorBallot,
    ] {
        let turns = pending(fx, now)?;
        assert!(
            turns.iter().any(|turn| turn.subject_kind == kind),
            "{kind:?}"
        );
        for turn in turns.into_iter().filter(|turn| turn.subject_kind == kind) {
            let handle = claimed(fx, turn.turn_id, now)?;
            let recorded = if kind == TurnSubjectKind::OrchestratorOpinion {
                let reply = opinion_text(handle.token());
                fx.m.catalog
                    .record_recall_opinion_result(handle, &reply, clock(now))?
            } else {
                let reply = ballot_text(handle.token(), choice);
                fx.m.catalog
                    .record_recall_ballot_result(handle, &reply, clock(now))?
            };
            assert_eq!(recorded, TurnRecorded::Recorded);
        }
    }
    Ok(())
}

fn seed_of(
    fx: &Fixture,
    participation_id: WorkspaceParticipationId,
) -> Result<u128, Box<dyn Error>> {
    (1..100)
        .find(|seed| fx.pid(*seed).is_ok_and(|pid| pid == participation_id))
        .ok_or_else(|| "member seed".into())
}

/// A standing statement of a leader of Team `team`, citing the leader's
/// qualification Mission and its first obligation.
fn stand_text(token: &str, team: u128) -> String {
    let body = json!({
        "token": token,
        "stand": true,
        "sections": {
            "goal": "Keep every Team's plan on its acceptance criteria.",
            "plan": "Verify submissions the day they arrive.",
            "risks": "Review load; pair every review.",
            "handover": "The open obligation list from the records.",
        },
        "citations": [
            mission_id(100 + team).to_string(),
            obligation_id((100 + team) * 100 + 1).to_string(),
        ],
    });
    format!("My statement follows.\n```json\n{body}\n```\n")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Act {
    Stands,
    Declines,
}

/// One round at `now`: every statement turn acted as listed (a leader of
/// Team `k` has seed `k * 10 + 1`); the statements end at `now + 1`; every
/// verifier turn accepts or judges RISKS unmet; decided at `now + 2`.
/// Returns the deciding step.
fn round(
    fx: &mut Fixture,
    acts: &[(u128, Act)],
    accept: bool,
    now: i64,
) -> Result<OrchestratorStep, Box<dyn Error>> {
    for turn in pending(fx, now)? {
        assert_eq!(turn.subject_kind, TurnSubjectKind::OrchestratorStatement);
        let seed = seed_of(fx, turn.actor.participation_id)?;
        let (_, act) = acts
            .iter()
            .find(|(listed, _)| *listed == seed)
            .ok_or("unlisted leader")?;
        let handle = claimed(fx, turn.turn_id, now)?;
        let reply = match act {
            Act::Stands => stand_text(handle.token(), seed / 10),
            Act::Declines => decline_text(handle.token()),
        };
        fx.m.catalog
            .record_successor_statement_result(handle, &reply, clock(now))?;
    }
    let ended = advance(fx, now + 1)?;
    if ended.decided.is_some() {
        return Ok(ended);
    }
    for turn in pending(fx, now + 1)? {
        assert_eq!(turn.subject_kind, TurnSubjectKind::OrchestratorVerdict);
        let handle = claimed(fx, turn.turn_id, now + 1)?;
        let unmet = (!accept).then_some(SuccessorCriterion::Risks);
        let reply = verdict_text(handle.token(), unmet, None);
        fx.m.catalog
            .record_successor_verdict_result(handle, &reply, clock(now + 1))?;
    }
    Ok(advance(fx, now + 2)?)
}

fn resolve(
    fx: &mut Fixture,
    decision_id: Uuid,
    resolution: OrchestratorResolution,
    participation_id: Option<WorkspaceParticipationId>,
    now: i64,
) -> Result<OrchestratorDecisionReceipt, OrganizationError> {
    fx.m.next_request += 1;
    let request = ResolveOrchestratorDecisionRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        decision_id,
        resolution,
        participation_id,
    };
    fx.m.catalog
        .resolve_orchestrator_decision(&request, clock(now))
}

fn opened(step: &OrchestratorStep, kind: OrchestratorSubjectKind) -> Result<Uuid, Box<dyn Error>> {
    match step.opened {
        Some(opened) if opened.kind == kind => Ok(opened.id),
        other => Err(format!("expected an opened {kind:?}, got {other:?}").into()),
    }
}

fn selection(fx: &Fixture, id: Uuid) -> Result<OrchestratorSelectionView, OrganizationError> {
    fx.m.catalog
        .organization_orchestrator_selection(fx.org(), id)
}

fn member(
    fx: &Fixture,
    view: &OrchestratorSelectionView,
    seed: u128,
) -> Result<OrchestratorSelectionMember, Box<dyn Error>> {
    let pid = fx.pid(seed)?;
    view.members
        .iter()
        .find(|member| member.leader.participation_id == pid)
        .cloned()
        .ok_or_else(|| "round member".into())
}

/// The owner's vote on the seat, every elector voting yes, closed REPLACE
/// at `now + 1`; returns the first round.
fn replaced(fx: &mut Fixture, now: i64) -> Result<Uuid, Box<dyn Error>> {
    assert_eq!(ask(fx, now)?.opened.kind, OrchestratorSubjectKind::Motion);
    vote(fx, BallotChoice::Yes, now)?;
    let closed = advance(fx, now + 1)?;
    assert!(matches!(
        closed.decided,
        Some(OrchestratorDecided::Motion {
            outcome: OrchestratorMotionOutcome::Replace,
            ..
        })
    ));
    opened(&closed, OrchestratorSubjectKind::Selection)
}

/// The OPEN vote: the Orchestrator is its subject, never an elector; the
/// ACTIVE leaders 21 and 31 elect with the frozen thresholds of two.
fn assert_leaders_vote(fx: &Fixture, first: Uuid) -> TestResult {
    let orchestrator = fx.m.orchestrator();
    let motion = governance(fx)?.motion.ok_or("open vote")?;
    assert_eq!(motion.motion_id, first);
    assert_eq!(motion.subject.participation_id, orchestrator);
    let mut electors: Vec<_> = motion
        .electorate
        .iter()
        .map(|elector| elector.elector.participation_id)
        .collect();
    electors.sort();
    let mut leaders = vec![fx.pid(21)?, fx.pid(31)?];
    leaders.sort();
    assert_eq!(electors, leaders);
    assert_eq!(
        (
            motion.electorate_count,
            motion.required_quorum,
            motion.minimum_yes
        ),
        (2, 2, 2)
    );
    let opened_signal = motion.proceedings.signal.ok_or("signal")?;
    assert_eq!(opened_signal.state, OrchestratorSignalState::Opened);
    Ok(())
}

/// The owner's vote at `now`, every elector voting no, retains the seat
/// without a retention.
fn owner_vote_retains_nothing(fx: &mut Fixture, now: i64) -> TestResult {
    assert_eq!(ask(fx, now)?.opened.kind, OrchestratorSubjectKind::Motion);
    vote(fx, BallotChoice::No, now)?;
    assert!(matches!(
        advance(fx, now + 1)?.decided,
        Some(OrchestratorDecided::Motion {
            outcome: OrchestratorMotionOutcome::Retained,
            ..
        })
    ));
    assert_eq!(governance(fx)?.orchestrator.retention, None);
    Ok(())
}

#[test]
fn a_direct_poor_result_opens_the_leaders_vote_and_a_retained_seat_goes_to_the_owner() -> TestResult
{
    let mut fx = Fixture::open(&[11, 12, 13])?;
    led_team(&mut fx, 2, &[21, 22, 23], None)?;
    led_team(&mut fx, 3, &[31, 32, 33], None)?;
    // The first scan writes the epoch; Team 1 has no leader, so the
    // Orchestrator managed its Mission directly.
    assert_eq!(fx.m.catalog.scan_recall_signals(clock(NOW))?, 0);
    owner_vote_retains_nothing(&mut fx, NOW + 100)?;
    poor_direct_result(&mut fx, 51, NOW + 1_000)?;
    assert_eq!(fx.m.catalog.scan_recall_signals(clock(NOW + 30_000))?, 1);
    let signal = governance(&fx)?
        .pending_signals
        .first()
        .cloned()
        .ok_or("signal")?;
    assert_eq!(signal.kind, OrchestratorSignalKind::PoorDirectResult);
    assert_eq!(signal.detected_at_ms, NOW + 21_000);
    let OrchestratorSignalFacts::PoorDirectResult(facts) = &signal.facts else {
        return Err("facts".into());
    };
    assert_eq!(
        (facts.mission_id, facts.accepted_stars, facts.total_stars),
        (mission_id(51), 0, 2)
    );

    // The signal still goes to the leaders' vote; the Orchestrator is the
    // subject, never an elector.
    let first = opened(
        &advance(&mut fx, NOW + 30_000)?,
        OrchestratorSubjectKind::Motion,
    )?;
    assert_leaders_vote(&fx, first)?;

    // Nobody's turn ever started: VOIDED, the signal waits again.
    let deadline = NOW + 30_000 + BALLOTS_WINDOW;
    assert!(advance(&mut fx, deadline - 1)?.decided.is_none());
    let voided = advance(&mut fx, deadline)?;
    assert_eq!(
        voided.decided,
        Some(OrchestratorDecided::Motion {
            motion_id: first,
            outcome: OrchestratorMotionOutcome::Voided
        })
    );
    let voided =
        fx.m.catalog
            .organization_orchestrator_motion(fx.org(), first)?;
    assert_eq!(voided.void_reason, Some(OrchestratorVoidReason::NotRun));
    assert_eq!(voided.tally, None);
    let waiting = governance(&fx)?
        .pending_signals
        .first()
        .cloned()
        .ok_or("signal")?;
    let retry = deadline + NOT_RUN_RETRY;
    assert_eq!(
        (waiting.signal_id, waiting.retry_after_ms),
        (signal.signal_id, Some(retry))
    );
    assert!(advance(&mut fx, retry - 1)?.opened.is_none());

    // The second vote runs and retains the seat.
    let second = opened(&advance(&mut fx, retry)?, OrchestratorSubjectKind::Motion)?;
    assert_ne!(second, first);
    vote(&mut fx, BallotChoice::No, retry)?;
    assert_eq!(
        advance(&mut fx, retry + 1)?.decided,
        Some(OrchestratorDecided::Motion {
            motion_id: second,
            outcome: OrchestratorMotionOutcome::Retained
        })
    );
    let retained = governance(&fx)?;
    let retention = retained.orchestrator.retention.ok_or("retention")?;
    assert_eq!(
        (retention.source, retention.id),
        (RetentionSource::SignalVote, second)
    );
    assert!(retained.pending_signals.is_empty());

    // A later signal on the retained seat goes to the owner.
    poor_direct_result(&mut fx, 52, retry + 10_000)?;
    assert_eq!(fx.m.catalog.scan_recall_signals(clock(retry + 40_000))?, 1);
    let review = opened(
        &advance(&mut fx, retry + 40_000)?,
        OrchestratorSubjectKind::OwnerDecision,
    )?;
    let decision = governance(&fx)?.owner_decision.ok_or("review")?;
    assert_eq!(decision.decision_id, review);
    assert_eq!(
        (decision.kind, decision.cause),
        (
            OrchestratorDecisionKind::Review,
            OrchestratorDecisionCause::RetainedBefore
        )
    );
    let facts = decision.review.ok_or("review facts")?;
    assert_eq!(
        facts.prior_motion.map(|motion| motion.motion_id),
        Some(second)
    );
    assert_eq!(
        facts.signal.map(|signal| signal.state),
        Some(OrchestratorSignalState::Escalated)
    );
    Ok(())
}

#[test]
fn fewer_than_two_counted_leaders_go_to_the_owner_and_no_leader_refuses() -> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    assert_eq!(
        rejection(&ask_at(&mut fx, 1, 5_000)),
        Some(Rejection::NoTeamLeader)
    );
    led_team(&mut fx, 2, &[21, 22, 23], None)?;
    assert_eq!(
        rejection(&ask_at(&mut fx, 2, NOW)),
        Some(Rejection::StaleSeatRevision)
    );
    fx.m.next_request += 1;
    let request = OpenOrchestratorRecallRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        expected_seat_revision: 1,
        grounds: Some(" Missed the plan. ".to_owned()),
    };
    let receipt =
        fx.m.catalog
            .open_orchestrator_recall(&request, clock(NOW))?;
    assert_eq!(receipt.opened.kind, OrchestratorSubjectKind::OwnerDecision);
    let decision = receipt.governance.owner_decision.clone().ok_or("review")?;
    assert_eq!(
        (decision.kind, decision.cause),
        (
            OrchestratorDecisionKind::Review,
            OrchestratorDecisionCause::TooFewLeaders
        )
    );
    assert_eq!(
        decision.review.and_then(|review| review.owner_grounds),
        Some("Missed the plan.".to_owned())
    );
    let replay =
        fx.m.catalog
            .open_orchestrator_recall(&request, clock(NOW + 5))?;
    assert!(replay.replayed);
    assert_eq!(replay.opened, receipt.opened);
    assert_eq!(
        rejection(&ask_at(&mut fx, 1, NOW + 1)),
        Some(Rejection::OrchestratorGovernanceOpen)
    );

    // A KEEP for too few leaders does not count as a retention.
    let kept = resolve(
        &mut fx,
        receipt.opened.id,
        OrchestratorResolution::Keep,
        None,
        NOW + 2,
    )?;
    assert_eq!(kept.decision.counts_as_retention, Some(false));
    let after = governance(&fx)?;
    assert_eq!(after.orchestrator.retention, None);
    assert_eq!(after.history.decisions.len(), 1);
    Ok(())
}

/// After the swap the new Orchestrator can never join a Team again, the
/// seat moves only with a replacement that names the winner, and the
/// archive changes the registry's state alone.
fn assert_seat_guards(fx: &Fixture, team2: Uuid) -> TestResult {
    // The new Orchestrator can never join a Team again.
    let refused = fx.refused(
        "UPDATE ops_team_members SET state='JOINED',left_at_ms=NULL,revision=revision+1 WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3",
        params![
            fx.org().into_uuid().as_bytes(),
            team2.as_bytes(),
            fx.pid(21)?.into_uuid().as_bytes()
        ],
    )?;
    assert!(
        refused.contains("organization orchestrator team member"),
        "{refused}"
    );
    // The seat moves only with a replacement that names the winner; the
    // archive changes the state alone.
    let refused = fx.refused(
        "UPDATE ops_org_registry SET orchestrator_participation_id=?2,revision=revision+1 WHERE organization_id=?1",
        params![
            fx.org().into_uuid().as_bytes(),
            fx.pid(31)?.into_uuid().as_bytes()
        ],
    )?;
    assert!(
        refused.contains("organization orchestrator seat"),
        "{refused}"
    );
    fx.m.catalog.connection.execute(
        "UPDATE ops_org_registry SET state='ARCHIVED',updated_at_ms=?2 WHERE organization_id=?1",
        params![fx.org().into_uuid().as_bytes(), NOW + 100],
    )?;
    Ok(())
}

#[test]
fn a_leader_who_declines_verifies_and_the_selected_leader_takes_the_seat_atomically() -> TestResult
{
    let mut fx = Fixture::open(&[11, 12, 13])?;
    let old = fx.m.orchestrator();
    led_team(&mut fx, 1, &[11, 12, 13], Some(0))?;
    let team2 = led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    let first = replaced(&mut fx, NOW)?;
    let pending_seat = governance(&fx)?;
    assert_eq!(
        pending_seat.orchestrator.standing,
        OrchestratorStanding::ReplacementPending
    );
    assert_eq!(
        rejection(&ask_at(&mut fx, 1, NOW + 2)),
        Some(Rejection::ReplacementPending)
    );

    let decided = round(
        &mut fx,
        &[(11, Act::Declines), (21, Act::Stands), (31, Act::Stands)],
        true,
        NOW + 10,
    )?;
    let new_seat = decided.seated.ok_or("seated")?;
    assert_eq!(
        (new_seat.seat_revision, new_seat.actor.participation_id),
        (2, fx.pid(21)?)
    );
    let view = selection(&fx, first)?;
    assert_eq!(view.outcome, Some(SelectionOutcome::Selected));
    assert_eq!(view.counts_as_failed_round, Some(false));
    assert_eq!(
        view.verifier.map(|verifier| verifier.participation_id),
        Some(fx.pid(11)?)
    );
    let verifier = member(&fx, &view, 11)?;
    assert_eq!(
        (
            verifier.candidacy,
            verifier.verifier_pool,
            verifier.may_verify,
            verifier.rank
        ),
        (
            Some(Candidacy::Declined),
            Some(VerifierPool::Declined),
            Some(true),
            None
        )
    );
    let (best, next) = (member(&fx, &view, 21)?, member(&fx, &view, 31)?);
    assert_eq!(
        (best.result, best.rank, best.selected),
        (Some(MemberResult::Accepted), Some(1), true)
    );
    assert_eq!(
        (next.result, next.rank, next.selected),
        (Some(MemberResult::Accepted), Some(2), false)
    );

    // One swap: the seat, the ended seat, the successor's Team.
    let after = governance(&fx)?;
    assert_eq!(after.orchestrator.actor.participation_id, fx.pid(21)?);
    assert_eq!(
        (
            after.orchestrator.seat_revision,
            after.orchestrator.standing
        ),
        (2, OrchestratorStanding::Seated)
    );
    let ended = after.history.seats.first().ok_or("ended seat")?;
    assert_eq!(
        (
            ended.seat_revision,
            ended.actor.participation_id,
            ended.basis
        ),
        (1, old, SeatBasis::Created)
    );
    assert_eq!(after.replacement, None);
    let team2_leadership =
        fx.m.catalog
            .organization_team_missions(fx.org(), team2)?
            .leadership;
    assert_eq!(
        team2_leadership.state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    let joined = |participation: WorkspaceParticipationId| -> Result<String, Box<dyn Error>> {
        Ok(fx.m.catalog.connection.query_row(
            "SELECT state FROM ops_team_members WHERE workspace_id=?1 AND team_id=?2 AND participation_id=?3",
            params![
                fx.org().into_uuid().as_bytes(),
                team2.as_bytes(),
                participation.into_uuid().as_bytes()
            ],
            |row| row.get(0),
        )?)
    };
    assert_eq!(joined(old)?, "JOINED");
    assert_eq!(joined(fx.pid(21)?)?, "LEFT");

    assert_seat_guards(&fx, team2)?;
    Ok(())
}

#[test]
fn with_every_leader_standing_the_owner_appoints_or_keeps_the_current_orchestrator() -> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    let team3 = led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    let first = replaced(&mut fx, NOW)?;
    let referred = round(
        &mut fx,
        &[(21, Act::Stands), (31, Act::Stands)],
        true,
        NOW + 10,
    )?;
    let decision_id = opened(&referred, OrchestratorSubjectKind::OwnerDecision)?;
    let view = selection(&fx, first)?;
    assert_eq!(
        (
            view.not_selected_reason,
            view.counts_as_failed_round,
            view.verifier
        ),
        (
            Some(OrchestratorNotSelectedReason::ReferredToOwner),
            Some(false),
            None
        )
    );
    let decision = governance(&fx)?.owner_decision.ok_or("appointment")?;
    let (pid_12, pid_31) = (fx.pid(12)?, fx.pid(31)?);
    assert_eq!(decision.kind, OrchestratorDecisionKind::Appointment);
    let listed: Vec<_> = decision
        .appointment
        .ok_or("appointment facts")?
        .candidates
        .iter()
        .map(|candidate| {
            (
                candidate.member.leader.participation_id,
                candidate.member.rank,
            )
        })
        .collect();
    assert_eq!(listed, vec![(fx.pid(21)?, Some(1)), (fx.pid(31)?, Some(2))]);

    assert_eq!(
        rejection(&resolve(
            &mut fx,
            decision_id,
            OrchestratorResolution::Appoint,
            Some(pid_12),
            NOW + 20
        )),
        Some(Rejection::NotAListedCandidate)
    );
    assert_eq!(
        rejection(&resolve(
            &mut fx,
            decision_id,
            OrchestratorResolution::Appoint,
            None,
            NOW + 20
        )),
        Some(Rejection::OwnerDecisionNotResolvable)
    );
    // Leader 31 left its Team: no longer a valid option.
    on_team(&mut fx, team3, |fx| fx.remove(31, NOW + 21))?;
    assert_eq!(
        rejection(&resolve(
            &mut fx,
            decision_id,
            OrchestratorResolution::Appoint,
            Some(pid_31),
            NOW + 22
        )),
        Some(Rejection::StaleOption)
    );

    let kept = resolve(
        &mut fx,
        decision_id,
        OrchestratorResolution::KeepCurrent,
        None,
        NOW + 23,
    )?;
    assert_eq!(kept.decision.counts_as_retention, Some(true));
    let after = governance(&fx)?;
    assert_eq!(
        (
            after.orchestrator.seat_revision,
            after.orchestrator.standing
        ),
        (1, OrchestratorStanding::Seated)
    );
    let replacement = after.replacement.ok_or("replacement")?;
    assert_eq!(replacement.state, ReplacementState::Kept);
    assert_eq!(
        replacement.closed_by,
        Some((ReplacementClosedByKind::OwnerDecision, decision_id))
    );
    let retention = after.orchestrator.retention.ok_or("retention")?;
    assert_eq!(
        (retention.source, retention.id),
        (RetentionSource::OwnerKeepCurrent, decision_id)
    );
    Ok(())
}

#[test]
fn three_failed_rounds_stall_to_the_owner_and_retry_starts_the_count_again() -> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    led_team(&mut fx, 3, &[31, 32, 33], Some(0))?;
    let mut round_id = replaced(&mut fx, NOW)?;
    let mut at = NOW + 10;
    let mut stalled = None;
    for number in 1..=3 {
        let acts: &[(u128, Act)] = if number == 1 {
            &[(21, Act::Stands), (31, Act::Declines)]
        } else {
            &[(21, Act::Stands)]
        };
        let decided = round(&mut fx, acts, false, at)?;
        let view = selection(&fx, round_id)?;
        assert_eq!(
            (
                view.round,
                view.not_selected_reason,
                view.counts_as_failed_round
            ),
            (
                number,
                Some(OrchestratorNotSelectedReason::NoAcceptedCandidate),
                Some(true)
            )
        );
        if number > 1 {
            // The verifier's role is fixed for the whole replacement.
            let verifier = member(&fx, &view, 31)?;
            assert_eq!(
                (
                    verifier.fixed_role,
                    verifier.candidacy,
                    verifier.verifier_pool
                ),
                (
                    Some(FixedRole::VerifiedEarlier),
                    None,
                    Some(VerifierPool::EarlierRound)
                )
            );
        }
        if number == 3 {
            stalled = Some(opened(&decided, OrchestratorSubjectKind::OwnerDecision)?);
            break;
        }
        assert!(decided.opened.is_none());
        let reopen = at + 2 + REOPEN;
        assert!(advance(&mut fx, reopen - 1)?.opened.is_none());
        round_id = opened(
            &advance(&mut fx, reopen)?,
            OrchestratorSubjectKind::Selection,
        )?;
        at = reopen + 10;
    }
    let stalled = stalled.ok_or("stall")?;
    let now = governance(&fx)?;
    let decision = now.owner_decision.ok_or("stall decision")?;
    assert_eq!(
        (decision.kind, decision.cause, decision.stalled),
        (
            OrchestratorDecisionKind::SelectionStalled,
            OrchestratorDecisionCause::FailedRounds,
            Some(OrchestratorStalledFacts {
                failed_rounds: 3,
                last_selection_id: Some(round_id)
            })
        )
    );
    assert_eq!(
        now.replacement.map(|replacement| replacement.failed_rounds),
        Some(3)
    );

    // RETRY opens the next round at once and starts the count again.
    resolve(
        &mut fx,
        stalled,
        OrchestratorResolution::Retry,
        None,
        at + 10,
    )?;
    let fourth = opened(
        &advance(&mut fx, at + 11)?,
        OrchestratorSubjectKind::Selection,
    )?;
    assert_eq!(selection(&fx, fourth)?.round, 4);
    let failed = |fx: &Fixture| -> Result<Option<u64>, OrganizationError> {
        Ok(governance(fx)?
            .replacement
            .map(|replacement| replacement.failed_rounds))
    };
    assert_eq!(failed(&fx)?, Some(0));
    round(&mut fx, &[(21, Act::Stands)], false, at + 20)?;
    assert_eq!(failed(&fx)?, Some(1));
    Ok(())
}

#[test]
fn a_team_selection_keeps_its_frozen_verifier_across_the_orchestrator_swap() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let team1 = fx.team_id();
    let old = fx.m.orchestrator();
    led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    fx.seat(1, 1)?;
    work(&mut fx, 101, &[(2, &qualified(0))])?;
    let closed = team_recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    let team_selection = team_selection_opened(&mut fx, closed)?;
    let org = fx.org();
    for turn in
        fx.m.catalog
            .plan_successor_turns(org, team1, clock(closed))?
            .pending
    {
        let handle = claimed(&mut fx, turn.turn_id, closed)?;
        let reply = if turn.actor.participation_id == fx.pid(2)? {
            stand_text(handle.token(), 1)
        } else {
            decline_text(handle.token())
        };
        fx.m.catalog
            .record_successor_statement_result(handle, &reply, clock(closed))?;
    }
    let t =
        fx.m.catalog
            .organization_successor_selection(org, team1, team_selection)?
            .statements_deadline_ms;
    // The plan at the deadline ends the statements.
    fx.m.catalog.plan_successor_turns(org, team1, clock(t))?;
    let frozen =
        fx.m.catalog
            .organization_successor_selection(org, team1, team_selection)?;
    assert_eq!(
        (frozen.phase, frozen.verifier.participation_id),
        (SelectionPhase::Verification, old)
    );

    // The owner appoints leader 21 in the Orchestrator's place.
    let first = replaced(&mut fx, t + 2)?;
    let referred = round(
        &mut fx,
        &[(21, Act::Stands), (31, Act::Stands)],
        true,
        t + 10,
    )?;
    let decision = opened(&referred, OrchestratorSubjectKind::OwnerDecision)?;
    let pid_21 = fx.pid(21)?;
    let appointed = resolve(
        &mut fx,
        decision,
        OrchestratorResolution::Appoint,
        Some(pid_21),
        t + 20,
    )?;
    assert_eq!(appointed.decision.state, OwnerDecisionState::Resolved);
    assert_eq!(selection(&fx, first)?.state, SelectionState::Closed);
    let after = governance(&fx)?;
    assert_eq!(after.orchestrator.actor.participation_id, fx.pid(21)?);
    assert_eq!(
        after.history.seats.first().map(|seat| seat.basis),
        Some(SeatBasis::Created)
    );

    // The former Orchestrator still judges the Team's statement.
    let turns =
        fx.m.catalog
            .plan_successor_turns(org, team1, clock(t + 30))?
            .pending;
    let verdict = turns.first().ok_or("verdict turn")?;
    assert_eq!(
        (verdict.subject_kind, verdict.actor.participation_id),
        (TurnSubjectKind::SuccessorVerdict, old)
    );
    let handle = claimed(&mut fx, verdict.turn_id, t + 30)?;
    let reply = verdict_text(handle.token(), None, None);
    assert_eq!(
        fx.m.catalog
            .record_successor_verdict_result(handle, &reply, clock(t + 30))?,
        TurnRecorded::Recorded
    );
    let decided =
        fx.m.catalog
            .decide_due_successor_selection(org, team1, clock(t + 31))?
            .ok_or("team selection decided")?;
    assert_eq!(decided.outcome, SelectionOutcome::Selected);
    Ok(())
}

/// The archive at `now` is refused with `open_governance` open subjects
/// and nothing else, the count the Workspace read reports too.
fn archive_refused(fx: &mut Fixture, open_governance: u64, now: i64) -> TestResult {
    let busy = OrganizationActivity {
        open_governance,
        ..OrganizationActivity::default()
    };
    let workspace = fx.m.organization.workspace_id().ok_or("workspace")?;
    assert_eq!(
        fx.m.catalog.workspace_organization(workspace)?.activity,
        Some(busy)
    );
    fx.m.next_request += 1;
    let refused =
        fx.m.catalog
            .archive_organization(&ArchiveOrganizationCommand {
                request_id: Uuid::from_u128(fx.m.next_request),
                organization_id: fx.org(),
                observed_at: at(now)?,
            });
    assert!(
        matches!(&refused, Err(OrganizationError::OrganizationBusy(activity)) if *activity == busy),
        "{refused:?}"
    );
    Ok(())
}

/// Every open governance subject refuses the archive (p1 §2, §6): the
/// Team's successor selection and owner decision, the Orchestrator's vote,
/// round, owner decision and PENDING replacement.
#[test]
fn every_open_team_or_orchestrator_subject_refuses_the_archive() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    fx.seat(1, 1)?;
    work(&mut fx, 101, &[(2, &qualified(0))])?;
    let closed = team_recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    team_selection_opened(&mut fx, closed)?;
    archive_refused(&mut fx, 1, closed)?;

    let now = closed + 10;
    assert_eq!(
        ask(&mut fx, now)?.opened.kind,
        OrchestratorSubjectKind::Motion
    );
    archive_refused(&mut fx, 2, now)?;
    // REPLACE closes the vote and opens the round and the replacement.
    vote(&mut fx, BallotChoice::Yes, now)?;
    let first = opened(
        &advance(&mut fx, now + 1)?,
        OrchestratorSubjectKind::Selection,
    )?;
    archive_refused(&mut fx, 3, now + 1)?;
    // The round goes to the owner; the replacement stays PENDING.
    let referred = round(
        &mut fx,
        &[(21, Act::Stands), (31, Act::Stands)],
        true,
        now + 10,
    )?;
    opened(&referred, OrchestratorSubjectKind::OwnerDecision)?;
    assert_eq!(selection(&fx, first)?.state, SelectionState::Closed);
    archive_refused(&mut fx, 3, now + 12)?;

    fx.m.catalog.connection.execute(
        "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opened_at_ms) SELECT ?1,organization_id,team_id,'VERIFIER_UNAVAILABLE',1,'OPEN',leadership_revision_at_open,?2 FROM ops_org_successor_selections WHERE state='OPEN'",
        params![Uuid::from_u128(0xDEC2).as_bytes(), now + 13],
    )?;
    archive_refused(&mut fx, 4, now + 13)?;
    Ok(())
}
