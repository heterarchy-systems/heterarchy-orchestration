//! Store tests of the agent-performed recall: signals from real DECIDED
//! Missions, an injected clock, and raw replies carrying the token the
//! claim handed out.

use std::error::Error;

use heterarchy_orchestration_policy::organization_governance::recall::{
    BALLOTS_WINDOW_MS, NOT_RUN_RETRY_BASE_MS,
};
use uuid::Uuid;

use super::super::super::mission::MissionVerdictInput;
use super::super::super::mission::tests::mission_id;
use super::super::super::tests::{TestResult, at, create_org, team_cmd};
use super::super::super::types::{
    OrganizationTeamLeadershipBasis, OrganizationTeamLeadershipState,
};
use super::super::super::{
    ArchiveOrganizationCommand, OrganizationId, OrganizationRecord, OrganizationTeamView,
};
use super::super::DisqualifiedReason;
use super::super::succession::tests::{
    Act, RECALL_AT, member, open_due, opened, qualified, recall as owner_recall, round, selection,
    work,
};
use super::super::tests::{Fixture, HOUR, TENURED, ballot_text, clock, motion_id};
use super::super::types::{BallotChoice, MotionOutcome, MotionVoidReason, OrganizationMotionView};
use super::super::{
    OwnerDecisionKind, OwnerResolution, ResolveOwnerDecisionRequest, SuccessorStanding,
    SuccessorStep, TurnSubjectKind,
};
use super::*;
use crate::WorkspaceParticipationId;
use crate::pg_db::params;

const BALLOTS_WINDOW: i64 = 900_000;
const _: () = assert!(BALLOTS_WINDOW_MS == 900_000);

/// Mission `mission` started at `start_at` under the current leader and
/// decided at `start_at + 20_000`: one 1-star obligation per listed member
/// seed, all unfulfilled. Returns the decision time.
fn poor_mission(fx: &mut Fixture, mission: u128, members: &[u128], start_at: i64) -> TestResult {
    let obligations: Vec<_> = members
        .iter()
        .enumerate()
        .map(|(index, seed)| (mission * 100 + 1 + index as u128, *seed, 1))
        .collect();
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

fn scan(fx: &mut Fixture, now: i64) -> Result<u64, OrganizationError> {
    fx.m.catalog.scan_recall_signals(clock(now))
}

fn signal_step(fx: &mut Fixture, now: i64) -> Result<RecallSignalStep, OrganizationError> {
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog.recall_signal_step(org, team, clock(now))
}

fn signal(fx: &Fixture, mission: u128) -> Result<RecallSignalView, Box<dyn Error>> {
    let raw: Vec<u8> = fx.m.catalog.connection.query_row(
        "SELECT signal_id FROM ops_org_recall_signals WHERE grounds_key=?1",
        params![mission_id(mission).as_bytes()],
        |row| row.get(0),
    )?;
    Ok(projection::signal(&fx.m.catalog.connection, Uuid::from_slice(&raw)?)?.ok_or("signal")?)
}

fn opened_motion(step: RecallSignalStep) -> Result<Uuid, Box<dyn Error>> {
    match step {
        RecallSignalStep::Opened { motion_id } => Ok(motion_id),
        other => Err(format!("expected an opened recall, got {other:?}").into()),
    }
}

fn view(fx: &Fixture, motion: Uuid) -> Result<OrganizationMotionView, OrganizationError> {
    fx.m.catalog
        .organization_motion(fx.org(), fx.team_id(), motion)
}

fn resolve(
    fx: &mut Fixture,
    decision_id: Uuid,
    resolution: OwnerResolution,
    now: i64,
) -> Result<(), OrganizationError> {
    fx.m.next_request += 1;
    let request = ResolveOwnerDecisionRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        team_id: fx.team_id(),
        decision_id,
        resolution,
    };
    fx.m.catalog.resolve_owner_decision(&request, clock(now))?;
    Ok(())
}

#[test]
fn signals_are_epoch_bounded_recorded_once_and_wait_for_voter_tenure() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    // Decided before the first scan wrote the epoch: never grounds.
    poor_mission(&mut fx, 2, &[2, 3], 40_000)?;
    assert_eq!(scan(&mut fx, 70_000)?, 0);
    poor_mission(&mut fx, 3, &[2, 3], 80_000)?;
    assert_eq!(scan(&mut fx, 110_000)?, 1);
    assert_eq!(scan(&mut fx, 120_000)?, 0);
    let recorded = signal(&fx, 3)?;
    assert_eq!(
        (recorded.state, recorded.detected_at_ms),
        (RecallSignalState::Pending, 100_000)
    );

    // Nobody has voter tenure yet: the signal waits for the second voter.
    assert_eq!(
        signal_step(&mut fx, 120_000)?,
        RecallSignalStep::Waiting {
            retry_after_ms: TENURED
        }
    );
    assert_eq!(signal_step(&mut fx, TENURED - 1)?, RecallSignalStep::Idle);
    let motion = opened_motion(signal_step(&mut fx, TENURED)?)?;
    let opened = view(&fx, motion)?;
    let proceedings = opened.proceedings.ok_or("proceedings")?;
    assert_eq!(proceedings.origin, RecallOrigin::Signal);
    assert_eq!(
        proceedings.signal.map(|signal| signal.signal_id),
        Some(recorded.signal_id)
    );
    assert_eq!(
        (
            proceedings.opinions_deadline_ms,
            proceedings.ballots_deadline_ms
        ),
        (TENURED + 480_000, TENURED + BALLOTS_WINDOW)
    );
    assert_eq!(signal(&fx, 3)?.state, RecallSignalState::Opened);
    // The open recall is the Team's one governance subject.
    assert_eq!(signal_step(&mut fx, TENURED + 1)?, RecallSignalStep::Idle);
    assert_eq!(scan(&mut fx, TENURED + 1)?, 0);
    Ok(())
}

#[test]
fn a_recall_closes_early_and_records_invalid_only_for_started_electors() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.opinions(TENURED)?;
    // Member 4 answers malformed twice; member 5's turn never starts.
    for _ in 0..2 {
        let turn = fx
            .recall_plan(TENURED)?
            .pending
            .into_iter()
            .find(|turn| {
                turn.subject_kind == TurnSubjectKind::RecallBallot
                    && fx
                        .pid(4)
                        .is_ok_and(|pid| pid == turn.actor.participation_id)
            })
            .ok_or("member 4 ballot turn")?;
        let handle = fx.claim_turn(turn.turn_id, TENURED)?;
        let reply = format!("BALLOT #{}: no", handle.token());
        fx.m.catalog
            .record_recall_ballot_result(handle, &reply, clock(TENURED))?;
    }
    fx.votes(&[(2, BallotChoice::Yes), (3, BallotChoice::Yes)], TENURED)?;
    // Member 5 can still get its ballot: the recall waits.
    assert_eq!(fx.close(TENURED + 1)?, None);
    let deadline = TENURED + BALLOTS_WINDOW;
    let closed = fx.close(deadline)?.ok_or("closed")?;
    assert_eq!(closed.outcome, MotionOutcome::Retained);
    let motion = fx.motion(1)?;
    let invalid: Vec<_> = motion
        .ballot_acts
        .iter()
        .filter(|act| act.kind == RecallActKind::Invalid)
        .map(|act| (act.voter.participation_id, act.invalid_code))
        .collect();
    assert_eq!(
        invalid,
        [(fx.pid(4)?, Some(RecallInvalidCode::MalformedReply))]
    );
    assert_eq!(motion.invalid_count, 1);
    // Participation 3 of quorum 3; 2 YES of 3 needed.
    assert_eq!(
        motion
            .tally
            .map(|tally| (tally.yes_count, tally.absent_count)),
        Some((2, 2))
    );

    // Every elector answers: the recall closes long before its deadline.
    fx.open_recall(2, deadline)?;
    fx.votes(
        &[
            (2, BallotChoice::Yes),
            (3, BallotChoice::Yes),
            (4, BallotChoice::Yes),
            (5, BallotChoice::No),
        ],
        deadline,
    )?;
    let recalled = fx.close(deadline + 1)?.ok_or("recalled")?;
    assert_eq!(recalled.outcome, MotionOutcome::Recalled);
    let motion = fx.motion(2)?;
    assert_eq!(motion.closed_at_ms, Some(deadline + 1));
    assert_eq!(motion.opinions.len(), 4);
    assert_eq!(
        motion
            .ballot_acts
            .iter()
            .find(|act| act.kind == RecallActKind::No)
            .and_then(|act| act.reason.as_deref()),
        Some("The record is good enough.")
    );
    Ok(())
}

#[test]
fn a_recall_nobody_could_run_covers_nothing_and_its_signals_wait_ever_longer() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    scan(&mut fx, 35_000)?;
    poor_mission(&mut fx, 2, &[2, 3], 40_000)?;
    assert_eq!(scan(&mut fx, TENURED)?, 1);
    let first = opened_motion(signal_step(&mut fx, TENURED)?)?;
    // Detected while that recall is OPEN: it waits for the vote.
    poor_mission(&mut fx, 3, &[2, 3], TENURED - 10_000)?;
    scan(&mut fx, TENURED + 20_000)?;
    assert_eq!(
        signal_step(&mut fx, TENURED + 20_000)?,
        RecallSignalStep::Idle
    );
    let deadline = TENURED + BALLOTS_WINDOW;
    let voided = fx.close(deadline)?.ok_or("voided")?;
    assert_eq!(
        (voided.outcome, voided.void_reason),
        (MotionOutcome::Voided, Some(MotionVoidReason::NotRun))
    );
    let motion = view(&fx, first)?;
    assert_eq!(motion.void_reason, Some(MotionVoidReason::NotRun));
    assert!(motion.ballot_acts.is_empty());
    let waiting = signal(&fx, 2)?;
    let retry = deadline + i64::try_from(NOT_RUN_RETRY_BASE_MS)?;
    assert_eq!(
        (waiting.state, waiting.retry_after_ms, waiting.motion_id),
        (RecallSignalState::Pending, Some(retry), Some(first))
    );
    // The vote never ran, so it covers nothing: the signal it would have
    // covered stays PENDING and waits as long.
    assert_eq!(signal_step(&mut fx, retry - 1)?, RecallSignalStep::Idle);
    let uncovered = signal(&fx, 3)?;
    assert_eq!(
        (
            uncovered.state,
            uncovered.close_reason,
            uncovered.retry_after_ms
        ),
        (RecallSignalState::Pending, None, Some(retry))
    );
    let second = opened_motion(signal_step(&mut fx, retry)?)?;
    assert_ne!(second, first);

    // A second void doubles the wait.
    let deadline = retry + BALLOTS_WINDOW;
    fx.close(deadline)?.ok_or("voided again")?;
    let again = deadline + 2 * i64::try_from(NOT_RUN_RETRY_BASE_MS)?;
    let waiting = signal(&fx, 2)?;
    assert_eq!(
        (waiting.state, waiting.retry_after_ms, waiting.motion_id),
        (RecallSignalState::Pending, Some(again), Some(second))
    );
    assert_eq!(signal(&fx, 3)?.retry_after_ms, Some(again));
    assert_eq!(signal_step(&mut fx, again - 1)?, RecallSignalStep::Idle);
    assert_ne!(opened_motion(signal_step(&mut fx, again)?)?, second);
    Ok(())
}

#[test]
fn retention_covers_earlier_signals_and_the_owner_reviews_later_ones() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    scan(&mut fx, 35_000)?;
    poor_mission(&mut fx, 2, &[2, 3], 40_000)?;
    poor_mission(&mut fx, 3, &[2, 3], 80_000)?;
    assert_eq!(scan(&mut fx, TENURED)?, 2);
    let first = opened_motion(signal_step(&mut fx, TENURED)?)?;
    // Detected while that recall is OPEN: it waits for the vote.
    poor_mission(&mut fx, 4, &[4], TENURED - 10_000)?;
    scan(&mut fx, TENURED + 20_000)?;
    assert_eq!(
        signal_step(&mut fx, TENURED + 20_000)?,
        RecallSignalStep::Idle
    );
    assert_eq!(signal(&fx, 4)?.state, RecallSignalState::Pending);
    let voted = TENURED + 20_000;
    let no = BallotChoice::No;
    fx.votes(&[(2, no), (3, no), (4, no), (5, no)], voted)?;
    let retained = fx.close(voted)?.ok_or("retained")?;
    assert_eq!(
        (retained.motion_id, retained.outcome),
        (first, MotionOutcome::Retained)
    );
    assert_eq!(
        signal(&fx, 2)?.close_reason,
        Some(RecallSignalCloseReason::Retained)
    );
    // Detected before the retention: covered by it; detected during the
    // vote that then ran: covered by that vote.
    signal_step(&mut fx, voted + 1)?;
    assert_eq!(
        signal(&fx, 3)?.close_reason,
        Some(RecallSignalCloseReason::CoveredByRetention)
    );
    assert_eq!(
        signal(&fx, 4)?.close_reason,
        Some(RecallSignalCloseReason::CoveredByOpenRecall)
    );

    // After the retention: the owner reviews it, and the review survives
    // a tick of every driver step.
    poor_mission(&mut fx, 5, &[5], voted + 1)?;
    scan(&mut fx, voted + HOUR)?;
    let RecallSignalStep::Escalated { decision_id } = signal_step(&mut fx, voted + HOUR)? else {
        return Err("expected a review".into());
    };
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog
        .open_due_successor_selection(org, team, clock(voted + HOUR + 1))?;
    signal_step(&mut fx, voted + HOUR + 1)?;
    let governance = fx.governance(voted + HOUR + 1)?;
    let decision = governance.owner_decision.ok_or("open review")?;
    assert_eq!(
        (decision.decision_id, decision.kind),
        (decision_id, OwnerDecisionKind::RecallReview)
    );
    let review = governance.owner_review.ok_or("review")?;
    assert_eq!(
        (review.cause, review.prior_motion_id),
        (RecallReviewCause::RetainedBefore, Some(first))
    );
    assert_eq!(review.signal.grounds_key, mission_id(5));
    resolve(
        &mut fx,
        decision_id,
        OwnerResolution::Keep,
        voted + HOUR + 2,
    )?;
    assert_eq!(
        signal(&fx, 5)?.close_reason,
        Some(RecallSignalCloseReason::Kept)
    );
    assert_eq!(
        fx.leadership()?.state(),
        OrganizationTeamLeadershipState::Active
    );

    // The next one comes to the owner again; REPLACE recalls the leader
    // and the successor selection follows.
    let later = voted + 2 * HOUR;
    poor_mission(&mut fx, 6, &[5], later)?;
    scan(&mut fx, later + HOUR)?;
    let RecallSignalStep::Escalated { decision_id } = signal_step(&mut fx, later + HOUR)? else {
        return Err("expected a second review".into());
    };
    let review = fx.governance(later + HOUR)?.owner_review.ok_or("review")?;
    assert!(review.prior_decision_id.is_some());
    resolve(&mut fx, decision_id, OwnerResolution::Replace, later + HOUR)?;
    let leadership = fx.leadership()?;
    assert_eq!(
        (leadership.state(), leadership.basis()),
        (
            OrganizationTeamLeadershipState::Leaderless,
            OrganizationTeamLeadershipBasis::Recalled
        )
    );
    assert_eq!(
        signal(&fx, 6)?.close_reason,
        Some(RecallSignalCloseReason::Replaced)
    );
    let governance = fx.governance(later + HOUR)?;
    assert_eq!(governance.owner_decision, None);
    assert_ne!(
        governance.successor_standing,
        SuccessorStanding::NotApplicable
    );
    Ok(())
}

#[test]
fn a_leader_who_left_dismisses_the_signal_and_one_subject_runs_at_a_time() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    scan(&mut fx, 35_000)?;
    poor_mission(&mut fx, 2, &[2, 3], 40_000)?;
    poor_mission(&mut fx, 3, &[2, 3], 80_000)?;
    scan(&mut fx, TENURED)?;
    opened_motion(signal_step(&mut fx, TENURED)?)?;
    fx.remove(1, TENURED + 1)?;
    // The Team is leaderless but its recall is still OPEN: no selection.
    assert_eq!(
        super::super::succession::tests::open_due(&mut fx, TENURED + 2)?,
        SuccessorStep::Idle(SuccessorStanding::SelectionDue)
    );
    let voided = fx.close(TENURED + 2)?.ok_or("voided")?;
    assert_eq!(
        voided.void_reason,
        Some(MotionVoidReason::LeadershipChanged)
    );
    assert_eq!(
        signal(&fx, 2)?.close_reason,
        Some(RecallSignalCloseReason::LeadershipChanged)
    );
    signal_step(&mut fx, TENURED + 2)?;
    assert_eq!(signal(&fx, 3)?.state, RecallSignalState::Dismissed);
    Ok(())
}

#[test]
fn a_team_too_small_to_vote_goes_to_the_owner() -> TestResult {
    // A first leader needs three members; one then leaves before the
    // step-0 release runs.
    let mut fx = Fixture::open(&[1, 2, 3])?;
    fx.seat(1, 1)?;
    scan(&mut fx, 35_000)?;
    poor_mission(&mut fx, 2, &[2], 40_000)?;
    fx.remove(3, 41_000)?;
    scan(&mut fx, TENURED)?;
    let RecallSignalStep::Escalated { decision_id } = signal_step(&mut fx, TENURED)? else {
        return Err("expected a review".into());
    };
    let review = fx.governance(TENURED)?.owner_review.ok_or("review")?;
    assert_eq!(
        (review.decision_id, review.cause),
        (decision_id, RecallReviewCause::TeamTooSmall)
    );
    assert_eq!(signal(&fx, 2)?.state, RecallSignalState::Escalated);
    Ok(())
}

const ACT: &str = "INSERT INTO ops_org_proceeding_ballot_acts(subject_id,participation_id,organization_id,turn_id,kind,reason,invalid_code,recorded_at_ms) VALUES(?1,?2,?3,?4,'YES',NULL,NULL,?5)";

#[test]
fn acts_need_their_own_dispatched_turn_once_before_the_deadline() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.votes(&[(2, BallotChoice::Yes)], TENURED)?;
    let pending = fx.recall_plan(TENURED)?.pending;
    let turn_of = |seed: u128| -> Result<Uuid, Box<dyn Error>> {
        let pid = fx.pid(seed)?;
        pending
            .iter()
            .find(|turn| turn.actor.participation_id == pid)
            .map(|turn| turn.turn_id)
            .ok_or_else(|| "turn".into())
    };
    let (turn_3, turn_4) = (turn_of(3)?, turn_of(4)?);
    let org = fx.org().into_uuid();
    let motion = motion_id(1);
    // A PENDING turn carries no act.
    let error = fx.refused(
        ACT,
        params![
            motion.as_bytes(),
            fx.pid(3)?.into_uuid().as_bytes(),
            org.as_bytes(),
            turn_3.as_bytes(),
            TENURED
        ],
    )?;
    assert!(
        error.contains("organization proceeding ballot act"),
        "{error}"
    );
    // Another member's dispatched turn carries none either.
    fx.claim_turn(turn_4, TENURED)?;
    let error = fx.refused(
        ACT,
        params![
            motion.as_bytes(),
            fx.pid(3)?.into_uuid().as_bytes(),
            org.as_bytes(),
            turn_4.as_bytes(),
            TENURED
        ],
    )?;
    assert!(
        error.contains("organization proceeding ballot act"),
        "{error}"
    );
    // Nor the right turn at the real deadline.
    let error = fx.refused(
        ACT,
        params![
            motion.as_bytes(),
            fx.pid(4)?.into_uuid().as_bytes(),
            org.as_bytes(),
            turn_4.as_bytes(),
            TENURED + BALLOTS_WINDOW
        ],
    )?;
    assert!(
        error.contains("organization proceeding ballot act"),
        "{error}"
    );
    // A second act of the same voter.
    let voted = fx
        .motion(1)?
        .ballot_acts
        .first()
        .and_then(|act| act.turn_id)
        .ok_or("member 2 act")?;
    fx.refused(
        ACT,
        params![
            motion.as_bytes(),
            fx.pid(2)?.into_uuid().as_bytes(),
            org.as_bytes(),
            voted.as_bytes(),
            TENURED
        ],
    )?;
    // A reply after the deadline is dropped, not recorded.
    let handle = fx.claim_turn(turn_3, TENURED)?;
    let reply = ballot_text(handle.token(), BallotChoice::Yes);
    assert_eq!(
        fx.m.catalog.record_recall_ballot_result(
            handle,
            &reply,
            clock(TENURED + BALLOTS_WINDOW)
        )?,
        super::super::TurnRecorded::Dropped
    );
    assert_eq!(fx.motion(1)?.ballot_acts.len(), 1);
    Ok(())
}

/// Team 1-3 led by member 1 with a SIGNAL recall OPEN and a second signal
/// PENDING.
fn led_team_of_three_under_recall(fx: &mut Fixture) -> TestResult {
    fx.seat(1, 1)?;
    work(fx, 7, &[(2, &qualified(0))])?;
    scan(fx, 35_000)?;
    poor_mission(fx, 2, &[2, 3], 40_000)?;
    poor_mission(fx, 3, &[2, 3], 80_000)?;
    scan(fx, TENURED)?;
    opened_motion(signal_step(fx, TENURED)?)?;
    Ok(())
}

fn release(fx: &mut Fixture, now: i64) -> Result<Option<LeaderRelease>, OrganizationError> {
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog
        .release_undersized_team_leader(org, team, clock(now))
}

#[test]
fn a_team_that_shrinks_below_three_loses_its_leader_who_stays_a_candidate() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3])?;
    led_team_of_three_under_recall(&mut fx)?;
    assert_eq!(release(&mut fx, TENURED + 1)?, None);
    fx.remove(3, TENURED + 1)?;
    let released = release(&mut fx, TENURED + 2)?.ok_or("released")?;
    assert_eq!(released.released, fx.pid(1)?);
    let leadership = fx.leadership()?;
    assert_eq!(
        (leadership.state(), leadership.basis()),
        (
            OrganizationTeamLeadershipState::Leaderless,
            OrganizationTeamLeadershipBasis::Vacated
        )
    );
    assert_eq!(
        view(&fx, opened_by(&fx, 2)?)?.outcome,
        Some(MotionOutcome::Voided)
    );
    assert_eq!(signal(&fx, 2)?.state, RecallSignalState::Dismissed);
    assert_eq!(signal(&fx, 3)?.state, RecallSignalState::Dismissed);
    // Back to three: the selection opens and member 1 stands in it.
    fx.add(4, TENURED + 3)?;
    let selection_id = opened(&mut fx, TENURED + 4)?;
    let view = selection(&fx, selection_id)?;
    assert_eq!(view.excluded, None);
    assert_ne!(
        member(&fx, &view, 1)?.disqualified_reason,
        Some(DisqualifiedReason::ExcludedIncumbent)
    );
    Ok(())
}

fn opened_by(fx: &Fixture, mission: u128) -> Result<Uuid, Box<dyn Error>> {
    signal(fx, mission)?
        .motion_id
        .ok_or_else(|| "motion".into())
}

#[test]
fn below_three_members_no_selection_opens_and_an_open_one_is_voided() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    work(&mut fx, 7, &[(2, &qualified(0))])?;
    let closed = super::super::succession::tests::recall(&mut fx, 1, &[2, 3, 4], TENURED)?;
    let selection_id = opened(&mut fx, closed)?;
    fx.remove(4, closed + 1)?;
    fx.remove(3, closed + 1)?;
    let (org, team) = (fx.org(), fx.team_id());
    let decision =
        fx.m.catalog
            .decide_due_successor_selection(org, team, clock(closed + 2))?
            .ok_or("voided")?;
    assert_eq!(decision.outcome, super::super::SelectionOutcome::Voided);
    // History reads the real cause, beside the deployed column's value.
    assert_eq!(
        selection(&fx, selection_id)?.void_reason,
        Some(super::super::SelectionVoidReason::TeamTooSmall)
    );
    assert_eq!(
        super::super::succession::tests::open_due(&mut fx, closed + 3)?,
        SuccessorStep::Idle(SuccessorStanding::TeamTooSmall)
    );
    let governance = fx.governance(closed + 3)?;
    assert_eq!(
        governance.successor_standing,
        SuccessorStanding::TeamTooSmall
    );
    assert!(governance.open_selection.is_none() && governance.owner_decision.is_none());
    Ok(())
}

#[test]
fn a_selection_opens_once_the_team_is_back_to_three() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3])?;
    fx.seat(1, 1)?;
    work(&mut fx, 7, &[(2, &qualified(0))])?;
    fx.remove(1, TENURED)?;
    assert_eq!(
        super::super::succession::tests::open_due(&mut fx, TENURED + 1)?,
        SuccessorStep::Idle(SuccessorStanding::TeamTooSmall)
    );
    fx.add(1, TENURED + 2)?;
    opened(&mut fx, TENURED + 3)?;
    Ok(())
}

const OPINIONS_WINDOW: i64 = 480_000;

/// The PENDING recall turn of `kind` of member `seed` at `now`.
fn turn_of(
    fx: &mut Fixture,
    kind: TurnSubjectKind,
    seed: u128,
    now: i64,
) -> Result<Uuid, Box<dyn Error>> {
    let pid = fx.pid(seed)?;
    fx.recall_plan(now)?
        .pending
        .into_iter()
        .find(|turn| turn.subject_kind == kind && turn.actor.participation_id == pid)
        .map(|turn| turn.turn_id)
        .ok_or_else(|| format!("no {kind:?} turn of member {seed}").into())
}

/// Member `seed` gives an opinion at `now`.
fn opinion(fx: &mut Fixture, seed: u128, now: i64) -> TestResult {
    let turn = turn_of(fx, TurnSubjectKind::RecallOpinion, seed, now)?;
    let handle = fx.claim_turn(turn, now)?;
    let reply = super::super::tests::opinion_text(handle.token());
    fx.m.catalog
        .record_recall_opinion_result(handle, &reply, clock(now))?;
    Ok(())
}

/// Member `seed` votes `choice` at `now`.
fn ballot(fx: &mut Fixture, seed: u128, choice: BallotChoice, now: i64) -> TestResult {
    let turn = turn_of(fx, TurnSubjectKind::RecallBallot, seed, now)?;
    let handle = fx.claim_turn(turn, now)?;
    let reply = ballot_text(handle.token(), choice);
    fx.m.catalog
        .record_recall_ballot_result(handle, &reply, clock(now))?;
    Ok(())
}

/// Member `seed`'s ballot turn is skipped (its provider is disabled).
fn skip_ballot(fx: &mut Fixture, seed: u128, now: i64) -> TestResult {
    let turn = turn_of(fx, TurnSubjectKind::RecallBallot, seed, now)?;
    fx.m.catalog
        .skip_governance_turn(turn, "PROVIDER_DISABLED", clock(now))?;
    Ok(())
}

/// Member `seed`'s ballot run starts and fails in the CLI.
fn fail_ballot(fx: &mut Fixture, seed: u128, now: i64) -> TestResult {
    let turn = turn_of(fx, TurnSubjectKind::RecallBallot, seed, now)?;
    let handle = fx.claim_turn(turn, now)?;
    let failure = super::super::TurnFailure::Failed {
        code: "RUNNER_FAILED".to_owned(),
    };
    fx.m.catalog
        .record_governance_turn_failure(handle, &failure, clock(now))?;
    Ok(())
}

fn invalid_codes(
    motion: &OrganizationMotionView,
) -> Vec<(WorkspaceParticipationId, Option<RecallInvalidCode>)> {
    motion
        .ballot_acts
        .iter()
        .filter(|act| act.kind == RecallActKind::Invalid)
        .map(|act| (act.voter.participation_id, act.invalid_code))
        .collect()
}

#[test]
fn invalid_needs_a_turn_that_really_ran_or_was_skipped_and_an_elector_still_joined() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.opinions(TENURED)?;
    ballot(&mut fx, 2, BallotChoice::Yes, TENURED)?;
    skip_ballot(&mut fx, 3, TENURED)?;
    // Member 4's run is cut by a backend restart; its retry never starts.
    let turn = turn_of(&mut fx, TurnSubjectKind::RecallBallot, 4, TENURED)?;
    fx.claim_turn(turn, TENURED)?;
    fx.m.catalog
        .sweep_lost_governance_turns(clock(TENURED + 1))?;
    fail_ballot(&mut fx, 5, TENURED + 2)?;
    // Member 6's run fails too, then member 6 leaves the Team.
    fail_ballot(&mut fx, 6, TENURED + 2)?;
    fx.remove(6, TENURED + 3)?;
    // A swept turn never ran: not even a direct write records INVALID.
    let error = fx.refused(
        "INSERT INTO ops_org_proceeding_ballot_acts(subject_id,participation_id,organization_id,turn_id,kind,reason,invalid_code,recorded_at_ms) VALUES(?1,?2,?3,NULL,'INVALID',NULL,'NO_REPLY',?4)",
        params![
            motion_id(1).as_bytes(),
            fx.pid(4)?.into_uuid().as_bytes(),
            fx.org().into_uuid().as_bytes(),
            TENURED + 4
        ],
    )?;
    assert!(
        error.contains("organization proceeding ballot act"),
        "{error}"
    );
    fx.close(TENURED + BALLOTS_WINDOW)?.ok_or("closed")?;
    let mut invalid = invalid_codes(&fx.motion(1)?);
    invalid.sort_by_key(|(pid, _)| pid.into_uuid());
    let mut expected = vec![
        (fx.pid(3)?, Some(RecallInvalidCode::ActorSkipped)),
        (fx.pid(5)?, Some(RecallInvalidCode::NoReply)),
    ];
    expected.sort_by_key(|(pid, _)| pid.into_uuid());
    assert_eq!(invalid, expected);
    Ok(())
}

#[test]
fn two_strikes_exclude_at_freeze_a_skip_does_not_and_a_later_opinion_restores() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    // Twice: members 3 and 5 give no opinion; 3 is skipped, 5's run fails.
    let mut now = TENURED;
    for seed in 1..=2 {
        fx.open_recall(seed, now)?;
        opinion(&mut fx, 2, now)?;
        opinion(&mut fx, 4, now)?;
        let ballots = now + OPINIONS_WINDOW;
        ballot(&mut fx, 2, BallotChoice::No, ballots)?;
        ballot(&mut fx, 4, BallotChoice::No, ballots)?;
        skip_ballot(&mut fx, 3, ballots)?;
        fail_ballot(&mut fx, 5, ballots)?;
        now += BALLOTS_WINDOW;
        let closed = fx.close(now)?.ok_or("closed")?;
        assert_eq!(closed.outcome, MotionOutcome::Retained);
    }
    let opened = fx.open_recall(3, now)?;
    let excluded: Vec<_> = opened
        .motion
        .exclusions
        .iter()
        .map(|exclusion| (exclusion.member.participation_id, exclusion.reason))
        .collect();
    assert_eq!(
        excluded,
        [(fx.pid(5)?, RecallExclusionReason::Unresponsive)]
    );
    assert!(opened.motion.roster.iter().any(|entry| {
        fx.pid(3).is_ok_and(|pid| pid == entry.participation_id) && entry.eligibility.votes()
    }));
    // The excluded member still gives an opinion, and that restores it.
    opinion(&mut fx, 5, now)?;
    fx.votes(
        &[
            (2, BallotChoice::No),
            (3, BallotChoice::No),
            (4, BallotChoice::No),
        ],
        now,
    )?;
    fx.close(now + 1)?.ok_or("closed")?;
    let opened = fx.open_recall(4, now + 2)?;
    assert!(opened.motion.exclusions.is_empty());
    assert_eq!(opened.motion.electorate_count, 4);
    Ok(())
}

#[test]
fn an_opinion_needs_its_authors_own_dispatched_turn() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    let own = turn_of(&mut fx, TurnSubjectKind::RecallOpinion, 2, TENURED)?;
    let other = turn_of(&mut fx, TurnSubjectKind::RecallOpinion, 3, TENURED)?;
    fx.claim_turn(other, TENURED)?;
    let insert = "INSERT INTO ops_org_proceeding_opinions(subject_id,participation_id,organization_id,turn_id,opinion,recorded_at_ms) VALUES(?1,?2,?3,?4,'He should go.',?5)";
    // Its own turn is still PENDING; the dispatched turn is another's.
    for turn in [own, other] {
        let error = fx.refused(
            insert,
            params![
                motion_id(1).as_bytes(),
                fx.pid(2)?.into_uuid().as_bytes(),
                fx.org().into_uuid().as_bytes(),
                turn.as_bytes(),
                TENURED
            ],
        )?;
        assert!(error.contains("organization proceeding opinion"), "{error}");
    }
    assert!(fx.motion(1)?.opinions.is_empty());
    Ok(())
}

#[test]
fn a_retained_before_review_needs_a_real_prior_retention() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    // An owner-requested vote that retained is no retention.
    fx.open_recall(1, TENURED)?;
    fx.votes(
        &[
            (2, BallotChoice::No),
            (3, BallotChoice::No),
            (4, BallotChoice::No),
            (5, BallotChoice::No),
        ],
        TENURED,
    )?;
    fx.close(TENURED + 1)?.ok_or("retained")?;
    scan(&mut fx, TENURED + 2)?;
    poor_mission(&mut fx, 2, &[2, 3], TENURED + 3)?;
    assert_eq!(scan(&mut fx, TENURED + HOUR)?, 1);
    let pending = signal(&fx, 2)?;
    let (org, team) = (fx.org().into_uuid(), fx.team_id());
    let revision = i64::try_from(fx.leadership()?.revision())?;
    let decision = Uuid::from_u128(0xDEC1);
    fx.m.catalog.connection.execute(
        "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES(?1,?2,?3,'RECALL_REVIEW',1,'OPEN',?4,NULL,?5)",
        params![
            decision.as_bytes(),
            org.as_bytes(),
            team.as_bytes(),
            revision,
            TENURED + HOUR
        ],
    )?;
    let review = "INSERT INTO ops_org_recall_reviews(decision_id,organization_id,signal_id,cause,leader_participation_id,leadership_revision,prior_motion_id,prior_decision_id) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL)";
    let leader = fx.pid(1)?.into_uuid();
    let error = fx.refused(
        review,
        params![
            decision.as_bytes(),
            org.as_bytes(),
            pending.signal_id.as_bytes(),
            "RETAINED_BEFORE",
            leader.as_bytes(),
            revision,
            Some(motion_id(1).as_bytes())
        ],
    )?;
    assert!(error.contains("organization recall review"), "{error}");
    // The same review without a claimed prior is accepted.
    fx.m.catalog.connection.execute(
        review,
        params![
            decision.as_bytes(),
            org.as_bytes(),
            pending.signal_id.as_bytes(),
            "TEAM_TOO_SMALL",
            leader.as_bytes(),
            revision,
            None::<[u8; 16]>
        ],
    )?;
    Ok(())
}

#[test]
fn an_owner_replace_excludes_the_leader_and_counts_against_its_verifier() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    fx.seat(1, 1)?;
    work(
        &mut fx,
        2,
        &[(2, &qualified(0)), (3, &qualified(1)), (4, &qualified(2))],
    )?;
    scan(&mut fx, RECALL_AT - 1)?;
    // The Orchestrator verifies member 2 in.
    let now = owner_recall(&mut fx, 1, &[2, 3, 4, 5, 6], RECALL_AT)?;
    opened(&mut fx, now)?;
    let acts = [(2, Act::Accepted), (3, Act::Declines), (4, Act::Declines)];
    assert_eq!(
        round(&mut fx, &acts, now)?,
        Some(super::super::SelectionOutcome::Selected)
    );
    // A SIGNAL recall retains member 2; the next signal goes to the owner,
    // who replaces it.
    let t = now + 10;
    poor_mission(&mut fx, 10, &[3, 4], t)?;
    assert_eq!(scan(&mut fx, t + 30_000)?, 1);
    opened_motion(signal_step(&mut fx, t + 30_000)?)?;
    let no = BallotChoice::No;
    fx.votes(&[(1, no), (3, no), (4, no), (5, no), (6, no)], t + 30_000)?;
    fx.close(t + 30_001)?.ok_or("retained")?;
    poor_mission(&mut fx, 11, &[3, 4], t + 40_000)?;
    assert_eq!(scan(&mut fx, t + 70_000)?, 1);
    let RecallSignalStep::Escalated { decision_id } = signal_step(&mut fx, t + 70_000)? else {
        return Err("expected a review".into());
    };
    resolve(&mut fx, decision_id, OwnerResolution::Replace, t + 70_001)?;
    // The next selection excludes the replaced leader.
    let now = t + 70_002;
    let selection_id = opened(&mut fx, now)?;
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        member(&fx, &view, 2)?.disqualified_reason,
        Some(DisqualifiedReason::ExcludedIncumbent)
    );
    let acts = [(3, Act::Accepted), (4, Act::Declines)];
    assert_eq!(
        round(&mut fx, &acts, now)?,
        Some(super::super::SelectionOutcome::Selected)
    );
    // One pick replaced by the owner and one recalled by vote are the
    // verifier's two mistakes: nobody is left to verify.
    let now = owner_recall(&mut fx, 2, &[1, 2, 4, 5, 6], now + 10)?;
    assert_eq!(
        open_due(&mut fx, now)?,
        SuccessorStep::Idle(SuccessorStanding::OwnerDecisionOpen)
    );
    assert_eq!(
        fx.governance(now)?
            .owner_decision
            .map(|decision| decision.kind),
        Some(OwnerDecisionKind::VerifierUnavailable)
    );
    Ok(())
}

#[test]
fn a_recall_and_a_selection_never_stand_side_by_side() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.remove(1, TENURED + 1)?;
    let leadership = fx.leadership()?;
    let (org, team) = (fx.org().into_uuid(), fx.team_id());
    let revision = i64::try_from(leadership.revision())?;
    let open_selection = |fx: &Fixture| {
        fx.m.catalog.connection.execute(
            "INSERT INTO ops_org_successor_selections(selection_id,organization_id,team_id,round,state,phase,leadership_revision_at_open,leadership_basis_at_open,excluded_participation_id,verifier_participation_id,inputs_member_revisions,inputs_decided_count,opened_at_ms,statements_deadline_ms,verification_deadline_ms) VALUES(?1,?2,?3,1,'OPEN','STATEMENTS',?4,'VACATED',NULL,?5,0,0,?6,?7,?8)",
            params![
                Uuid::from_u128(0x5E1).as_bytes(),
                org.as_bytes(),
                team.as_bytes(),
                revision,
                fx.m.orchestrator().into_uuid().as_bytes(),
                TENURED + 3,
                TENURED + 4,
                TENURED + 5
            ],
        )
    };
    // The leaderless Team's recall is still OPEN: no selection beside it.
    let error = format!(
        "{:?}",
        open_selection(&fx)
            .err()
            .ok_or("selection beside a recall")?
    );
    assert!(
        error.contains("organization successor selection open"),
        "{error}"
    );
    fx.close(TENURED + 2)?.ok_or("voided")?;
    open_selection(&fx)?;
    // And no recall beside the OPEN selection.
    let error = fx.refused(
        "INSERT INTO ops_org_motions(motion_id,organization_id,team_id,kind,state,revision,open_request_id,leadership_revision_at_open,leadership_basis_at_open,incumbent_participation_id,registered_member_count,incumbent_included,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms,deadline_at_ms) VALUES(?1,?2,?3,'RECALL','OPEN',1,?4,?5,'VACATED',?6,4,0,3,2,2,?7,?8)",
        params![
            motion_id(2).as_bytes(),
            org.as_bytes(),
            team.as_bytes(),
            Uuid::from_u128(0xAC).as_bytes(),
            revision,
            fx.pid(2)?.into_uuid().as_bytes(),
            TENURED + 6,
            TENURED + 7
        ],
    )?;
    assert!(error.contains("organization motion open"), "{error}");
    Ok(())
}

#[test]
fn proceedings_tie_their_scope_to_a_motion_and_the_orchestrator_scope_takes_only_its_electors_acts()
-> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    let turn = turn_of(&mut fx, TurnSubjectKind::RecallOpinion, 2, TENURED)?;
    let org = fx.org().into_uuid();
    let (team_subject, orchestrator_subject) = (Uuid::from_u128(0x5B1), Uuid::from_u128(0x5B2));
    // Without the insert guard, so that only the table check speaks.
    fx.m.catalog
        .connection
        .execute("DROP TRIGGER ops_org_proceedings_insert_guard", params![])?;
    let root = "INSERT INTO ops_org_proceedings(subject_id,organization_id,scope,motion_id,origin,signal_id,owner_grounds,phase,opinions_deadline_ms,ballots_deadline_ms) VALUES(?1,?2,?3,?4,'OWNER_REQUEST',NULL,NULL,'OPINIONS',?5,?6)";
    // A team recall's subject is its motion; the Orchestrator's has none.
    for (subject, scope, motion) in [
        (team_subject, "TEAM_RECALL", Some(motion_id(1))),
        (orchestrator_subject, "ORCHESTRATOR", Some(motion_id(1))),
    ] {
        let error = fx.refused(
            root,
            params![
                subject.as_bytes(),
                org.as_bytes(),
                scope,
                motion.map(Uuid::into_bytes),
                TENURED + 10,
                TENURED + 20
            ],
        )?;
        assert!(error.contains("check constraint"), "{scope}: {error}");
    }
    fx.m.catalog.connection.execute(
        root,
        params![
            orchestrator_subject.as_bytes(),
            org.as_bytes(),
            "ORCHESTRATOR",
            None::<[u8; 16]>,
            TENURED + 10,
            TENURED + 20
        ],
    )?;
    // Under the Orchestrator scope only an elector of its OPEN vote acts.
    let member = fx.pid(2)?.into_uuid();
    let opinion = fx.refused(
        "INSERT INTO ops_org_proceeding_opinions(subject_id,participation_id,organization_id,turn_id,opinion,recorded_at_ms) VALUES(?1,?2,?3,?4,'Replace them.',?5)",
        params![
            orchestrator_subject.as_bytes(),
            member.as_bytes(),
            org.as_bytes(),
            turn.as_bytes(),
            TENURED + 11
        ],
    )?;
    assert!(
        opinion.contains("organization proceeding opinion"),
        "{opinion}"
    );
    let act = fx.refused(
        "INSERT INTO ops_org_proceeding_ballot_acts(subject_id,participation_id,organization_id,turn_id,kind,reason,invalid_code,recorded_at_ms) VALUES(?1,?2,?3,NULL,'INVALID',NULL,'NO_REPLY',?4)",
        params![
            orchestrator_subject.as_bytes(),
            member.as_bytes(),
            org.as_bytes(),
            TENURED + 11
        ],
    )?;
    assert!(act.contains("organization proceeding ballot act"), "{act}");
    Ok(())
}

/// Team 1 of the fixture's Organization led by member 1 through Mission
/// `seat`, and its leaderless Team `idle` of members 4-6.
fn led_and_leaderless(
    fx: &mut Fixture,
    seat: u128,
    idle: u128,
) -> Result<OrganizationTeamView, Box<dyn Error>> {
    fx.seat(seat, 1)?;
    let command = team_cmd(fx.org(), idle, 8, &[4, 5, 6])?;
    Ok(fx.m.catalog.create_organization_team(&command)?.team)
}

/// Grounds for both scans at `start_at`: a poor Mission `mission` of the
/// led Team and a poor Mission `mission + 1` of the leaderless Team.
fn poor_results_of_both_kinds(
    fx: &mut Fixture,
    mission: u128,
    leaderless: &OrganizationTeamView,
    start_at: i64,
) -> TestResult {
    poor_mission(fx, mission, &[2, 3], start_at)?;
    let led = std::mem::replace(&mut fx.m.team, leaderless.clone());
    let direct = poor_mission(fx, mission + 1, &[4, 5], start_at);
    fx.m.team = led;
    direct
}

/// Run `body` with `organization` and its `team` as the fixture's own.
fn on_organization<T>(
    fx: &mut Fixture,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
    body: impl FnOnce(&mut Fixture) -> Result<T, Box<dyn Error>>,
) -> Result<T, Box<dyn Error>> {
    let home = std::mem::replace(&mut fx.m.organization, organization.clone());
    let home_team = std::mem::replace(&mut fx.m.team, team.clone());
    let result = body(fx);
    fx.m.organization = home;
    fx.m.team = home_team;
    result
}

fn archive(fx: &mut Fixture, organization_id: OrganizationId, now: i64) -> TestResult {
    fx.m.next_request += 1;
    fx.m.catalog
        .archive_organization(&ArchiveOrganizationCommand {
            request_id: Uuid::from_u128(fx.m.next_request),
            organization_id,
            observed_at: at(now)?,
        })?;
    Ok(())
}

/// A pre-P1 Organization: registered and ACTIVE, linked to no Workspace.
fn seed_unlinked(fx: &Fixture) -> Result<Uuid, Box<dyn Error>> {
    let (organization, seat) = (Uuid::from_u128(0x0E77), Uuid::from_u128(0xD_0001));
    let connection = &fx.m.catalog.connection;
    connection.execute(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,1000,1)",
        params![
            organization.as_bytes(),
            Uuid::from_u128(0xF0A0).as_bytes(),
            seat.as_bytes()
        ],
    )?;
    connection.execute(
        "INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES(?1,'Unlinked','Pre-P1','ACTIVE',?2,1,?3,1000,1000)",
        params![
            organization.as_bytes(),
            seat.as_bytes(),
            Uuid::from_u128(0xD_0002).as_bytes()
        ],
    )?;
    Ok(organization)
}

/// Epoch rows, PENDING recall signals and PENDING Orchestrator signals of
/// `organization`.
fn scanned(fx: &Fixture, organization: Uuid) -> Result<[i64; 3], Box<dyn Error>> {
    let mut counts = [0; 3];
    for (count, sql) in counts.iter_mut().zip([
        "SELECT COUNT(*) FROM ops_org_recall_signal_epochs WHERE organization_id=?1",
        "SELECT COUNT(*) FROM ops_org_recall_signals WHERE organization_id=?1 AND state='PENDING'",
        "SELECT COUNT(*) FROM ops_org_orchestrator_signals WHERE organization_id=?1 AND state='PENDING'",
    ]) {
        *count = fx.m.catalog.connection.query_row(
            sql,
            params![organization.as_bytes()],
            |row| row.get(0),
        )?;
    }
    Ok(counts)
}

/// The scans give an epoch and signals only to a linked ACTIVE
/// Organization (wire C2, O16): one archived after its epoch with the same
/// grounds, one archived before any scan and an unlinked one gain neither.
#[test]
fn signal_scans_skip_archived_and_unlinked_organizations() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3])?;
    let active = fx.org().into_uuid();
    let active_idle = led_and_leaderless(&mut fx, 1, 2)?;
    let archived = create_org(&mut fx.m.catalog, 2)?;
    let archived_team =
        fx.m.catalog
            .create_organization_team(&team_cmd(archived.organization_id(), 3, 8, &[1, 2, 3])?)?
            .team;
    let archived_idle = on_organization(&mut fx, &archived, &archived_team, |fx| {
        led_and_leaderless(fx, 11, 4)
    })?;
    let never_scanned = create_org(&mut fx.m.catalog, 3)?.organization_id();
    archive(&mut fx, never_scanned, 5_000)?;
    let unlinked = seed_unlinked(&fx)?;

    assert_eq!(scan(&mut fx, 70_000)?, 0);
    poor_results_of_both_kinds(&mut fx, 2, &active_idle, 80_000)?;
    on_organization(&mut fx, &archived, &archived_team, |fx| {
        poor_results_of_both_kinds(fx, 12, &archived_idle, 80_000)
    })?;
    archive(&mut fx, archived.organization_id(), 101_000)?;
    assert_eq!(scan(&mut fx, 110_000)?, 2);

    assert_eq!(scanned(&fx, active)?, [1, 1, 1]);
    assert_eq!(
        scanned(&fx, archived.organization_id().into_uuid())?,
        [1, 0, 0]
    );
    assert_eq!(scanned(&fx, never_scanned.into_uuid())?, [0, 0, 0]);
    assert_eq!(scanned(&fx, unlinked)?, [0, 0, 0]);
    Ok(())
}
