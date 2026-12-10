//! Contract boundaries of the replacement: the unresponsive standing per
//! scope, rounds that never ran against turns that ran and produced
//! nothing, dropped candidates, stale appointments and the verifier
//! baseline per seat.

use heterarchy_orchestration_policy::organization_governance::recall::OPINIONS_WINDOW_MS;

use super::super::super::motions::{StandingScope, member_unresponsive};
use super::super::super::succession::tests::rounds::two_picks_recalled;
use super::super::super::tests::TENURED;
use super::super::super::types::MotionOutcome;
use super::super::super::{OwnerResolution, ResolveOwnerDecisionRequest, TurnFailure};
use super::*;

const OPINIONS_WINDOW: i64 = 480_000;
const _: () = assert!(OPINIONS_WINDOW_MS == 480_000);

/// Claim the turn and let its run fail in the runner: it started and
/// recorded nothing.
fn fail_turn(fx: &mut Fixture, turn_id: Uuid, now: i64) -> TestResult {
    let handle = claimed(fx, turn_id, now)?;
    let failure = TurnFailure::Failed {
        code: "RUNNER_FAILED".to_owned(),
    };
    fx.m.catalog
        .record_governance_turn_failure(handle, &failure, clock(now))?;
    Ok(())
}

/// A recall of the fixture's Team leader at `now`, retained: member
/// `silent` gives no opinion and its ballot run fails, everyone else votes
/// no.
fn team_recall_with_silent(fx: &mut Fixture, motion: u128, silent: u128, now: i64) -> TestResult {
    fx.open_recall(motion, now)?;
    let silent = fx.pid(silent)?;
    for turn in fx.recall_plan(now)?.pending {
        if turn.subject_kind != TurnSubjectKind::RecallOpinion
            || turn.actor.participation_id == silent
        {
            continue;
        }
        let handle = fx.claim_turn(turn.turn_id, now)?;
        let reply = opinion_text(handle.token());
        fx.m.catalog
            .record_recall_opinion_result(handle, &reply, clock(now))?;
    }
    let ballots = now + OPINIONS_WINDOW;
    for turn in fx.recall_plan(ballots)?.pending {
        if turn.subject_kind != TurnSubjectKind::RecallBallot {
            continue;
        }
        if turn.actor.participation_id == silent {
            fail_turn(fx, turn.turn_id, ballots)?;
        } else {
            let handle = fx.claim_turn(turn.turn_id, ballots)?;
            let reply = ballot_text(handle.token(), BallotChoice::No);
            fx.m.catalog
                .record_recall_ballot_result(handle, &reply, clock(ballots))?;
        }
    }
    let closed = fx.close(now + BALLOTS_WINDOW)?.ok_or("recall still open")?;
    assert_eq!(closed.outcome, MotionOutcome::Retained);
    Ok(())
}

/// The owner's vote on the seat at `now`, retained: leader `silent` gives
/// no opinion and its ballot run fails, every other elector gives an
/// opinion and votes no. Returns the vote.
fn owner_vote(
    fx: &mut Fixture,
    silent: Option<u128>,
    now: i64,
) -> Result<OrchestratorMotionView, Box<dyn Error>> {
    let motion_id = ask(fx, now)?.opened.id;
    let silent = silent.map(|seed| fx.pid(seed)).transpose()?;
    for turn in pending(fx, now)? {
        if turn.subject_kind != TurnSubjectKind::OrchestratorOpinion
            || Some(turn.actor.participation_id) == silent
        {
            continue;
        }
        let handle = claimed(fx, turn.turn_id, now)?;
        let reply = opinion_text(handle.token());
        fx.m.catalog
            .record_recall_opinion_result(handle, &reply, clock(now))?;
    }
    let ballots = now + OPINIONS_WINDOW;
    for turn in pending(fx, ballots)? {
        if turn.subject_kind != TurnSubjectKind::OrchestratorBallot {
            continue;
        }
        if Some(turn.actor.participation_id) == silent {
            fail_turn(fx, turn.turn_id, ballots)?;
        } else {
            let handle = claimed(fx, turn.turn_id, ballots)?;
            let reply = ballot_text(handle.token(), BallotChoice::No);
            fx.m.catalog
                .record_recall_ballot_result(handle, &reply, clock(ballots))?;
        }
    }
    let closed = advance(fx, now + BALLOTS_WINDOW)?;
    assert_eq!(
        closed.decided,
        Some(OrchestratorDecided::Motion {
            motion_id,
            outcome: OrchestratorMotionOutcome::Retained
        })
    );
    Ok(fx
        .m
        .catalog
        .organization_orchestrator_motion(fx.org(), motion_id)?)
}

fn elector_standing(
    fx: &Fixture,
    motion: &OrchestratorMotionView,
    seed: u128,
) -> Result<ElectorStanding, Box<dyn Error>> {
    let pid = fx.pid(seed)?;
    motion
        .electorate
        .iter()
        .find(|elector| elector.elector.participation_id == pid)
        .map(|elector| elector.standing)
        .ok_or_else(|| "elector".into())
}

fn unresponsive_in(fx: &Fixture, seed: u128, scope: StandingScope) -> Result<bool, Box<dyn Error>> {
    Ok(member_unresponsive(
        &fx.m.catalog.connection,
        fx.org(),
        fx.pid(seed)?,
        scope,
    )?)
}

#[test]
fn unresponsive_standing_is_per_scope_and_an_orchestrator_opinion_restores_a_leader() -> TestResult
{
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    // Member 5 strikes twice in Team 1's recalls, then leads Team 2.
    team_recall_with_silent(&mut fx, 1, 5, TENURED)?;
    team_recall_with_silent(&mut fx, 2, 5, TENURED + BALLOTS_WINDOW)?;
    assert!(unresponsive_in(&fx, 5, StandingScope::Team)?);
    fx.remove(5, TENURED + 2 * BALLOTS_WINDOW)?;
    led_team(&mut fx, 2, &[5, 22, 23], None)?;
    led_team(&mut fx, 3, &[31, 32, 33], None)?;

    // Team strikes are no strikes at the Organization level, and an
    // Orchestrator opinion is no answer at the Team level.
    let first = owner_vote(&mut fx, Some(31), NOW)?;
    assert_eq!(elector_standing(&fx, &first, 5)?, ElectorStanding::Counted);
    assert!(unresponsive_in(&fx, 5, StandingScope::Team)?);

    // Two Orchestrator strikes make leader 31 UNRESPONSIVE there alone.
    owner_vote(&mut fx, Some(31), NOW + HOUR)?;
    assert!(unresponsive_in(&fx, 31, StandingScope::Organization)?);
    assert!(!unresponsive_in(&fx, 31, StandingScope::Team)?);
    let third = owner_vote(&mut fx, None, NOW + 2 * HOUR)?;
    assert_eq!(
        elector_standing(&fx, &third, 31)?,
        ElectorStanding::Unresponsive
    );
    assert_eq!(third.electorate_count, 2);

    // Its opinion in that vote restores it.
    let fourth = owner_vote(&mut fx, None, NOW + 3 * HOUR)?;
    assert_eq!(
        elector_standing(&fx, &fourth, 31)?,
        ElectorStanding::Counted
    );
    assert_eq!(fourth.electorate_count, 3);
    Ok(())
}

fn failed_rounds_now(fx: &Fixture) -> Result<u64, Box<dyn Error>> {
    Ok(governance(fx)?
        .replacement
        .ok_or("replacement")?
        .failed_rounds)
}

/// How a round closed: void reason, not-selected reason, failed round.
type Closed = (
    Option<OrchestratorVoidReason>,
    Option<OrchestratorNotSelectedReason>,
    Option<bool>,
);

fn closed_as(fx: &Fixture, id: Uuid) -> Result<Closed, Box<dyn Error>> {
    let view = selection(fx, id)?;
    Ok((
        view.void_reason,
        view.not_selected_reason,
        view.counts_as_failed_round,
    ))
}

#[test]
fn a_round_nobody_ran_retries_uncounted_and_turns_that_ran_without_an_act_fail_it() -> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    let first = replaced(&mut fx, NOW)?;

    // No statement turn was ever dispatched: VOIDED NOT_RUN, not counted,
    // retried after the backoff.
    let end = selection(&fx, first)?.statements_deadline_ms;
    advance(&mut fx, end)?;
    assert_eq!(
        closed_as(&fx, first)?,
        (Some(OrchestratorVoidReason::NotRun), None, Some(false))
    );
    assert_eq!(
        member(&fx, &selection(&fx, first)?, 21)?.candidacy,
        Some(Candidacy::NotRun)
    );
    assert_eq!(failed_rounds_now(&fx)?, 0);
    let retry = end + NOT_RUN_RETRY;
    assert!(advance(&mut fx, retry - 1)?.opened.is_none());
    let second = opened(
        &advance(&mut fx, retry)?,
        OrchestratorSubjectKind::Selection,
    )?;

    // Leader 21's statement run fails, 31 declines: 21 is neither a
    // candidate nor a verifier, and the round fails.
    let (pid_21, pid_31) = (fx.pid(21)?, fx.pid(31)?);
    for turn in pending(&mut fx, retry)? {
        if turn.actor.participation_id == pid_21 {
            fail_turn(&mut fx, turn.turn_id, retry)?;
        } else {
            let handle = claimed(&mut fx, turn.turn_id, retry)?;
            let reply = decline_text(handle.token());
            fx.m.catalog
                .record_successor_statement_result(handle, &reply, clock(retry))?;
        }
    }
    let end = selection(&fx, second)?.statements_deadline_ms;
    advance(&mut fx, end)?;
    assert_eq!(
        closed_as(&fx, second)?,
        (
            None,
            Some(OrchestratorNotSelectedReason::NoStandingCandidate),
            Some(true)
        )
    );
    let silent = member(&fx, &selection(&fx, second)?, 21)?;
    assert_eq!(
        (silent.candidacy, silent.verifier_pool),
        (Some(Candidacy::Invalid), None)
    );
    assert_eq!(failed_rounds_now(&fx)?, 1);

    // Leader 21 stands; 31 verifies and its verdict run fails: nothing
    // accepted, a failed round rather than NOT_RUN.
    let reopen = end + REOPEN;
    let third = opened(
        &advance(&mut fx, reopen)?,
        OrchestratorSubjectKind::Selection,
    )?;
    for turn in pending(&mut fx, reopen)? {
        let handle = claimed(&mut fx, turn.turn_id, reopen)?;
        let reply = stand_text(handle.token(), 2);
        fx.m.catalog
            .record_successor_statement_result(handle, &reply, clock(reopen))?;
    }
    assert!(advance(&mut fx, reopen + 1)?.decided.is_none());
    for turn in pending(&mut fx, reopen + 1)? {
        assert_eq!(turn.actor.participation_id, pid_31);
        fail_turn(&mut fx, turn.turn_id, reopen + 1)?;
    }
    let end = selection(&fx, third)?.verification_deadline_ms;
    advance(&mut fx, end)?;
    assert_eq!(
        closed_as(&fx, third)?,
        (
            None,
            Some(OrchestratorNotSelectedReason::NoAcceptedCandidate),
            Some(true)
        )
    );
    assert_eq!(failed_rounds_now(&fx)?, 2);
    Ok(())
}

#[test]
fn dropped_candidates_reopen_at_once_uncounted_and_no_possible_candidate_stalls_at_once()
-> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    led_team(&mut fx, 1, &[11, 12, 13], Some(0))?;
    let team2 = led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    let team3 = led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    let first = replaced(&mut fx, NOW)?;
    let at = NOW + 10;
    for turn in pending(&mut fx, at)? {
        let seed = seed_of(&fx, turn.actor.participation_id)?;
        let handle = claimed(&mut fx, turn.turn_id, at)?;
        let reply = if seed == 11 {
            decline_text(handle.token())
        } else {
            stand_text(handle.token(), seed / 10)
        };
        fx.m.catalog
            .record_successor_statement_result(handle, &reply, clock(at))?;
    }
    assert!(advance(&mut fx, at + 1)?.decided.is_none());
    for turn in pending(&mut fx, at + 1)? {
        let handle = claimed(&mut fx, turn.turn_id, at + 1)?;
        let reply = verdict_text(handle.token(), None, None);
        fx.m.catalog
            .record_successor_verdict_result(handle, &reply, clock(at + 1))?;
    }
    // Both accepted candidates leave their Teams before the decision.
    on_team(&mut fx, team2, |fx| fx.remove(21, at + 1))?;
    on_team(&mut fx, team3, |fx| fx.remove(31, at + 1))?;
    advance(&mut fx, at + 2)?;
    assert_eq!(
        closed_as(&fx, first)?,
        (
            None,
            Some(OrchestratorNotSelectedReason::CandidatesDropped),
            Some(false)
        )
    );
    let view = selection(&fx, first)?;
    for (seed, rank) in [(21, 1), (31, 2)] {
        let dropped = member(&fx, &view, seed)?;
        assert_eq!(
            (dropped.result, dropped.rank, dropped.selected),
            (Some(MemberResult::Dropped), Some(rank), false)
        );
    }
    assert_eq!(failed_rounds_now(&fx)?, 0);

    // The next round is due at once; with no leader able to stand (11's
    // role is fixed, 21 and 31 lead nothing) the owner is asked at once.
    let stalled = opened(
        &advance(&mut fx, at + 3)?,
        OrchestratorSubjectKind::OwnerDecision,
    )?;
    let decision = governance(&fx)?.owner_decision.ok_or("stall")?;
    assert_eq!(
        (
            decision.decision_id,
            decision.kind,
            decision.cause,
            decision.stalled
        ),
        (
            stalled,
            OrchestratorDecisionKind::SelectionStalled,
            OrchestratorDecisionCause::NoCandidate,
            Some(OrchestratorStalledFacts {
                failed_rounds: 0,
                last_selection_id: Some(first)
            })
        )
    );
    Ok(())
}

#[test]
fn an_appointment_whose_candidates_all_went_stale_is_superseded_and_a_round_opens() -> TestResult {
    let mut fx = Fixture::open(&[11, 12, 13])?;
    let team2 = led_team(&mut fx, 2, &[21, 22, 23], Some(0))?;
    let team3 = led_team(&mut fx, 3, &[31, 32, 33], Some(1))?;
    replaced(&mut fx, NOW)?;
    let referred = round(
        &mut fx,
        &[(21, Act::Stands), (31, Act::Stands)],
        true,
        NOW + 10,
    )?;
    let appointment = opened(&referred, OrchestratorSubjectKind::OwnerDecision)?;

    // Leader 11 takes Team 1; both listed candidates leave their Teams.
    led_team(&mut fx, 1, &[11, 12, 13], Some(0))?;
    on_team(&mut fx, team2, |fx| fx.remove(21, NOW + 20))?;
    on_team(&mut fx, team3, |fx| fx.remove(31, NOW + 20))?;
    let second = opened(
        &advance(&mut fx, NOW + 21)?,
        OrchestratorSubjectKind::Selection,
    )?;
    let now = governance(&fx)?;
    assert_eq!(now.owner_decision, None);
    let superseded = now
        .history
        .decisions
        .iter()
        .find(|decision| decision.decision_id == appointment)
        .ok_or("superseded appointment")?;
    assert_eq!(superseded.state, OwnerDecisionState::Superseded);
    let view = selection(&fx, second)?;
    assert_eq!(view.round, 2);
    assert_eq!(member(&fx, &view, 11)?.candidacy, Some(Candidacy::Pending));
    assert_eq!(failed_rounds_now(&fx)?, 0);
    Ok(())
}

fn standing_lost(fx: &Fixture) -> Result<Vec<OrchestratorSignalView>, OrganizationError> {
    Ok(governance(fx)?
        .pending_signals
        .into_iter()
        .filter(|signal| signal.kind == OrchestratorSignalKind::VerifierStandingLost)
        .collect())
}

/// Team 2 of members 7, 8 and 10, led by 7 (seated with Mission 9), who
/// qualifies on Mission 100 and stands, alone, for the seat the owner
/// replaces at `now`: the owner appoints it at `now + 20`.
fn appoint_leader_7(fx: &mut Fixture, now: i64) -> TestResult {
    let team =
        fx.m.catalog
            .create_organization_team(&team_cmd(fx.org(), 2, 8, &[7, 8, 10])?)?
            .team;
    let home = std::mem::replace(&mut fx.m.team, team);
    fx.seat(9, 7)?;
    work(fx, 100, &[(7, &qualified(0))])?;
    fx.m.team = home;
    let review = ask(fx, now)?.opened.id;
    resolve(fx, review, OrchestratorResolution::Replace, None, now + 1)?;
    let referred = round(fx, &[(7, Act::Stands)], true, now + 10)?;
    let appointment = opened(&referred, OrchestratorSubjectKind::OwnerDecision)?;
    let pid_7 = fx.pid(7)?;
    resolve(
        fx,
        appointment,
        OrchestratorResolution::Appoint,
        Some(pid_7),
        now + 20,
    )?;
    Ok(())
}

#[test]
fn verifier_standing_lost_is_raised_once_per_baseline_and_each_seat_starts_its_own() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    fx.m.catalog.scan_recall_signals(clock(1_000))?;
    let now = two_picks_recalled(&mut fx)?;
    let seated = governance(&fx)?.orchestrator.seated_at_ms;
    fx.m.catalog.scan_recall_signals(clock(now + 1))?;
    let lost = standing_lost(&fx)?;
    let [signal] = lost.as_slice() else {
        return Err("one VERIFIER_STANDING_LOST".into());
    };
    let OrchestratorSignalFacts::VerifierStandingLost {
        baseline_ms,
        mistakes,
    } = &signal.facts
    else {
        return Err("standing facts".into());
    };
    assert_eq!((*baseline_ms, mistakes.len()), (seated, 2));
    fx.m.catalog.scan_recall_signals(clock(now + 2))?;
    assert_eq!(standing_lost(&fx)?, lost);

    // The owner reinstates the Orchestrator: a new baseline within the seat
    // needs two new mistakes.
    let decision = fx.governance(now + 3)?.owner_decision.ok_or("decision")?;
    fx.m.next_request += 1;
    let request = ResolveOwnerDecisionRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        team_id: fx.team_id(),
        decision_id: decision.decision_id,
        resolution: OwnerResolution::ReinstateVerifier,
    };
    fx.m.catalog
        .resolve_owner_decision(&request, clock(now + 3))?;
    let seat = governance(&fx)?.orchestrator;
    assert_eq!(
        (seat.verifier_baseline_ms, seat.verifier_mistakes),
        (now + 3, 0)
    );
    fx.m.catalog.scan_recall_signals(clock(now + 4))?;
    assert_eq!(standing_lost(&fx)?, lost);

    // A new Orchestrator starts at its own seat, not at its predecessor's
    // reinstatement, and the predecessor's signal goes with the seat.
    appoint_leader_7(&mut fx, now + 10)?;
    let after = governance(&fx)?;
    assert_eq!(after.orchestrator.actor.participation_id, fx.pid(7)?);
    assert_eq!(
        (
            after.orchestrator.verifier_baseline_ms,
            after.orchestrator.verifier_mistakes
        ),
        (now + 30, 0)
    );
    assert!(after.pending_signals.is_empty());
    fx.m.catalog.scan_recall_signals(clock(now + 31))?;
    assert!(standing_lost(&fx)?.is_empty());
    Ok(())
}
