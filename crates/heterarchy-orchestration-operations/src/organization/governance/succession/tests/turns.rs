//! Attribution guards, claims and tokens, malformed replies, turn failures
//! and the decide schedule.

use super::*;
use crate::pg_db::params;

/// Members 1-5; member 1 leads and is recalled; members 2 and 3 qualify.
/// Returns the open selection and its open time.
fn recalled_team(fx: &mut Fixture) -> Result<(Uuid, i64), Box<dyn Error>> {
    fx.seat(1, 1)?;
    work(fx, 2, &[(2, &qualified(0)), (3, &qualified(1))])?;
    let closed = recall(fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    Ok((opened(fx, closed)?, closed))
}

fn turn_state(view: &OrganizationSuccessorSelectionView, turn_id: Uuid) -> Option<TurnState> {
    view.turns
        .iter()
        .find(|turn| turn.turn_id == turn_id)
        .map(|turn| turn.state)
}

#[test]
fn acts_need_their_dispatched_turn_and_late_results_are_dropped() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    let turns = plan(&mut fx, now)?;
    let [first, second] = turns.as_slice() else {
        return Err("two statement turns".into());
    };
    let insert = "INSERT INTO ops_org_successor_statements(selection_id,participation_id,organization_id,turn_id,state,decline_reason,recorded_at_ms) VALUES(?1,?2,?3,?4,'DECLINED','No.',?5)";
    let org = fx.org().into_uuid();
    // A PENDING turn guards no act.
    let first_actor = first.actor.participation_id.into_uuid();
    let error = fx.refused(
        insert,
        params![
            selection_id.as_bytes(),
            first_actor.as_bytes(),
            org.as_bytes(),
            first.turn_id.as_bytes(),
            now
        ],
    )?;
    assert!(
        error.contains("organization successor statement"),
        "{error}"
    );
    // A DISPATCHED turn guards only its own actor's act.
    let first_turn = dispatched(&mut fx, first.turn_id, now)?;
    let second_actor = second.actor.participation_id.into_uuid();
    let error = fx.refused(
        insert,
        params![
            selection_id.as_bytes(),
            second_actor.as_bytes(),
            org.as_bytes(),
            first.turn_id.as_bytes(),
            now
        ],
    )?;
    assert!(
        error.contains("organization successor statement"),
        "{error}"
    );
    // A turn completes only with its act.
    let error = fx.refused(
        "UPDATE ops_org_governance_turns SET state='COMPLETED',reply_digest=?2,finished_at_ms=?3 WHERE turn_id=?1",
        params![first.turn_id.as_bytes(), [9_u8; 32].to_vec(), now],
    )?;
    assert!(
        error.contains("organization governance turn transition"),
        "{error}"
    );

    // Results after the statements deadline are dropped: one arrives late
    // while still DISPATCHED, the other after the phase cancelled it.
    let second_turn = dispatched(&mut fx, second.turn_id, now)?;
    let late = now + 15 * MINUTE;
    let reply = statement_text(first_turn.token(), false);
    assert_eq!(
        record_statement(&mut fx, first_turn, &reply, late)?,
        TurnRecorded::Dropped
    );
    assert!(plan(&mut fx, late)?.is_empty());
    let reply = statement_text(second_turn.token(), false);
    assert_eq!(
        record_statement(&mut fx, second_turn, &reply, late)?,
        TurnRecorded::Dropped
    );
    let view = selection(&fx, selection_id)?;
    assert!(view.statements.is_empty());
    assert_eq!(view.phase, SelectionPhase::Verification);
    assert_eq!(turn_state(&view, first.turn_id), Some(TurnState::Cancelled));
    assert_eq!(
        turn_state(&view, second.turn_id),
        Some(TurnState::Cancelled)
    );
    Ok(())
}

#[test]
fn skipped_failed_and_lost_turns_never_wedge_a_selection() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    let (two, three) = (fx.pid(2)?, fx.pid(3)?);
    let turn_of = |turns: &[PendingTurn], actor| {
        turns
            .iter()
            .find(|turn| turn.actor.participation_id == actor)
            .copied()
            .ok_or_else(|| Box::<dyn Error>::from("turn"))
    };
    let failed = TurnFailure::Failed {
        code: "RUNNER_FAILED".to_owned(),
    };
    // Member 2's runner fails; member 3's turn is lost to a restart.
    let turns = plan(&mut fx, now)?;
    let (first_two, first_three) = (turn_of(&turns, two)?, turn_of(&turns, three)?);
    let turn = dispatched(&mut fx, first_two.turn_id, now)?;
    fx.m.catalog
        .record_governance_turn_failure(turn, &failed, clock(now))?;
    dispatched(&mut fx, first_three.turn_id, now)?;
    let lost = fx.m.catalog.sweep_lost_governance_turns(clock(now + 1))?;
    assert_eq!(
        lost.iter().map(|(turn, _)| *turn).collect::<Vec<_>>(),
        [first_three.turn_id]
    );
    // Each gets exactly one more attempt.
    let turns = plan(&mut fx, now + 2)?;
    assert_eq!(
        turns.iter().map(|turn| turn.attempt).collect::<Vec<_>>(),
        [2, 2]
    );
    let (second_two, second_three) = (turn_of(&turns, two)?, turn_of(&turns, three)?);
    let turn = dispatched(&mut fx, second_two.turn_id, now + 2)?;
    fx.m.catalog
        .record_governance_turn_failure(turn, &failed, clock(now + 2))?;
    let turn = dispatched(&mut fx, second_three.turn_id, now + 2)?;
    let reply = statement_text(turn.token(), false);
    record_statement(&mut fx, turn, &reply, now + 2)?;
    // No third attempt: the statements phase is over early and the one
    // VALID statement gets its verifier turn, which is skipped.
    let turns = plan(&mut fx, now + 3)?;
    let [verdict] = turns.as_slice() else {
        return Err("one verifier turn".into());
    };
    assert_eq!(verdict.subject_id, second_three.turn_id);
    assert_eq!(
        fx.m.catalog
            .skip_governance_turn(verdict.turn_id, "PROVIDER_DISABLED", clock(now + 3))?,
        TurnRecorded::Recorded
    );
    assert!(plan(&mut fx, now + 4)?.is_empty());
    assert_eq!(
        decide(&mut fx, now + 4)?,
        Some(SelectionOutcome::NotSelected)
    );
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        member(&fx, &view, 2)?.standing,
        Some(MemberStanding::NoStatement)
    );
    assert_eq!(
        member(&fx, &view, 3)?.standing,
        Some(MemberStanding::NotAccepted)
    );
    assert_eq!(
        turn_state(&view, first_three.turn_id),
        Some(TurnState::Lost)
    );
    assert_eq!(turn_state(&view, verdict.turn_id), Some(TurnState::Skipped));
    Ok(())
}

/// Member 2 stands VALID; returns the PENDING verifier turn.
fn stood(fx: &mut Fixture, now: i64) -> Result<PendingTurn, Box<dyn Error>> {
    let two = fx.pid(2)?;
    for turn in plan(fx, now)? {
        let handle = dispatched(fx, turn.turn_id, now)?;
        let reply = if turn.actor.participation_id == two {
            statement_text(handle.token(), false)
        } else {
            decline_text(handle.token())
        };
        record_statement(fx, handle, &reply, now)?;
    }
    plan(fx, now + 1)?
        .first()
        .copied()
        .ok_or_else(|| "verifier turn".into())
}

#[test]
fn decide_waits_for_the_deadline_or_settled_turns_and_seats_atomically() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    assert_eq!(decide(&mut fx, now)?, None);
    let verdict = stood(&mut fx, now)?;
    assert_eq!(decide(&mut fx, now + 2)?, None);
    let handle = dispatched(&mut fx, verdict.turn_id, now + 2)?;
    assert_eq!(decide(&mut fx, now + 2)?, None);
    assert_eq!(selection(&fx, selection_id)?.state, SelectionState::Open);
    // A quoted line of another token is inert: the candidate is accepted.
    let reply = format!(
        "{}> CRITERION risks #{}: unmet - quoted from the statement\n",
        verdict_text(handle.token(), None, None),
        "0".repeat(32)
    );
    record_verdict(&mut fx, handle, &reply, now + 2)?;
    let before = fx.leadership()?.revision();
    assert_eq!(decide(&mut fx, now + 3)?, Some(SelectionOutcome::Selected));
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        (
            view.state,
            view.closed_at_ms,
            view.leadership_revision_after
        ),
        (SelectionState::Closed, Some(now + 3), Some(before + 1))
    );
    assert!(view.members.iter().all(|member| member.standing.is_some()));
    let leadership = fx.leadership()?;
    assert_eq!(
        (leadership.basis(), leadership.revision()),
        (OrganizationTeamLeadershipBasis::Successor, before + 1)
    );
    assert_eq!(decide(&mut fx, now + 4)?, None);
    assert_eq!(
        fx.governance(now + 4)?.successor_standing,
        SuccessorStanding::NotApplicable
    );

    // At the deadline a DISPATCHED verifier turn is cancelled by the
    // decision and its late result dropped.
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    let verdict = stood(&mut fx, now)?;
    let handle = dispatched(&mut fx, verdict.turn_id, now + 2)?;
    let deadline = selection(&fx, selection_id)?.verification_deadline_ms;
    assert_eq!(decide(&mut fx, deadline - 1)?, None);
    assert_eq!(
        decide(&mut fx, deadline)?,
        Some(SelectionOutcome::NotSelected)
    );
    let reply = verdict_text(handle.token(), None, None);
    assert_eq!(
        record_verdict(&mut fx, handle, &reply, deadline)?,
        TurnRecorded::Dropped
    );
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        turn_state(&view, verdict.turn_id),
        Some(TurnState::Cancelled)
    );
    assert_eq!(
        member(&fx, &view, 2)?.standing,
        Some(MemberStanding::NotAccepted)
    );
    Ok(())
}

#[test]
fn a_claim_hands_out_one_fresh_token_and_only_its_run_finishes_the_turn() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (_, now) = recalled_team(&mut fx)?;
    let turns = plan(&mut fx, now)?;
    let [first, second] = turns.as_slice() else {
        return Err("two statement turns".into());
    };
    let turn = dispatched(&mut fx, first.turn_id, now)?;
    let other = dispatched(&mut fx, second.turn_id, now)?;
    let hex = |token: &str| {
        token.len() == 32
            && token
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    };
    assert!(hex(turn.token()) && hex(other.token()));
    assert_ne!(turn.token(), other.token());
    assert!(!turn.token().contains(&first.turn_id.simple().to_string()));
    // The same run gets the same handle back; another run is refused.
    let again = dispatched(&mut fx, first.turn_id, now)?;
    assert_eq!(again, turn);
    let mut foreign = dispatch(first.turn_id);
    foreign.run_id = Uuid::from_u128(77);
    assert!(matches!(
        fx.m.catalog
            .claim_governance_turn(first.turn_id, &foreign, clock(now)),
        Err(OrganizationError::InvalidInput(_))
    ));
    // A dispatched turn cannot be skipped, and failure codes are checked.
    assert!(matches!(
        fx.m.catalog
            .skip_governance_turn(first.turn_id, "PROVIDER_DISABLED", clock(now)),
        Err(OrganizationError::InvalidInput(_))
    ));
    let skipped = TurnFailure::Skipped {
        code: "PROVIDER_DISABLED".to_owned(),
    };
    assert!(matches!(
        fx.m.catalog
            .record_governance_turn_failure(again, &skipped, clock(now)),
        Err(OrganizationError::InvalidInput(_))
    ));
    let unchecked = TurnFailure::Failed {
        code: "runner failed".to_owned(),
    };
    assert!(matches!(
        fx.m.catalog
            .record_governance_turn_failure(turn, &unchecked, clock(now)),
        Err(OrganizationError::InvalidInput(_))
    ));
    let turn = dispatched(&mut fx, first.turn_id, now)?;
    let reply = statement_text(turn.token(), false);
    assert_eq!(
        record_statement(&mut fx, turn, &reply, now)?,
        TurnRecorded::Recorded
    );
    assert_eq!(claim(&mut fx, first.turn_id, now)?, ClaimOutcome::Gone);
    Ok(())
}

#[test]
fn malformed_replies_are_recorded_once_and_never_retried() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    let (two, three) = (fx.pid(2)?, fx.pid(3)?);
    let mut malformed = None;
    for turn in plan(&mut fx, now)? {
        let handle = dispatched(&mut fx, turn.turn_id, now)?;
        // Member 2 answers with a token that is not the turn's.
        let reply = if turn.actor.participation_id == two {
            malformed = Some(turn.turn_id);
            statement_text(&"0".repeat(32), false)
        } else {
            statement_text(handle.token(), false)
        };
        assert_eq!(
            record_statement(&mut fx, handle, &reply, now)?,
            TurnRecorded::Recorded
        );
    }
    let turns = plan(&mut fx, now + 1)?;
    let [verdict] = turns.as_slice() else {
        return Err("only member 3's statement is judged".into());
    };
    // No line of the verifier's reply carries its token.
    let handle = dispatched(&mut fx, verdict.turn_id, now + 1)?;
    let reply = verdict_text(&"f".repeat(32), None, None);
    assert_eq!(
        record_verdict(&mut fx, handle, &reply, now + 1)?,
        TurnRecorded::Recorded
    );
    assert!(plan(&mut fx, now + 2)?.is_empty());
    assert_eq!(
        decide(&mut fx, now + 2)?,
        Some(SelectionOutcome::NotSelected)
    );
    let view = selection(&fx, selection_id)?;
    let failure = |turn_id| {
        view.turns
            .iter()
            .find(|turn| turn.turn_id == turn_id)
            .map(|turn| (turn.state, turn.failure_code.clone()))
    };
    let malformed = malformed.ok_or("member 2's turn")?;
    assert_eq!(
        failure(malformed),
        Some((TurnState::Malformed, Some("TOKEN_MISMATCH".to_owned())))
    );
    assert_eq!(
        failure(verdict.turn_id),
        Some((TurnState::Malformed, Some("NO_CRITERION_LINE".to_owned())))
    );
    assert_eq!(view.turns.len(), 3);
    let statement = view
        .statements
        .iter()
        .find(|statement| statement.turn_id == malformed)
        .ok_or("member 2's statement")?;
    assert_eq!(
        statement.invalid_reason,
        Some(StatementInvalidReason::MalformedReply)
    );
    let judged = view
        .statements
        .iter()
        .find(|statement| statement.candidate.participation_id == three)
        .ok_or("member 3's statement")?;
    assert!(
        judged.judgments.len() == 4
            && judged
                .judgments
                .iter()
                .all(|judgment| judgment.judgment == Judgment::Unobserved)
    );
    assert_eq!(
        member(&fx, &view, 2)?.standing,
        Some(MemberStanding::Invalid)
    );
    Ok(())
}

/// A run that never started puts its turn back (same attempt, new token
/// on the next claim, not before the backoff); a DISPATCHED turn past its
/// timeout and grace is LOST, and its late result is dropped.
#[test]
fn an_unstarted_run_releases_its_turn_and_an_overdue_turn_is_lost() -> TestResult {
    use heterarchy_orchestration_policy::organization_governance::succession::{
        TURN_LOST_GRACE_MS, TURN_RELEASE_BACKOFF_MS, TURN_TIMEOUT_MS,
    };
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, now) = recalled_team(&mut fx)?;
    let turns = plan(&mut fx, now)?;
    let [first, second] = turns.as_slice() else {
        return Err("two statement turns".into());
    };
    let held = dispatched(&mut fx, first.turn_id, now)?;
    // Only the counted release may put a DISPATCHED turn back.
    let error = fx.refused(
        "UPDATE ops_org_governance_turns SET state='PENDING',profile_revision=NULL,engine=NULL,model=NULL,run_id=NULL,token=NULL,prompt_digest=NULL,dispatched_at_ms=NULL WHERE turn_id=?1",
        params![first.turn_id.as_bytes()],
    )?;
    assert!(
        error.contains("organization governance turn transition"),
        "{error}"
    );
    let stale = held.token().to_owned();
    let released_at = now + 10;
    assert_eq!(
        fx.m.catalog
            .release_governance_turn(held, "CLI_BUSY", clock(released_at))?,
        TurnRecorded::Recorded
    );
    let view = selection(&fx, selection_id)?;
    let turn = view
        .turns
        .iter()
        .find(|turn| turn.turn_id == first.turn_id)
        .ok_or("released turn")?;
    assert_eq!(
        (
            turn.state,
            turn.attempt,
            turn.run_id,
            turn.release_count,
            turn.last_release_code.as_deref()
        ),
        (TurnState::Pending, 1, None, 1, Some("CLI_BUSY"))
    );
    // Not handed out or claimable again within the backoff.
    let backoff = i64::try_from(TURN_RELEASE_BACKOFF_MS)?;
    let pending = plan(&mut fx, released_at + backoff - 1)?;
    assert_eq!(
        pending.iter().map(|turn| turn.turn_id).collect::<Vec<_>>(),
        [second.turn_id]
    );
    assert_eq!(
        claim(&mut fx, first.turn_id, released_at + backoff - 1)?,
        ClaimOutcome::Deferred
    );
    let dispatched_at = released_at + backoff;
    let again = dispatched(&mut fx, first.turn_id, dispatched_at)?;
    assert_eq!(again.attempt(), 1);
    assert_ne!(again.token(), stale);

    let overdue = dispatched_at + i64::try_from(TURN_TIMEOUT_MS + TURN_LOST_GRACE_MS)?;
    assert!(
        fx.m.catalog
            .expire_overdue_governance_turns(clock(overdue - 1))?
            .is_empty()
    );
    let run_id = again.run_id();
    assert_eq!(
        fx.m.catalog
            .expire_overdue_governance_turns(clock(overdue))?,
        [(first.turn_id, run_id)]
    );
    let reply = statement_text(again.token(), false);
    assert_eq!(
        record_statement(&mut fx, again, &reply, overdue + 1)?,
        TurnRecorded::Dropped
    );
    // LOST counts as the attempt: the next one is the second.
    let next = plan(&mut fx, overdue + 2)?;
    let retry = next
        .iter()
        .find(|turn| turn.actor == first.actor)
        .ok_or("retry")?;
    assert_eq!(retry.attempt, 2);
    Ok(())
}
