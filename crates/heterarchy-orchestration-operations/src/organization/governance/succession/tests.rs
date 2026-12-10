//! Contract tests of the successor selection, with an injected clock and
//! fabricated raw replies, carrying the token the claim handed out, passed
//! straight to the store functions. Work comes from real DECIDED Missions;
//! leaders are seated through the merit loop and removed through the recall
//! motion.

mod guards;
pub(in crate::organization::governance) mod rounds;
mod turns;

use std::collections::BTreeMap;
use std::error::Error;

use forge_domain::TimestampMillis;
use heterarchy_orchestration_policy::organization_governance::succession::SuccessorCriterion;
use serde_json::json;
use uuid::Uuid;

use super::super::super::mission::tests::{mission_id, obligation_id};
use super::super::super::tests::TestResult;
use super::super::super::types::{
    OrganizationTeamLeadershipBasis, OrganizationTeamLeadershipState,
};
use super::super::BallotChoice;
use super::super::tests::{Fixture, HOUR, WINDOW};
use super::super::types::MotionOutcome;
use super::*;
use crate::WorkspaceParticipationId;

/// Every member formed with the Team has tenure by then.
pub(in crate::organization::governance) const RECALL_AT: i64 = 2 * HOUR;
pub(super) const MINUTE: i64 = 60_000;
const EVIDENCE: &str = "Cites mission 2 and its first obligation.";

pub(super) fn clock(now_ms: i64) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || TimestampMillis::new(now_ms).map_err(|_| OperationsError::Bounds("test clock"))
}

/// Mission `mission` of the Team, decided with no candidates: per member,
/// `(stars, accepted)` obligations numbered `mission * 100 + 1..`.
pub(in crate::organization::governance) fn work(
    fx: &mut Fixture,
    mission: u128,
    members: &[(u128, &[(u64, bool)])],
) -> TestResult {
    let mut obligations = Vec::new();
    let mut outcomes = Vec::new();
    for (seed, items) in members {
        for (stars, accepted) in *items {
            let obligation = mission * 100 + 1 + u128::try_from(obligations.len())?;
            obligations.push((obligation, *seed, *stars));
            outcomes.push((obligation, *accepted));
        }
    }
    fx.m.started(mission, &obligations, &[])?;
    for (obligation, accepted) in outcomes {
        if accepted {
            fx.m.accepted(mission, obligation)?;
        } else {
            fx.m.unfulfilled(mission, obligation)?;
        }
    }
    fx.m.evaluate(mission, None)?;
    Ok(())
}

/// Five accepted obligations, two of them difficult, then `failed` failed
/// 1-star obligations: 13 / (13 + failed).
pub(in crate::organization::governance) fn qualified(failed: usize) -> Vec<(u64, bool)> {
    let mut items = vec![(5, true), (5, true), (1, true), (1, true), (1, true)];
    items.extend(std::iter::repeat_n((1, false), failed));
    items
}

/// Recall the ACTIVE leader with an owner-requested motion `motion` at
/// `now`: every listed voter votes yes, the others abstain. Returns the
/// close time.
pub(in crate::organization::governance) fn recall(
    fx: &mut Fixture,
    motion: u128,
    voters: &[u128],
    now: i64,
) -> Result<i64, Box<dyn Error>> {
    fx.open_recall(motion, now)?;
    let ballots: Vec<_> = (1..=8)
        .map(|seed| {
            let choice = if voters.contains(&seed) {
                BallotChoice::Yes
            } else {
                BallotChoice::Abstain
            };
            (seed, choice)
        })
        .collect();
    fx.votes(&ballots, now)?;
    let closed = fx.close(now + 1)?.ok_or("recall still open")?;
    assert_eq!(closed.outcome, MotionOutcome::Recalled);
    Ok(now + 1)
}

pub(in crate::organization::governance) fn open_due(
    fx: &mut Fixture,
    now: i64,
) -> Result<SuccessorStep, OrganizationError> {
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog
        .open_due_successor_selection(org, team, clock(now))
}

pub(in crate::organization::governance) fn opened(
    fx: &mut Fixture,
    now: i64,
) -> Result<Uuid, Box<dyn Error>> {
    match open_due(fx, now)? {
        SuccessorStep::Opened { selection_id } => Ok(selection_id),
        SuccessorStep::Idle(standing) => {
            Err(format!("expected an opened selection, got {standing:?}").into())
        }
    }
}

pub(super) fn plan(fx: &mut Fixture, now: i64) -> Result<Vec<PendingTurn>, OrganizationError> {
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog
        .plan_successor_turns(org, team, clock(now))
        .map(|plan| plan.pending)
}

pub(super) fn decide(
    fx: &mut Fixture,
    now: i64,
) -> Result<Option<SelectionOutcome>, OrganizationError> {
    let (org, team) = (fx.org(), fx.team_id());
    fx.m.catalog
        .decide_due_successor_selection(org, team, clock(now))
        .map(|decision| decision.map(|decision| decision.outcome))
}

pub(in crate::organization::governance) fn dispatch(turn_id: Uuid) -> TurnDispatch {
    TurnDispatch {
        profile_revision: 1,
        engine: "codex".to_owned(),
        model: None,
        run_id: Uuid::new_v5(&turn_id, b"run"),
        prompt_digest: [7; 32],
    }
}

pub(super) fn claim(
    fx: &mut Fixture,
    turn_id: Uuid,
    now: i64,
) -> Result<ClaimOutcome, OrganizationError> {
    fx.m.catalog
        .claim_governance_turn(turn_id, &dispatch(turn_id), clock(now))
}

/// The handle of a turn this claim dispatches.
pub(super) fn dispatched(
    fx: &mut Fixture,
    turn_id: Uuid,
    now: i64,
) -> Result<DispatchedTurn, Box<dyn Error>> {
    match claim(fx, turn_id, now)? {
        ClaimOutcome::Claimed(turn) => Ok(*turn),
        other => Err(format!("expected a claimed turn, got {other:?}").into()),
    }
}

pub(super) fn record_statement(
    fx: &mut Fixture,
    turn: DispatchedTurn,
    reply: &str,
    now: i64,
) -> Result<TurnRecorded, OrganizationError> {
    fx.m.catalog
        .record_successor_statement_result(turn, reply, clock(now))
}

pub(super) fn record_verdict(
    fx: &mut Fixture,
    turn: DispatchedTurn,
    reply: &str,
    now: i64,
) -> Result<TurnRecorded, OrganizationError> {
    fx.m.catalog
        .record_successor_verdict_result(turn, reply, clock(now))
}

fn fenced(body: &serde_json::Value) -> String {
    format!("My statement follows.\n```json\n{body}\n```\n")
}

/// A standing reply citing mission 2 and, unless `missions_only`, its
/// first obligation.
pub(super) fn statement_text(token: &str, missions_only: bool) -> String {
    let mut citations = vec![mission_id(2).to_string()];
    if !missions_only {
        citations.push(obligation_id(201).to_string());
    }
    fenced(&json!({
        "token": token,
        "stand": true,
        "sections": {
            "goal": "Ship mission 2's capability as accepted.",
            "plan": "Finish the open obligations of mission 2 first.",
            "risks": "Review load; pair every review.",
            "handover": "The open obligation list from the records.",
        },
        "citations": citations,
    }))
}

pub(in crate::organization::governance) fn decline_text(token: &str) -> String {
    fenced(&json!({
        "token": token,
        "stand": false,
        "declineReason": "Not ready to lead this Team yet.",
    }))
}

/// A verifier reply: every criterion met with evidence except `unmet`
/// (judged unmet) and `bare` (met without evidence).
pub(in crate::organization::governance) fn verdict_text(
    token: &str,
    unmet: Option<SuccessorCriterion>,
    bare: Option<SuccessorCriterion>,
) -> String {
    [
        (SuccessorCriterion::Goal, "goal"),
        (SuccessorCriterion::Plan, "plan"),
        (SuccessorCriterion::Risks, "risks"),
        (SuccessorCriterion::Handover, "handover"),
    ]
    .into_iter()
    .map(|(criterion, name)| {
        if Some(criterion) == unmet {
            format!("CRITERION {name} #{token}: unmet - {EVIDENCE}\n")
        } else if Some(criterion) == bare {
            format!("CRITERION {name} #{token}: met\n")
        } else {
            format!("CRITERION {name} #{token}: met - {EVIDENCE}\n")
        }
    })
    .collect()
}

/// How a member acts in one round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::organization::governance) enum Act {
    Accepted,
    Unmet,
    Unobserved,
    Declines,
    CitesMissionsOnly,
}

pub(super) fn seed_of(
    fx: &Fixture,
    participation_id: WorkspaceParticipationId,
) -> Result<u128, Box<dyn Error>> {
    (1..=8)
        .find(|seed| fx.pid(*seed).is_ok_and(|pid| pid == participation_id))
        .ok_or_else(|| "member seed".into())
}

/// One round of the OPEN selection at `now`: every statement turn acted
/// as listed, then every verifier turn; decided at `now + 2`.
pub(in crate::organization::governance) fn round(
    fx: &mut Fixture,
    acts: &[(u128, Act)],
    now: i64,
) -> Result<Option<SelectionOutcome>, Box<dyn Error>> {
    let acts: BTreeMap<u128, Act> = acts.iter().copied().collect();
    let mut by_statement = BTreeMap::new();
    for turn in plan(fx, now)? {
        let act = acts
            .get(&seed_of(fx, turn.actor.participation_id)?)
            .copied()
            .ok_or("unlisted member")?;
        let handle = dispatched(fx, turn.turn_id, now)?;
        let reply = match act {
            Act::Declines => decline_text(handle.token()),
            Act::CitesMissionsOnly => statement_text(handle.token(), true),
            _ => statement_text(handle.token(), false),
        };
        assert_eq!(
            record_statement(fx, handle, &reply, now)?,
            TurnRecorded::Recorded
        );
        by_statement.insert(turn.turn_id, act);
    }
    for turn in plan(fx, now + 1)? {
        let act = by_statement
            .get(&turn.subject_id)
            .copied()
            .ok_or("verifier turn without statement")?;
        let handle = dispatched(fx, turn.turn_id, now + 1)?;
        let token = handle.token();
        let reply = match act {
            Act::Unmet => verdict_text(token, Some(SuccessorCriterion::Risks), None),
            Act::Unobserved => verdict_text(token, None, Some(SuccessorCriterion::Plan)),
            _ => verdict_text(token, None, None),
        };
        record_verdict(fx, handle, &reply, now + 1)?;
    }
    Ok(decide(fx, now + 2)?)
}

pub(in crate::organization::governance) fn selection(
    fx: &Fixture,
    selection_id: Uuid,
) -> Result<OrganizationSuccessorSelectionView, OrganizationError> {
    fx.m.catalog
        .organization_successor_selection(fx.org(), fx.team_id(), selection_id)
}

pub(in crate::organization::governance) fn member(
    fx: &Fixture,
    view: &OrganizationSuccessorSelectionView,
    seed: u128,
) -> Result<SuccessorSelectionMember, Box<dyn Error>> {
    let participation_id = fx.pid(seed)?;
    view.members
        .iter()
        .find(|member| member.member.participation_id == participation_id)
        .copied()
        .ok_or_else(|| "selection member".into())
}

/// Members 1-7; member 1 leads. Member 2 qualifies (13/18); 3 has only
/// easy work, 4 too little, 7 a rate below 30%; member 5's work is only in
/// mission 3, member 6's predates its rejoin.
fn qualification_history(fx: &mut Fixture) -> TestResult {
    fx.seat(1, 1)?;
    let mut below_rate = vec![(4, true), (4, true), (1, true), (1, true), (1, true)];
    below_rate.extend([
        (5, false),
        (5, false),
        (5, false),
        (5, false),
        (5, false),
        (1, false),
    ]);
    let mut member_2 = qualified(0);
    member_2.push((5, false));
    work(
        fx,
        2,
        &[
            (2, &member_2),
            (3, &[(1, true); 9]),
            (4, &[(5, true), (5, true), (4, true), (4, true)]),
            (7, &below_rate),
        ],
    )?;
    work(fx, 3, &[(5, &[(5, true); 5])])?;
    work(fx, 4, &[(6, &qualified(0))])?;
    fx.remove(6, 40_000)?;
    fx.add(6, 40_000)?;
    Ok(())
}

/// Mission 3's plan turns out to carry a 7-star obligation: a legacy plan.
/// Written after the recall, whose eligibility snapshot it would break.
fn make_mission_3_legacy(fx: &Fixture) -> TestResult {
    let connection = &fx.m.catalog.connection;
    connection.execute_batch_raw(
        "ALTER TABLE ops_org_mission_obligations DISABLE TRIGGER ops_org_mission_obligations_immutable_update",
    )?;
    connection.execute(
        "UPDATE ops_org_mission_obligations SET weight=7 WHERE obligation_id=?1",
        crate::pg_db::params![obligation_id(301).as_bytes()],
    )?;
    connection.execute_batch_raw(
        "ALTER TABLE ops_org_mission_obligations ENABLE TRIGGER ops_org_mission_obligations_immutable_update",
    )?;
    Ok(())
}

#[test]
fn qualification_needs_difficult_counting_work_of_the_current_membership() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6, 7])?;
    qualification_history(&mut fx)?;
    assert_eq!(
        open_due(&mut fx, RECALL_AT)?,
        SuccessorStep::Idle(SuccessorStanding::NotApplicable)
    );
    let closed = recall(&mut fx, 1, &[2, 3, 4, 5, 6, 7], RECALL_AT)?;
    make_mission_3_legacy(&fx)?;
    let first = opened(&mut fx, closed)?;
    let view = selection(&fx, first)?;
    let reasons = (1..=7)
        .map(|seed| Ok(member(&fx, &view, seed)?.disqualified_reason))
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    assert_eq!(
        reasons,
        [
            Some(DisqualifiedReason::ExcludedIncumbent),
            None,
            Some(DisqualifiedReason::NoHighDifficultyWork),
            Some(DisqualifiedReason::BelowMinimumWork),
            Some(DisqualifiedReason::NotEvaluable),
            Some(DisqualifiedReason::NotEvaluable),
            Some(DisqualifiedReason::BelowMinimumRate),
        ]
    );
    let qualified = member(&fx, &view, 2)?;
    assert_eq!(
        (
            qualified.accepted_count,
            qualified.high_difficulty_accepted_count,
            qualified.accepted_weight,
            qualified.assigned_weight
        ),
        (5, 2, 13, 18)
    );
    assert_eq!(view.verifier.participation_id, fx.m.orchestrator());
    assert_eq!(
        view.excluded.map(|excluded| excluded.participation_id),
        Some(fx.pid(1)?)
    );
    // The round lapses without a statement; the next round of the same
    // leadership revision still excludes the incumbent.
    let deadline = view.verification_deadline_ms;
    assert_eq!(
        decide(&mut fx, deadline)?,
        Some(SelectionOutcome::NotSelected)
    );
    let second = opened(&mut fx, deadline + HOUR)?;
    let view = selection(&fx, second)?;
    assert_eq!(view.round, 2);
    assert_eq!(
        member(&fx, &view, 1)?.disqualified_reason,
        Some(DisqualifiedReason::ExcludedIncumbent)
    );
    Ok(())
}

#[test]
fn the_difficulty_weighted_cumulative_rate_ranks_and_an_exact_tie_selects_nobody() -> TestResult {
    // Across two Missions, member 2 succeeds more often (7 of 8) on easy
    // work (13/18); member 3 less often (5 of 8) on hard work (23/30).
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    let easy: &[(u64, bool)] = &[
        (1, true),
        (1, true),
        (1, true),
        (1, true),
        (1, true),
        (4, true),
    ];
    let hard: &[(u64, bool)] = &[(5, true), (5, true), (5, false), (1, false)];
    work(&mut fx, 2, &[(2, easy), (3, hard)])?;
    let easy: &[(u64, bool)] = &[(4, true), (5, false)];
    let hard: &[(u64, bool)] = &[(5, true), (4, true), (4, true), (1, false)];
    work(&mut fx, 3, &[(2, easy), (3, hard)])?;
    let closed = recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    let selection_id = opened(&mut fx, closed)?;
    let outcome = round(&mut fx, &[(2, Act::Accepted), (3, Act::Accepted)], closed)?;
    assert_eq!(outcome, Some(SelectionOutcome::Selected));
    let view = selection(&fx, selection_id)?;
    let winner = member(&fx, &view, 3)?;
    assert_eq!((winner.accepted_weight, winner.assigned_weight), (23, 30));
    assert!(winner.selected);
    assert_eq!(
        member(&fx, &view, 2)?.standing,
        Some(MemberStanding::Accepted)
    );
    let leadership = fx.leadership()?;
    assert_eq!(
        (leadership.state(), leadership.basis()),
        (
            OrganizationTeamLeadershipState::Active,
            OrganizationTeamLeadershipBasis::Successor
        )
    );
    assert_eq!(
        leadership.leader().map(|leader| leader.participation_id),
        Some(fx.pid(3)?)
    );

    // Equal rate and equal density: nobody is selected.
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    work(&mut fx, 2, &[(2, &qualified(1)), (3, &qualified(1))])?;
    let closed = recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    let selection_id = opened(&mut fx, closed)?;
    let outcome = round(&mut fx, &[(2, Act::Accepted), (3, Act::Accepted)], closed)?;
    assert_eq!(outcome, Some(SelectionOutcome::NotSelected));
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        view.not_selected_reason,
        Some(SelectionNotSelectedReason::ExactTie)
    );
    assert!(member(&fx, &view, 2)?.tied && member(&fx, &view, 3)?.tied);
    assert_eq!(
        fx.leadership()?.state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    Ok(())
}

#[test]
fn only_four_met_criteria_accept_and_declined_or_invalid_statements_are_never_judged() -> TestResult
{
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    fx.seat(1, 1)?;
    work(
        &mut fx,
        2,
        &[(2, &qualified(0)), (3, &qualified(1)), (4, &qualified(2))],
    )?;
    work(&mut fx, 3, &[(5, &qualified(3)), (6, &qualified(4))])?;
    let closed = recall(&mut fx, 1, &[2, 3, 4, 5, 6], RECALL_AT)?;
    let selection_id = opened(&mut fx, closed)?;
    let acts = [
        (2, Act::Unobserved),
        (3, Act::Unmet),
        (4, Act::Declines),
        (5, Act::CitesMissionsOnly),
        (6, Act::Accepted),
    ];
    assert_eq!(
        round(&mut fx, &acts, closed)?,
        Some(SelectionOutcome::Selected)
    );
    let view = selection(&fx, selection_id)?;
    let standings = (2..=6)
        .map(|seed| Ok(member(&fx, &view, seed)?.standing))
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    assert_eq!(
        standings,
        [
            Some(MemberStanding::NotAccepted),
            Some(MemberStanding::NotAccepted),
            Some(MemberStanding::Declined),
            Some(MemberStanding::Invalid),
            Some(MemberStanding::Accepted),
        ]
    );
    assert!(member(&fx, &view, 6)?.selected);
    let verdict_turns = view
        .turns
        .iter()
        .filter(|turn| turn.subject_kind == TurnSubjectKind::SuccessorVerdict)
        .count();
    assert_eq!(verdict_turns, 3);
    let statement = |seed| {
        let participation_id = fx.pid(seed)?;
        view.statements
            .iter()
            .find(|statement| statement.candidate.participation_id == participation_id)
            .cloned()
            .ok_or_else(|| Box::<dyn Error>::from("statement"))
    };
    let declined = statement(4)?;
    assert_eq!(
        declined.decline_reason.as_deref(),
        Some("Not ready to lead this Team yet.")
    );
    assert!(declined.judgments.is_empty());
    let invalid = statement(5)?;
    assert_eq!(
        invalid.invalid_reason,
        Some(StatementInvalidReason::BadCitation)
    );
    assert!(invalid.judgments.is_empty());
    let unobserved = statement(2)?;
    assert_eq!(
        unobserved
            .judgments
            .iter()
            .map(|judgment| judgment.judgment)
            .collect::<Vec<_>>(),
        [
            Judgment::Met,
            Judgment::Unobserved,
            Judgment::Met,
            Judgment::Met
        ]
    );
    Ok(())
}

#[test]
fn nothing_opens_when_nobody_qualifies() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    work(
        &mut fx,
        2,
        &[(2, &[(5, true), (5, true), (1, true), (1, true)])],
    )?;
    let closed = recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    assert_eq!(
        open_due(&mut fx, closed)?,
        SuccessorStep::Idle(SuccessorStanding::NoQualifiedMember)
    );
    let governance = fx.governance(closed + HOUR)?;
    assert_eq!(
        governance.successor_standing,
        SuccessorStanding::NoQualifiedMember
    );
    assert!(governance.selections.is_empty() && governance.open_selection.is_none());
    assert_eq!(governance.owner_decision, None);
    assert_eq!(decide(&mut fx, closed + HOUR)?, None);
    Ok(())
}
