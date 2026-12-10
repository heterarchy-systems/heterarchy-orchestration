//! Rounds, the reopen rule, owner decisions and the verifier replacement.

use super::super::super::super::tests::team_cmd;
use super::*;

/// Members 1-5; member 1 leads and is recalled; only member 2 qualifies.
/// Returns the recall close time.
fn one_candidate(fx: &mut Fixture) -> Result<i64, Box<dyn Error>> {
    fx.seat(1, 1)?;
    work(fx, 2, &[(2, &qualified(0))])?;
    recall(fx, 1, &[2, 3, 4, 5], RECALL_AT)
}

/// Open a round at `now` in which member 2 declines; returns its close.
fn declined_round(fx: &mut Fixture, now: i64) -> Result<i64, Box<dyn Error>> {
    opened(fx, now)?;
    let outcome = round(fx, &[(2, Act::Declines)], now)?;
    assert_eq!(outcome, Some(SelectionOutcome::NotSelected));
    Ok(now + 2)
}

fn resolve(
    fx: &mut Fixture,
    decision_id: Uuid,
    resolution: OwnerResolution,
    now: i64,
) -> Result<OwnerDecisionReceipt, OrganizationError> {
    fx.m.next_request += 1;
    let request = ResolveOwnerDecisionRequest {
        request_id: Uuid::from_u128(fx.m.next_request),
        organization_id: fx.org(),
        team_id: fx.team_id(),
        decision_id,
        resolution,
    };
    fx.m.catalog.resolve_owner_decision(&request, clock(now))
}

fn open_decision(fx: &Fixture, now: i64) -> Result<OrganizationOwnerDecisionView, Box<dyn Error>> {
    let governance = fx.governance(now)?;
    assert_eq!(
        governance.successor_standing,
        SuccessorStanding::OwnerDecisionOpen
    );
    governance
        .owner_decision
        .ok_or_else(|| "open owner decision".into())
}

const fn idle(standing: SuccessorStanding) -> SuccessorStep {
    SuccessorStep::Idle(standing)
}

#[test]
fn rounds_reopen_on_new_inputs_or_after_an_hour_and_the_third_failure_asks_the_owner() -> TestResult
{
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let mut now = one_candidate(&mut fx)?;
    now = declined_round(&mut fx, now)?;
    assert_eq!(
        open_due(&mut fx, now + 1)?,
        idle(SuccessorStanding::WaitingReopen)
    );
    let waiting = fx.governance(now + 1)?;
    assert_eq!(
        (waiting.successor_standing, waiting.successor_waiting),
        (
            SuccessorStanding::WaitingReopen,
            Some(SuccessorWaiting {
                reason: SuccessorWaitingReason::ReopenTimer,
                reopen_at_ms: Some(now + HOUR),
            })
        )
    );
    fx.remove(5, now + 2)?;
    now = declined_round(&mut fx, now + 3)?;
    assert_eq!(
        open_due(&mut fx, now + HOUR - 1)?,
        idle(SuccessorStanding::WaitingReopen)
    );
    now = declined_round(&mut fx, now + HOUR)?;
    let first = open_decision(&fx, now)?;
    assert_eq!(
        (first.kind, first.state),
        (
            OwnerDecisionKind::SuccessorSelectionStalled,
            OwnerDecisionState::Open
        )
    );
    assert_eq!(
        open_due(&mut fx, now + 2 * HOUR)?,
        idle(SuccessorStanding::OwnerDecisionOpen)
    );

    // RETRY reopens at once.
    resolve(&mut fx, first.decision_id, OwnerResolution::Retry, now + 1)?;
    let retried = opened(&mut fx, now + 2)?;
    assert_eq!(selection(&fx, retried)?.round, 4);
    Ok(())
}

/// Three declined rounds, the third asking the owner; returns the open
/// decision and the last close.
fn stalled(fx: &mut Fixture) -> Result<(OrganizationOwnerDecisionView, i64), Box<dyn Error>> {
    let mut now = one_candidate(fx)?;
    for _ in 0..3 {
        now = declined_round(fx, now)? + HOUR;
    }
    Ok((open_decision(fx, now)?, now))
}

/// At most one owner decision is OPEN per Team: a second one is refused,
/// and a missing verifier supersedes the stalled-selection decision.
#[test]
fn a_missing_verifier_supersedes_a_stall_and_one_decision_stays_open() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (stall, now) = stalled(&mut fx)?;
    let (org, team) = (fx.org().into_uuid(), fx.team_id());
    let revision = i64::try_from(stall.leadership_revision_at_open)?;
    let error = fx.refused(
        "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opened_at_ms) VALUES(?1,?2,?3,'VERIFIER_UNAVAILABLE',1,'OPEN',?4,?5)",
        crate::pg_db::params![
            Uuid::from_u128(77).as_bytes(),
            org.as_bytes(),
            team.as_bytes(),
            revision,
            now
        ],
    )?;
    assert!(error.contains("open_team_idx"), "{error}");
    // The Orchestrator's profile retires (the Profile catalog shares the
    // schema in production); no other leader can verify.
    let connection = &fx.m.catalog.connection;
    connection.execute(
        "CREATE TABLE agent_profiles(profile_id BLOB NOT NULL, lifecycle_state INTEGER NOT NULL)",
        crate::pg_db::params![],
    )?;
    connection.execute(
        "INSERT INTO agent_profiles(profile_id,lifecycle_state) SELECT agent_profile_id,3 FROM ops_workspace_participations WHERE participation_id=?1",
        crate::pg_db::params![fx.m.orchestrator().into_uuid().as_bytes()],
    )?;
    // Until the driver opens the verifier decision, the stall it replaces
    // is still shown (any OPEN decision is) but no longer the owner's to
    // answer.
    let due = fx.governance(now + 1)?;
    assert_eq!(
        (
            due.successor_standing,
            due.owner_decision.map(|decision| decision.decision_id)
        ),
        (SuccessorStanding::OwnerDecisionDue, Some(stall.decision_id))
    );
    assert!(matches!(
        resolve(&mut fx, stall.decision_id, OwnerResolution::Retry, now + 1),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotOpen
        ))
    ));
    assert_eq!(
        open_due(&mut fx, now + 1)?,
        idle(SuccessorStanding::OwnerDecisionOpen)
    );
    let decision = open_decision(&fx, now + 1)?;
    assert_eq!(decision.kind, OwnerDecisionKind::VerifierUnavailable);
    assert!(matches!(
        resolve(&mut fx, stall.decision_id, OwnerResolution::Retry, now + 1),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotOpen
        ))
    ));
    Ok(())
}

/// The kinds of the Team's OPEN owner decisions.
fn open_kinds(fx: &Fixture) -> Result<Option<String>, Box<dyn Error>> {
    Ok(fx.m.catalog.connection.query_row(
        "SELECT string_agg(kind,',') FROM ops_org_owner_decisions WHERE state='OPEN'",
        crate::pg_db::params![],
        |row| row.get(0),
    )?)
}

/// A round in which no turn reached a runner closes `NOT_SELECTED` without
/// counting toward the owner; when the third counted round closes while a
/// decision of another kind is OPEN, the stall yields to it.
#[test]
fn unstarted_rounds_never_stall_and_a_stall_yields_to_an_open_decision() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let mut now = one_candidate(&mut fx)?;
    for _ in 0..3 {
        opened(&mut fx, now)?;
        assert_eq!(plan(&mut fx, now)?.len(), 1);
        // The statement turn is never claimed (no runner, or no slot).
        assert_eq!(
            decide(&mut fx, now + HOUR)?,
            Some(SelectionOutcome::NotSelected)
        );
        now += 2 * HOUR;
    }
    assert_eq!(open_kinds(&fx)?, None);
    now = declined_round(&mut fx, now)? + HOUR;
    now = declined_round(&mut fx, now)? + HOUR;
    opened(&mut fx, now)?;
    fx.m.catalog.connection.execute(
        "INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opened_at_ms) SELECT ?1,organization_id,team_id,'VERIFIER_UNAVAILABLE',1,'OPEN',leadership_revision_at_open,?2 FROM ops_org_successor_selections WHERE state='OPEN'",
        crate::pg_db::params![Uuid::from_u128(78).as_bytes(), now],
    )?;
    assert_eq!(
        round(&mut fx, &[(2, Act::Declines)], now)?,
        Some(SelectionOutcome::NotSelected)
    );
    assert_eq!(open_kinds(&fx)?.as_deref(), Some("VERIFIER_UNAVAILABLE"));
    Ok(())
}

#[test]
fn keep_orchestrator_reopens_only_on_new_inputs_and_never_asks_again_at_that_revision() -> TestResult
{
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (decision, mut now) = stalled(&mut fx)?;
    let kept = resolve(
        &mut fx,
        decision.decision_id,
        OwnerResolution::KeepOrchestrator,
        now,
    )?;
    assert_eq!(kept.decision.state, OwnerDecisionState::Resolved);
    assert!(matches!(
        resolve(&mut fx, decision.decision_id, OwnerResolution::Retry, now),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotOpen
        ))
    ));
    assert_eq!(
        open_due(&mut fx, now + 5 * HOUR)?,
        idle(SuccessorStanding::WaitingReopen)
    );
    assert_eq!(
        fx.governance(now + 5 * HOUR)?.successor_waiting,
        Some(SuccessorWaiting {
            reason: SuccessorWaitingReason::OrchestratorKept,
            reopen_at_ms: None,
        })
    );
    // Each change of the inputs reopens once; no timer does, and the
    // failures after the answer never reach the owner again.
    for change in 0..3 {
        now += 5 * HOUR;
        if change % 2 == 0 {
            fx.remove(5, now)?;
        } else {
            fx.add(5, now)?;
        }
        now = declined_round(&mut fx, now + 1)?;
        assert_eq!(
            open_due(&mut fx, now + 2 * HOUR)?,
            idle(SuccessorStanding::WaitingReopen)
        );
    }
    let governance = fx.governance(now + 2 * HOUR)?;
    assert_eq!(
        (governance.owner_decision, governance.selections.len()),
        (None, 6)
    );
    Ok(())
}

#[test]
fn retirement_voids_the_open_selection_and_supersedes_the_owner_decision() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (decision, now) = stalled(&mut fx)?;
    fx.retire()?;
    assert_eq!(
        open_due(&mut fx, now)?,
        idle(SuccessorStanding::NotApplicable)
    );
    assert_eq!(fx.governance(now)?.owner_decision, None);
    assert!(matches!(
        resolve(&mut fx, decision.decision_id, OwnerResolution::Retry, now),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotOpen
        ))
    ));

    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let now = one_candidate(&mut fx)?;
    let selection_id = opened(&mut fx, now)?;
    assert_eq!(plan(&mut fx, now)?.len(), 1);
    fx.retire()?;
    assert!(plan(&mut fx, now + 1)?.is_empty());
    assert_eq!(decide(&mut fx, now + 1)?, Some(SelectionOutcome::Voided));
    let view = selection(&fx, selection_id)?;
    assert_eq!(view.void_reason, Some(SelectionVoidReason::TeamRetired));
    assert!(
        view.turns
            .iter()
            .all(|turn| turn.state == TurnState::Cancelled)
    );
    Ok(())
}

/// Members 1-6; the Orchestrator verifies two successors and both are
/// recalled. Returns the second recall's close, when the owner is asked.
pub(in crate::organization::governance) fn two_picks_recalled(
    fx: &mut Fixture,
) -> Result<i64, Box<dyn Error>> {
    fx.seat(1, 1)?;
    work(
        fx,
        2,
        &[(2, &qualified(0)), (3, &qualified(1)), (4, &qualified(2))],
    )?;
    let mut now = recall(fx, 1, &[2, 3, 4, 5, 6], RECALL_AT)?;
    opened(fx, now)?;
    let acts = [(2, Act::Accepted), (3, Act::Declines), (4, Act::Declines)];
    assert_eq!(round(fx, &acts, now)?, Some(SelectionOutcome::Selected));
    now = recall(fx, 2, &[1, 3, 4, 5, 6], now + 2)?;
    opened(fx, now)?;
    let acts = [(3, Act::Accepted), (4, Act::Declines)];
    assert_eq!(round(fx, &acts, now)?, Some(SelectionOutcome::Selected));
    now = recall(fx, 3, &[1, 2, 4, 5, 6], now + 2)?;
    // No verifier is left: the owner is asked and nothing opens.
    assert_eq!(
        open_due(fx, now)?,
        idle(SuccessorStanding::OwnerDecisionOpen)
    );
    assert_eq!(fx.governance(now)?.open_selection, None);
    Ok(now)
}

#[test]
fn a_verifier_whose_two_picks_were_recalled_is_replaced_by_another_teams_leader() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    let now = two_picks_recalled(&mut fx)?;
    let decision = open_decision(&fx, now)?;
    assert_eq!(decision.kind, OwnerDecisionKind::VerifierUnavailable);
    assert!(matches!(
        resolve(&mut fx, decision.decision_id, OwnerResolution::Retry, now),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotResolvable
        ))
    ));

    // The leader of another Team becomes available and verifies instead;
    // the decision no longer applies.
    let other =
        fx.m.catalog
            .create_organization_team(&team_cmd(fx.org(), 2, 8, &[7, 8, 10])?)?
            .team;
    let own = std::mem::replace(&mut fx.m.team, other);
    fx.seat(9, 7)?;
    fx.m.team = own;
    let selection_id = opened(&mut fx, now + 1)?;
    let view = selection(&fx, selection_id)?;
    assert_eq!(view.verifier.participation_id, fx.pid(7)?);
    assert!(matches!(
        resolve(
            &mut fx,
            decision.decision_id,
            OwnerResolution::KeepOrchestrator,
            now + 1
        ),
        Err(OrganizationError::Governance(
            OrganizationGovernanceRejection::OwnerDecisionNotOpen
        ))
    ));
    Ok(())
}

#[test]
fn reinstate_verifier_lets_the_orchestrator_verify_again() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    let now = two_picks_recalled(&mut fx)?;
    let decision = open_decision(&fx, now)?;
    let reinstated = resolve(
        &mut fx,
        decision.decision_id,
        OwnerResolution::ReinstateVerifier,
        now + 1,
    )?;
    assert_eq!(
        reinstated.decision.resolution,
        Some(OwnerResolution::ReinstateVerifier)
    );
    let selection_id = opened(&mut fx, now + 2)?;
    assert_eq!(
        selection(&fx, selection_id)?.verifier.participation_id,
        fx.m.orchestrator()
    );
    Ok(())
}
