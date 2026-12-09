//! Store guards: verifier turns and judgments need a COMPLETED VALID
//! statement and the frozen verifier; SUCCESSOR leadership needs a closed
//! SELECTED selection; no new successor election opens; a legacy elected
//! leader stays recallable.

use super::super::super::tests::motion_id;
use super::*;
use crate::pg_db::params;

const INSERT_VERDICT_TURN: &str = "INSERT INTO ops_org_governance_turns(turn_id,organization_id,team_id,selection_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,created_at_ms) VALUES(?1,?2,?3,?4,'SUCCESSOR_VERDICT',?5,?6,?7,1,'PENDING',?8)";
const INSERT_JUDGMENT: &str = "INSERT INTO ops_org_successor_judgments(statement_turn_id,criterion,selection_id,organization_id,verdict_turn_id,verifier_participation_id,judgment,evidence,recorded_at_ms) VALUES(?1,'GOAL',?2,?3,?4,?5,'MET','Cites mission 2.',?6)";

/// Members 1-5; member 1 is recalled and members 2-4 qualify. Member 2
/// stands, member 3 declines, and member 4's VALID statement is written
/// beside its turn, which a restart then loses. Returns the selection, the
/// statement turns of members 2-4 and the statements deadline.
fn three_statements(fx: &mut Fixture) -> Result<(Uuid, [Uuid; 3], i64), Box<dyn Error>> {
    fx.seat(1, 1)?;
    work(
        fx,
        2,
        &[(2, &qualified(0)), (3, &qualified(1)), (4, &qualified(2))],
    )?;
    let now = recall(fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    let selection_id = opened(fx, now)?;
    let org = fx.org().into_uuid();
    let mut statements = [Uuid::nil(); 3];
    for turn in plan(fx, now)? {
        let seed = seed_of(fx, turn.actor.participation_id)?;
        let handle = dispatched(fx, turn.turn_id, now)?;
        statements[usize::try_from(seed)? - 2] = turn.turn_id;
        let reply = match seed {
            2 => statement_text(handle.token(), false),
            3 => decline_text(handle.token()),
            _ => {
                let actor = turn.actor.participation_id.into_uuid();
                fx.m.catalog.connection.execute(
                    "INSERT INTO ops_org_successor_statements(selection_id,participation_id,organization_id,turn_id,state,goal,plan,risks,handover,citations,recorded_at_ms) VALUES(?1,?2,?3,?4,'VALID','g','p','r','h',?5,?6)",
                    params![
                        selection_id.as_bytes(),
                        actor.as_bytes(),
                        org.as_bytes(),
                        turn.turn_id.as_bytes(),
                        mission_id(2).to_string(),
                        now
                    ],
                )?;
                continue;
            }
        };
        record_statement(fx, handle, &reply, now)?;
    }
    fx.m.catalog.sweep_lost_governance_turns(clock(now + 1))?;
    let deadline = selection(fx, selection_id)?.statements_deadline_ms;
    Ok((selection_id, statements, deadline))
}

#[test]
fn verifier_turns_and_judgments_need_a_completed_valid_statement_and_the_frozen_verifier()
-> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    let (selection_id, [stood, declined, lost], deadline) = three_statements(&mut fx)?;
    // Only the statement whose turn COMPLETED is judged.
    let turns = plan(&mut fx, deadline)?;
    let [verdict] = turns.as_slice() else {
        return Err("one verifier turn".into());
    };
    assert_eq!(verdict.subject_id, stood);
    let (org, team) = (fx.org().into_uuid(), fx.team_id());
    let view = selection(&fx, selection_id)?;
    let three = member(&fx, &view, 3)?.member;
    let verifier = verdict.actor;
    let refused_turns = [
        (901, stood, three),
        (902, declined, verifier),
        (903, lost, verifier),
    ];
    for (id, subject, actor) in refused_turns {
        let error = fx.refused(
            INSERT_VERDICT_TURN,
            params![
                Uuid::from_u128(id).as_bytes(),
                org.as_bytes(),
                team.as_bytes(),
                selection_id.as_bytes(),
                subject.as_bytes(),
                actor.participation_id.into_uuid().as_bytes(),
                actor.profile_id.into_uuid().as_bytes(),
                deadline
            ],
        )?;
        assert!(error.contains("organization governance turn"), "{error}");
    }

    // A judgment needs the DISPATCHED verifier turn, its verifier and the
    // verification phase.
    let judge = |fx: &Fixture, verifier: WorkspaceParticipationId, at: i64| {
        fx.refused(
            INSERT_JUDGMENT,
            params![
                stood.as_bytes(),
                selection_id.as_bytes(),
                org.as_bytes(),
                verdict.turn_id.as_bytes(),
                verifier.into_uuid().as_bytes(),
                at
            ],
        )
    };
    let verification_deadline = view.verification_deadline_ms;
    let mut errors = vec![judge(&fx, verifier.participation_id, deadline)?];
    let handle = dispatched(&mut fx, verdict.turn_id, deadline)?;
    errors.push(judge(&fx, three.participation_id, deadline)?);
    errors.push(judge(
        &fx,
        verifier.participation_id,
        verification_deadline,
    )?);
    for error in errors {
        assert!(error.contains("organization successor judgment"), "{error}");
    }

    // The lost turn's statement never counts.
    let reply = verdict_text(handle.token(), None, None);
    record_verdict(&mut fx, handle, &reply, deadline)?;
    assert_eq!(
        decide(&mut fx, deadline + 1)?,
        Some(SelectionOutcome::Selected)
    );
    let view = selection(&fx, selection_id)?;
    assert_eq!(
        member(&fx, &view, 4)?.standing,
        Some(MemberStanding::NoStatement)
    );
    Ok(())
}

const LEADERSHIP_SUCCESSOR_SQL: &str = "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?3,revision=revision+1,basis='SUCCESSOR',basis_ref=?4,updated_at_ms=?5 WHERE organization_id=?1 AND team_id=?2";
const INSERT_ELECTION: &str = "INSERT INTO ops_org_motions(motion_id,organization_id,team_id,kind,state,revision,open_request_id,close_request_id,leadership_revision_at_open,leadership_basis_at_open,nominee_participation_id,registered_member_count,incumbent_included,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms,deadline_at_ms,closed_at_ms,outcome,yes_count,no_count,abstain_count,absent_count,leadership_revision_after) VALUES(?1,?2,?3,'SUCCESSOR_ELECTION',?4,?5,?6,?7,?8,?9,?10,5,0,4,3,3,?11,?12,?13,?14,?15,?16,?17,?18,?19)";

/// Write an election motion row: OPEN when `closed_at` is `None`, ELECTED
/// otherwise.
fn insert_election(
    fx: &Fixture,
    motion: u128,
    nominee: WorkspaceParticipationId,
    opened_at: i64,
    closed_at: Option<i64>,
) -> TestResult {
    let leadership = fx.leadership()?;
    let closed = closed_at.is_some();
    let revision = i64::try_from(leadership.revision())?;
    fx.m.catalog.connection.execute(
        INSERT_ELECTION,
        params![
            motion_id(motion).as_bytes(),
            fx.org().into_uuid().as_bytes(),
            fx.team_id().as_bytes(),
            if closed { "CLOSED" } else { "OPEN" },
            if closed { 2_i64 } else { 1 },
            Uuid::from_u128(motion + 500).as_bytes(),
            closed.then(|| Uuid::from_u128(motion + 600).as_bytes().to_vec()),
            revision,
            leadership.basis().as_str(),
            nominee.into_uuid().as_bytes(),
            opened_at,
            opened_at + WINDOW,
            closed_at,
            closed.then_some("ELECTED"),
            closed.then_some(4_i64),
            closed.then_some(0_i64),
            closed.then_some(0_i64),
            closed.then_some(0_i64),
            closed.then_some(revision + 1)
        ],
    )?;
    Ok(())
}

fn seat_successor(
    fx: &Fixture,
    leader: WorkspaceParticipationId,
    basis_ref: Uuid,
    now: i64,
) -> TestResult {
    fx.m.catalog.connection.execute(
        LEADERSHIP_SUCCESSOR_SQL,
        params![
            fx.org().into_uuid().as_bytes(),
            fx.team_id().as_bytes(),
            leader.into_uuid().as_bytes(),
            basis_ref.as_bytes(),
            now
        ],
    )?;
    Ok(())
}

#[test]
fn successor_leadership_needs_a_closed_selected_selection_and_no_new_election_opens() -> TestResult
{
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    work(&mut fx, 2, &[(2, &qualified(0))])?;
    let two = fx.pid(2)?;
    let election = insert_election(&fx, 9, two, RECALL_AT, None)
        .err()
        .ok_or("a new election was accepted")?;
    assert!(
        format!("{election:?}").contains("organization motion open"),
        "{election:?}"
    );
    let now = recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    let selection_id = opened(&mut fx, now)?;
    let seated = seat_successor(&fx, two, selection_id, now)
        .err()
        .ok_or("an OPEN selection seated a leader")?;
    assert!(
        format!("{seated:?}").contains("successor leadership without a matching selection"),
        "{seated:?}"
    );
    Ok(())
}

#[test]
fn a_leader_seated_by_a_legacy_election_can_still_be_recalled() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    let now = recall(&mut fx, 1, &[2, 3, 4, 5], RECALL_AT)?;
    // A catalog from before the successor selection: member 2 was elected.
    let two = fx.pid(2)?;
    let connection = &fx.m.catalog.connection;
    connection.execute_batch_raw(
        "ALTER TABLE ops_org_motions DISABLE TRIGGER ops_org_motions_insert_guard; ALTER TABLE ops_org_team_leadership DISABLE TRIGGER ops_org_team_leadership_successor_guard",
    )?;
    insert_election(&fx, 9, two, now, Some(now + WINDOW))?;
    seat_successor(&fx, two, motion_id(9), now + WINDOW)?;
    fx.m.catalog.connection.execute_batch_raw(
        "ALTER TABLE ops_org_motions ENABLE TRIGGER ops_org_motions_insert_guard; ALTER TABLE ops_org_team_leadership ENABLE TRIGGER ops_org_team_leadership_successor_guard",
    )?;
    let legacy = fx.leadership()?;
    assert_eq!(
        (legacy.state(), legacy.basis()),
        (
            OrganizationTeamLeadershipState::Active,
            OrganizationTeamLeadershipBasis::Successor
        )
    );
    recall(&mut fx, 10, &[1, 3, 4, 5], now + WINDOW + 1)?;
    let leadership = fx.leadership()?;
    assert_eq!(
        (leadership.state(), leadership.basis()),
        (
            OrganizationTeamLeadershipState::Leaderless,
            OrganizationTeamLeadershipBasis::Recalled
        )
    );
    Ok(())
}
