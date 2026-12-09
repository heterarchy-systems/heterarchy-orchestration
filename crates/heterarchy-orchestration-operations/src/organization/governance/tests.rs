//! Contract tests of organization slice 3: recall and the PROVISIONAL
//! successor election, with an injected clock. Leaders are seated through
//! the slice-2 merit loop, never by a direct write.

use std::error::Error;

use forge_domain::TimestampMillis;
use uuid::Uuid;

use super::super::OrganizationTeamStaffingRead;
use super::super::mission::tests::{Fixture as MissionFixture, T2, mission_id as mission};
use super::super::mission::{
    MissionCandidateResponse, MissionDispositionKind, OrganizationMissionCommand,
    OrganizationMissionRejection, ReplanMission,
};
use super::super::tests::{TestResult, at, profile, retire_cmd};
use super::super::types::{
    AddOrganizationTeamMemberCommand, OrganizationTeamLeadership, OrganizationTeamLeadershipBasis,
    OrganizationTeamLeadershipState, OrganizationTeamMemberInput,
    RemoveOrganizationTeamMemberCommand,
};
use super::*;
use crate::pg_db::params;
use crate::{OperationsError, WorkspaceParticipationId};

type Outcome = Result<OrganizationGovernanceReceipt, OrganizationError>;

const JOINED_AT: i64 = 2_000;
const HOUR: i64 = 3_600_000;
const WINDOW: i64 = 300_000;
const LOCKOUT: i64 = 1_800_000;
/// Members formed with the Team have exactly 60 minutes of tenure.
const TENURED: i64 = JOINED_AT + HOUR;

use BallotChoice::{Abstain, No, Yes};

fn motion_id(seed: u128) -> Uuid {
    Uuid::from_u128(0x5000_0000 + seed)
}

const fn rejection(outcome: &Outcome) -> Option<OrganizationGovernanceRejection> {
    match outcome {
        Err(OrganizationError::Governance(rejection)) => Some(*rejection),
        _ => None,
    }
}

fn entry(
    motion: &OrganizationMotionView,
    participation_id: WorkspaceParticipationId,
) -> Result<MotionRosterEntry, Box<dyn Error>> {
    motion
        .roster
        .iter()
        .find(|entry| entry.participation_id == participation_id)
        .copied()
        .ok_or_else(|| "roster entry".into())
}

/// `(registered, electorate, quorum, minimum yes, incumbent included)`.
const fn thresholds(motion: &OrganizationMotionView) -> (u64, u64, u64, u64, bool) {
    (
        motion.registered_member_count,
        motion.electorate_count,
        motion.required_quorum,
        motion.minimum_yes_votes,
        motion.incumbent_included,
    )
}

/// `(yes, no, abstain, absent)`.
fn counts(motion: &OrganizationMotionView) -> Option<(u64, u64, u64, u64)> {
    motion.tally.map(|tally| {
        (
            tally.yes_count,
            tally.no_count,
            tally.abstain_count,
            tally.absent_count,
        )
    })
}

struct Fixture {
    m: MissionFixture,
}

impl Fixture {
    /// Team 1 (cap 8) of the given member seeds, formed at `JOINED_AT`.
    fn open(members: &[u128]) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            m: MissionFixture::open_with(8, members)?,
        })
    }

    fn org(&self) -> OrganizationId {
        self.m.organization.organization_id()
    }

    fn team_id(&self) -> Uuid {
        self.m.team.team().team_id()
    }

    /// Participation of a member seed, whether or not it is joined now.
    fn pid(&self, seed: u128) -> Result<WorkspaceParticipationId, Box<dyn Error>> {
        let raw: Vec<u8> = self.m.catalog.connection.query_row(
            "SELECT participation_id FROM ops_workspace_participations WHERE workspace_id=?1 AND agent_profile_id=?2",
            params![
                self.org().into_uuid().as_bytes(),
                profile(seed)?.into_uuid().as_bytes()
            ],
            |row| row.get(0),
        )?;
        Ok(WorkspaceParticipationId::from_uuid(Uuid::from_slice(
            &raw,
        )?)?)
    }

    fn request(
        &mut self,
        motion: u128,
        command: OrganizationGovernanceCommand,
    ) -> OrganizationGovernanceRequest {
        self.m.next_request += 1;
        OrganizationGovernanceRequest {
            request_id: Uuid::from_u128(self.m.next_request),
            organization_id: self.org(),
            team_id: self.team_id(),
            motion_id: motion_id(motion),
            command,
        }
    }

    fn send(&mut self, request: &OrganizationGovernanceRequest, now_ms: i64) -> Outcome {
        self.m
            .catalog
            .execute_organization_governance(request, move || {
                TimestampMillis::new(now_ms).map_err(|_| OperationsError::Bounds("test clock"))
            })
    }

    fn run(
        &mut self,
        motion: u128,
        command: OrganizationGovernanceCommand,
        now_ms: i64,
    ) -> Outcome {
        let request = self.request(motion, command);
        self.send(&request, now_ms)
    }

    fn leadership(&self) -> Result<OrganizationTeamLeadership, OrganizationError> {
        Ok(self
            .m
            .catalog
            .organization_team_missions(self.org(), self.team_id())?
            .leadership)
    }

    fn open_recall(&mut self, motion: u128, now_ms: i64) -> Outcome {
        let expected_leadership_revision = self.leadership()?.revision();
        self.run(
            motion,
            OrganizationGovernanceCommand::OpenRecall {
                expected_leadership_revision,
            },
            now_ms,
        )
    }

    fn open_election(
        &mut self,
        motion: u128,
        nominee_participation_id: WorkspaceParticipationId,
        now_ms: i64,
    ) -> Outcome {
        let expected_leadership_revision = self.leadership()?.revision();
        self.run(
            motion,
            OrganizationGovernanceCommand::OpenSuccessorElection {
                expected_leadership_revision,
                nominee_participation_id,
            },
            now_ms,
        )
    }

    fn ballot(
        &mut self,
        motion: u128,
        voter_participation_id: WorkspaceParticipationId,
        choice: BallotChoice,
        now_ms: i64,
    ) -> Outcome {
        self.run(
            motion,
            OrganizationGovernanceCommand::RecordBallot {
                voter_participation_id,
                choice,
            },
            now_ms,
        )
    }

    /// One ballot per `(member seed, choice)`, all at `now_ms`.
    fn votes(&mut self, motion: u128, ballots: &[(u128, BallotChoice)], now_ms: i64) -> TestResult {
        for (seed, choice) in ballots {
            let voter = self.pid(*seed)?;
            self.ballot(motion, voter, *choice, now_ms)?;
        }
        Ok(())
    }

    fn close(&mut self, motion: u128, now_ms: i64) -> Outcome {
        let expected_leadership_revision = self.leadership()?.revision();
        self.run(
            motion,
            OrganizationGovernanceCommand::Close {
                expected_leadership_revision,
            },
            now_ms,
        )
    }

    fn motion(&self, motion: u128) -> Result<OrganizationMotionView, OrganizationError> {
        self.m
            .catalog
            .organization_motion(self.org(), self.team_id(), motion_id(motion))
    }

    fn governance(&self, now_ms: i64) -> Result<OrganizationTeamGovernance, Box<dyn Error>> {
        Ok(self
            .m
            .catalog
            .organization_team_governance(self.org(), self.team_id(), at(now_ms)?)?)
    }

    /// Seat `leader` through the slice-2 merit loop with Mission `mission`.
    fn seat(&mut self, mission: u128, leader: u128) -> TestResult {
        let obligation = mission * 10;
        self.m
            .started(mission, &[(obligation, leader, 1)], &[leader])?;
        self.m.accepted(mission, obligation)?;
        self.m.qualify(mission, &[leader])?;
        self.m
            .respond(mission, leader, MissionCandidateResponse::Accepted)?;
        let selected = self.m.evaluate(mission, None)?;
        assert_eq!(
            selected.leadership.basis(),
            OrganizationTeamLeadershipBasis::MeritSelected
        );
        Ok(())
    }

    fn team_revision(&self) -> Result<u64, Box<dyn Error>> {
        let read = self
            .m
            .catalog
            .organization_team_staffing_snapshot(self.org(), self.team_id())?;
        let OrganizationTeamStaffingRead::Ready(snapshot) = read else {
            return Err("team snapshot".into());
        };
        Ok(snapshot.team.team().revision())
    }

    fn remove(&mut self, seed: u128, now_ms: i64) -> TestResult {
        self.m.next_request += 1;
        let command = RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(self.m.next_request),
            organization_id: self.org(),
            team_id: self.team_id(),
            expected_team_revision: self.team_revision()?,
            participation_id: self.pid(seed)?,
            observed_at: at(now_ms)?,
        };
        self.m.catalog.remove_organization_team_member(&command)?;
        Ok(())
    }

    fn add(&mut self, seed: u128, now_ms: i64) -> TestResult {
        self.m.next_request += 1;
        let command = AddOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(self.m.next_request),
            organization_id: self.org(),
            team_id: self.team_id(),
            expected_team_revision: self.team_revision()?,
            member: OrganizationTeamMemberInput {
                profile_id: profile(seed)?,
                role: None,
            },
            observed_at: at(now_ms)?,
        };
        self.m.catalog.add_organization_team_member(&command)?;
        Ok(())
    }

    fn retire(&mut self) -> TestResult {
        let read = self
            .m
            .catalog
            .organization_team_staffing_snapshot(self.org(), self.team_id())?;
        let OrganizationTeamStaffingRead::Ready(snapshot) = read else {
            return Err("team snapshot".into());
        };
        self.m
            .catalog
            .retire_organization_team(&retire_cmd(&snapshot.team, 1)?)?;
        Ok(())
    }

    /// The database error a direct write raises; a write that succeeds is a
    /// test failure.
    fn refused(
        &self,
        sql: &str,
        params: &[&dyn crate::pg_db::ToPgParam],
    ) -> Result<String, Box<dyn Error>> {
        match self.m.catalog.connection.execute(sql, params) {
            Ok(_) => Err(format!("write was accepted: {sql}").into()),
            Err(error) => Ok(format!("{error:?}")),
        }
    }
}

#[test]
fn recall_electorate_follows_the_n4_rule_and_the_frozen_roster() -> TestResult {
    // N=5: the incumbent is excluded.
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (5, 4, 3, 3, false));
    let incumbent = fx.pid(1)?;
    assert_eq!(
        entry(&opened.motion, incumbent)?.eligibility,
        MotionEligibility::ExcludedIncumbent
    );
    assert_eq!(
        rejection(&fx.ballot(1, incumbent, Yes, TENURED)),
        Some(OrganizationGovernanceRejection::VoterNotInElectorate)
    );

    // N=4: an eligible incumbent votes; YES2 NO2 retains, YES3 recalls.
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (4, 4, 3, 3, true));
    fx.votes(1, &[(1, Yes), (2, Yes), (3, No), (4, No)], TENURED)?;
    let retained = fx.close(1, TENURED + WINDOW)?;
    assert_eq!(retained.motion.outcome, Some(MotionOutcome::Retained));
    assert_eq!(counts(&retained.motion), Some((2, 2, 0, 0)));
    assert_eq!(
        retained.leadership.state(),
        OrganizationTeamLeadershipState::Active
    );
    fx.open_recall(2, TENURED + WINDOW)?;
    fx.votes(2, &[(2, Yes), (3, Yes), (4, Yes)], TENURED + WINDOW)?;
    let recalled = fx.close(2, TENURED + 2 * WINDOW)?;
    assert_eq!(recalled.motion.outcome, Some(MotionOutcome::Recalled));
    assert_eq!(recalled.motion.leadership_revision_after, Some(3));
    assert_eq!(
        recalled.leadership.basis(),
        OrganizationTeamLeadershipBasis::Recalled
    );

    // N=4 with one member below tenure and without performance: E=3.
    let mut fx = Fixture::open(&[1, 2, 3])?;
    fx.seat(1, 1)?;
    fx.add(4, 100_000)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (4, 3, 2, 2, true));
    let late = fx.pid(4)?;
    assert_eq!(
        entry(&opened.motion, late)?.eligibility,
        MotionEligibility::Ineligible
    );
    assert_eq!(
        rejection(&fx.ballot(1, late, Yes, TENURED)),
        Some(OrganizationGovernanceRejection::VoterNotInElectorate)
    );
    fx.votes(1, &[(2, Yes), (3, Yes)], TENURED)?;
    let recalled = fx.close(1, TENURED + WINDOW)?;
    assert_eq!(recalled.motion.outcome, Some(MotionOutcome::Recalled));

    // N=2: the excluded incumbent leaves one voter.
    let mut fx = Fixture::open(&[1, 2])?;
    fx.seat(1, 1)?;
    assert_eq!(
        rejection(&fx.open_recall(1, TENURED)),
        Some(OrganizationGovernanceRejection::ElectorateInsufficient)
    );
    Ok(())
}

/// Missions 1-4 leave: member 5 FINAL only in a HOLD, member 4 FINAL only
/// in a `PENDING_REVIEW`, members 2 (31/100), 3 (30/100), 6 and 7 (1/1) FINAL
/// in a DECIDED disposition; member 6 then leaves and rejoins.
fn performance_history(fx: &mut Fixture) -> TestResult {
    fx.m.started(1, &[(11, 1, 1), (12, 5, 1)], &[1])?;
    fx.m.accepted(1, 11)?;
    fx.m.accepted(1, 12)?;
    let hold = fx.m.evaluate(1, None)?;
    let plan = hold.mission.plan.as_ref().ok_or("plan")?;
    assert_eq!(
        plan.dispositions.last().map(|disposition| disposition.kind),
        Some(MissionDispositionKind::Hold)
    );
    let expected_fact_revision = plan.fact_revision;
    fx.m.run(
        mission(1),
        OrganizationMissionCommand::Replan(ReplanMission {
            disposition_id: Uuid::from_u128(0x13_0001),
            expected_fact_revision,
            reason: "Re-scope before selecting".to_owned(),
        }),
        T2,
    )?;
    fx.seat(2, 1)?;
    fx.m.started(
        3,
        &[
            (31, 2, 31),
            (32, 2, 69),
            (33, 3, 30),
            (34, 3, 70),
            (35, 6, 1),
            (36, 7, 1),
        ],
        &[],
    )?;
    for obligation in [31, 33, 35, 36] {
        fx.m.accepted(3, obligation)?;
    }
    for obligation in [32, 34] {
        fx.m.unfulfilled(3, obligation)?;
    }
    fx.m.evaluate(3, None)?;
    fx.m.started(4, &[(41, 4, 1), (42, 5, 1)], &[])?;
    fx.m.accepted(4, 41)?;
    fx.m.evaluate(4, None)?;
    fx.remove(6, 40_000)?;
    fx.add(6, 40_000)?;
    Ok(())
}

#[test]
fn eligibility_uses_tenure_or_the_latest_final_decided_snapshot_of_the_membership() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6, 7])?;
    performance_history(&mut fx)?;

    // Below 60 minutes only a FINAL DECIDED snapshot strictly above 30% counts.
    let opened = fx.open_recall(1, 50_000)?;
    let motion = &opened.motion;
    let expect = [
        (2, MotionEligibility::FinalizedPerformance, Some((31, 100))),
        (3, MotionEligibility::Ineligible, Some((30, 100))),
        (4, MotionEligibility::Ineligible, None),
        (5, MotionEligibility::Ineligible, None),
        (6, MotionEligibility::Ineligible, None),
        (7, MotionEligibility::FinalizedPerformance, Some((1, 1))),
    ];
    for (seed, eligibility, performance) in expect {
        let frozen = entry(motion, fx.pid(seed)?)?;
        assert_eq!(frozen.eligibility, eligibility, "member {seed}");
        assert_eq!(
            frozen
                .performance
                .map(|source| (source.accepted_weight, source.obligation_weight)),
            performance,
            "member {seed}"
        );
    }
    assert_eq!(thresholds(motion), (7, 2, 2, 2, false));
    let source = entry(motion, fx.pid(7)?)?
        .performance
        .ok_or("member 7 performance")?;
    let first_deadline = motion.deadline_at_ms;
    fx.close(1, first_deadline)?;

    // Exactly 60 minutes of tenure is eligible; the rejoined member is not.
    let opened = fx.open_recall(2, TENURED)?;
    assert_eq!(
        entry(&opened.motion, fx.pid(2)?)?.eligibility,
        MotionEligibility::Tenure
    );
    assert_eq!(
        entry(&opened.motion, fx.pid(6)?)?.eligibility,
        MotionEligibility::Ineligible
    );
    let second_deadline = opened.motion.deadline_at_ms;
    fx.close(2, second_deadline)?;

    // A stored snapshot that differs from its recomputation is corrupt.
    fx.m.catalog.connection.execute_batch_raw(
        "ALTER TABLE ops_org_mission_disposition_members DISABLE TRIGGER ops_org_mission_disposition_members_immutable_update",
    )?;
    fx.m.catalog.connection.execute(
        "UPDATE ops_org_mission_disposition_members SET accepted_weight=0 WHERE disposition_id=?1 AND participation_id=?2",
        params![source.disposition_id.as_bytes(), fx.pid(7)?.into_uuid().as_bytes()],
    )?;
    fx.m.catalog.connection.execute_batch_raw(
        "ALTER TABLE ops_org_mission_disposition_members ENABLE TRIGGER ops_org_mission_disposition_members_immutable_update",
    )?;
    assert!(matches!(
        fx.open_recall(3, second_deadline + LOCKOUT),
        Err(OrganizationError::Operations(OperationsError::Corrupt(_)))
    ));
    Ok(())
}

#[test]
fn missed_quorum_invalidates_with_a_team_lockout_and_a_rejection_does_not() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5, 6])?;
    fx.seat(1, 1)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (6, 5, 4, 3, false));
    fx.votes(1, &[(2, Yes), (3, Yes), (4, No)], TENURED)?;
    let deadline = TENURED + WINDOW;
    let invalidated = fx.close(1, deadline)?;
    assert_eq!(invalidated.motion.outcome, Some(MotionOutcome::Invalidated));
    assert_eq!(counts(&invalidated.motion), Some((2, 1, 0, 2)));
    let lockout = deadline + LOCKOUT;
    assert_eq!(invalidated.motion.lockout_until_ms, Some(lockout));
    assert_eq!(
        fx.governance(lockout - 1)?.recall_locked_until_ms,
        Some(lockout)
    );

    assert_eq!(
        rejection(&fx.open_recall(2, lockout - 1)),
        Some(OrganizationGovernanceRejection::RecallLockedOut)
    );
    fx.open_recall(2, lockout)?;
    fx.votes(2, &[(2, Yes), (3, Yes), (4, No), (5, No)], lockout)?;
    let retained = fx.close(2, lockout + WINDOW)?;
    assert_eq!(retained.motion.outcome, Some(MotionOutcome::Retained));
    assert_eq!(retained.motion.lockout_until_ms, None);
    assert_eq!(
        fx.governance(lockout + WINDOW)?.recall_locked_until_ms,
        None
    );
    fx.open_recall(3, lockout + WINDOW)?;
    Ok(())
}

#[test]
fn ballots_close_at_the_deadline_and_the_tally_waits_for_it() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.votes(1, &[(2, Yes), (3, Yes), (4, Yes), (5, Yes)], TENURED)?;
    let deadline = TENURED + WINDOW;
    assert_eq!(
        rejection(&fx.close(1, deadline - 1)),
        Some(OrganizationGovernanceRejection::MotionDeadlineNotReached)
    );
    assert_eq!(
        fx.close(1, deadline)?.motion.outcome,
        Some(MotionOutcome::Recalled)
    );

    let nominee = fx.pid(2)?;
    fx.open_election(2, nominee, deadline)?;
    fx.votes(2, &[(1, Yes), (2, Yes), (3, Yes), (4, Abstain)], deadline)?;
    let late = fx.pid(5)?;
    assert_eq!(
        rejection(&fx.ballot(2, late, Yes, deadline + WINDOW)),
        Some(OrganizationGovernanceRejection::MotionDeadlinePassed)
    );
    Ok(())
}

#[test]
fn ballots_are_once_per_frozen_voter_and_replay_exactly() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    let voter = fx.pid(2)?;
    let first = fx.request(
        1,
        OrganizationGovernanceCommand::RecordBallot {
            voter_participation_id: voter,
            choice: Yes,
        },
    );
    let recorded = fx.send(&first, TENURED)?;
    assert_eq!(recorded.motion.ballots.len(), 1);
    assert_eq!(
        rejection(&fx.ballot(1, voter, No, TENURED)),
        Some(OrganizationGovernanceRejection::BallotAlreadyRecorded)
    );
    let replay = fx.send(&first, TENURED + WINDOW)?;
    assert!(replay.replayed);
    assert_eq!(replay.motion, recorded.motion);

    // A frozen voter who left cannot vote and stays in E as absent.
    fx.remove(3, TENURED + 1)?;
    let departed = fx.pid(3)?;
    assert_eq!(
        rejection(&fx.ballot(1, departed, Yes, TENURED + 2)),
        Some(OrganizationGovernanceRejection::VoterNotJoined)
    );
    let motion = fx.motion(1)?;
    assert_eq!(motion.electorate_count, 4);
    assert!(!entry(&motion, departed)?.joined);

    // A member added after open is outside the frozen electorate.
    fx.add(6, TENURED + 3)?;
    let newcomer = fx.pid(6)?;
    assert_eq!(
        rejection(&fx.ballot(1, newcomer, Yes, TENURED + 4)),
        Some(OrganizationGovernanceRejection::VoterNotInElectorate)
    );
    let closed = fx.close(1, TENURED + WINDOW)?;
    assert_eq!(closed.motion.outcome, Some(MotionOutcome::Invalidated));
    assert_eq!(counts(&closed.motion), Some((1, 0, 0, 3)));
    Ok(())
}

#[test]
fn recall_close_commits_motion_leadership_and_receipt_together() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.votes(1, &[(2, Yes), (3, Yes), (4, Yes), (5, No)], TENURED)?;
    let before = fx.leadership()?;
    let deadline = TENURED + WINDOW;

    let stale = fx.request(
        1,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision: before.revision() - 1,
        },
    );
    assert_eq!(
        rejection(&fx.send(&stale, deadline)),
        Some(OrganizationGovernanceRejection::StaleLeadershipRevision)
    );
    assert!(
        !fx.m
            .catalog
            .organization_request_recorded(stale.request_id)?
    );
    assert_eq!(fx.motion(1)?.state, MotionState::Open);
    assert_eq!(fx.leadership()?, before);

    let close = fx.request(
        1,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision: before.revision(),
        },
    );
    let closed = fx.send(&close, deadline)?;
    assert_eq!(closed.motion.state, MotionState::Closed);
    assert_eq!(closed.motion.outcome, Some(MotionOutcome::Recalled));
    assert_eq!(counts(&closed.motion), Some((3, 1, 0, 0)));
    assert_eq!(
        closed.motion.leadership_revision_after,
        Some(before.revision() + 1)
    );
    assert_eq!(closed.leadership, fx.leadership()?);
    assert_eq!(
        (
            closed.leadership.state(),
            closed.leadership.basis(),
            closed.leadership.revision()
        ),
        (
            OrganizationTeamLeadershipState::Leaderless,
            OrganizationTeamLeadershipBasis::Recalled,
            before.revision() + 1
        )
    );
    assert!(
        fx.m.catalog
            .organization_request_recorded(close.request_id)?
    );
    Ok(())
}

#[test]
fn motions_open_only_where_they_apply_and_one_at_a_time() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    let nominee = fx.pid(2)?;
    assert_eq!(
        rejection(&fx.open_recall(1, TENURED)),
        Some(OrganizationGovernanceRejection::RecallNotApplicable)
    );
    // LEADERLESS/CREATED belongs to the initial merit selection.
    assert_eq!(
        rejection(&fx.open_election(1, nominee, TENURED)),
        Some(OrganizationGovernanceRejection::ElectionNotApplicable)
    );
    fx.seat(1, 1)?;
    assert_eq!(
        rejection(&fx.open_election(1, nominee, TENURED)),
        Some(OrganizationGovernanceRejection::ElectionNotApplicable)
    );
    assert_eq!(
        rejection(&fx.run(
            1,
            OrganizationGovernanceCommand::OpenRecall {
                expected_leadership_revision: 1
            },
            TENURED
        )),
        Some(OrganizationGovernanceRejection::StaleLeadershipRevision)
    );
    fx.open_recall(1, TENURED)?;
    assert_eq!(
        rejection(&fx.open_recall(1, TENURED)),
        Some(OrganizationGovernanceRejection::IdentityConflict)
    );
    assert_eq!(
        rejection(&fx.open_recall(2, TENURED)),
        Some(OrganizationGovernanceRejection::MotionAlreadyOpen)
    );
    Ok(())
}

#[test]
fn successor_election_confirms_one_nominee_and_ends_initial_merit() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.votes(1, &[(2, Yes), (3, Yes), (4, Yes)], TENURED)?;
    let mut now = TENURED + WINDOW;
    fx.close(1, now)?;
    // A recalled Team uses the election, never the initial merit selection.
    fx.m.create(5)?;
    let with_candidates = fx.m.plan(5, 0, &[(51, 2, 1)], &[2])?;
    let refused = fx.m.publish(5, with_candidates.clone());
    assert!(matches!(
        refused,
        Err(OrganizationError::Mission(
            OrganizationMissionRejection::InitialMeritNotApplicable
        ))
    ));

    let nominee = fx.pid(2)?;
    let opened = fx.open_election(2, nominee, now)?;
    // Every joined member votes, the recalled incumbent and the nominee too.
    assert_eq!(thresholds(&opened.motion), (4, 4, 3, 3, false));
    fx.votes(2, &[(1, Yes), (2, Yes), (3, No), (4, No)], now)?;
    now += WINDOW;
    let tied = fx.close(2, now)?;
    assert_eq!(tied.motion.outcome, Some(MotionOutcome::NotElected));
    assert_eq!(
        tied.leadership.basis(),
        OrganizationTeamLeadershipBasis::Recalled
    );

    fx.open_election(3, nominee, now)?;
    now += WINDOW;
    let no_quorum = fx.close(3, now)?;
    assert_eq!(no_quorum.motion.outcome, Some(MotionOutcome::NoQuorum));
    assert_eq!(no_quorum.motion.lockout_until_ms, None);
    assert_eq!(fx.governance(now)?.recall_locked_until_ms, None);

    fx.open_election(4, nominee, now)?;
    fx.votes(4, &[(1, Yes), (2, Yes), (3, Yes)], now)?;
    now += WINDOW;
    let elected = fx.close(4, now)?;
    assert_eq!(elected.motion.outcome, Some(MotionOutcome::Elected));
    let leadership = elected.leadership;
    assert_eq!(
        (
            leadership.state(),
            leadership.basis(),
            leadership.revision()
        ),
        (
            OrganizationTeamLeadershipState::Active,
            OrganizationTeamLeadershipBasis::Successor,
            4
        )
    );
    assert_eq!(
        leadership.leader().map(|leader| leader.participation_id),
        Some(nominee)
    );
    let refused = fx.m.publish(5, with_candidates);
    assert!(matches!(
        refused,
        Err(OrganizationError::Mission(
            OrganizationMissionRejection::InitialMeritNotApplicable
        ))
    ));
    Ok(())
}

#[test]
fn moot_motions_void_early_and_nothing_wedges_the_team() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.remove(1, TENURED + 1)?;
    let voided = fx.close(1, TENURED + 2)?;
    assert_eq!(voided.motion.outcome, Some(MotionOutcome::Voided));
    assert_eq!(
        voided.motion.void_reason,
        Some(MotionVoidReason::LeadershipChanged)
    );
    assert_eq!(voided.motion.tally, None);
    assert_eq!(
        voided.leadership.basis(),
        OrganizationTeamLeadershipBasis::Vacated
    );

    let nominee = fx.pid(2)?;
    fx.open_election(2, nominee, TENURED + 2)?;
    fx.remove(2, TENURED + 3)?;
    let left = fx.close(2, TENURED + 4)?;
    assert_eq!(left.motion.void_reason, Some(MotionVoidReason::NomineeLeft));

    let nominee = fx.pid(3)?;
    let opened = fx.open_election(3, nominee, TENURED + 4)?;
    assert_eq!(thresholds(&opened.motion), (3, 3, 2, 2, false));
    fx.votes(3, &[(3, Yes), (4, Yes), (5, Yes)], TENURED + 4)?;
    let elected = fx.close(3, TENURED + 4 + WINDOW)?;
    assert_eq!(elected.motion.outcome, Some(MotionOutcome::Elected));

    // Retirement vacates the successor and voids the open recall.
    fx.open_recall(4, TENURED + 4 + WINDOW)?;
    fx.retire()?;
    let voter = fx.pid(4)?;
    assert!(matches!(
        fx.ballot(4, voter, Yes, TENURED + 5 + WINDOW),
        Err(OrganizationError::TeamNotActive)
    ));
    let retired = fx.close(4, TENURED + 5 + WINDOW)?;
    assert_eq!(
        retired.motion.void_reason,
        Some(MotionVoidReason::TeamRetired)
    );
    assert_eq!(
        retired.leadership.basis(),
        OrganizationTeamLeadershipBasis::Vacated
    );
    assert_eq!(fx.governance(TENURED + 5 + WINDOW)?.open_motion, None);
    Ok(())
}

#[test]
fn replays_return_current_state_and_reused_ids_are_rejected() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    let open = fx.request(
        1,
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: fx.leadership()?.revision(),
        },
    );
    fx.send(&open, TENURED)?;
    fx.votes(1, &[(2, Yes), (3, Yes), (4, Yes)], TENURED)?;
    let replay = fx.send(&open, TENURED + 1)?;
    assert!(replay.replayed);
    assert_eq!(replay.motion.ballots.len(), 3);
    let reused = OrganizationGovernanceRequest {
        command: OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: 9,
        },
        ..open
    };
    assert!(matches!(
        fx.send(&reused, TENURED + 1),
        Err(OrganizationError::RequestIdReused)
    ));

    let close = fx.request(
        1,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision: fx.leadership()?.revision(),
        },
    );
    let closed = fx.send(&close, TENURED + WINDOW)?;
    // A replay skips the time gate and returns the current state.
    let replayed = fx.send(&close, TENURED)?;
    assert!(replayed.replayed);
    assert_eq!(replayed.motion, closed.motion);
    assert_eq!(replayed.leadership, closed.leadership);
    let voter = fx.pid(2)?;
    let across = OrganizationGovernanceRequest {
        command: OrganizationGovernanceCommand::RecordBallot {
            voter_participation_id: voter,
            choice: Yes,
        },
        ..close
    };
    assert!(matches!(
        fx.send(&across, TENURED + WINDOW),
        Err(OrganizationError::RequestIdReused)
    ));
    Ok(())
}

#[test]
fn guards_keep_leadership_bases_ballots_rosters_and_closed_motions_honest() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    let objects = [super::schema::schema_objects()];
    assert!(super::super::schema::stale_triggers(&fx.m.catalog.connection, &objects)?.is_empty());
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.votes(1, &[(2, Yes), (3, No), (4, No)], TENURED)?;
    let retained = fx.close(1, TENURED + WINDOW)?;
    assert_eq!(retained.motion.outcome, Some(MotionOutcome::Retained));
    let before = fx.leadership()?;
    let org = fx.org().into_uuid();
    let team = fx.team_id();
    let motion = motion_id(1);
    let member = fx.pid(2)?;

    // RECALLED needs a RECALLED recall; SUCCESSOR an ELECTED election.
    let recalled = fx.refused(
        "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='RECALLED',basis_ref=?3 WHERE organization_id=?1 AND team_id=?2",
        params![org.as_bytes(), team.as_bytes(), motion.as_bytes()],
    )?;
    assert!(
        recalled.contains("recalled leadership without a matching recall"),
        "{recalled}"
    );
    let successor = fx.refused(
        "UPDATE ops_org_team_leadership SET leader_participation_id=?3,revision=revision+1,basis='SUCCESSOR',basis_ref=?4 WHERE organization_id=?1 AND team_id=?2",
        params![
            org.as_bytes(),
            team.as_bytes(),
            member.into_uuid().as_bytes(),
            Uuid::from_u128(0x77).as_bytes()
        ],
    )?;
    assert!(
        successor.contains("successor leadership without a matching election"),
        "{successor}"
    );
    // Every update is the next revision: not even a removal may rewind it
    // so that an old motion's revisions match again. CREATED (initial merit)
    // is never written back, and VACATED only removes an ACTIVE leader.
    let outsider = fx.m.orchestrator().into_uuid();
    for (sql, params) in [
        (
            "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision-1,basis='VACATED',basis_ref=NULL WHERE organization_id=?1 AND team_id=?2",
            params![org.as_bytes(), team.as_bytes()],
        ),
        (
            "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='CREATED',basis_ref=NULL WHERE organization_id=?1 AND team_id=?2",
            params![org.as_bytes(), team.as_bytes()],
        ),
        (
            "UPDATE ops_org_team_leadership SET leader_participation_id=?3,revision=revision+1,basis='VACATED',basis_ref=NULL WHERE organization_id=?1 AND team_id=?2",
            params![org.as_bytes(), team.as_bytes(), outsider.as_bytes()],
        ),
    ] {
        let error = fx.refused(sql, params)?;
        assert!(
            error.contains("organization leadership transition"),
            "{sql}: {error}"
        );
    }
    assert_eq!(fx.leadership()?, before);

    // Ballots, rosters and closed motions are immutable.
    for (sql, raised) in [
        (
            "UPDATE ops_org_motion_ballots SET choice='YES' WHERE motion_id=?1",
            "immutable ops_org_motion_ballots",
        ),
        (
            "DELETE FROM ops_org_motion_ballots WHERE motion_id=?1",
            "immutable ops_org_motion_ballots",
        ),
        (
            "UPDATE ops_org_motion_electorate SET eligibility='INELIGIBLE' WHERE motion_id=?1",
            "immutable ops_org_motion_electorate",
        ),
        (
            "DELETE FROM ops_org_motion_electorate WHERE motion_id=?1",
            "immutable ops_org_motion_electorate",
        ),
        (
            "UPDATE ops_org_motions SET outcome='RECALLED',leadership_revision_after=leadership_revision_at_open+1 WHERE motion_id=?1",
            "organization motion transition",
        ),
        (
            "UPDATE ops_org_motions SET yes_count=yes_count+1,absent_count=absent_count-1 WHERE motion_id=?1",
            "organization motion transition",
        ),
        (
            "DELETE FROM ops_org_motions WHERE motion_id=?1",
            "immutable organization motion",
        ),
    ] {
        let error = fx.refused(sql, params![motion.as_bytes()])?;
        assert!(error.contains(raised), "{sql}: {error}");
    }
    assert_eq!(fx.motion(1)?, retained.motion);
    Ok(())
}

#[test]
fn the_orchestrator_neither_votes_nor_stands() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    let orchestrator = fx.m.orchestrator();
    assert_eq!(
        rejection(&fx.ballot(1, orchestrator, Yes, TENURED)),
        Some(OrganizationGovernanceRejection::VoterNotInElectorate)
    );
    fx.remove(1, TENURED + 1)?;
    fx.close(1, TENURED + 2)?;
    assert_eq!(
        rejection(&fx.open_election(2, orchestrator, TENURED + 2)),
        Some(OrganizationGovernanceRejection::NomineeNotJoined)
    );
    Ok(())
}
