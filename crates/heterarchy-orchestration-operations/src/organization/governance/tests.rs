//! Contract tests of the recall motion, with an injected clock. Leaders are
//! seated through the slice-2 merit loop, never by a direct write. The
//! fixture is shared with the successor selection tests.

use std::error::Error;

use forge_domain::TimestampMillis;
use uuid::Uuid;

use super::super::OrganizationTeamStaffingRead;
use super::super::mission::tests::{Fixture as MissionFixture, T2, mission_id as mission};
use super::super::mission::{
    MissionCandidateResponse, MissionDispositionKind, OrganizationMissionCommand, ReplanMission,
};
use super::super::tests::{TestResult, at, profile, retire_cmd};
use super::super::types::{
    AddOrganizationTeamMemberCommand, OrganizationTeamLeadership, OrganizationTeamLeadershipBasis,
    OrganizationTeamMemberInput, RemoveOrganizationTeamMemberCommand,
};
use super::*;
use crate::pg_db::params;
use crate::{OperationsError, WorkspaceParticipationId};

type Outcome = Result<OrganizationGovernanceReceipt, OrganizationError>;

const JOINED_AT: i64 = 2_000;
pub(super) const HOUR: i64 = 3_600_000;
pub(super) const WINDOW: i64 = 300_000;
/// Members formed with the Team have exactly 60 minutes of tenure.
pub(super) const TENURED: i64 = JOINED_AT + HOUR;

use BallotChoice::{No, Yes};

pub(super) fn motion_id(seed: u128) -> Uuid {
    Uuid::from_u128(0x5000_0000 + seed)
}

pub(super) fn clock(now_ms: i64) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || TimestampMillis::new(now_ms).map_err(|_| OperationsError::Bounds("test clock"))
}

pub(super) fn opinion_text(token: &str) -> String {
    format!("```json\n{{\"token\":\"{token}\",\"opinion\":\"Delivered half the stars.\"}}\n```")
}

pub(super) fn ballot_text(token: &str, choice: BallotChoice) -> String {
    match choice {
        BallotChoice::Yes => format!("BALLOT #{token}: yes"),
        BallotChoice::No => format!("BALLOT #{token}: no - The record is good enough."),
        BallotChoice::Abstain => format!("BALLOT #{token}: abstain - Too new to judge."),
    }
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

pub(super) struct Fixture {
    pub(super) m: MissionFixture,
}

impl Fixture {
    /// Team 1 (cap 8) of the given member seeds, formed at `JOINED_AT`.
    pub(super) fn open(members: &[u128]) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            m: MissionFixture::open_with(8, members)?,
        })
    }

    pub(super) fn org(&self) -> OrganizationId {
        self.m.organization.organization_id()
    }

    pub(super) fn team_id(&self) -> Uuid {
        self.m.team.team().team_id()
    }

    /// Participation of a member seed, whether or not it is joined now.
    pub(super) fn pid(&self, seed: u128) -> Result<WorkspaceParticipationId, Box<dyn Error>> {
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
            .execute_organization_governance(request, clock(now_ms))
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

    pub(super) fn leadership(&self) -> Result<OrganizationTeamLeadership, OrganizationError> {
        Ok(self
            .m
            .catalog
            .organization_team_missions(self.org(), self.team_id())?
            .leadership)
    }

    /// The owner asks the Team to vote, without grounds.
    pub(super) fn open_recall(&mut self, motion: u128, now_ms: i64) -> Outcome {
        self.ask(motion, None, now_ms)
    }

    pub(super) fn ask(&mut self, motion: u128, grounds: Option<&str>, now_ms: i64) -> Outcome {
        let expected_leadership_revision = self.leadership()?.revision();
        self.run(
            motion,
            OrganizationGovernanceCommand::OpenRecall {
                expected_leadership_revision,
                grounds: grounds.map(str::to_owned),
            },
            now_ms,
        )
    }

    pub(super) fn recall_plan(&mut self, now_ms: i64) -> Result<RecallPlan, OrganizationError> {
        let (org, team) = (self.org(), self.team_id());
        self.m.catalog.plan_recall_turns(org, team, clock(now_ms))
    }

    /// Claim a PENDING recall turn as its run.
    pub(super) fn claim_turn(
        &mut self,
        turn_id: Uuid,
        now_ms: i64,
    ) -> Result<DispatchedTurn, Box<dyn Error>> {
        let dispatch = TurnDispatch {
            profile_revision: 1,
            engine: "codex".to_owned(),
            model: None,
            run_id: Uuid::new_v5(&turn_id, b"run"),
            prompt_digest: [7; 32],
        };
        match self
            .m
            .catalog
            .claim_governance_turn(turn_id, &dispatch, clock(now_ms))?
        {
            ClaimOutcome::Claimed(turn) => Ok(*turn),
            other => Err(format!("expected a claimed turn, got {other:?}").into()),
        }
    }

    /// Every opinion turn of the OPEN recall gives an opinion; the next
    /// plan moves it to BALLOTS.
    pub(super) fn opinions(&mut self, now_ms: i64) -> TestResult {
        for turn in self.recall_plan(now_ms)?.pending {
            if turn.subject_kind != TurnSubjectKind::RecallOpinion {
                continue;
            }
            let handle = self.claim_turn(turn.turn_id, now_ms)?;
            let reply = opinion_text(handle.token());
            self.m
                .catalog
                .record_recall_opinion_result(handle, &reply, clock(now_ms))?;
        }
        Ok(())
    }

    /// Opinions from everyone, then one ballot per listed `(member seed,
    /// choice)`, all at `now_ms`; unlisted electors keep a PENDING turn.
    pub(super) fn votes(&mut self, ballots: &[(u128, BallotChoice)], now_ms: i64) -> TestResult {
        self.opinions(now_ms)?;
        for turn in self.recall_plan(now_ms)?.pending {
            if turn.subject_kind != TurnSubjectKind::RecallBallot {
                continue;
            }
            let voter = turn.actor.participation_id;
            let Some((_, choice)) = ballots
                .iter()
                .find(|(seed, _)| self.pid(*seed).is_ok_and(|pid| pid == voter))
            else {
                continue;
            };
            let choice = *choice;
            let handle = self.claim_turn(turn.turn_id, now_ms)?;
            let reply = ballot_text(handle.token(), choice);
            self.m
                .catalog
                .record_recall_ballot_result(handle, &reply, clock(now_ms))?;
        }
        Ok(())
    }

    /// The driver's close step for the Team at `now_ms`.
    pub(super) fn close(
        &mut self,
        now_ms: i64,
    ) -> Result<Option<RecallDecision>, OrganizationError> {
        let (org, team) = (self.org(), self.team_id());
        self.m.catalog.close_due_recall(org, team, clock(now_ms))
    }

    pub(super) fn motion(&self, motion: u128) -> Result<OrganizationMotionView, OrganizationError> {
        self.m
            .catalog
            .organization_motion(self.org(), self.team_id(), motion_id(motion))
    }

    pub(super) fn governance(
        &self,
        now_ms: i64,
    ) -> Result<OrganizationTeamGovernance, Box<dyn Error>> {
        Ok(self
            .m
            .catalog
            .organization_team_governance(self.org(), self.team_id(), at(now_ms)?)?)
    }

    /// Seat `leader` through the slice-2 merit loop with Mission `mission`.
    pub(super) fn seat(&mut self, mission: u128, leader: u128) -> TestResult {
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

    pub(super) fn remove(&mut self, seed: u128, now_ms: i64) -> TestResult {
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

    pub(super) fn add(&mut self, seed: u128, now_ms: i64) -> TestResult {
        self.m.next_request += 1;
        let command = AddOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(self.m.next_request),
            organization_id: self.org(),
            team_id: self.team_id(),
            expected_team_revision: self.team_revision()?,
            member: OrganizationTeamMemberInput {
                profile_id: profile(seed)?,
                role: None,
                persona_skill_id: None,
            },
            observed_at: at(now_ms)?,
        };
        self.m.catalog.add_organization_team_member(&command)?;
        Ok(())
    }

    pub(super) fn retire(&mut self) -> TestResult {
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
    pub(super) fn refused(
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
fn the_incumbent_never_votes_on_its_own_recall_and_the_roster_is_frozen() -> TestResult {
    // N=5: the incumbent is excluded and gets no ballot turn.
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (5, 4, 3, 3, false));
    let incumbent = fx.pid(1)?;
    assert_eq!(
        entry(&opened.motion, incumbent)?.eligibility,
        MotionEligibility::ExcludedIncumbent
    );
    fx.opinions(TENURED)?;
    let actors: Vec<_> = fx
        .recall_plan(TENURED)?
        .pending
        .iter()
        .map(|turn| turn.actor.participation_id)
        .collect();
    assert_eq!(actors.len(), 4);
    assert!(!actors.contains(&incumbent));

    // N=4: exactly the three other members are electors (E=3, quorum 2,
    // two yes votes); the incumbent has no turn and its act is refused.
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (4, 3, 2, 2, false));
    let incumbent = fx.pid(1)?;
    let electors: Vec<_> = opened
        .motion
        .roster
        .iter()
        .filter(|entry| entry.eligibility.votes())
        .map(|entry| entry.participation_id)
        .collect();
    assert_eq!(electors.len(), 3);
    for seed in 2..=4 {
        assert!(electors.contains(&fx.pid(seed)?));
    }
    let plan = fx.recall_plan(TENURED)?;
    assert_eq!(plan.pending.len(), 3);
    assert!(
        plan.pending
            .iter()
            .all(|turn| turn.actor.participation_id != incumbent)
    );
    let other_turn = plan.pending.first().ok_or("opinion turn")?.turn_id;
    fx.refused(
        "INSERT INTO ops_org_proceeding_opinions(subject_id,participation_id,organization_id,turn_id,opinion,recorded_at_ms) VALUES(?1,?2,?3,?4,'Keep me',?5)",
        params![
            motion_id(1).as_bytes(),
            incumbent.into_uuid().as_bytes(),
            fx.org().into_uuid().as_bytes(),
            other_turn.as_bytes(),
            TENURED
        ],
    )?;
    fx.votes(&[(2, Yes), (3, Yes), (4, No)], TENURED)?;
    let ballot_turn: Vec<u8> = fx.m.catalog.connection.query_row(
        "SELECT turn_id FROM ops_org_governance_turns WHERE motion_id=?1 AND subject_kind='RECALL_BALLOT' LIMIT 1",
        params![motion_id(1).as_bytes()],
        |row| row.get(0),
    )?;
    fx.refused(
        "INSERT INTO ops_org_proceeding_ballot_acts(subject_id,participation_id,organization_id,turn_id,kind,reason,invalid_code,recorded_at_ms) VALUES(?1,?2,?3,?4,'YES',NULL,NULL,?5)",
        params![
            motion_id(1).as_bytes(),
            incumbent.into_uuid().as_bytes(),
            fx.org().into_uuid().as_bytes(),
            ballot_turn,
            TENURED
        ],
    )?;
    fx.close(TENURED)?.ok_or("recalled")?;
    let recalled = fx.motion(1)?;
    assert_eq!(recalled.outcome, Some(MotionOutcome::Recalled));
    assert_eq!(counts(&recalled), Some((2, 1, 0, 0)));

    // N=4 with one member below tenure and without performance: E=2, and
    // the late member gets neither an opinion nor a ballot turn.
    let mut fx = Fixture::open(&[1, 2, 3])?;
    fx.seat(1, 1)?;
    fx.add(4, 100_000)?;
    let opened = fx.open_recall(1, TENURED)?;
    assert_eq!(thresholds(&opened.motion), (4, 2, 2, 2, false));
    let late = fx.pid(4)?;
    assert_eq!(
        entry(&opened.motion, late)?.eligibility,
        MotionEligibility::Ineligible
    );
    fx.votes(&[(2, Yes), (3, Yes)], TENURED)?;
    assert!(
        fx.motion(1)?
            .turns
            .iter()
            .all(|turn| turn.actor.participation_id != late)
    );
    fx.close(TENURED)?.ok_or("recalled")?;
    assert_eq!(fx.motion(1)?.outcome, Some(MotionOutcome::Recalled));

    // N=3 down to 2 before the step-0 release: the excluded incumbent
    // leaves one voter.
    let mut fx = Fixture::open(&[1, 2, 3])?;
    fx.seat(1, 1)?;
    fx.remove(3, TENURED - 1)?;
    assert_eq!(
        rejection(&fx.open_recall(1, TENURED)),
        Some(OrganizationGovernanceRejection::ElectorateInsufficient)
    );
    Ok(())
}

/// Missions 1-4 leave: member 5 FINAL only in a HOLD, member 4 FINAL only
/// in a `PENDING_REVIEW`, members 2 (4/13), 3 (3/10), 6 and 7 (1/1) FINAL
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
            (31, 2, 4),
            (32, 2, 5),
            (37, 2, 4),
            (33, 3, 3),
            (34, 3, 5),
            (38, 3, 2),
            (35, 6, 1),
            (36, 7, 1),
        ],
        &[],
    )?;
    for obligation in [31, 33, 35, 36] {
        fx.m.accepted(3, obligation)?;
    }
    for obligation in [32, 37, 34, 38] {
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
        (2, MotionEligibility::FinalizedPerformance, Some((4, 13))),
        (3, MotionEligibility::Ineligible, Some((3, 10))),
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
    fx.close(motion.deadline_at_ms)?;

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
    fx.close(second_deadline)?;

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
        fx.open_recall(3, second_deadline + 1),
        Err(OrganizationError::Operations(OperationsError::Corrupt(_)))
    ));
    Ok(())
}

#[test]
fn motions_open_only_where_they_apply_and_one_at_a_time() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    assert_eq!(
        rejection(&fx.open_recall(1, TENURED)),
        Some(OrganizationGovernanceRejection::RecallNotApplicable)
    );
    fx.seat(1, 1)?;
    assert_eq!(
        rejection(&fx.run(
            1,
            OrganizationGovernanceCommand::OpenRecall {
                expected_leadership_revision: 1,
                grounds: None,
            },
            TENURED
        )),
        Some(OrganizationGovernanceRejection::StaleLeadershipRevision)
    );
    assert!(matches!(
        fx.ask(1, Some(&"x".repeat(1_001)), TENURED),
        Err(OrganizationError::InvalidInput(_))
    ));
    let opened = fx.ask(1, Some("  Two missions missed their stars.  "), TENURED)?;
    let proceedings = opened.motion.proceedings.ok_or("proceedings")?;
    assert_eq!(proceedings.origin, RecallOrigin::OwnerRequest);
    assert_eq!(
        proceedings.owner_grounds.as_deref(),
        Some("Two missions missed their stars.")
    );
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
fn moot_motions_void_early_and_nothing_wedges_the_team() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(1, TENURED)?;
    fx.remove(1, TENURED + 1)?;
    let decision = fx.close(TENURED + 2)?.ok_or("voided")?;
    assert_eq!(
        (decision.outcome, decision.void_reason),
        (
            MotionOutcome::Voided,
            Some(MotionVoidReason::LeadershipChanged)
        )
    );
    assert_eq!(fx.motion(1)?.tally, None);
    assert_eq!(
        fx.leadership()?.basis(),
        OrganizationTeamLeadershipBasis::Vacated
    );

    // Retirement vacates the leader and voids the open recall.
    let mut fx = Fixture::open(&[1, 2, 3, 4, 5])?;
    fx.seat(1, 1)?;
    fx.open_recall(2, TENURED)?;
    fx.retire()?;
    let decision = fx.close(TENURED + 1)?.ok_or("voided")?;
    assert_eq!(decision.void_reason, Some(MotionVoidReason::TeamRetired));
    assert_eq!(
        fx.leadership()?.basis(),
        OrganizationTeamLeadershipBasis::Vacated
    );
    assert_eq!(fx.governance(TENURED + 1)?.open_motion, None);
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
            grounds: Some("Missed stars".to_owned()),
        },
    );
    fx.send(&open, TENURED)?;
    fx.votes(&[(2, Yes)], TENURED)?;
    let replay = fx.send(&open, TENURED + 1)?;
    assert!(replay.replayed);
    assert_eq!(replay.motion.ballot_acts.len(), 1);
    let reused = OrganizationGovernanceRequest {
        command: OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: fx.leadership()?.revision(),
            grounds: Some("Other grounds".to_owned()),
        },
        ..open
    };
    assert!(matches!(
        fx.send(&reused, TENURED + 1),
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
    fx.votes(&[(2, Yes), (3, No)], TENURED)?;
    // Member 4's ballot turn never started: absent, no act.
    let deadline = fx.motion(1)?.deadline_at_ms;
    fx.close(deadline)?.ok_or("retained")?;
    let retained = fx.motion(1)?;
    assert_eq!(retained.outcome, Some(MotionOutcome::Retained));
    assert_eq!(counts(&retained), Some((1, 1, 0, 1)));
    let before = fx.leadership()?;
    let org = fx.org().into_uuid();
    let team = fx.team_id();
    let motion = motion_id(1);

    // RECALLED needs a RECALLED recall.
    let recalled = fx.refused(
        "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='RECALLED',basis_ref=?3 WHERE organization_id=?1 AND team_id=?2",
        params![org.as_bytes(), team.as_bytes(), motion.as_bytes()],
    )?;
    assert!(
        recalled.contains("recalled leadership without a matching recall"),
        "{recalled}"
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

    // Ballots, acts, rosters and closed motions are immutable.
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
            "UPDATE ops_org_proceeding_ballot_acts SET kind='YES' WHERE subject_id=?1",
            "immutable ops_org_proceeding_ballot_acts",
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
    assert_eq!(fx.motion(1)?, retained);
    Ok(())
}

/// A legacy operator recall (no proceedings) as an earlier release wrote
/// it: Team 1-4 led by member 1, every member a voter, ballots from 2-4.
fn legacy_recall(fx: &Fixture, opened_at_ms: i64) -> TestResult {
    let leadership = fx.leadership()?;
    let (org, team, motion) = (fx.org().into_uuid(), fx.team_id(), motion_id(1));
    let connection = &fx.m.catalog.connection;
    connection.execute(
        "INSERT INTO ops_org_motions(motion_id,organization_id,team_id,kind,state,revision,open_request_id,leadership_revision_at_open,leadership_basis_at_open,incumbent_participation_id,registered_member_count,incumbent_included,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms,deadline_at_ms) VALUES(?1,?2,?3,'RECALL','OPEN',1,?4,?5,'MERIT_SELECTED',?6,4,0,3,2,2,?7,?8)",
        params![
            motion.as_bytes(),
            org.as_bytes(),
            team.as_bytes(),
            Uuid::from_u128(0xAB).as_bytes(),
            i64::try_from(leadership.revision())?,
            fx.pid(1)?.into_uuid().as_bytes(),
            opened_at_ms,
            opened_at_ms + WINDOW,
        ],
    )?;
    for seed in 1..=4 {
        let (position, eligibility) = if seed == 1 {
            ("INCUMBENT", "EXCLUDED_INCUMBENT")
        } else {
            ("MEMBER", "TENURE")
        };
        connection.execute(
            "INSERT INTO ops_org_motion_electorate(motion_id,participation_id,organization_id,joined_at_ms,position,eligibility) VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                motion.as_bytes(),
                fx.pid(seed)?.into_uuid().as_bytes(),
                org.as_bytes(),
                JOINED_AT,
                position,
                eligibility,
            ],
        )?;
    }
    for seed in 2..=4 {
        connection.execute(
            "INSERT INTO ops_org_motion_ballots(motion_id,voter_participation_id,request_id,sequence,choice,recorded_at_ms) VALUES(?1,?2,?3,?4,'YES',?5)",
            params![
                motion.as_bytes(),
                fx.pid(seed)?.into_uuid().as_bytes(),
                Uuid::from_u128(0xB0 + seed).as_bytes(),
                i64::try_from(seed - 1)?,
                opened_at_ms,
            ],
        )?;
    }
    Ok(())
}

#[test]
fn a_legacy_operator_motion_closes_at_its_deadline_and_still_reads() -> TestResult {
    let mut fx = Fixture::open(&[1, 2, 3, 4])?;
    fx.seat(1, 1)?;
    legacy_recall(&fx, TENURED)?;
    assert_eq!(fx.close(TENURED + WINDOW - 1)?, None);
    let decision = fx.close(TENURED + WINDOW)?.ok_or("legacy close")?;
    assert_eq!(decision.outcome, MotionOutcome::Recalled);
    let motion = fx.motion(1)?;
    assert_eq!(motion.proceedings, None);
    assert!(motion.ballot_acts.is_empty() && motion.turns.is_empty());
    assert_eq!(motion.ballots.len(), 3);
    assert_eq!(counts(&motion), Some((3, 0, 0, 0)));
    assert_eq!(motion.deadline_at_ms, TENURED + WINDOW);
    assert_eq!(
        fx.leadership()?.basis(),
        OrganizationTeamLeadershipBasis::Recalled
    );
    let summary = fx.governance(TENURED + WINDOW)?;
    assert_eq!(summary.motions.len(), 1);
    Ok(())
}
