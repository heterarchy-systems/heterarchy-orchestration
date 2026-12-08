use std::collections::BTreeSet;
use std::error::Error;
use std::path::PathBuf;

use forge_domain::{ActivityId, AgentInstanceId, AgentSessionId, TimestampMillis, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::*;
use crate::pg_db::params;
use crate::{
    BindDagRunOrganizationCommand, CreateDagRunCommand, DagRunCommitOid, ExecutionPlanKind,
    OperationalActor, OperationsCatalog, StaffingPolicyKind, TeamCreateCommand,
    TeamMembershipState, TeamRosterMemberInput, TeamState,
};

pub(super) type TestResult = Result<(), Box<dyn Error>>;

const DESTINATION_ID: Uuid = Uuid::from_u128(0x9200_0000_0001);
const ORCHESTRATOR: u128 = 0xA0;

pub(super) struct TempCatalog {
    dir: PathBuf,
}

impl TempCatalog {
    pub(super) fn open() -> Result<(Self, OperationsCatalog), Box<dyn Error>> {
        let dir = std::env::temp_dir().join(format!("organization-ops-test-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let catalog = OperationsCatalog::open(&dir.join("operations.sqlite3"), DESTINATION_ID)?;
        Ok((Self { dir }, catalog))
    }
}

impl Drop for TempCatalog {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(super) fn profile(seed: u128) -> Result<AgentProfileId, Box<dyn Error>> {
    Ok(AgentProfileId::from_uuid(Uuid::from_u128(0xF000 + seed))?)
}

pub(super) fn at(ms: i64) -> Result<TimestampMillis, Box<dyn Error>> {
    TimestampMillis::new(ms).map_err(|_| "timestamp".into())
}

fn org_id(seed: u128) -> Result<OrganizationId, Box<dyn Error>> {
    Ok(OrganizationId::from_uuid(Uuid::from_u128(0x0E00 + seed))?)
}

pub(super) fn create_org(
    catalog: &mut OperationsCatalog,
    seed: u128,
) -> Result<OrganizationRecord, Box<dyn Error>> {
    let receipt = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x1_0000 + seed),
        organization_id: org_id(seed)?,
        display_name: format!("Org {seed}"),
        purpose: "Ship native organizations".to_owned(),
        orchestrator_profile_id: profile(ORCHESTRATOR)?,
        observed_at: at(1_000)?,
    })?;
    Ok(receipt.organization)
}

fn members(seeds: &[u128]) -> Result<Vec<OrganizationTeamMemberInput>, Box<dyn Error>> {
    seeds
        .iter()
        .map(|seed| {
            Ok(OrganizationTeamMemberInput {
                profile_id: profile(*seed)?,
                role: None,
            })
        })
        .collect()
}

pub(super) fn team_cmd(
    organization_id: OrganizationId,
    team_seed: u128,
    max_members: u8,
    member_seeds: &[u128],
) -> Result<CreateOrganizationTeamCommand, Box<dyn Error>> {
    Ok(CreateOrganizationTeamCommand {
        request_id: Uuid::from_u128(0x2_0000 + team_seed),
        organization_id,
        team_id: Uuid::from_u128(0x3_0000 + team_seed),
        name: format!("Team {team_seed}"),
        purpose: "Deliver one capability".to_owned(),
        max_members,
        members: members(member_seeds)?,
        observed_at: at(2_000)?,
    })
}

fn add_cmd(
    view: &OrganizationTeamView,
    request_seed: u128,
    member_seed: u128,
) -> Result<AddOrganizationTeamMemberCommand, Box<dyn Error>> {
    Ok(AddOrganizationTeamMemberCommand {
        request_id: Uuid::from_u128(0x4_0000 + request_seed),
        organization_id: OrganizationId::from_uuid(view.team().workspace_id().into_uuid())?,
        team_id: view.team().team_id(),
        expected_team_revision: view.team().revision(),
        member: OrganizationTeamMemberInput {
            profile_id: profile(member_seed)?,
            role: Some("reviewer".to_owned()),
        },
        observed_at: at(3_000)?,
    })
}

pub(super) fn retire_cmd(
    view: &OrganizationTeamView,
    request_seed: u128,
) -> Result<RetireOrganizationTeamCommand, Box<dyn Error>> {
    Ok(RetireOrganizationTeamCommand {
        request_id: Uuid::from_u128(0x5_0000 + request_seed),
        organization_id: OrganizationId::from_uuid(view.team().workspace_id().into_uuid())?,
        team_id: view.team().team_id(),
        expected_team_revision: view.team().revision(),
        observed_at: at(4_000)?,
    })
}

#[test]
fn organization_create_replays_exactly_and_rejects_reuse_and_occupied_scopes() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let command = CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x77),
        organization_id: org_id(1)?,
        display_name: "Platform".to_owned(),
        purpose: String::new(),
        orchestrator_profile_id: profile(ORCHESTRATOR)?,
        observed_at: at(1_000)?,
    };
    let created = catalog.create_organization(&command)?;
    assert!(!created.replayed);
    assert_eq!(created.organization.state(), OrganizationState::Active);
    assert_eq!(created.organization.revision(), 1);

    let replay = catalog.create_organization(&CreateOrganizationCommand {
        observed_at: at(9_000)?,
        ..command.clone()
    })?;
    assert!(replay.replayed);
    assert_eq!(replay.organization, created.organization);

    let reused = catalog.create_organization(&CreateOrganizationCommand {
        display_name: "Other".to_owned(),
        ..command.clone()
    });
    assert!(matches!(reused, Err(OrganizationError::RequestIdReused)));

    // The receipt table accepts later-slice operation labels; this slice
    // fails closed on any label outside its own closed set.
    catalog.connection.execute(
        "INSERT INTO ops_org_requests(request_id,organization_id,operation,payload_digest,actor_kind,acting_profile_id,result_revision,recorded_at_ms) VALUES(?1,?2,'FUTURE_SLICE_OPERATION',?3,'OPERATOR',NULL,1,1)",
        params![
            Uuid::from_u128(0x7A).as_bytes(),
            org_id(1)?.into_uuid().as_bytes(),
            [7_u8; 32].as_slice()
        ],
    )?;
    let unknown = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x7A),
        ..command.clone()
    });
    assert!(matches!(
        unknown,
        Err(OrganizationError::Operations(
            crate::OperationsError::Corrupt(_)
        ))
    ));

    let occupied = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x78),
        ..command.clone()
    });
    assert!(matches!(occupied, Err(OrganizationError::ScopeConflict)));

    // A legacy Workspace scope with session-bound governance state is not
    // adoptable as a native Organization.
    let legacy_scope = Uuid::from_u128(0x0E99);
    catalog.connection.execute(
        "INSERT INTO ops_leadership(workspace_id,scope_kind,activity_id,team_id,state,leader_participant_id,leadership_revision,stabilization_until_ms,current_election_id,updated_at_ms) VALUES(?1,0,NULL,NULL,'ACTIVE',?2,1,NULL,NULL,1)",
        params![legacy_scope.as_bytes(), Uuid::from_u128(0x5).as_bytes()],
    )?;
    let legacy = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x79),
        organization_id: OrganizationId::from_uuid(legacy_scope)?,
        ..command
    });
    assert!(matches!(legacy, Err(OrganizationError::ScopeConflict)));
    assert_eq!(catalog.list_organizations()?.len(), 1);
    Ok(())
}

#[test]
fn team_formation_enforces_caps_home_team_and_orchestrator_exclusion() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 2)?.organization_id();

    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 1, 4, &[1])?),
        Err(OrganizationError::TeamMinMembers)
    ));
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 1, 9, &[1, 2])?),
        Err(OrganizationError::InvalidInput(_))
    ));
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 1, 8, &[1, 2, 3, 4, 5, 6, 7, 8, 9])?),
        Err(OrganizationError::TeamMemberCapReached)
    ));
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 1, 4, &[1, ORCHESTRATOR])?),
        Err(OrganizationError::OrchestratorMembershipForbidden)
    ));

    let first = catalog.create_organization_team(&team_cmd(org, 1, 8, &[1, 2, 3, 4])?)?;
    assert_eq!(
        first.team.leadership().state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    assert_eq!(
        first.team.leadership().basis(),
        OrganizationTeamLeadershipBasis::Created
    );
    assert_eq!(first.team.members().len(), 4);
    assert_eq!(
        first.capacity,
        OrganizationCapacity {
            teams_used: 1,
            agents_used: 5
        }
    );

    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 2, 4, &[4, 5])?),
        Err(OrganizationError::HomeTeamConflict)
    ));
    let mut reused_team_id = team_cmd(org, 2, 4, &[5, 6])?;
    reused_team_id.team_id = first.team.team().team_id();
    assert!(matches!(
        catalog.create_organization_team(&reused_team_id),
        Err(OrganizationError::TeamIdConflict)
    ));

    catalog.create_organization_team(&team_cmd(org, 2, 8, &[5, 6, 7, 8])?)?;
    // 1 Orchestrator + 8 members; four more would exceed the 12-agent cap.
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 3, 4, &[9, 10, 11, 12])?),
        Err(OrganizationError::AgentCapReached)
    ));
    let third = catalog.create_organization_team(&team_cmd(org, 3, 4, &[9, 10])?)?;
    assert_eq!(third.capacity.agents_used, 11);

    // RETIRED Teams keep counting toward the Team cap; retirement releases
    // members so they may join another Team.
    let retired = catalog.retire_organization_team(&retire_cmd(&third.team, 1)?)?;
    assert_eq!(retired.team.team().state(), TeamState::Retired);
    assert!(retired.team.members().is_empty());
    assert_eq!(retired.capacity.agents_used, 9);
    let fourth = catalog.create_organization_team(&team_cmd(org, 4, 4, &[9, 10])?)?;
    assert_eq!(fourth.capacity.teams_used, 4);
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 5, 4, &[11, 12])?),
        Err(OrganizationError::TeamCapReached)
    ));

    let ledger = catalog.organization_ledger(org)?;
    assert_eq!(ledger.teams.len(), 4);
    assert_eq!(
        ledger.capacity,
        OrganizationCapacity {
            teams_used: 4,
            agents_used: 11
        }
    );
    Ok(())
}

#[test]
fn membership_mutations_fence_revision_and_replay_current_projection() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 3)?.organization_id();
    let team = catalog
        .create_organization_team(&team_cmd(org, 1, 3, &[1, 2])?)?
        .team;

    let add = add_cmd(&team, 1, 3)?;
    let added = catalog.add_organization_team_member(&add)?;
    assert_eq!(added.team.team().revision(), team.team().revision() + 1);
    assert_eq!(added.team.members().len(), 3);

    // Same request replays the current projection; a different payload is reuse.
    let replay = catalog.add_organization_team_member(&add)?;
    assert!(replay.replayed);
    assert_eq!(replay.team, added.team);
    let mut reused = add.clone();
    reused.member.role = None;
    assert!(matches!(
        catalog.add_organization_team_member(&reused),
        Err(OrganizationError::RequestIdReused)
    ));

    // Stale expected revision and the member cap are rejected.
    assert!(matches!(
        catalog.add_organization_team_member(&add_cmd(&team, 2, 4)?),
        Err(OrganizationError::StaleTeamRevision)
    ));
    assert!(matches!(
        catalog.add_organization_team_member(&add_cmd(&added.team, 3, 4)?),
        Err(OrganizationError::TeamMemberCapReached)
    ));

    // Seat a Team Leader directly; elections are outside this slice, and a
    // MERIT_SELECTED seat now needs its recorded merit disposition.
    let departing = added.team.members()[0].participation_id();
    catalog.connection.execute(
        "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?3,revision=2,basis='SUCCESSOR' WHERE organization_id=?1 AND team_id=?2",
        params![
            org.into_uuid().as_bytes(),
            added.team.team().team_id().as_bytes(),
            departing.into_uuid().as_bytes()
        ],
    )?;
    let remove = RemoveOrganizationTeamMemberCommand {
        request_id: Uuid::from_u128(0x6_0001),
        organization_id: org,
        team_id: added.team.team().team_id(),
        expected_team_revision: added.team.team().revision(),
        participation_id: departing,
        observed_at: at(5_000)?,
    };
    let removed = catalog.remove_organization_team_member(&remove)?;
    assert_eq!(removed.team.members().len(), 2);
    let leadership = removed.team.leadership();
    assert_eq!(
        leadership.state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    assert_eq!(leadership.basis(), OrganizationTeamLeadershipBasis::Vacated);
    assert_eq!(leadership.revision(), 3);
    assert!(
        removed
            .team
            .members()
            .iter()
            .all(|member| member.state() == TeamMembershipState::Joined
                && member.participation_id() != departing)
    );
    assert!(matches!(
        catalog.remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(0x6_0002),
            expected_team_revision: removed.team.team().revision(),
            ..remove
        }),
        Err(OrganizationError::MemberNotFound)
    ));

    let retired = catalog.retire_organization_team(&retire_cmd(&removed.team, 1)?)?;
    assert!(matches!(
        catalog.add_organization_team_member(&add_cmd(&retired.team, 4, 5)?),
        Err(OrganizationError::TeamNotActive)
    ));
    Ok(())
}

#[test]
fn native_team_is_readable_through_legacy_reads_but_not_legacy_mutable() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 4)?.organization_id();
    let team = catalog
        .create_organization_team(&team_cmd(org, 1, 4, &[1, 2])?)?
        .team;

    let read = catalog.team(org.scope(), team.team().team_id())?;
    assert_eq!(read.as_ref(), Some(team.team()));

    // Legacy mutation gates stay on the verified import alone.
    let legacy_create = catalog.create_team(TeamCreateCommand {
        request_id: Uuid::from_u128(0x7_0001),
        team_id: Uuid::from_u128(0x7_0002),
        workspace_id: org.scope(),
        actor: OperationalActor::LocalOperator,
        expected_sender_leadership_revision: None,
        name: "Legacy".to_owned(),
        purpose: "Legacy path".to_owned(),
        initial_members: (1..=2_u128)
            .map(|seed| TeamRosterMemberInput {
                activity_id: ActivityId::from_uuid(Uuid::from_u128(0x7_1000 + seed)),
                agent_id: AgentInstanceId::from_uuid(Uuid::from_u128(0x7_2000 + seed)),
                session_id: AgentSessionId::from_uuid(Uuid::from_u128(0x7_3000 + seed)),
                role: "member".to_owned(),
            })
            .collect(),
        observed_at: at(6_000)?,
    });
    assert!(matches!(
        legacy_create,
        Err(crate::OperationsError::Conflict(
            "team workspace import not verified"
        ))
    ));
    assert_eq!(catalog.teams(org.scope(), 16)?.items().len(), 1);

    // A registered Organization that also carries legacy leadership fails
    // closed instead of falling back to the session-bound authority.
    catalog.connection.execute(
        "INSERT INTO ops_leadership(workspace_id,scope_kind,activity_id,team_id,state,leader_participant_id,leadership_revision,stabilization_until_ms,current_election_id,updated_at_ms) VALUES(?1,0,NULL,NULL,'ACTIVE',?2,1,NULL,NULL,1)",
        params![org.into_uuid().as_bytes(), Uuid::from_u128(0x5).as_bytes()],
    )?;
    assert!(matches!(
        catalog.organization_ledger(org),
        Err(OrganizationError::Operations(
            crate::OperationsError::Corrupt(_)
        ))
    ));
    assert!(matches!(
        catalog.add_organization_team_member(&add_cmd(&team, 1, 3)?),
        Err(OrganizationError::Operations(
            crate::OperationsError::Corrupt(_)
        ))
    ));
    Ok(())
}

pub(super) fn create_run(
    catalog: &mut OperationsCatalog,
    workspace_id: WorkspaceId,
    seed: u128,
) -> Result<Uuid, Box<dyn Error>> {
    let run = catalog.create_dag_run(&CreateDagRunCommand {
        request_id: Uuid::from_u128(0x8_0000 + seed),
        workspace_id,
        title: "organization staffed run".to_owned(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Auto,
        max_members: 12,
        max_spawn_depth: 4,
        max_total_turns: 100,
        required_verifier_quorum: 1,
        excluded_models: BTreeSet::new(),
        baseline_commit_oid: DagRunCommitOid::new("a".repeat(40))?,
        baseline_tree_blake3: [0x11; 32],
        created_at_ms: 1_000,
    })?;
    Ok(run.dag_run_id())
}

pub(super) fn bind_cmd(
    dag_run_id: Uuid,
    run_workspace_id: WorkspaceId,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
) -> BindDagRunOrganizationStaffingCommand {
    let coordinator = organization.orchestrator_participation_id();
    let mut members = vec![OrganizationStaffingMember {
        participation_id: coordinator,
        participant_id: Uuid::from_u128(0x9_0000),
        role: OrganizationStaffingRole::Coordinator,
    }];
    for (index, member) in team.members().iter().enumerate() {
        members.push(OrganizationStaffingMember {
            participation_id: member.participation_id(),
            participant_id: Uuid::from_u128(0x9_0001 + index as u128),
            role: OrganizationStaffingRole::Worker,
        });
    }
    BindDagRunOrganizationStaffingCommand {
        dag_run_id,
        run_workspace_id,
        organization_id: organization.organization_id(),
        team_id: team.team().team_id(),
        coordinator_kind: OrganizationStaffingCoordinatorKind::Orchestrator,
        coordinator_participation_id: coordinator,
        team_revision: team.team().revision(),
        team_leadership_revision: team.leadership().revision(),
        organization_revision: organization.revision(),
        members,
        bound_at_ms: 7_000,
    }
}

#[test]
fn dag_run_staffing_binds_observed_roster_once_and_excludes_legacy_binding() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let organization = create_org(&mut catalog, 5)?;
    let org = organization.organization_id();
    let team = catalog
        .create_organization_team(&team_cmd(org, 1, 4, &[1, 2])?)?
        .team;
    let OrganizationTeamStaffingRead::Ready(snapshot) =
        catalog.organization_team_staffing_snapshot(org, team.team().team_id())?
    else {
        return Err("organization team staffing snapshot not ready".into());
    };
    assert_eq!(snapshot.team, team);

    let run_workspace = org.scope();
    let dag_run_id = create_run(&mut catalog, run_workspace, 1)?;
    let command = bind_cmd(dag_run_id, run_workspace, &organization, &team);

    // A roster that omits a joined member is stale and binds nothing.
    let mut partial = command.clone();
    partial.members.pop();
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&partial),
        Err(OrganizationError::StaleTeamRevision)
    ));
    assert_eq!(catalog.get_dag_run_organization_staffing(dag_run_id)?, None);

    let bound = catalog.bind_dag_run_organization_staffing(&command)?;
    let replay =
        catalog.bind_dag_run_organization_staffing(&BindDagRunOrganizationStaffingCommand {
            bound_at_ms: 9_000,
            ..command.clone()
        })?;
    assert_eq!(replay, bound);
    assert_eq!(
        catalog.get_dag_run_team_ref(run_workspace, dag_run_id)?,
        Some(DagRunTeamRef {
            team_id: team.team().team_id(),
            organization_id: Some(org.into_uuid()),
        })
    );
    assert_eq!(
        catalog
            .list_dag_run_team_refs(run_workspace, &[dag_run_id])?
            .get(&dag_run_id)
            .copied()
            .and_then(|team_ref| team_ref.organization_id),
        Some(org.into_uuid())
    );

    // A run carries at most one Team binding.
    let legacy = catalog.bind_dag_run_organization(&BindDagRunOrganizationCommand {
        dag_run_id,
        workspace_id: run_workspace,
        team_id: team.team().team_id(),
        leader_participant_id: Uuid::from_u128(0x9_0000),
        leadership_revision: 1,
        bound_at_ms: 7_000,
    });
    assert!(legacy.is_err());

    // After a membership change the observed revision no longer binds.
    let changed = catalog.add_organization_team_member(&add_cmd(&team, 1, 3)?)?;
    let second_run = create_run(&mut catalog, run_workspace, 2)?;
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&bind_cmd(
            second_run,
            run_workspace,
            &organization,
            &team
        )),
        Err(OrganizationError::StaleTeamRevision)
    ));
    catalog.bind_dag_run_organization_staffing(&bind_cmd(
        second_run,
        run_workspace,
        &organization,
        &changed.team,
    ))?;

    // The other direction: a legacy-bound run never gains Organization staffing.
    let legacy_run = create_run(&mut catalog, run_workspace, 3)?;
    let legacy_binding = catalog.bind_dag_run_organization(&BindDagRunOrganizationCommand {
        dag_run_id: legacy_run,
        workspace_id: run_workspace,
        team_id: team.team().team_id(),
        leader_participant_id: Uuid::from_u128(0x9_0000),
        leadership_revision: 1,
        bound_at_ms: 7_000,
    })?;
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&bind_cmd(
            legacy_run,
            run_workspace,
            &organization,
            &changed.team
        )),
        Err(OrganizationError::Operations(
            crate::OperationsError::Conflict(_)
        ))
    ));
    assert_eq!(catalog.get_dag_run_organization_staffing(legacy_run)?, None);
    assert_eq!(legacy_binding.team_id(), team.team().team_id());
    Ok(())
}

#[test]
fn team_view_reads_joined_members_past_many_historical_rows() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 6)?.organization_id();
    let team = catalog
        .create_organization_team(&team_cmd(org, 1, 3, &[1, 2])?)?
        .team;
    let team_id = team.team().team_id();

    // LEFT rows are never deleted. Seed more of them than the shared Team
    // member page holds, sorted before every joined participation.
    for seed in 1..=(crate::MAX_TEAM_MEMBERS_PER_READ as u128 + 1) {
        let participation = Uuid::from_u128(seed);
        catalog.connection.execute(
            "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,2000,1)",
            params![
                org.into_uuid().as_bytes(),
                Uuid::from_u128(0xE_0000 + seed).as_bytes(),
                participation.as_bytes()
            ],
        )?;
        catalog.connection.execute(
            "INSERT INTO ops_team_members(workspace_id,team_id,participation_id,state,revision,joined_at_ms,left_at_ms,role) VALUES(?1,?2,?3,'LEFT',2,2000,2500,NULL)",
            params![
                org.into_uuid().as_bytes(),
                team_id.as_bytes(),
                participation.as_bytes()
            ],
        )?;
    }

    let added = catalog.add_organization_team_member(&add_cmd(&team, 1, 3)?)?;
    assert_eq!(added.team.members().len(), 3);
    // The cap counts every joined member, not a truncated page of history.
    assert!(matches!(
        catalog.add_organization_team_member(&add_cmd(&added.team, 2, 4)?),
        Err(OrganizationError::TeamMemberCapReached)
    ));

    let last = added
        .team
        .members()
        .iter()
        .map(crate::TeamMemberRecord::participation_id)
        .max_by_key(|participation| participation.into_uuid())
        .ok_or("joined members")?;
    let removed =
        catalog.remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(0x6_1001),
            organization_id: org,
            team_id,
            expected_team_revision: added.team.team().revision(),
            participation_id: last,
            observed_at: at(5_000)?,
        })?;
    assert_eq!(removed.team.members().len(), 2);
    assert!(
        removed
            .team
            .members()
            .iter()
            .all(|member| member.participation_id() != last)
    );
    Ok(())
}

#[test]
fn workspace_scope_registration_rejects_a_native_organization_id() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 7)?.organization_id();
    let scope = crate::WorkspaceProjectScope::new(
        org.into_uuid(),
        Uuid::from_u128(0x7_7001),
        1,
        1,
        "file:///organization".to_owned(),
    )?;
    let registered = catalog.register_workspace_scope(&crate::ScopeRegistrationCommand::new(
        Uuid::from_u128(0x7_7002),
        0,
        scope,
        8_000,
    )?);
    assert!(matches!(
        registered,
        Err(crate::OperationsError::Conflict(_))
    ));
    assert!(catalog.list_active_workspace_scopes()?.is_empty());
    Ok(())
}
