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

pub(super) fn register_workspace_scope(
    catalog: &mut OperationsCatalog,
    seed: u128,
) -> Result<WorkspaceId, Box<dyn Error>> {
    let workspace_id = Uuid::from_u128(0x0F00 + seed);
    let scope = crate::WorkspaceProjectScope::new(
        workspace_id,
        Uuid::from_u128(0x1F00 + seed),
        1,
        1,
        format!("file:///workspace-{seed}"),
    )?;
    catalog.register_workspace_scope(&crate::ScopeRegistrationCommand::new(
        Uuid::from_u128(0x2F00 + seed),
        0,
        scope,
        500,
    )?)?;
    Ok(WorkspaceId::from_uuid(workspace_id))
}

pub(super) fn create_org(
    catalog: &mut OperationsCatalog,
    seed: u128,
) -> Result<OrganizationRecord, Box<dyn Error>> {
    let workspace_id = register_workspace_scope(catalog, seed)?;
    let receipt = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x1_0000 + seed),
        organization_id: org_id(seed)?,
        workspace_id,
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
                persona_skill_id: None,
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
            persona_skill_id: None,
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

fn assert_create_workspace_rejections(
    catalog: &mut OperationsCatalog,
    command: &CreateOrganizationCommand,
) -> TestResult {
    let unknown_workspace = WorkspaceId::from_uuid(Uuid::from_u128(0x0F99));
    assert!(matches!(
        catalog.create_organization_with_profile_admission(
            &CreateOrganizationCommand {
                request_id: Uuid::from_u128(0x71),
                organization_id: org_id(91)?,
                workspace_id: unknown_workspace,
                ..command.clone()
            },
            false,
        ),
        Err(OrganizationError::WorkspaceScopeNotActive)
    ));
    assert!(matches!(
        catalog.create_organization_with_profile_admission(
            &CreateOrganizationCommand {
                request_id: Uuid::from_u128(0x72),
                organization_id: OrganizationId::from_uuid(unknown_workspace.into_uuid())?,
                workspace_id: unknown_workspace,
                ..command.clone()
            },
            false,
        ),
        Err(OrganizationError::ScopeConflict)
    ));
    let unregistered_ws = register_workspace_scope(catalog, 92)?;
    catalog.unregister_workspace_scope(&crate::ScopeUnregisterCommand::new(
        Uuid::from_u128(0x73),
        unregistered_ws,
        1,
        600,
    )?)?;
    assert!(matches!(
        catalog.create_organization(&CreateOrganizationCommand {
            request_id: Uuid::from_u128(0x74),
            organization_id: org_id(92)?,
            workspace_id: unregistered_ws,
            ..command.clone()
        }),
        Err(OrganizationError::WorkspaceScopeNotActive)
    ));
    assert!(matches!(
        catalog.create_organization_with_profile_admission(
            &CreateOrganizationCommand {
                request_id: Uuid::from_u128(0x75),
                organization_id: org_id(93)?,
                ..command.clone()
            },
            false,
        ),
        Err(OrganizationError::ProfileNotFound)
    ));
    Ok(())
}

#[test]
fn organization_create_replays_exactly_and_rejects_reuse_and_occupied_scopes() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = register_workspace_scope(&mut catalog, 1)?;
    let command = CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x77),
        organization_id: org_id(1)?,
        workspace_id,
        display_name: "Platform".to_owned(),
        purpose: String::new(),
        orchestrator_profile_id: profile(ORCHESTRATOR)?,
        observed_at: at(1_000)?,
    };

    assert_create_workspace_rejections(&mut catalog, &command)?;

    let created = catalog.create_organization(&command)?;
    assert!(!created.replayed);
    assert_eq!(created.organization.state(), OrganizationState::Active);
    assert_eq!(created.organization.revision(), 1);
    assert_eq!(created.organization.workspace_id(), Some(workspace_id));

    let replay = catalog.create_organization_with_profile_admission(
        &CreateOrganizationCommand {
            observed_at: at(9_000)?,
            ..command.clone()
        },
        false,
    )?;
    assert!(replay.replayed);
    assert_eq!(replay.organization, created.organization);

    let reused = catalog.create_organization(&CreateOrganizationCommand {
        display_name: "Other".to_owned(),
        ..command.clone()
    });
    assert!(matches!(reused, Err(OrganizationError::RequestIdReused)));

    let other_workspace = register_workspace_scope(&mut catalog, 2)?;
    let reused_workspace = catalog.create_organization(&CreateOrganizationCommand {
        workspace_id: other_workspace,
        ..command.clone()
    });
    assert!(matches!(
        reused_workspace,
        Err(OrganizationError::RequestIdReused)
    ));

    // Second active Organization on the same workspace is rejected before profile checks.
    assert!(matches!(
        catalog.create_organization_with_profile_admission(
            &CreateOrganizationCommand {
                request_id: Uuid::from_u128(0x76),
                organization_id: org_id(94)?,
                workspace_id,
                ..command.clone()
            },
            false,
        ),
        Err(OrganizationError::WorkspaceHasOrganization)
    ));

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

    let first =
        catalog.create_organization_team(&team_cmd(org, 1, 8, &[1, 2, 3, 4, 5, 6, 7, 8])?)?;
    assert_eq!(
        first.team.leadership().state(),
        OrganizationTeamLeadershipState::Leaderless
    );
    assert_eq!(
        first.team.leadership().basis(),
        OrganizationTeamLeadershipBasis::Created
    );
    assert_eq!(first.team.members().len(), 8);
    assert_eq!(
        first.capacity,
        OrganizationCapacity {
            teams_used: 1,
            agents_used: 9
        }
    );

    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 2, 4, &[4, 9])?),
        Err(OrganizationError::HomeTeamConflict)
    ));
    let mut reused_team_id = team_cmd(org, 2, 4, &[9, 10])?;
    reused_team_id.team_id = first.team.team().team_id();
    assert!(matches!(
        catalog.create_organization_team(&reused_team_id),
        Err(OrganizationError::TeamIdConflict)
    ));

    catalog.create_organization_team(&team_cmd(org, 2, 8, &[9, 10, 11, 12, 13, 14, 15, 16])?)?;
    // 1 Orchestrator + 16 members; four more would exceed the 20-agent cap.
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 3, 4, &[17, 18, 19, 20])?),
        Err(OrganizationError::AgentCapReached)
    ));
    let third = catalog.create_organization_team(&team_cmd(org, 3, 4, &[17, 18])?)?;
    assert_eq!(third.capacity.agents_used, 19);

    // RETIRED Teams keep counting toward the Team cap; retirement releases
    // members so they may join another Team.
    let retired = catalog.retire_organization_team(&retire_cmd(&third.team, 1)?)?;
    assert_eq!(retired.team.team().state(), TeamState::Retired);
    assert!(retired.team.members().is_empty());
    assert_eq!(retired.capacity.agents_used, 17);
    let fourth = catalog.create_organization_team(&team_cmd(org, 4, 4, &[17, 18])?)?;
    assert_eq!(fourth.capacity.teams_used, 4);
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(org, 5, 4, &[19, 20])?),
        Err(OrganizationError::TeamCapReached)
    ));

    let ledger = catalog.organization_ledger(org)?;
    assert_eq!(ledger.teams.len(), 4);
    assert_eq!(
        ledger.capacity,
        OrganizationCapacity {
            teams_used: 4,
            agents_used: 19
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

    // Removing a member who is not the leader keeps the leadership row. A
    // leader is seated only by a recorded merit selection or an elected
    // successor, so the leader-removal path (VACATED) is covered through
    // real seats by the Mission and governance tests.
    let departing = added.team.members()[0].participation_id();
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
    assert_eq!(removed.team.leadership(), added.team.leadership());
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

fn assert_staffing_rejects_foreign_workspace(
    catalog: &mut OperationsCatalog,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
) -> TestResult {
    let org = organization.organization_id();
    let foreign_workspace = register_workspace_scope(catalog, 55)?;
    assert_eq!(
        catalog.organization_team_staffing_snapshot_for_workspace(
            org,
            foreign_workspace,
            Uuid::from_u128(0xDEAD),
        )?,
        OrganizationTeamStaffingRead::ProjectMismatch
    );
    let foreign_run = create_run(catalog, foreign_workspace, 55)?;
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&bind_cmd(
            foreign_run,
            foreign_workspace,
            organization,
            team
        )),
        Err(OrganizationError::ProjectMismatch)
    ));
    // Direct inserts: a Workspace the Organization is not linked to, and the
    // Organization's own Workspace for a run of another Workspace.
    for run_workspace in [
        foreign_workspace,
        organization.workspace_id().ok_or("workspace")?,
    ] {
        let direct = insert_staffing_row(catalog, foreign_run, run_workspace, organization, team);
        assert_aborted(&direct, STAFFING);
    }
    Ok(())
}

const STAFFING: &str = "organization staffing workspace mismatch";

/// A direct staffing insert of `team` for `dag_run_id`, bypassing the
/// store's checks.
fn insert_staffing_row(
    catalog: &OperationsCatalog,
    dag_run_id: Uuid,
    run_workspace: WorkspaceId,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
) -> Result<usize, crate::pg_db::Error> {
    catalog.connection.execute(
        "INSERT INTO ops_org_dag_run_staffing(dag_run_id,run_workspace_id,organization_id,team_id,coordinator_kind,coordinator_participation_id,team_revision,team_leadership_revision,org_revision,roster_digest,bound_at_ms) VALUES(?1,?2,?3,?4,'ORCHESTRATOR',?5,1,1,1,?6,7000)",
        params![
            dag_run_id.as_bytes(),
            run_workspace.into_uuid().as_bytes(),
            organization.organization_id().into_uuid().as_bytes(),
            team.team().team_id().as_bytes(),
            organization.orchestrator_participation_id().into_uuid().as_bytes(),
            [0x22_u8; 32].as_slice(),
        ],
    )
}

fn seed_legacy_team(
    catalog: &OperationsCatalog,
    workspace_id: WorkspaceId,
    team_id: Uuid,
) -> TestResult {
    catalog.connection.execute(
        "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_by_participation_id,created_by_profile_id,created_by_participant_id,created_by_session_id,created_at_ms,updated_at_ms,formed_at_ms) VALUES(?1,?2,'Legacy Team','Mutual exclusion check','ACTIVE',1,'operator','Local operator',NULL,NULL,NULL,NULL,1000,1000,1000)",
        params![team_id.as_bytes(), workspace_id.into_uuid().as_bytes()],
    )?;
    Ok(())
}

fn legacy_bind_cmd(
    dag_run_id: Uuid,
    workspace_id: WorkspaceId,
    team_id: Uuid,
) -> BindDagRunOrganizationCommand {
    BindDagRunOrganizationCommand {
        dag_run_id,
        workspace_id,
        team_id,
        leader_participant_id: Uuid::from_u128(0x9_0000),
        leadership_revision: 1,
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

    let run_workspace = organization
        .workspace_id()
        .ok_or("organization workspace")?;
    assert_staffing_rejects_foreign_workspace(&mut catalog, &organization, &team)?;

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
    let legacy_team_id = Uuid::from_u128(0x9_1001);
    seed_legacy_team(&catalog, run_workspace, legacy_team_id)?;
    let legacy = catalog.bind_dag_run_organization(&legacy_bind_cmd(
        dag_run_id,
        run_workspace,
        legacy_team_id,
    ));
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
    let legacy_binding = catalog.bind_dag_run_organization(&legacy_bind_cmd(
        legacy_run,
        run_workspace,
        legacy_team_id,
    ))?;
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
    assert_eq!(legacy_binding.team_id(), legacy_team_id);

    assert_staffing_refuses_archived_organization(&mut catalog, &organization, &changed.team)
}

/// An ARCHIVED Organization takes no staffing row, even for a run of the
/// Workspace it stays linked to.
fn assert_staffing_refuses_archived_organization(
    catalog: &mut OperationsCatalog,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
) -> TestResult {
    let run_workspace = organization.workspace_id().ok_or("workspace")?;
    catalog.connection.execute(
        "UPDATE ops_org_registry SET state='ARCHIVED',updated_at_ms=8000 WHERE organization_id=?1",
        params![organization.organization_id().into_uuid().as_bytes()],
    )?;
    let archived_run = create_run(catalog, run_workspace, 4)?;
    let direct = insert_staffing_row(catalog, archived_run, run_workspace, organization, team);
    assert_aborted(&direct, STAFFING);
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
    let organization = create_org(&mut catalog, 7)?;
    let org = organization.organization_id();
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
    let active = catalog.list_active_workspace_scopes()?;
    assert_eq!(active.len(), 1);
    assert_eq!(
        Some(active[0].scope().workspace_id()),
        organization.workspace_id().map(WorkspaceId::into_uuid)
    );
    Ok(())
}

/// The direct write was aborted by the trigger raising `needle`.
fn assert_aborted<E: std::fmt::Display + std::fmt::Debug>(result: &Result<usize, E>, needle: &str) {
    assert!(
        result
            .as_ref()
            .err()
            .is_some_and(|err| err.to_string().contains(needle)),
        "expected `{needle}` abort, got: {result:?}"
    );
}

/// A direct link insert aborts for a Workspace an ACTIVE Organization
/// already holds, for an unregistered scope and for an ARCHIVED
/// Organization, each with every other condition met.
fn assert_link_insert_guard(
    catalog: &mut OperationsCatalog,
    linked_ws: WorkspaceId,
    free_ws: WorkspaceId,
) -> TestResult {
    const LINK: &str = "organization workspace link";
    let unlinked = org_id(24)?;
    seed_unlinked_organization(catalog, unlinked, Uuid::from_u128(0xB_0003))?;
    let link = |catalog: &OperationsCatalog, workspace: WorkspaceId, request: u128| {
        catalog.connection.execute(
            "INSERT INTO ops_org_workspace_links(organization_id,workspace_id,request_id,linked_at_ms) VALUES(?1,?2,?3,5000)",
            params![
                unlinked.into_uuid().as_bytes(),
                workspace.into_uuid().as_bytes(),
                Uuid::from_u128(request).as_bytes(),
            ],
        )
    };
    assert_aborted(&link(catalog, linked_ws, 0xA_0011), LINK);

    let unregistered = register_workspace_scope(catalog, 25)?;
    catalog.unregister_workspace_scope(&crate::ScopeUnregisterCommand::new(
        Uuid::from_u128(0xA_0012),
        unregistered,
        1,
        600,
    )?)?;
    assert_aborted(&link(catalog, unregistered, 0xA_0013), LINK);

    catalog.archive_organization(&ArchiveOrganizationCommand {
        request_id: Uuid::from_u128(0xA_0014),
        organization_id: unlinked,
        observed_at: at(4_000)?,
    })?;
    assert_aborted(&link(catalog, free_ws, 0xA_0015), LINK);
    Ok(())
}

/// `ACTIVE -> ARCHIVED` aborts when it also changes the display name, the
/// purpose, the revision or the seat. The seat guard fires before the state
/// guard on the last two, so their message is the seat's.
fn assert_archive_changes_registry_state_alone(
    catalog: &OperationsCatalog,
    organization_id: OrganizationId,
) {
    const STATE: &str = "organization registry state transition";
    const SEAT: &str = "organization orchestrator seat";
    for (change, needle) in [
        ("display_name='Renamed'", STATE),
        ("purpose='Changed'", STATE),
        ("revision=revision+1", SEAT),
        ("orchestrator_participation_id=organization_id", SEAT),
    ] {
        let sql = format!(
            "UPDATE ops_org_registry SET state='ARCHIVED',updated_at_ms=4500,{change} WHERE organization_id=?1"
        );
        let refused = catalog
            .connection
            .execute(&sql, params![organization_id.into_uuid().as_bytes()]);
        assert_aborted(&refused, needle);
    }
}

#[test]
fn workspace_link_and_registry_state_triggers_enforce_immutability_and_final_archive() -> TestResult
{
    let (_guard, mut catalog) = TempCatalog::open()?;
    let org = create_org(&mut catalog, 21)?;
    let ws1 = org.workspace_id().ok_or("ws1")?;
    let ws2 = register_workspace_scope(&mut catalog, 22)?;

    let update_link = catalog.connection.execute(
        "UPDATE ops_org_workspace_links SET workspace_id=?2 WHERE organization_id=?1",
        params![
            org.organization_id().into_uuid().as_bytes(),
            ws2.into_uuid().as_bytes(),
        ],
    );
    assert_aborted(&update_link, "immutable ops_org_workspace_links");

    let delete_link = catalog.connection.execute(
        "DELETE FROM ops_org_workspace_links WHERE organization_id=?1",
        params![org.organization_id().into_uuid().as_bytes()],
    );
    assert_aborted(&delete_link, "immutable ops_org_workspace_links");
    assert_link_insert_guard(&mut catalog, ws1, ws2)?;
    assert_archive_changes_registry_state_alone(&catalog, org.organization_id());

    // Archive makes the registry row final, while letting a fresh Organization
    // claim the same Workspace (C1a / O1).
    let archived = catalog.archive_organization(&ArchiveOrganizationCommand {
        request_id: Uuid::from_u128(0xA_0001),
        organization_id: org.organization_id(),
        observed_at: at(5_000)?,
    })?;
    assert!(!archived.replayed);
    assert_eq!(archived.organization.state(), OrganizationState::Archived);
    assert_eq!(archived.organization.revision(), org.revision());
    assert_eq!(archived.organization.workspace_id(), Some(ws1));

    let reactivate = catalog.connection.execute(
        "UPDATE ops_org_registry SET state='ACTIVE',updated_at_ms=6000 WHERE organization_id=?1",
        params![org.organization_id().into_uuid().as_bytes()],
    );
    assert_aborted(&reactivate, "organization registry state transition");

    let empty_read = catalog.workspace_organization(ws1)?;
    assert_eq!(empty_read.organization, None);
    assert_eq!(empty_read.activity, None);

    let replacement = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0xA_0002),
        organization_id: org_id(23)?,
        workspace_id: ws1,
        display_name: "Replacement Org".to_owned(),
        purpose: "Fresh living organization on re-registered workspace".to_owned(),
        orchestrator_profile_id: profile(ORCHESTRATOR)?,
        observed_at: at(6_000)?,
    })?;
    assert!(!replacement.replayed);
    assert_eq!(replacement.organization.workspace_id(), Some(ws1));
    let active_read = catalog.workspace_organization(ws1)?;
    assert_eq!(active_read.organization, Some(replacement.organization));
    assert_eq!(active_read.activity, Some(OrganizationActivity::default()));
    Ok(())
}

fn seed_unlinked_organization(
    catalog: &OperationsCatalog,
    unlinked_id: OrganizationId,
    unlinked_team: Uuid,
) -> TestResult {
    let orch_part = Uuid::from_u128(0xB_0001);
    catalog.connection.execute(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,1000,1)",
        params![
            unlinked_id.into_uuid().as_bytes(),
            profile(ORCHESTRATOR)?.into_uuid().as_bytes(),
            orch_part.as_bytes(),
        ],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES(?1,'Legacy Unlinked','Pre-P1','ACTIVE',?2,1,?3,1000,1000)",
        params![
            unlinked_id.into_uuid().as_bytes(),
            orch_part.as_bytes(),
            Uuid::from_u128(0xB_0002).as_bytes(),
        ],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_by_participation_id,created_by_profile_id,created_by_participant_id,created_by_session_id,created_at_ms,updated_at_ms,formed_at_ms) VALUES(?1,?2,'Legacy Team','Purpose','ACTIVE',1,'operator','Local operator',NULL,NULL,NULL,NULL,1000,1000,1000)",
        params![unlinked_team.as_bytes(), unlinked_id.into_uuid().as_bytes()],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_org_team_settings(organization_id,team_id,max_members,revision) VALUES(?1,?2,4,1)",
        params![unlinked_id.into_uuid().as_bytes(), unlinked_team.as_bytes()],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_org_team_leadership(organization_id,team_id,state,leader_participation_id,revision,basis,basis_ref,updated_at_ms) VALUES(?1,?2,'LEADERLESS',NULL,1,'VACATED',NULL,1000)",
        params![unlinked_id.into_uuid().as_bytes(), unlinked_team.as_bytes()],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_org_recall_signal_epochs(organization_id,enabled_at_ms,scanned_through_ms) VALUES(?1,1000,1000)",
        params![unlinked_id.into_uuid().as_bytes()],
    )?;
    catalog.connection.execute(
        "INSERT INTO ops_org_orchestrator_signals(signal_id,organization_id,kind,grounds_key,seat_revision,orchestrator_participation_id,facts_json,detected_at_ms,state) VALUES(?1,?2,'POOR_DIRECT_RESULT',?3,1,?4,'{}',1000,'PENDING')",
        params![
            Uuid::from_u128(0xB_0004).as_bytes(),
            unlinked_id.into_uuid().as_bytes(),
            Uuid::from_u128(0xB_0005).as_bytes(),
            orch_part.as_bytes(),
        ],
    )?;
    Ok(())
}

#[test]
fn unlinked_and_archived_organizations_refuse_mutations_binds_and_tickers_while_serving_reads()
-> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let unlinked_id = org_id(31)?;
    let unlinked_team = Uuid::from_u128(0xB_0003);
    seed_unlinked_organization(&catalog, unlinked_id, unlinked_team)?;

    assert!(!catalog.has_active_organization_authority(unlinked_id)?);
    let listed = catalog.list_organizations()?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].workspace_id(), None);
    let ledger = catalog.organization_ledger(unlinked_id)?;
    assert_eq!(ledger.organization.workspace_id(), None);
    assert_eq!(ledger.teams.len(), 1);
    let run_ws = register_workspace_scope(&mut catalog, 32)?;
    let run_id = create_run(&mut catalog, run_ws, 32)?;
    let unlinked_bind = bind_cmd(run_id, run_ws, &ledger.organization, &ledger.teams[0]);

    // Mutations, staffing snapshot and bind refuse unlinked Organizations.
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(unlinked_id, 9, 4, &[1, 2])?),
        Err(OrganizationError::OrganizationNotFound)
    ));
    assert_eq!(
        catalog.organization_team_staffing_snapshot(unlinked_id, unlinked_team)?,
        OrganizationTeamStaffingRead::OrganizationNotFound
    );
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&unlinked_bind),
        Err(OrganizationError::OrganizationNotFound)
    ));
    // Governance due queries skip unlinked Organizations (C2/O16).
    assert!(catalog.governance_driver_teams(None, 32)?.is_empty());
    assert!(
        catalog
            .orchestrator_driver_organizations(None, 32)?
            .is_empty()
    );

    // Unknown workspace returns None/None (O3).
    let unknown_ws = WorkspaceId::from_uuid(Uuid::from_u128(0xB_9999));
    let unknown_read = catalog.workspace_organization(unknown_ws)?;
    assert_eq!(unknown_read.workspace_id, unknown_ws);
    assert_eq!(unknown_read.organization, None);
    assert_eq!(unknown_read.activity, None);

    // Archive is the one mutation accepted by an unlinked Organization and
    // dismisses its PENDING orchestrator signal.
    let archived = catalog.archive_organization(&ArchiveOrganizationCommand {
        request_id: Uuid::from_u128(0xB_0006),
        organization_id: unlinked_id,
        observed_at: at(3_000)?,
    })?;
    assert!(!archived.replayed);
    assert_eq!(archived.organization.state(), OrganizationState::Archived);
    assert_eq!(archived.organization.workspace_id(), None);
    assert_eq!(archived.organization.revision(), 1);

    // Native reads still serve archived Organizations; mutations and binds refuse them.
    let archived_ledger = catalog.organization_ledger(unlinked_id)?;
    assert_eq!(
        archived_ledger.organization.state(),
        OrganizationState::Archived
    );
    assert!(matches!(
        catalog.create_organization_team(&team_cmd(unlinked_id, 10, 4, &[1, 2])?),
        Err(OrganizationError::OrganizationNotFound)
    ));
    assert_eq!(
        catalog.organization_team_staffing_snapshot(unlinked_id, unlinked_team)?,
        OrganizationTeamStaffingRead::OrganizationNotFound
    );
    assert!(matches!(
        catalog.bind_dag_run_organization_staffing(&unlinked_bind),
        Err(OrganizationError::OrganizationNotFound)
    ));
    assert!(catalog.governance_driver_teams(None, 32)?.is_empty());
    assert!(
        catalog
            .orchestrator_driver_organizations(None, 32)?
            .is_empty()
    );
    Ok(())
}

fn archive_attempt(
    catalog: &mut OperationsCatalog,
    organization_id: OrganizationId,
    seed: u128,
    now_ms: i64,
) -> Result<OrganizationArchiveReceipt, OrganizationError> {
    let observed_at = TimestampMillis::new(now_ms)
        .map_err(|_| crate::OperationsError::Bounds("test timestamp"))?;
    catalog.archive_organization(&ArchiveOrganizationCommand {
        request_id: Uuid::from_u128(0xC_1000 + seed),
        organization_id,
        observed_at,
    })
}

/// The Workspace read counts the one bound run as running and the archive
/// is refused for it.
fn assert_one_running_run_keeps_busy(
    catalog: &mut OperationsCatalog,
    org: OrganizationId,
    workspace_id: WorkspaceId,
    seed: u128,
) -> TestResult {
    assert_eq!(
        catalog.workspace_organization(workspace_id)?.activity,
        Some(OrganizationActivity {
            running_runs: 1,
            open_missions: 0,
            open_governance: 0,
            dispatched_turns: 0,
        })
    );
    assert!(matches!(
        archive_attempt(catalog, org, seed, 10_000),
        Err(OrganizationError::OrganizationBusy(OrganizationActivity {
            running_runs: 1,
            ..
        }))
    ));
    Ok(())
}

fn assert_archive_blocks_runs_and_missions(
    fx: &mut mission::tests::Fixture,
    organization: &OrganizationRecord,
    workspace_id: WorkspaceId,
    team: &OrganizationTeamView,
) -> TestResult {
    let org = organization.organization_id();
    let run_id = create_run(&mut fx.catalog, workspace_id, 41)?;
    fx.catalog.bind_dag_run_organization_staffing(&bind_cmd(
        run_id,
        workspace_id,
        organization,
        team,
    ))?;
    let Err(OrganizationError::OrganizationBusy(busy)) =
        archive_attempt(&mut fx.catalog, org, 1, 10_000)
    else {
        return Err("expected OrganizationBusy for ACTIVE run".into());
    };
    assert_eq!(busy.running_runs, 1);
    assert!(busy.busy_summary().contains("runningRuns=1"));
    fx.catalog.connection.execute(
        "UPDATE ops_dag_runs SET state='CONVERGING' WHERE dag_run_id=?1",
        params![run_id.as_bytes()],
    )?;
    assert_one_running_run_keeps_busy(&mut fx.catalog, org, workspace_id, 2)?;
    fx.catalog.connection.execute(
        "UPDATE ops_dag_runs SET state='CANDIDATE_READY',converged_commit_oid='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',converged_tree_blake3=?2,converged_diff_digest=?2 WHERE dag_run_id=?1",
        params![run_id.as_bytes(), [0xBB_u8; 32].as_slice()],
    )?;
    assert_one_running_run_keeps_busy(&mut fx.catalog, org, workspace_id, 6)?;
    fx.catalog.connection.execute(
        "UPDATE ops_dag_runs SET state='ABORTED' WHERE dag_run_id=?1",
        params![run_id.as_bytes()],
    )?;

    fx.started(1, &[(10, 1, 1)], &[1])?;
    let Err(OrganizationError::OrganizationBusy(busy)) =
        archive_attempt(&mut fx.catalog, org, 3, 10_000)
    else {
        return Err("expected OrganizationBusy for OPEN mission".into());
    };
    assert_eq!(busy.open_missions, 1);
    fx.accepted(1, 10)?;
    fx.qualify(1, &[1])?;
    fx.respond(1, 1, mission::MissionCandidateResponse::Accepted)?;
    fx.evaluate(1, None)?;
    Ok(())
}

fn assert_archive_blocks_governance_and_turns(
    fx: &mut mission::tests::Fixture,
    org: OrganizationId,
    team_id: Uuid,
) -> Result<i64, Box<dyn Error>> {
    let clock = |ms: i64| {
        move || TimestampMillis::new(ms).map_err(|_| crate::OperationsError::Bounds("clock"))
    };
    let recall_at = 3_602_000_i64;
    let open_recall = governance::OrganizationGovernanceRequest {
        request_id: Uuid::from_u128(0xC_3001),
        organization_id: org,
        team_id,
        motion_id: Uuid::from_u128(0xC_3002),
        command: governance::OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: 2,
            grounds: Some("Verify busy check".to_owned()),
        },
    };
    fx.catalog
        .execute_organization_governance(&open_recall, clock(recall_at))?;
    let Err(OrganizationError::OrganizationBusy(busy)) =
        archive_attempt(&mut fx.catalog, org, 4, recall_at + 10)
    else {
        return Err("expected OrganizationBusy for OPEN governance".into());
    };
    assert_eq!(busy.open_governance, 1);
    assert_eq!(busy.dispatched_turns, 0);

    let plan = fx
        .catalog
        .plan_recall_turns(org, team_id, clock(recall_at + 20))?;
    let first_turn = plan.pending.first().ok_or("pending recall opinion turn")?;
    let dispatch = governance::TurnDispatch {
        profile_revision: 1,
        engine: "codex".to_owned(),
        model: None,
        run_id: Uuid::from_u128(0xC_3003),
        prompt_digest: [7_u8; 32],
    };
    let governance::ClaimOutcome::Claimed(handle) =
        fx.catalog
            .claim_governance_turn(first_turn.turn_id, &dispatch, clock(recall_at + 30))?
    else {
        return Err("expected Claimed turn".into());
    };
    let Err(OrganizationError::OrganizationBusy(busy)) =
        archive_attempt(&mut fx.catalog, org, 5, recall_at + 40)
    else {
        return Err("expected OrganizationBusy for DISPATCHED turn".into());
    };
    assert_eq!(busy.open_governance, 1);
    assert_eq!(busy.dispatched_turns, 1);

    let reply = format!(
        "```json\n{{\"token\":\"{}\",\"opinion\":\"Reviewed.\"}}\n```",
        handle.token()
    );
    fx.catalog
        .record_recall_opinion_result(*handle, &reply, clock(recall_at + 50))?;
    let after_deadlines = recall_at + 10_000_000;
    fx.catalog
        .plan_recall_turns(org, team_id, clock(after_deadlines))?;
    fx.catalog
        .close_due_recall(org, team_id, clock(after_deadlines))?;
    Ok(after_deadlines)
}

fn seed_pending_archive_signals(
    catalog: &OperationsCatalog,
    organization: &OrganizationRecord,
    team_id: Uuid,
    leader_participation: crate::WorkspaceParticipationId,
    signal_at: i64,
) -> Result<(Uuid, Uuid), Box<dyn Error>> {
    let org = organization.organization_id();
    catalog.connection.execute(
        "INSERT INTO ops_org_recall_signal_epochs(organization_id,enabled_at_ms,scanned_through_ms) VALUES(?1,?2,?2)",
        params![org.into_uuid().as_bytes(), signal_at],
    )?;
    let recall_signal_id = Uuid::from_u128(0xC_5001);
    catalog.connection.execute(
        "INSERT INTO ops_org_recall_signals(signal_id,organization_id,team_id,kind,grounds_key,leader_participation_id,leadership_revision,facts_json,detected_at_ms,state) VALUES(?1,?2,?3,'POOR_MISSION_RESULT',?4,?5,2,'{}',?6,'PENDING')",
        params![
            recall_signal_id.as_bytes(),
            org.into_uuid().as_bytes(),
            team_id.as_bytes(),
            Uuid::from_u128(0xC_5002).as_bytes(),
            leader_participation.into_uuid().as_bytes(),
            signal_at + 100,
        ],
    )?;
    let orch_signal_id = Uuid::from_u128(0xC_5003);
    catalog.connection.execute(
        "INSERT INTO ops_org_orchestrator_signals(signal_id,organization_id,kind,grounds_key,seat_revision,orchestrator_participation_id,facts_json,detected_at_ms,state) VALUES(?1,?2,'POOR_DIRECT_RESULT',?3,1,?4,'{}',?5,'PENDING')",
        params![
            orch_signal_id.as_bytes(),
            org.into_uuid().as_bytes(),
            Uuid::from_u128(0xC_5004).as_bytes(),
            organization
                .orchestrator_participation_id()
                .into_uuid()
                .as_bytes(),
            signal_at + 200,
        ],
    )?;
    Ok((recall_signal_id, orch_signal_id))
}

fn assert_archive_dismisses_pending_signals_and_replays(
    catalog: &mut OperationsCatalog,
    organization: &OrganizationRecord,
    workspace_id: WorkspaceId,
    team_id: Uuid,
    leader_participation: crate::WorkspaceParticipationId,
    signal_at: i64,
) -> TestResult {
    let org = organization.organization_id();
    let (recall_signal_id, orch_signal_id) = seed_pending_archive_signals(
        catalog,
        organization,
        team_id,
        leader_participation,
        signal_at,
    )?;

    assert_eq!(
        catalog.workspace_organization(workspace_id)?.activity,
        Some(OrganizationActivity::default())
    );
    let archive_at = signal_at + 500;
    let archive_cmd = ArchiveOrganizationCommand {
        request_id: Uuid::from_u128(0xC_6001),
        organization_id: org,
        observed_at: at(archive_at)?,
    };
    let archived = catalog.archive_organization(&archive_cmd)?;
    assert!(!archived.replayed);
    assert_eq!(archived.organization.state(), OrganizationState::Archived);
    assert_eq!(archived.organization.revision(), 1);
    assert_eq!(archived.organization.updated_at_ms(), archive_at);

    for (table, signal_id) in [
        ("ops_org_recall_signals", recall_signal_id),
        ("ops_org_orchestrator_signals", orch_signal_id),
    ] {
        let sql = format!(
            "SELECT state,close_reason,closed_at_ms,retry_after_ms FROM {table} WHERE signal_id=?1"
        );
        let (state, reason, closed_at, retry): (String, Option<String>, Option<i64>, Option<i64>) =
            catalog
                .connection
                .query_row(&sql, params![signal_id.as_bytes()], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
        assert_eq!(state, "DISMISSED");
        assert_eq!(reason.as_deref(), Some("ORGANIZATION_ARCHIVED"));
        assert_eq!(closed_at, Some(archive_at));
        assert_eq!(retry, None);
    }

    let replayed_archive = catalog.archive_organization(&archive_cmd)?;
    assert!(replayed_archive.replayed);
    assert_eq!(replayed_archive.organization, archived.organization);
    assert!(matches!(
        catalog.archive_organization(&ArchiveOrganizationCommand {
            organization_id: org_id(999)?,
            ..archive_cmd
        }),
        Err(OrganizationError::RequestIdReused)
    ));
    assert!(matches!(
        archive_attempt(catalog, org_id(999)?, 98, archive_at + 50),
        Err(OrganizationError::OrganizationNotFound)
    ));
    assert!(matches!(
        archive_attempt(catalog, org, 99, archive_at + 100),
        Err(OrganizationError::OrganizationArchived)
    ));

    let replayed_create = catalog.create_organization(&CreateOrganizationCommand {
        request_id: Uuid::from_u128(0x1_0001),
        organization_id: org,
        workspace_id,
        display_name: "Org 1".to_owned(),
        purpose: "Ship native organizations".to_owned(),
        orchestrator_profile_id: profile(ORCHESTRATOR)?,
        observed_at: at(archive_at + 200)?,
    })?;
    assert!(replayed_create.replayed);
    assert_eq!(
        replayed_create.organization.state(),
        OrganizationState::Archived
    );
    Ok(())
}

#[test]
fn archive_organization_blocks_each_activity_category_and_dismisses_pending_signals() -> TestResult
{
    let mut fx = mission::tests::Fixture::open_with(6, &[1, 2, 3])?;
    let organization = fx.organization.clone();
    let org = organization.organization_id();
    let workspace_id = organization
        .workspace_id()
        .ok_or("organization workspace")?;
    let team = fx.team.clone();
    let team_id = team.team().team_id();
    let leader_participation = fx.member(1)?;

    assert_archive_blocks_runs_and_missions(&mut fx, &organization, workspace_id, &team)?;
    let after_deadlines = assert_archive_blocks_governance_and_turns(&mut fx, org, team_id)?;
    assert_archive_dismisses_pending_signals_and_replays(
        &mut fx.catalog,
        &organization,
        workspace_id,
        team_id,
        leader_participation,
        after_deadlines + 1_000,
    )
}

#[allow(clippy::too_many_lines)]
#[test]
fn organization_team_member_persona_override_persists_replays_and_clears_on_leave_or_retire()
-> TestResult {
    let (_tmp, mut catalog) = TempCatalog::open()?;
    let organization = create_org(&mut catalog, 0x90)?;
    let org = organization.organization_id();

    // Reject malformed personaSkillId fail-closed.
    let bad_create = CreateOrganizationTeamCommand {
        request_id: Uuid::from_u128(0x9010),
        organization_id: org,
        team_id: Uuid::from_u128(0x9020),
        name: "Alpha".to_owned(),
        purpose: "Verify persona validation".to_owned(),
        max_members: 4,
        members: vec![
            OrganizationTeamMemberInput {
                profile_id: profile(1)?,
                role: Some("analyst".to_owned()),
                persona_skill_id: Some("../bad/path".to_owned()),
            },
            OrganizationTeamMemberInput {
                profile_id: profile(2)?,
                role: None,
                persona_skill_id: None,
            },
        ],
        observed_at: at(2_000)?,
    };
    assert!(matches!(
        catalog.create_organization_team(&bad_create),
        Err(OrganizationError::InvalidInput(
            "team member personaSkillId"
        ))
    ));

    // Create team with one per-member persona override and one blank (normalized to None).
    let team_id = Uuid::from_u128(0x9021);
    let create_cmd = CreateOrganizationTeamCommand {
        request_id: Uuid::from_u128(0x9011),
        organization_id: org,
        team_id,
        name: "Quant".to_owned(),
        purpose: "Verify persona persistence".to_owned(),
        max_members: 4,
        members: vec![
            OrganizationTeamMemberInput {
                profile_id: profile(1)?,
                role: Some("lead".to_owned()),
                persona_skill_id: Some("persona-quant-ceo".to_owned()),
            },
            OrganizationTeamMemberInput {
                profile_id: profile(2)?,
                role: Some("builder".to_owned()),
                persona_skill_id: Some("   ".to_owned()),
            },
        ],
        observed_at: at(2_000)?,
    };
    let created = catalog.create_organization_team(&create_cmd)?;
    assert!(!created.replayed);
    let member_persona =
        |view: &OrganizationTeamView, seed: u128| -> Result<Option<String>, Box<dyn Error>> {
            let pid = profile(seed)?.into_uuid();
            Ok(view
                .members()
                .iter()
                .find(|m| m.profile_id() == Some(pid))
                .and_then(|m| m.persona_skill_id().map(str::to_owned)))
        };
    assert_eq!(
        member_persona(&created.team, 1)?.as_deref(),
        Some("persona-quant-ceo")
    );
    assert_eq!(member_persona(&created.team, 2)?, None);

    // Exact replay succeeds; conflicting persona on same request_id rejects RequestIdReused.
    let replayed = catalog.create_organization_team(&create_cmd)?;
    assert!(replayed.replayed);
    let mut conflicting = create_cmd.clone();
    conflicting.members[0].persona_skill_id = Some("persona-other".to_owned());
    assert!(matches!(
        catalog.create_organization_team(&conflicting),
        Err(OrganizationError::RequestIdReused)
    ));

    // Add member with explicit persona override.
    let add_cmd = AddOrganizationTeamMemberCommand {
        request_id: Uuid::from_u128(0x9012),
        organization_id: org,
        team_id,
        expected_team_revision: created.team.team().revision(),
        member: OrganizationTeamMemberInput {
            profile_id: profile(3)?,
            role: Some("risk".to_owned()),
            persona_skill_id: Some("persona-risk-underwriter".to_owned()),
        },
        observed_at: at(3_000)?,
    };
    let added = catalog.add_organization_team_member(&add_cmd)?;
    assert_eq!(
        member_persona(&added.team, 3)?.as_deref(),
        Some("persona-risk-underwriter")
    );

    // Remove member and rejoin without persona override -> stale override must be cleared.
    let p3_part = added
        .team
        .members()
        .iter()
        .find(|m| {
            m.profile_id()
                == Some(
                    profile(3)
                        .ok()
                        .map(AgentProfileId::into_uuid)
                        .unwrap_or_default(),
                )
        })
        .map(crate::TeamMemberRecord::participation_id)
        .ok_or("missing member 3")?;
    let removed =
        catalog.remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::from_u128(0x9013),
            organization_id: org,
            team_id,
            expected_team_revision: added.team.team().revision(),
            participation_id: p3_part,
            observed_at: at(4_000)?,
        })?;
    let rejoined = catalog.add_organization_team_member(&AddOrganizationTeamMemberCommand {
        request_id: Uuid::from_u128(0x9014),
        organization_id: org,
        team_id,
        expected_team_revision: removed.team.team().revision(),
        member: OrganizationTeamMemberInput {
            profile_id: profile(3)?,
            role: Some("general".to_owned()),
            persona_skill_id: None,
        },
        observed_at: at(5_000)?,
    })?;
    assert_eq!(member_persona(&rejoined.team, 3)?, None);

    // Retiring team clears sidecar persona rows.
    let _retired = catalog.retire_organization_team(&RetireOrganizationTeamCommand {
        request_id: Uuid::from_u128(0x9015),
        organization_id: org,
        team_id,
        expected_team_revision: rejoined.team.team().revision(),
        observed_at: at(6_000)?,
    })?;
    let remaining_personas: i64 = catalog.connection.query_row(
        "SELECT COUNT(*) FROM ops_org_team_member_personas WHERE organization_id=?1 AND team_id=?2",
        crate::pg_db::params![org.into_uuid().as_bytes(), team_id.as_bytes()],
        |row| row.get(0),
    )?;
    assert_eq!(remaining_personas, 0);
    Ok(())
}
