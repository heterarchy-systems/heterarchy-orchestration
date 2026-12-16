//! Contract tests for 2-tier Organization collaboration persistence.
//!
//! Covers idempotent `(organization_id, request_id)` replay and conflict
//! detection, `ops_org_dag_run_staffing` FK + Mission Merit evidence
//! compatibility, fail-closed `ceo_full_delegation` receipt authorization,
//! and `HUMAN_REVIEW` / terminal state transition invariants.

use std::collections::BTreeSet;
use std::error::Error;
use std::path::PathBuf;

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::*;
use crate::organization::mission::{
    MissionEvidenceKind, MissionObligationInput, OrganizationMissionCommand,
    OrganizationMissionRequest, PublishMissionPlan, RecordMissionCandidateEvidence,
    RecordMissionSubmission,
};
use crate::organization::{
    BindDagRunOrganizationStaffingCommand, CreateOrganizationCommand,
    CreateOrganizationTeamCommand, OrganizationId, OrganizationRecord,
    OrganizationStaffingCoordinatorKind, OrganizationStaffingMember, OrganizationStaffingRole,
    OrganizationTeamMemberInput, OrganizationTeamView,
};
use crate::{
    AddDagRunMemberCommand, ClaimDagRunTurnCommand, CreateDagRunCommand, DagRunCommitOid,
    DagRunEventAuthor, DagRunMemberIdentity, DagRunMemberState, DagRunRoleKind, DagRunState,
    DagRunTurnFailureDisposition, DagRunWorkspaceMode, ExecutionPlanKind,
    FailOrSuspendDagRunTurnCommand, OperationsCatalog, OperationsError, OrphanExecutionSweepReport,
    PostDagRunEventCommand, ScopeRegistrationCommand, StaffingPolicyKind, WorkspaceProjectScope,
};
use forge_domain::{AuthenticatedPrincipal, DirectTokenId};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const DESTINATION_ID: Uuid = Uuid::from_u128(0x9800_0000_0001);

struct TempCatalog {
    dir: PathBuf,
}

impl TempCatalog {
    fn open() -> TestResult<(Self, OperationsCatalog)> {
        let dir = std::env::temp_dir().join(format!("org-collab-ops-test-{}", Uuid::now_v7()));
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

fn profile(seed: u128) -> TestResult<AgentProfileId> {
    Ok(AgentProfileId::from_uuid(Uuid::from_u128(0xF100 + seed))?)
}

fn setup_org_with_two_teams(
    catalog: &mut OperationsCatalog,
) -> TestResult<(
    OrganizationRecord,
    WorkspaceId,
    OrganizationTeamView,
    OrganizationTeamView,
)> {
    let workspace_uuid = Uuid::from_u128(0x0F01);
    let workspace_id = WorkspaceId::from_uuid(workspace_uuid);
    let scope = WorkspaceProjectScope::new(
        workspace_uuid,
        Uuid::from_u128(0x1F01),
        1,
        1,
        "file:///workspace-collab-test".to_owned(),
    )?;
    catalog.register_workspace_scope(&ScopeRegistrationCommand::new(
        Uuid::from_u128(0x2F01),
        0,
        scope,
        500,
    )?)?;
    let org_id = OrganizationId::from_uuid(Uuid::from_u128(0x0E01))?;
    let org = catalog
        .create_organization(&CreateOrganizationCommand {
            request_id: Uuid::from_u128(0x1_0001),
            organization_id: org_id,
            workspace_id,
            display_name: "General Org".to_owned(),
            purpose: "Cross-functional execution".to_owned(),
            orchestrator_profile_id: profile(0xA0)?,
            observed_at: TimestampMillis::new(1_000).map_err(|_| "timestamp")?,
        })?
        .organization;

    let team_a = catalog
        .create_organization_team(&CreateOrganizationTeamCommand {
            request_id: Uuid::from_u128(0x2_0001),
            organization_id: org_id,
            team_id: Uuid::from_u128(0x3_0001),
            name: "Team Alpha".to_owned(),
            purpose: "Design and build primary deliverables".to_owned(),
            max_members: 4,
            members: vec![
                OrganizationTeamMemberInput {
                    profile_id: profile(1)?,
                    role: Some("specialist".to_owned()),
                    persona_skill_id: None,
                },
                OrganizationTeamMemberInput {
                    profile_id: profile(2)?,
                    role: Some("reviewer".to_owned()),
                    persona_skill_id: None,
                },
            ],
            observed_at: TimestampMillis::new(2_000).map_err(|_| "timestamp")?,
        })?
        .team;

    let team_b = catalog
        .create_organization_team(&CreateOrganizationTeamCommand {
            request_id: Uuid::from_u128(0x2_0002),
            organization_id: org_id,
            team_id: Uuid::from_u128(0x3_0002),
            name: "Team Beta".to_owned(),
            purpose: "Validate deliverables and report defects".to_owned(),
            max_members: 4,
            members: vec![
                OrganizationTeamMemberInput {
                    profile_id: profile(3)?,
                    role: Some("verifier".to_owned()),
                    persona_skill_id: None,
                },
                OrganizationTeamMemberInput {
                    profile_id: profile(4)?,
                    role: Some("auditor".to_owned()),
                    persona_skill_id: None,
                },
            ],
            observed_at: TimestampMillis::new(2_100).map_err(|_| "timestamp")?,
        })?
        .team;

    Ok((org, workspace_id, team_a, team_b))
}

fn create_staffed_team_dag_run(
    catalog: &mut OperationsCatalog,
    org: &OrganizationRecord,
    workspace_id: WorkspaceId,
    team: &OrganizationTeamView,
    seed: u128,
) -> TestResult<Uuid> {
    let run = catalog.create_dag_run(&CreateDagRunCommand {
        workspace_id,
        request_id: Uuid::from_u128(0x7_0000 + seed),
        title: format!("{} Run {seed}", team.team().name()),
        baseline_commit_oid: DagRunCommitOid::new(format!("{seed:040x}"))?,
        baseline_tree_blake3: [0x11; 32],
        max_members: 8,
        max_spawn_depth: 2,
        max_total_turns: 32,
        required_verifier_quorum: 1,
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Manual,
        excluded_models: BTreeSet::new(),
        created_at_ms: 5_000 + i64::try_from(seed)?,
    })?;
    let mut members = vec![OrganizationStaffingMember {
        participation_id: org.orchestrator_participation_id(),
        participant_id: Uuid::from_u128(0x8_0000 + seed * 10),
        role: OrganizationStaffingRole::Coordinator,
    }];
    for (idx, member) in team.members().iter().enumerate() {
        members.push(OrganizationStaffingMember {
            participation_id: member.participation_id(),
            participant_id: Uuid::from_u128(0x8_0000 + seed * 10 + u128::try_from(idx + 1)?),
            role: OrganizationStaffingRole::Worker,
        });
    }
    catalog.bind_dag_run_organization_staffing(&BindDagRunOrganizationStaffingCommand {
        dag_run_id: run.dag_run_id(),
        run_workspace_id: workspace_id,
        organization_id: org.organization_id(),
        team_id: team.team().team_id(),
        coordinator_kind: OrganizationStaffingCoordinatorKind::Orchestrator,
        coordinator_participation_id: org.orchestrator_participation_id(),
        team_revision: team.team().revision(),
        team_leadership_revision: team.leadership().revision(),
        organization_revision: org.revision(),
        members,
        bound_at_ms: 5_500 + i64::try_from(seed)?,
    })?;
    Ok(run.dag_run_id())
}

#[test]
fn idempotent_replay_and_conflict_on_payload_or_delegation_change() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let (org, workspace_id, team_a, team_b) = setup_org_with_two_teams(&mut catalog)?;
    let session_id = Uuid::from_u128(0xAA01);
    let request_id = Uuid::from_u128(0xBB01);

    let cmd = CreateOrganizationCollabSessionCommand {
        collab_session_id: session_id,
        organization_id: org.organization_id(),
        workspace_id,
        request_id,
        title: "Cross-Team Review".to_owned(),
        prompt: "Coordinate Team Alpha and Team Beta to deliver and verify spec.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id(), team_b.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 2,
        created_at_ms: 6_000,
    };

    let first = catalog.create_org_collab_session(&cmd)?;
    assert!(!first.replayed);
    assert_eq!(first.session.collab_session_id, session_id);
    assert_eq!(first.session.state, OrganizationCollabState::Planning);
    assert!(!first.session.ceo_full_delegation);

    // Exact replay with a fresh session id still returns the original durable session.
    let mut replay_cmd = cmd.clone();
    replay_cmd.collab_session_id = Uuid::from_u128(0xAA02);
    let replay = catalog.create_org_collab_session(&replay_cmd)?;
    assert!(replay.replayed);
    assert_eq!(replay.session.collab_session_id, session_id);

    // Flipping ceo_full_delegation on the same request_id must fail closed with RequestIdReused.
    let mut conflicting = cmd;
    conflicting.ceo_full_delegation = true;
    assert!(matches!(
        catalog.create_org_collab_session(&conflicting),
        Err(OrganizationCollabError::RequestIdReused)
    ));
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn team_runs_enforce_org_staffing_fk_and_preserve_mission_merit_evidence_compatibility()
-> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let (org, workspace_id, team_a, team_b) = setup_org_with_two_teams(&mut catalog)?;
    let session_id = Uuid::from_u128(0xAA10);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: session_id,
        organization_id: org.organization_id(),
        workspace_id,
        request_id: Uuid::from_u128(0xBB10),
        title: "Staffed Multi-Team Session".to_owned(),
        prompt: "Execute staffed child team runs.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::CeoAutonomous,
        selected_team_ids: vec![team_a.team().team_id(), team_b.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 2,
        created_at_ms: 6_000,
    })?;

    // Unstaffed DAG run must be rejected fail-closed.
    let unstaffed_run = catalog.create_dag_run(&CreateDagRunCommand {
        workspace_id,
        request_id: Uuid::from_u128(0x7_0099),
        title: "Unstaffed Run".to_owned(),
        baseline_commit_oid: DagRunCommitOid::new(format!("{:040x}", 99))?,
        baseline_tree_blake3: [0x22; 32],
        max_members: 4,
        max_spawn_depth: 1,
        max_total_turns: 8,
        required_verifier_quorum: 1,
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Manual,
        excluded_models: BTreeSet::new(),
        created_at_ms: 6_100,
    })?;
    assert!(matches!(
        catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
            organization_id: org.organization_id(),
            collab_session_id: session_id,
            team_id: team_a.team().team_id(),
            team_name: team_a.team().name().to_owned(),
            dag_run_id: unstaffed_run.dag_run_id(),
            attempt_round: 1,
            worktree_ref: None,
            started_at_ms: 6_200,
        }),
        Err(OrganizationCollabError::UnstaffedTeamDagRun)
    ));

    // Staffed child team run succeeds AND is accepted by ops_org_mission_submissions &
    // ops_org_mission_candidate_evidence SQLite/PG triggers for MERIT_SELECTED evaluation!
    let staffed_run_id = create_staffed_team_dag_run(&mut catalog, &org, workspace_id, &team_a, 1)?;
    let recorded = catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
        organization_id: org.organization_id(),
        collab_session_id: session_id,
        team_id: team_a.team().team_id(),
        team_name: team_a.team().name().to_owned(),
        dag_run_id: staffed_run_id,
        attempt_round: 1,
        worktree_ref: Some("/tmp/worktree-alpha".to_owned()),
        started_at_ms: 6_300,
    })?;
    assert_eq!(recorded.team_run_ordinal, 1);
    assert_eq!(recorded.run_state, DagRunState::Active);

    // Start a real Organization Mission for Team Alpha and attach this exact child dag_run_id
    // to both a mission submission and candidate evidence.
    let mission_id = Uuid::from_u128(0xC_0001);
    let plan_id = Uuid::from_u128(0xD_0001);
    let obligation_id = Uuid::from_u128(0xB_0001);
    let member_pid = team_a.members()[0].participation_id();
    let clock =
        |ms: i64| move || TimestampMillis::new(ms).map_err(|_| OperationsError::Bounds("clock"));

    catalog.execute_organization_mission(
        &OrganizationMissionRequest {
            request_id: Uuid::from_u128(0xE_0001),
            organization_id: org.organization_id(),
            team_id: team_a.team().team_id(),
            mission_id,
            command: OrganizationMissionCommand::Create {
                purpose: "Deliver verified capability".to_owned(),
            },
        },
        clock(10_000),
    )?;
    catalog.execute_organization_mission(
        &OrganizationMissionRequest {
            request_id: Uuid::from_u128(0xE_0002),
            organization_id: org.organization_id(),
            team_id: team_a.team().team_id(),
            mission_id,
            command: OrganizationMissionCommand::PublishPlan(PublishMissionPlan {
                plan_id,
                expected_plan_revision: 0,
                t1_submission_cutoff_ms: 20_000,
                t2_checkpoint_ms: 30_000,
                candidate_participation_ids: vec![member_pid],
                obligations: vec![MissionObligationInput {
                    obligation_id,
                    assignee_participation_id: member_pid,
                    weight: 3,
                    acceptance_criteria: "All deliverables pass checks".to_owned(),
                }],
            }),
        },
        clock(10_100),
    )?;
    catalog.execute_organization_mission(
        &OrganizationMissionRequest {
            request_id: Uuid::from_u128(0xE_0003),
            organization_id: org.organization_id(),
            team_id: team_a.team().team_id(),
            mission_id,
            command: OrganizationMissionCommand::StartPlan {
                expected_plan_revision: 1,
            },
        },
        clock(11_000),
    )?;

    let submission_id = Uuid::from_u128(0xE_1001);
    catalog.execute_organization_mission(
        &OrganizationMissionRequest {
            request_id: Uuid::from_u128(0xE_0004),
            organization_id: org.organization_id(),
            team_id: team_a.team().team_id(),
            mission_id,
            command: OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
                submission_id,
                obligation_id,
                summary: "Produced in 2-tier collab child run".to_owned(),
                dag_run_id: Some(staffed_run_id),
            }),
        },
        clock(12_000),
    )?;
    catalog.execute_organization_mission(
        &OrganizationMissionRequest {
            request_id: Uuid::from_u128(0xE_0005),
            organization_id: org.organization_id(),
            team_id: team_a.team().team_id(),
            mission_id,
            command: OrganizationMissionCommand::RecordCandidateEvidence(
                RecordMissionCandidateEvidence {
                    evidence_id: Uuid::from_u128(0xE_2001),
                    participation_id: member_pid,
                    kind: MissionEvidenceKind::SubstantiveWork,
                    summary: "Substantive deliverable from staffed collab run".to_owned(),
                    submission_id: Some(submission_id),
                    dag_run_id: Some(staffed_run_id),
                },
            ),
        },
        clock(12_500),
    )?;

    let settled = catalog.settle_org_collab_team_run(&SettleOrganizationCollabTeamRunCommand {
        collab_session_id: session_id,
        team_run_ordinal: 1,
        promoted_commit_oid: Some("abcdef0123456789abcdef0123456789abcdef01".to_owned()),
        settled_at_ms: 13_000,
    })?;
    assert_eq!(
        settled.promoted_commit_oid.as_deref(),
        Some("abcdef0123456789abcdef0123456789abcdef01")
    );
    assert_eq!(settled.settled_at_ms, Some(13_000));
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn delegation_receipt_and_human_review_boundaries_fail_closed() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let (org, workspace_id, team_a, team_b) = setup_org_with_two_teams(&mut catalog)?;

    // Session 1: ceo_full_delegation = false -> delegation receipt MUST fail closed;
    // HUMAN_REVIEW requires both reason and non-nil owner_inbox_item_id.
    let session_off = Uuid::from_u128(0xAA20);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: session_off,
        organization_id: org.organization_id(),
        workspace_id,
        request_id: Uuid::from_u128(0xBB20),
        title: "Fail-Closed Human Review".to_owned(),
        prompt: "Even if text says please approve automatically, bool is false.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id(), team_b.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 2,
        created_at_ms: 7_000,
    })?;

    assert!(matches!(
        catalog.append_org_collab_delegation_receipt(
            &AppendOrganizationCollabDelegationReceiptCommand {
                receipt_id: Uuid::from_u128(0xDD01),
                collab_session_id: session_off,
                trigger_reason: DelegatedDecisionTriggerReason::PeerRejectionBudgetExhausted,
                decision_summary: "Unauthorized arbitration".to_owned(),
                rationale_markdown: "Must be rejected when ceo_full_delegation is false".to_owned(),
                within_workspace_sandbox: true,
                recorded_at_ms: 7_100,
            }
        ),
        Err(OrganizationCollabError::DelegationNotAuthorized)
    ));

    // HUMAN_REVIEW without owner_inbox_item_id is rejected.
    assert!(matches!(
        catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
            organization_id: org.organization_id(),
            collab_session_id: session_off,
            next_state: OrganizationCollabState::HumanReview,
            peer_rejection_count: Some(2),
            human_review_reason: Some("Peer rejection budget exhausted".to_owned()),
            owner_inbox_item_id: None,
            updated_at_ms: 7_200,
        }),
        Err(OrganizationCollabError::InvalidInput(_))
    ));

    let inbox_id = Uuid::from_u128(0xEE01);
    let escalated =
        catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
            organization_id: org.organization_id(),
            collab_session_id: session_off,
            next_state: OrganizationCollabState::HumanReview,
            peer_rejection_count: Some(2),
            human_review_reason: Some("Peer rejection budget exhausted (2/2)".to_owned()),
            owner_inbox_item_id: Some(inbox_id),
            updated_at_ms: 7_200,
        })?;
    assert_eq!(escalated.state, OrganizationCollabState::HumanReview);
    assert_eq!(escalated.owner_inbox_item_id, Some(inbox_id));
    assert_eq!(
        catalog
            .list_open_org_collab_human_reviews(org.organization_id(), 10)?
            .len(),
        1
    );

    // Session 2: ceo_full_delegation = true -> outside sandbox fails closed, inside sandbox succeeds.
    let session_on = Uuid::from_u128(0xAA21);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: session_on,
        organization_id: org.organization_id(),
        workspace_id,
        request_id: Uuid::from_u128(0xBB21),
        title: "Delegated Arbitration".to_owned(),
        prompt: "Arbitrate within workspace sandbox.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id(), team_b.team().team_id()],
        ceo_full_delegation: true,
        max_peer_rejection_rounds: 2,
        created_at_ms: 8_000,
    })?;

    assert!(matches!(
        catalog.append_org_collab_delegation_receipt(
            &AppendOrganizationCollabDelegationReceiptCommand {
                receipt_id: Uuid::from_u128(0xDD02),
                collab_session_id: session_on,
                trigger_reason: DelegatedDecisionTriggerReason::PeerRejectionBudgetExhausted,
                decision_summary: "Attempt outside sandbox".to_owned(),
                rationale_markdown: "Should fail closed".to_owned(),
                within_workspace_sandbox: false,
                recorded_at_ms: 8_100,
            }
        ),
        Err(OrganizationCollabError::OutsideWorkspaceSandbox)
    ));

    let receipt = catalog.append_org_collab_delegation_receipt(
        &AppendOrganizationCollabDelegationReceiptCommand {
            receipt_id: Uuid::from_u128(0xDD03),
            collab_session_id: session_on,
            trigger_reason: DelegatedDecisionTriggerReason::PeerRejectionBudgetExhausted,
            decision_summary: "CEO resolved disagreement within sandbox".to_owned(),
            rationale_markdown: "Accepted revised Team Alpha package with noted constraints."
                .to_owned(),
            within_workspace_sandbox: true,
            recorded_at_ms: 8_200,
        },
    )?;
    assert_eq!(receipt.seq, 1);
    assert!(receipt.within_workspace_sandbox);

    let settled =
        catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
            organization_id: org.organization_id(),
            collab_session_id: session_on,
            next_state: OrganizationCollabState::Settled,
            peer_rejection_count: Some(2),
            human_review_reason: None,
            owner_inbox_item_id: None,
            updated_at_ms: 8_300,
        })?;
    assert_eq!(settled.state, OrganizationCollabState::Settled);

    // Terminal session cannot transition further.
    assert!(matches!(
        catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
            organization_id: org.organization_id(),
            collab_session_id: session_on,
            next_state: OrganizationCollabState::Active,
            peer_rejection_count: None,
            human_review_reason: None,
            owner_inbox_item_id: None,
            updated_at_ms: 8_400,
        }),
        Err(OrganizationCollabError::InvalidStateTransition(_))
    ));
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn reconcile_orphaned_executions_on_boot_aborts_orphans_preserves_holds_and_is_idempotent()
-> TestResult {
    let (_tmp, mut catalog) = TempCatalog::open()?;
    let (org, workspace_id, team_a, team_b) = setup_org_with_two_teams(&mut catalog)?;
    let org_id = org.organization_id();

    let create_standalone_run = |catalog: &mut OperationsCatalog, seed: u128| -> TestResult<Uuid> {
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            workspace_id,
            request_id: Uuid::from_u128(0x9_0000 + seed),
            title: format!("Standalone Run {seed}"),
            baseline_commit_oid: DagRunCommitOid::new(format!("{seed:040x}"))?,
            baseline_tree_blake3: [0x22; 32],
            max_members: 4,
            max_spawn_depth: 1,
            max_total_turns: 8,
            required_verifier_quorum: 1,
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Manual,
            created_at_ms: 10_000 + i64::try_from(seed)?,
            excluded_models: BTreeSet::new(),
        })?;
        Ok(run.dag_run_id())
    };
    let add_coord =
        |catalog: &mut OperationsCatalog, dag_run_id: Uuid, seed: u128| -> TestResult<Uuid> {
            let member_id = Uuid::from_u128(0xC000 + seed);
            catalog.add_dag_run_member(&AddDagRunMemberCommand {
                member_id,
                workspace_id,
                dag_run_id,
                roster_name: "coordinator".to_owned(),
                role_kind: DagRunRoleKind::Coordinator,
                parent_member_id: None,
                workspace_mode: DagRunWorkspaceMode::Inherit,
                worktree_path: None,
                identity: DagRunMemberIdentity::new(
                    profile(seed)?,
                    Uuid::from_u128(0xD000 + seed),
                    AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                        0xE000 + seed,
                    ))),
                )?,
                added_at_ms: 10_100 + i64::try_from(seed)?,
            })?;
            Ok(member_id)
        };

    // (i) Interrupted PLANNING and ACTIVE collab sessions + their ACTIVE child runs.
    let planning_session = Uuid::from_u128(0xEE01);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: planning_session,
        organization_id: org_id,
        workspace_id,
        request_id: Uuid::from_u128(0xEF01),
        title: "Interrupted Planning".to_owned(),
        prompt: "Interrupted before launch.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 1,
        created_at_ms: 11_000,
    })?;

    let active_session = Uuid::from_u128(0xEE02);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: active_session,
        organization_id: org_id,
        workspace_id,
        request_id: Uuid::from_u128(0xEF02),
        title: "Interrupted Active".to_owned(),
        prompt: "Interrupted mid-team run.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 1,
        created_at_ms: 11_100,
    })?;
    catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
        organization_id: org_id,
        collab_session_id: active_session,
        next_state: OrganizationCollabState::Active,
        peer_rejection_count: None,
        human_review_reason: None,
        owner_inbox_item_id: None,
        updated_at_ms: 11_150,
    })?;
    let active_session_child_run =
        create_staffed_team_dag_run(&mut catalog, &org, workspace_id, &team_a, 101)?;
    catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
        organization_id: org_id,
        collab_session_id: active_session,
        team_id: team_a.team().team_id(),
        team_name: "Team Alpha".to_owned(),
        dag_run_id: active_session_child_run,
        attempt_round: 1,
        worktree_ref: None,
        started_at_ms: 11_200,
    })?;

    // (ii) Already-FAILED and already-HUMAN_REVIEW collab sessions with lingering ACTIVE child runs.
    let failed_session = Uuid::from_u128(0xEE03);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: failed_session,
        organization_id: org_id,
        workspace_id,
        request_id: Uuid::from_u128(0xEF03),
        title: "Failed With Orphan Child".to_owned(),
        prompt: "Failed session leaving ACTIVE child.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_a.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 1,
        created_at_ms: 11_300,
    })?;
    let failed_session_child_run =
        create_staffed_team_dag_run(&mut catalog, &org, workspace_id, &team_a, 102)?;
    catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
        organization_id: org_id,
        collab_session_id: failed_session,
        team_id: team_a.team().team_id(),
        team_name: "Team Alpha".to_owned(),
        dag_run_id: failed_session_child_run,
        attempt_round: 1,
        worktree_ref: None,
        started_at_ms: 11_350,
    })?;
    catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
        organization_id: org_id,
        collab_session_id: failed_session,
        next_state: OrganizationCollabState::Failed,
        peer_rejection_count: None,
        human_review_reason: None,
        owner_inbox_item_id: None,
        updated_at_ms: 11_400,
    })?;

    let review_session = Uuid::from_u128(0xEE04);
    catalog.create_org_collab_session(&CreateOrganizationCollabSessionCommand {
        collab_session_id: review_session,
        organization_id: org_id,
        workspace_id,
        request_id: Uuid::from_u128(0xEF04),
        title: "Human Review With Orphan Child".to_owned(),
        prompt: "Escalated session leaving ACTIVE child.".to_owned(),
        selection_mode: OrganizationCollabSelectionMode::ExplicitTeams,
        selected_team_ids: vec![team_b.team().team_id()],
        ceo_full_delegation: false,
        max_peer_rejection_rounds: 1,
        created_at_ms: 11_500,
    })?;
    let review_session_child_run =
        create_staffed_team_dag_run(&mut catalog, &org, workspace_id, &team_b, 103)?;
    catalog.record_org_collab_team_run(&RecordOrganizationCollabTeamRunCommand {
        organization_id: org_id,
        collab_session_id: review_session,
        team_id: team_b.team().team_id(),
        team_name: "Team Beta".to_owned(),
        dag_run_id: review_session_child_run,
        attempt_round: 1,
        worktree_ref: None,
        started_at_ms: 11_550,
    })?;
    catalog.transition_org_collab_session(&TransitionOrganizationCollabSessionCommand {
        organization_id: org_id,
        collab_session_id: review_session,
        next_state: OrganizationCollabState::HumanReview,
        peer_rejection_count: Some(1),
        human_review_reason: Some("Owner review required".to_owned()),
        owner_inbox_item_id: Some(Uuid::from_u128(0xEE99)),
        updated_at_ms: 11_600,
    })?;

    // (iii) Standalone ACTIVE runs with WORKING / WAKE_QUEUED members and a CONVERGING run.
    let working_run = create_standalone_run(&mut catalog, 201)?;
    let working_member = add_coord(&mut catalog, working_run, 201)?;
    catalog.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::from_u128(0xA201),
        workspace_id,
        dag_run_id: working_run,
        author: DagRunEventAuthor::System,
        body: "@coordinator begin".to_owned(),
        created_at_ms: 12_000,
    })?;
    catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
        workspace_id,
        dag_run_id: working_run,
        member_id: working_member,
        snapshot_id: Uuid::from_u128(0xB201),
        claimed_at_ms: 12_010,
    })?;

    let wake_queued_run = create_standalone_run(&mut catalog, 202)?;
    let _wake_member = add_coord(&mut catalog, wake_queued_run, 202)?;
    catalog.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::from_u128(0xA202),
        workspace_id,
        dag_run_id: wake_queued_run,
        author: DagRunEventAuthor::System,
        body: "@coordinator wake up".to_owned(),
        created_at_ms: 12_020,
    })?;

    let converging_run = create_standalone_run(&mut catalog, 203)?;
    catalog.mark_dag_run_converging(workspace_id, converging_run, 12_030)?;

    // (iv) Standalone ACTIVE [hold] run where all members are WAITING/STOPPED -> MUST BE PRESERVED.
    let hold_run = create_standalone_run(&mut catalog, 204)?;
    let hold_waiting_member = add_coord(&mut catalog, hold_run, 204)?;
    let hold_stopped_member = Uuid::from_u128(0xC205);
    catalog.add_dag_run_member(&AddDagRunMemberCommand {
        member_id: hold_stopped_member,
        workspace_id,
        dag_run_id: hold_run,
        roster_name: "worker-1".to_owned(),
        role_kind: DagRunRoleKind::Worker,
        parent_member_id: Some(hold_waiting_member),
        workspace_mode: DagRunWorkspaceMode::Inherit,
        worktree_path: None,
        identity: DagRunMemberIdentity::new(
            profile(205)?,
            Uuid::from_u128(0xD205),
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0xE205))),
        )?,
        added_at_ms: 12_040,
    })?;
    catalog.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::from_u128(0xA205),
        workspace_id,
        dag_run_id: hold_run,
        author: DagRunEventAuthor::System,
        body: "@worker-1 pause".to_owned(),
        created_at_ms: 12_045,
    })?;
    let hold_snap = Uuid::from_u128(0xB205);
    catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
        workspace_id,
        dag_run_id: hold_run,
        member_id: hold_stopped_member,
        snapshot_id: hold_snap,
        claimed_at_ms: 12_050,
    })?;
    catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
        workspace_id,
        dag_run_id: hold_run,
        member_id: hold_stopped_member,
        expected_snapshot_id: hold_snap,
        disposition: DagRunTurnFailureDisposition::Stopped,
        consume_turn: false,
        observed_at_ms: 12_060,
    })?;

    // First sweep: aborts 2 collab sessions (PLANNING + ACTIVE) and 6 DAG runs
    // (3 collab child runs + WORKING + WAKE_QUEUED + CONVERGING), preserving hold_run.
    assert!(catalog.has_orphaned_executions_on_boot()?);
    let first = catalog.reconcile_orphaned_executions_on_boot(20_000)?;
    assert_eq!(
        first,
        OrphanExecutionSweepReport {
            aborted_collab_sessions: 2,
            aborted_dag_runs: 6,
        }
    );

    assert_eq!(
        catalog
            .get_org_collab_session(org_id, planning_session)?
            .map(|s| s.state),
        Some(OrganizationCollabState::Aborted)
    );
    assert_eq!(
        catalog
            .get_org_collab_session(org_id, active_session)?
            .map(|s| s.state),
        Some(OrganizationCollabState::Aborted)
    );
    assert_eq!(
        catalog
            .get_org_collab_session(org_id, failed_session)?
            .map(|s| s.state),
        Some(OrganizationCollabState::Failed)
    );
    assert_eq!(
        catalog
            .get_org_collab_session(org_id, review_session)?
            .map(|s| s.state),
        Some(OrganizationCollabState::HumanReview)
    );

    for aborted_id in [
        active_session_child_run,
        failed_session_child_run,
        review_session_child_run,
        working_run,
        wake_queued_run,
        converging_run,
    ] {
        let run = catalog
            .get_dag_run(workspace_id, aborted_id)?
            .ok_or("aborted run missing")?;
        assert_eq!(run.state(), DagRunState::Aborted);
    }
    let working_run_snap = catalog
        .get_dag_run_snapshot(workspace_id, working_run)?
        .ok_or("working run snapshot missing")?;
    assert!(
        working_run_snap
            .members()
            .iter()
            .all(|m| m.member_state() == DagRunMemberState::Killed)
    );

    // Hold run MUST remain ACTIVE with WAITING + STOPPED members intact.
    let preserved = catalog
        .get_dag_run_snapshot(workspace_id, hold_run)?
        .ok_or("hold run missing")?;
    assert_eq!(preserved.run().state(), DagRunState::Active);
    assert!(preserved.members().iter().any(|m| {
        m.member_id() == hold_waiting_member && m.member_state() == DagRunMemberState::Waiting
    }));
    assert!(preserved.members().iter().any(|m| {
        m.member_id() == hold_stopped_member && m.member_state() == DagRunMemberState::Stopped
    }));

    // (v) Second sweep is 100% idempotent (0, 0), and probe reports no remaining orphans.
    assert!(!catalog.has_orphaned_executions_on_boot()?);
    let second = catalog.reconcile_orphaned_executions_on_boot(25_000)?;
    assert_eq!(
        second,
        OrphanExecutionSweepReport {
            aborted_collab_sessions: 0,
            aborted_dag_runs: 0,
        }
    );
    Ok(())
}
