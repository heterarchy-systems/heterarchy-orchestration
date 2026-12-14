use std::collections::BTreeSet;
use std::error::Error;
use std::path::PathBuf;

use forge_domain::{AuthenticatedPrincipal, DirectTokenId, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::*;
use crate::{
    ExecutionPlanKind, ForgeWorktreeRef, OPERATIONS_SCHEMA_VERSION, OperationsCatalog,
    ReviewVerdictOutcome, StaffingPolicyKind, pg_db::params,
};

type TestResult = Result<(), Box<dyn Error>>;

const DESTINATION_ID: Uuid = Uuid::from_u128(0x9100_0000_0001);

struct TempCatalog {
    dir: PathBuf,
    path: PathBuf,
}

impl TempCatalog {
    fn open() -> Result<(Self, OperationsCatalog), Box<dyn Error>> {
        let dir = std::env::temp_dir().join(format!("dag-run-ops-test-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("operations.sqlite3");
        let guard = Self { dir, path };
        let catalog = OperationsCatalog::open(&guard.path, DESTINATION_ID)?;
        Ok((guard, catalog))
    }

    fn reopen(&self) -> Result<OperationsCatalog, Box<dyn Error>> {
        Ok(OperationsCatalog::open(&self.path, DESTINATION_ID)?)
    }

    fn open_read_only(&self) -> Result<OperationsCatalog, Box<dyn Error>> {
        Ok(OperationsCatalog::open_existing_read_only(
            &self.path,
            DESTINATION_ID,
        )?)
    }
}

impl Drop for TempCatalog {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn ws(seed: u128) -> WorkspaceId {
    WorkspaceId::from_uuid(Uuid::from_u128(seed))
}

fn commit(fill: char) -> Result<DagRunCommitOid, Box<dyn Error>> {
    Ok(DagRunCommitOid::new(
        std::iter::repeat_n(fill, 40).collect::<String>(),
    )?)
}

fn digest(byte: u8) -> [u8; 32] {
    [byte; 32]
}

fn identity(seed: u128) -> Result<DagRunMemberIdentity, Box<dyn Error>> {
    let profile = AgentProfileId::from_uuid(Uuid::from_u128(0xA000 + seed))?;
    let participant = Uuid::from_u128(0xB000 + seed);
    let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
        0xC000 + seed,
    )));
    Ok(DagRunMemberIdentity::new(profile, participant, principal)?)
}

fn run_cmd(
    request_seed: u128,
    workspace_id: WorkspaceId,
) -> Result<CreateDagRunCommand, Box<dyn Error>> {
    Ok(CreateDagRunCommand {
        request_id: Uuid::from_u128(request_seed),
        workspace_id,
        title: "DAG-run integration test".to_owned(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Auto,
        max_members: 12,
        max_spawn_depth: 4,
        max_total_turns: 100,
        required_verifier_quorum: 1,
        excluded_models: BTreeSet::new(),
        baseline_commit_oid: commit('a')?,
        baseline_tree_blake3: digest(0x11),
        created_at_ms: 1_000,
    })
}

struct MemberSpec<'a> {
    member_seed: u128,
    roster_name: &'a str,
    role_kind: DagRunRoleKind,
    parent_member_id: Option<Uuid>,
    workspace_mode: DagRunWorkspaceMode,
    identity_seed: u128,
    added_at_ms: i64,
}

fn build_member_cmd(
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    spec: &MemberSpec<'_>,
) -> Result<AddDagRunMemberCommand, Box<dyn Error>> {
    let worktree_path = match spec.workspace_mode {
        DagRunWorkspaceMode::Inherit => None,
        DagRunWorkspaceMode::Share | DagRunWorkspaceMode::Branch => Some(ForgeWorktreeRef::new(
            PathBuf::from(format!("/tmp/dag-run-wt-{}", spec.member_seed)),
        )?),
    };
    Ok(AddDagRunMemberCommand {
        member_id: Uuid::from_u128(spec.member_seed),
        workspace_id,
        dag_run_id,
        roster_name: spec.roster_name.to_owned(),
        role_kind: spec.role_kind,
        parent_member_id: spec.parent_member_id,
        workspace_mode: spec.workspace_mode,
        worktree_path,
        identity: identity(spec.identity_seed)?,
        added_at_ms: spec.added_at_ms,
    })
}

fn add_member(
    catalog: &mut OperationsCatalog,
    run: &DagRunRecord,
    spec: &MemberSpec<'_>,
) -> Result<DagRunMemberRecord, Box<dyn Error>> {
    let cmd = build_member_cmd(run.workspace_id(), run.dag_run_id(), spec)?;
    Ok(catalog.add_dag_run_member(&cmd)?)
}

fn setup_triad(
    catalog: &mut OperationsCatalog,
    run: &DagRunRecord,
    base_seed: u128,
) -> Result<(DagRunMemberRecord, DagRunMemberRecord, DagRunMemberRecord), Box<dyn Error>> {
    let coord = add_member(
        catalog,
        run,
        &MemberSpec {
            member_seed: base_seed,
            roster_name: "coordinator",
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            identity_seed: 10,
            added_at_ms: 1_100,
        },
    )?;
    let worker = add_member(
        catalog,
        run,
        &MemberSpec {
            member_seed: base_seed + 1,
            roster_name: "worker-1",
            role_kind: DagRunRoleKind::Worker,
            parent_member_id: Some(coord.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            identity_seed: 11,
            added_at_ms: 1_101,
        },
    )?;
    let verifier = add_member(
        catalog,
        run,
        &MemberSpec {
            member_seed: base_seed + 2,
            roster_name: "verifier-1",
            role_kind: DagRunRoleKind::Verifier,
            parent_member_id: Some(coord.member_id()),
            workspace_mode: DagRunWorkspaceMode::Inherit,
            identity_seed: 12,
            added_at_ms: 1_102,
        },
    )?;
    Ok((coord, worker, verifier))
}

fn claim_batch(
    catalog: &mut OperationsCatalog,
    run: &DagRunRecord,
    member_id: Uuid,
    snap_seed: u128,
    claimed_at_ms: i64,
) -> Result<DagRunClaimedTurnBatch, DagRunError> {
    catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
        workspace_id: run.workspace_id(),
        dag_run_id: run.dag_run_id(),
        member_id,
        snapshot_id: Uuid::from_u128(snap_seed),
        claimed_at_ms,
    })
}

fn post_event(
    catalog: &mut OperationsCatalog,
    run: &DagRunRecord,
    author: DagRunEventAuthor,
    event_seed: u128,
    body: &str,
    created_at_ms: i64,
) -> Result<PostDagRunEventOutcome, DagRunError> {
    catalog.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::from_u128(event_seed),
        workspace_id: run.workspace_id(),
        dag_run_id: run.dag_run_id(),
        author,
        body: body.to_owned(),
        created_at_ms,
    })
}

#[test]
fn schema_open_reopen_and_readonly_preserve_dag_run_tables() -> TestResult {
    let (guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x1001);
    let cmd = run_cmd(0x1002, workspace_id)?;
    let run = catalog.create_dag_run(&cmd)?;
    assert_eq!(run.state(), DagRunState::Active);
    assert_eq!(run.execution_plan(), ExecutionPlanKind::Graph);
    assert!(!run.replayed());
    let replayed = catalog.create_dag_run(&cmd)?;
    assert!(replayed.replayed());
    assert_eq!(replayed.dag_run_id(), run.dag_run_id());
    drop(catalog);

    let reopened = guard.reopen()?;
    let version: i64 = reopened
        .connection
        .pragma_query_value(None, "user_version", |row| row.get(0))?;
    assert_eq!(version, OPERATIONS_SCHEMA_VERSION);
    let loaded = reopened
        .get_dag_run(workspace_id, run.dag_run_id())?
        .ok_or("reopened dag_run missing")?;
    assert_eq!(loaded.dag_run_id(), run.dag_run_id());
    drop(reopened);

    let readonly = guard.open_read_only()?;
    let snapshot = readonly
        .get_dag_run_snapshot(workspace_id, run.dag_run_id())?
        .ok_or("readonly snapshot missing")?;
    assert_eq!(snapshot.run().dag_run_id(), run.dag_run_id());
    assert!(snapshot.members().is_empty());
    Ok(())
}

#[test]
fn forge_baseline_create_preflight_binds_replay_to_session_member_and_payload() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x1101);
    let spec = ForgeDagRunCreateSpec {
        request_id: Uuid::from_u128(0x1102),
        workspace_id,
        session_id: Uuid::from_u128(0x1103),
        baseline_member_id: Uuid::from_u128(0x1104),
        title: "Forge baseline test".to_owned(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Auto,
        max_members: 8,
        max_spawn_depth: 2,
        max_total_turns: 64,
        required_verifier_quorum: 1,
        excluded_models: BTreeSet::new(),
    };

    let initial = catalog.preflight_forge_dag_run_create(&spec)?;
    assert!(initial.replay().is_none());
    let run = catalog.create_forge_dag_run(&spec, commit('b')?, digest(0x22), 1_000)?;
    assert_eq!(run.dag_run_id(), initial.dag_run_id());
    assert!(!run.replayed());

    let replay = catalog.preflight_forge_dag_run_create(&spec)?;
    let replayed_run = replay.replay().ok_or("exact replay was not found")?;
    assert!(replayed_run.replayed());
    assert_eq!(replay.dag_run_id(), run.dag_run_id());
    assert_eq!(
        replayed_run.baseline_commit_oid(),
        run.baseline_commit_oid()
    );
    assert_eq!(
        replayed_run.baseline_tree_blake3(),
        run.baseline_tree_blake3()
    );

    let mut different_member = spec.clone();
    different_member.baseline_member_id = Uuid::from_u128(0x1105);
    assert!(
        catalog
            .preflight_forge_dag_run_create(&different_member)
            .is_err()
    );

    let mut different_session = spec.clone();
    different_session.session_id = Uuid::from_u128(0x1106);
    assert!(
        catalog
            .preflight_forge_dag_run_create(&different_session)
            .is_err()
    );

    let mut different_caps = spec;
    different_caps.max_members += 1;
    assert!(
        catalog
            .preflight_forge_dag_run_create(&different_caps)
            .is_err()
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn two_phase_watermark_crash_quota_and_mid_turn_event_preserve_committed_seen_seq() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x2001);
    let run = catalog.create_dag_run(&run_cmd(0x2002, workspace_id)?)?;
    let (coord, worker, _) = setup_triad(&mut catalog, &run, 0x2101)?;

    let post1 = post_event(
        &mut catalog,
        &run,
        DagRunEventAuthor::Member(coord.member_id()),
        0x2201,
        "@worker-1 task 1",
        1_200,
    )?;
    assert_eq!(post1.woken_member_ids(), &[worker.member_id()]);
    let post2 = post_event(
        &mut catalog,
        &run,
        DagRunEventAuthor::Member(coord.member_id()),
        0x2202,
        "@worker-1 task 2",
        1_201,
    )?;
    assert_eq!(post2.coalesced_wake_member_ids(), &[worker.member_id()]);

    let batch1 = claim_batch(&mut catalog, &run, worker.member_id(), 0x2301, 1_300)?;
    assert_eq!(batch1.committed_seen_seq(), 0);
    assert_eq!(batch1.inflight_target_seq(), 2);

    post_event(
        &mut catalog,
        &run,
        DagRunEventAuthor::Member(coord.member_id()),
        0x2203,
        "@worker-1 task 3 mid-turn",
        1_350,
    )?;

    let crashed = catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        member_id: worker.member_id(),
        expected_snapshot_id: batch1.snapshot_id(),
        disposition: DagRunTurnFailureDisposition::TransientRetry,
        consume_turn: false,
        observed_at_ms: 1_400,
    })?;
    assert_eq!(crashed.committed_seen_seq(), 0);
    assert_eq!(crashed.member_state(), DagRunMemberState::WakeQueued);

    let batch2 = claim_batch(&mut catalog, &run, worker.member_id(), 0x2302, 1_450)?;
    assert_eq!(batch2.events().len(), 3);
    assert_eq!(batch2.inflight_target_seq(), 3);

    let suspended =
        catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker.member_id(),
            expected_snapshot_id: batch2.snapshot_id(),
            disposition: DagRunTurnFailureDisposition::QuotaExceeded,
            consume_turn: true,
            observed_at_ms: 1_500,
        })?;
    assert_eq!(suspended.committed_seen_seq(), 0);
    assert_eq!(suspended.member_state(), DagRunMemberState::SuspendedQuota);

    let new_profile = AgentProfileId::from_uuid(Uuid::from_u128(0x9999_0002))?;
    let requeued =
        catalog.switch_dag_run_member_profile_and_requeue(SwitchDagRunMemberProfileCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker.member_id(),
            expected_profile_id: worker.identity().profile_id(),
            new_profile_id: new_profile,
            updated_at_ms: 1_550,
        })?;
    assert_eq!(requeued.committed_seen_seq(), 0);
    assert_eq!(requeued.member_state(), DagRunMemberState::WakeQueued);
    assert_eq!(requeued.identity().profile_id(), new_profile);

    let batch3 = claim_batch(&mut catalog, &run, worker.member_id(), 0x2303, 1_560)?;
    post_event(
        &mut catalog,
        &run,
        DagRunEventAuthor::Member(coord.member_id()),
        0x2204,
        "@worker-1 follow-up while working",
        1_570,
    )?;
    let completed = catalog.complete_dag_run_member_turn(&CompleteDagRunTurnCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        member_id: worker.member_id(),
        expected_snapshot_id: batch3.snapshot_id(),
        output: Some(DagRunTurnOutput {
            commit_oid: commit('b')?,
            tree_blake3: digest(0x22),
        }),
        completed_at_ms: 1_580,
    })?;
    assert_eq!(completed.committed_seen_seq(), 3);
    assert_eq!(completed.member_state(), DagRunMemberState::WakeQueued);

    let batch4 = claim_batch(&mut catalog, &run, worker.member_id(), 0x2304, 1_590)?;
    assert_eq!(batch4.events().len(), 1);
    assert_eq!(batch4.events()[0].seq(), 4);
    let waiting = catalog.complete_dag_run_member_turn(&CompleteDagRunTurnCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        member_id: worker.member_id(),
        expected_snapshot_id: batch4.snapshot_id(),
        output: None,
        completed_at_ms: 1_600,
    })?;
    assert_eq!(waiting.committed_seen_seq(), 4);
    assert_eq!(waiting.member_state(), DagRunMemberState::Waiting);
    Ok(())
}

#[test]
fn event_coalescing_enforces_32_event_and_64kib_bounds() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x3001);
    let run = catalog.create_dag_run(&run_cmd(0x3002, workspace_id)?)?;
    let (coord, worker, _) = setup_triad(&mut catalog, &run, 0x3101)?;

    for idx in 1..=40_u128 {
        post_event(
            &mut catalog,
            &run,
            DagRunEventAuthor::Member(coord.member_id()),
            0x3200 + idx,
            &format!("@worker-1 event {idx}"),
            1_200 + i64::try_from(idx)?,
        )?;
    }

    let first_snap = Uuid::from_u128(0x3301);
    let first_batch = claim_batch(&mut catalog, &run, worker.member_id(), 0x3301, 1_300)?;
    assert_eq!(first_batch.events().len(), MAX_SNAPSHOT_COALESCED_EVENTS);
    assert_eq!(first_batch.inflight_target_seq(), 32);

    let after_first = catalog.complete_dag_run_member_turn(&CompleteDagRunTurnCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        member_id: worker.member_id(),
        expected_snapshot_id: first_snap,
        output: None,
        completed_at_ms: 1_310,
    })?;
    assert_eq!(after_first.member_state(), DagRunMemberState::WakeQueued);

    let second_batch = claim_batch(&mut catalog, &run, worker.member_id(), 0x3302, 1_320)?;
    assert_eq!(second_batch.events().len(), 8);
    assert_eq!(second_batch.inflight_target_seq(), 40);

    let page = catalog.read_dag_run_events_since(ReadDagRunEventsQuery {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        after_seq: Some(35),
        limit: 3,
    })?;
    assert_eq!(page.events().len(), 3);
    assert!(page.has_more());
    assert_eq!(page.next_after_seq(), Some(38));
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn spawn_hierarchy_role_capacity_and_excluded_model_fences() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x4001);
    let mut cmd = run_cmd(0x4002, workspace_id)?;
    cmd.max_members = 4;
    cmd.max_spawn_depth = 2;
    cmd.excluded_models.insert("gpt-6-mini".to_owned());
    let run = catalog.create_dag_run(&cmd)?;

    let coord_cmd = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4101,
            roster_name: "coordinator",
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            identity_seed: 1,
            added_at_ms: 1_100,
        },
    )?;
    assert!(matches!(
        catalog.add_dag_run_member(&coord_cmd),
        Err(DagRunError::ExcludedModelUnresolved)
    ));
    assert!(matches!(
        catalog.add_dag_run_member_with_model(&coord_cmd, "gpt-6-mini-2026"),
        Err(DagRunError::ExcludedModelForbidden { .. })
    ));
    let coord = catalog.add_dag_run_member_with_model(&coord_cmd, "gpt-6-astra")?;

    let non_inherit_verifier = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4102,
            roster_name: "bad-verifier",
            role_kind: DagRunRoleKind::Verifier,
            parent_member_id: Some(coord.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            identity_seed: 2,
            added_at_ms: 1_101,
        },
    )?;
    assert!(matches!(
        catalog.add_dag_run_member_with_model(&non_inherit_verifier, "gpt-6-sol"),
        Err(DagRunError::VerifierMustInherit)
    ));

    let worker_cmd = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4103,
            roster_name: "worker-1",
            role_kind: DagRunRoleKind::Worker,
            parent_member_id: Some(coord.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            identity_seed: 3,
            added_at_ms: 1_102,
        },
    )?;
    let worker = catalog.add_dag_run_member_with_model(&worker_cmd, "gpt-6-luna")?;

    let worker_spawning_verifier = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4104,
            roster_name: "rogue-verifier",
            role_kind: DagRunRoleKind::Verifier,
            parent_member_id: Some(worker.member_id()),
            workspace_mode: DagRunWorkspaceMode::Inherit,
            identity_seed: 4,
            added_at_ms: 1_103,
        },
    )?;
    assert!(matches!(
        catalog.add_dag_run_member_with_model(&worker_spawning_verifier, "gpt-6-sol"),
        Err(DagRunError::WorkerVerifierSpawnForbidden)
    ));

    let helper_cmd = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4105,
            roster_name: "helper-1",
            role_kind: DagRunRoleKind::Helper,
            parent_member_id: Some(worker.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            identity_seed: 5,
            added_at_ms: 1_104,
        },
    )?;
    let helper = catalog.add_dag_run_member_with_model(&helper_cmd, "gpt-6-luna")?;

    let depth_exceeded = build_member_cmd(
        workspace_id,
        run.dag_run_id(),
        &MemberSpec {
            member_seed: 0x4106,
            roster_name: "helper-2",
            role_kind: DagRunRoleKind::Helper,
            parent_member_id: Some(helper.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            identity_seed: 6,
            added_at_ms: 1_105,
        },
    )?;
    assert!(matches!(
        catalog.add_dag_run_member_with_model(&depth_exceeded, "gpt-6-luna"),
        Err(DagRunError::SpawnDepthExceeded {
            depth: 3,
            max_depth: 2
        })
    ));

    let killed = catalog.kill_dag_run_member(KillDagRunMemberCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        member_id: worker.member_id(),
        killed_at_ms: 1_200,
    })?;
    assert_eq!(killed.len(), 2);
    assert!(
        killed
            .iter()
            .all(|m| m.member_state() == DagRunMemberState::Killed)
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn sybil_three_axis_lineage_verifier_panel_immutability_and_quorum_settlement_gate() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x5001);
    let run = catalog.create_dag_run(&run_cmd(0x5002, workspace_id)?)?;
    let (_coord, worker, verifier) = setup_triad(&mut catalog, &run, 0x5101)?;

    // Sybil verifier sharing AgentProfileId with worker must be rejected.
    let shared_profile_identity = DagRunMemberIdentity::new(
        worker.identity().profile_id(),
        Uuid::from_u128(0xB999),
        AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0xC999))),
    )?;
    let sybil_verifier = catalog.add_dag_run_member(&AddDagRunMemberCommand {
        member_id: Uuid::from_u128(0x5199),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        roster_name: "verifier-sybil".to_owned(),
        role_kind: DagRunRoleKind::Verifier,
        parent_member_id: None,
        workspace_mode: DagRunWorkspaceMode::Inherit,
        worktree_path: None,
        identity: shared_profile_identity,
        added_at_ms: 1_150,
    })?;
    assert!(matches!(
        catalog.create_dag_run_verification_panel(&CreateDagRunVerificationPanelCommand {
            request_id: Uuid::from_u128(0x5201),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            author_member_ids: vec![worker.member_id()],
            verifier_member_ids: vec![sybil_verifier.member_id()],
            required_quorum: 1,
            created_at_ms: 1_200,
        }),
        Err(DagRunError::SybilLineageViolation { .. })
    ));

    let candidate_diff = digest(0x44);
    let ready = catalog.record_dag_run_convergence_candidate(&RecordDagRunConvergenceCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        converged_commit_oid: commit('c')?,
        converged_tree_blake3: digest(0x33),
        converged_diff_digest: candidate_diff,
        recorded_at_ms: 1_300,
    })?;
    assert_eq!(ready.state(), DagRunState::CandidateReady);

    // Settling without an accepted verdict must fail closed.
    assert!(matches!(
        catalog.settle_dag_run(SettleDagRunCommand {
            request_id: Uuid::from_u128(0x5301),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            settled_at_ms: 1_310,
        }),
        Err(DagRunError::ReviewNotAccepted)
    ));

    // Recording verdict on stale diff digest fails with VerdictDiffDigestMismatch.
    let stale_verdict = catalog.record_dag_run_verdict(&RecordDagRunVerdictCommand {
        request_id: Uuid::from_u128(0x5401),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        panel_id: None,
        verifier_member_id: verifier.member_id(),
        outcome: ReviewVerdictOutcome::Accepted,
        reviewed_diff_digest: digest(0x99),
        rationale: "Reviewed older diff".to_owned(),
        recorded_at_ms: 1_320,
    })?;
    assert!(
        catalog
            .connection
            .execute(
                "DELETE FROM ops_dag_run_verdicts WHERE verdict_id=?1",
                params![stale_verdict.verdict_id().as_bytes()],
            )
            .is_err()
    );
    assert!(matches!(
        catalog.settle_dag_run(SettleDagRunCommand {
            request_id: Uuid::from_u128(0x5302),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            settled_at_ms: 1_330,
        }),
        Err(DagRunError::VerdictDiffDigestMismatch)
    ));

    // Recording matching diff-digest verdict unlocks settlement.
    catalog.record_dag_run_verdict(&RecordDagRunVerdictCommand {
        request_id: Uuid::from_u128(0x5402),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        panel_id: None,
        verifier_member_id: verifier.member_id(),
        outcome: ReviewVerdictOutcome::Accepted,
        reviewed_diff_digest: candidate_diff,
        rationale: "Diff verified cleanly".to_owned(),
        recorded_at_ms: 1_340,
    })?;
    let settled = catalog.settle_dag_run(SettleDagRunCommand {
        request_id: Uuid::from_u128(0x5303),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        settled_at_ms: 1_350,
    })?;
    assert_eq!(settled.state(), DagRunState::Settled);
    assert_eq!(
        settled.settlement_request_id(),
        Some(Uuid::from_u128(0x5303))
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn acceptance_ledger_gates_settlement_on_latest_pass_and_verifier_authority() -> TestResult {
    let (_guard, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x6001);
    let run = catalog.create_dag_run(&run_cmd(0x6002, workspace_id)?)?;
    let (_coord, worker, verifier) = setup_triad(&mut catalog, &run, 0x6101)?;
    let criterion = |id: &str| DagRunAcceptanceCriterion::try_new(id, "cargo test passes");
    let declare = |source, criteria| DeclareDagRunAcceptanceCriteriaCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        source,
        criteria,
        declared_at_ms: 1_150,
    };

    let declared = catalog.declare_dag_run_acceptance_criteria(&declare(
        DagRunAcceptanceCriterionSource::Request,
        vec![criterion("build")?, criterion("tests")?],
    ))?;
    assert!(declared.applied());
    // A later Coordinator declaration never overrides request criteria.
    let ignored = catalog.declare_dag_run_acceptance_criteria(&declare(
        DagRunAcceptanceCriterionSource::Coordinator,
        vec![criterion("other")?],
    ))?;
    assert!(!ignored.applied());
    assert_eq!(ignored.criteria().len(), 2);

    let observe = |token: &str, member: Uuid, rows: &[(&str, DagRunCriterionStatus)]| {
        RecordDagRunCriterionObservationsCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            attempt_token: token.to_owned(),
            observations: rows
                .iter()
                .map(|(id, status)| DagRunCriterionObservationInput {
                    criterion_id: (*id).to_owned(),
                    verifier_member_id: member,
                    status: *status,
                    evidence: "ran cargo test".to_owned(),
                })
                .collect(),
            recorded_at_ms: 1_200,
        }
    };
    // Only Verifier members may observe criteria.
    assert!(matches!(
        catalog.record_dag_run_criterion_observations(&observe(
            "aaaaaa",
            worker.member_id(),
            &[("build", DagRunCriterionStatus::Met)],
        )),
        Err(DagRunError::SybilLineageViolation { .. })
    ));

    catalog.record_dag_run_criterion_observations(&observe(
        "aaaaaa",
        verifier.member_id(),
        &[
            ("build", DagRunCriterionStatus::Met),
            ("tests", DagRunCriterionStatus::Unmet),
        ],
    ))?;

    let candidate_diff = digest(0x55);
    catalog.record_dag_run_convergence_candidate(&RecordDagRunConvergenceCommand {
        workspace_id,
        dag_run_id: run.dag_run_id(),
        converged_commit_oid: commit('d')?,
        converged_tree_blake3: digest(0x66),
        converged_diff_digest: candidate_diff,
        recorded_at_ms: 1_300,
    })?;
    catalog.record_dag_run_verdict(&RecordDagRunVerdictCommand {
        request_id: Uuid::from_u128(0x6401),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        panel_id: None,
        verifier_member_id: verifier.member_id(),
        outcome: ReviewVerdictOutcome::Accepted,
        reviewed_diff_digest: candidate_diff,
        rationale: "Diff verified cleanly".to_owned(),
        recorded_at_ms: 1_340,
    })?;
    let settle = |request: u128| SettleDagRunCommand {
        request_id: Uuid::from_u128(request),
        workspace_id,
        dag_run_id: run.dag_run_id(),
        settled_at_ms: 1_350,
    };
    // A quorum-accepted candidate still cannot settle while a criterion is UNMET.
    assert!(matches!(
        catalog.settle_dag_run(settle(0x6501)),
        Err(DagRunError::InvalidStateTransition(_))
    ));

    // A re-ask pass covering only `tests` supersedes it; `build` keeps its earlier MET.
    catalog.record_dag_run_criterion_observations(&observe(
        "bbbbbb",
        verifier.member_id(),
        &[("tests", DagRunCriterionStatus::Met)],
    ))?;
    // Every recorded token is reported, so a new pass can avoid reusing any of them.
    assert_eq!(
        catalog.list_dag_run_acceptance_attempt_tokens(workspace_id, run.dag_run_id())?,
        BTreeSet::from(["aaaaaa".to_owned(), "bbbbbb".to_owned()])
    );
    let ledger = catalog.get_dag_run_acceptance_ledger(workspace_id, run.dag_run_id())?;
    assert!(ledger.iter().all(|state| {
        state
            .latest()
            .is_some_and(|verdict| verdict.status() == DagRunCriterionStatus::Met)
    }));
    let settled = catalog.settle_dag_run(settle(0x6502))?;
    assert_eq!(settled.state(), DagRunState::Settled);
    Ok(())
}

#[test]
fn six_role_read_only_roles_enforce_inherit_non_spawner_and_preserve_three_role_compat()
-> TestResult {
    let (tmp, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x7100);
    let run = catalog.create_dag_run(&run_cmd(0x7101, workspace_id)?)?;

    // Existing 3-role triad remains fully compatible alongside the new first-class roles.
    let (coord, _worker, _verifier) = setup_triad(&mut catalog, &run, 0x7110)?;

    for (idx, (role, name)) in [
        (DagRunRoleKind::Researcher, "researcher-1"),
        (DagRunRoleKind::Reviewer, "reviewer-1"),
        (DagRunRoleKind::Synthesizer, "synthesizer-1"),
    ]
    .into_iter()
    .enumerate()
    {
        assert!(!role.may_write_workspace() && role.is_read_only_workspace_role());
        assert_eq!(DagRunRoleKind::parse(role.as_str())?, role);
        let idx_u128 = idx as u128;

        for bad_mode in [DagRunWorkspaceMode::Share, DagRunWorkspaceMode::Branch] {
            let err = add_member(
                &mut catalog,
                &run,
                &MemberSpec {
                    member_seed: 0x7200 + idx_u128 * 10,
                    roster_name: name,
                    role_kind: role,
                    parent_member_id: Some(coord.member_id()),
                    workspace_mode: bad_mode,
                    identity_seed: 700 + idx_u128 * 10,
                    added_at_ms: 1_400,
                },
            );
            assert!(matches!(
                err,
                Err(e) if matches!(
                    e.downcast_ref::<DagRunError>(),
                    Some(DagRunError::ReadOnlyRoleMustInherit { role: actual }) if *actual == role
                )
            ));
        }

        let admitted = add_member(
            &mut catalog,
            &run,
            &MemberSpec {
                member_seed: 0x7300 + idx_u128,
                roster_name: name,
                role_kind: role,
                parent_member_id: Some(coord.member_id()),
                workspace_mode: DagRunWorkspaceMode::Inherit,
                identity_seed: 800 + idx_u128,
                added_at_ms: 1_450 + i64::try_from(idx)?,
            },
        )?;
        assert_eq!(
            (admitted.role_kind(), admitted.workspace_mode()),
            (role, DagRunWorkspaceMode::Inherit)
        );

        let spawn_err = add_member(
            &mut catalog,
            &run,
            &MemberSpec {
                member_seed: 0x7400 + idx_u128,
                roster_name: &format!("{name}-child"),
                role_kind: DagRunRoleKind::Helper,
                parent_member_id: Some(admitted.member_id()),
                workspace_mode: DagRunWorkspaceMode::Share,
                identity_seed: 900 + idx_u128,
                added_at_ms: 1_500,
            },
        );
        assert!(matches!(
            spawn_err,
            Err(e) if matches!(e.downcast_ref::<DagRunError>(), Some(DagRunError::WorkerVerifierSpawnForbidden))
        ));
    }

    drop(catalog);
    let reopened = tmp.reopen()?;
    let snapshot = reopened
        .get_dag_run_snapshot(workspace_id, run.dag_run_id())?
        .ok_or("reopened dag_run snapshot missing")?;
    let roles: BTreeSet<DagRunRoleKind> = snapshot
        .members()
        .iter()
        .map(DagRunMemberRecord::role_kind)
        .collect();
    assert_eq!(
        roles,
        BTreeSet::from([
            DagRunRoleKind::Coordinator,
            DagRunRoleKind::Worker,
            DagRunRoleKind::Verifier,
            DagRunRoleKind::Researcher,
            DagRunRoleKind::Reviewer,
            DagRunRoleKind::Synthesizer,
        ])
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn g4_convergence_ledger_enforces_fast_fail_monotonicity_sha256_immutability_and_workspace_scope()
-> TestResult {
    let (tmp, mut catalog) = TempCatalog::open()?;
    let workspace_id = ws(0x7800);
    let foreign_workspace_id = ws(0x78FF);
    let run = catalog.create_dag_run(&run_cmd(0x7801, workspace_id)?)?;

    // 1. Spec persistence: rejects invalid bounds, replays idempotently, rejects conflicting rewrite.
    assert!(
        catalog
            .record_dag_run_convergence_spec(
                workspace_id,
                run.dag_run_id(),
                DagRunConvergenceLoopSpec {
                    max_rounds: 0,
                    require_reviewer_gate: true,
                },
                1_500,
            )
            .is_err()
    );
    let spec = DagRunConvergenceLoopSpec::try_new(4, true)?;
    assert_eq!(
        catalog.record_dag_run_convergence_spec(workspace_id, run.dag_run_id(), spec, 1_500)?,
        spec
    );
    assert_eq!(
        catalog.record_dag_run_convergence_spec(workspace_id, run.dag_run_id(), spec, 1_501)?,
        spec
    );
    assert!(matches!(
        catalog.record_dag_run_convergence_spec(
            workspace_id,
            run.dag_run_id(),
            DagRunConvergenceLoopSpec::try_new(2, false)?,
            1_502,
        ),
        Err(DagRunError::Operations(OperationsError::Conflict(_)))
    ));

    // 2. Round records reject fast-fail contradictions & non-monotone ordinals.
    let bad_round = DagRunConvergenceRoundRecord {
        round_ordinal: 1,
        worker_attempt: 1,
        reviewer_verdict: Some(DagRunReviewerVerdict::Rejected),
        verifier_outcome: Some(DagRunVerifierOutcome::Passed),
        circuit_tripped_kind: Some(DagRunCircuitTrippedKind::None),
        candidate_tree_blake3_hex: None,
        diff_digest_hex: None,
        verifier_skipped: false,
        rejection_summary: Some("bad".to_owned()),
    };
    assert!(
        catalog
            .record_dag_run_convergence_round(workspace_id, run.dag_run_id(), bad_round, 1_510)
            .is_err()
    );
    let round1 = DagRunConvergenceRoundRecord {
        round_ordinal: 1,
        worker_attempt: 1,
        reviewer_verdict: Some(DagRunReviewerVerdict::Rejected),
        verifier_outcome: Some(DagRunVerifierOutcome::SkippedFastFail),
        circuit_tripped_kind: Some(DagRunCircuitTrippedKind::None),
        candidate_tree_blake3_hex: Some("aa".repeat(32)),
        diff_digest_hex: Some("bb".repeat(32)),
        verifier_skipped: true,
        rejection_summary: Some("missing edge guard".to_owned()),
    };
    catalog.record_dag_run_convergence_round(
        workspace_id,
        run.dag_run_id(),
        round1.clone(),
        1_510,
    )?;
    assert!(matches!(
        catalog.record_dag_run_convergence_round(
            workspace_id,
            run.dag_run_id(),
            round1.clone(),
            1_515
        ),
        Err(DagRunError::Operations(OperationsError::Conflict(_)))
    ));

    // 3. #seq prompt receipts enforce exact SHA-256 and immutability.
    let prompt = "You are @worker-1.\nFix edge guard.\n".to_owned();
    let sha = compute_prompt_sha256_hex(&prompt);
    let mut bad_receipt = DagRunEdgePromptReceiptRecord {
        event_seq: 3,
        from_node_id: "coordinator".to_owned(),
        to_node_id: "worker-1".to_owned(),
        sender_turn_summary: "Assigned slice".to_owned(),
        structured_handoff_packet: DagRunStructuredHandoffPacket {
            write_files: vec!["src/lib.rs".to_owned()],
            acceptance_criteria: vec![DagRunHandoffCriterion {
                id: "c-1".to_owned(),
                text: "unit tests pass".to_owned(),
            }],
            rejection_feedback: vec!["missing edge guard".to_owned()],
            context_pack_ids: vec!["pack-1".to_owned()],
        },
        assembled_cli_prompt: prompt.clone(),
        dispatched_prompt_sha256: "00".repeat(32),
        round_ordinal: 1,
        attempt_ordinal: 1,
    };
    assert!(
        catalog
            .record_dag_run_edge_prompt_receipt(
                workspace_id,
                run.dag_run_id(),
                bad_receipt.clone(),
                1_520,
            )
            .is_err()
    );
    bad_receipt.dispatched_prompt_sha256 = sha;
    let saved = catalog.record_dag_run_edge_prompt_receipt(
        workspace_id,
        run.dag_run_id(),
        bad_receipt.clone(),
        1_520,
    )?;
    let mut mutated = bad_receipt;
    mutated.sender_turn_summary = "tampered".to_owned();
    assert!(matches!(
        catalog.record_dag_run_edge_prompt_receipt(workspace_id, run.dag_run_id(), mutated, 1_525),
        Err(DagRunError::Operations(OperationsError::Conflict(_)))
    ));

    // 4. Reopen catalog: durability, workspace isolation (foreign -> NotFound), and exact #seq lookup.
    drop(catalog);
    let mut reopened = tmp.reopen()?;
    assert!(matches!(
        reopened.load_dag_run_convergence_projection(foreign_workspace_id, run.dag_run_id()),
        Err(DagRunError::NotFound(_))
    ));
    assert!(matches!(
        reopened.load_dag_run_edge_prompt_receipt(foreign_workspace_id, run.dag_run_id(), 3),
        Err(DagRunError::NotFound(_))
    ));
    assert!(matches!(
        reopened.load_dag_run_edge_prompt_receipt(workspace_id, run.dag_run_id(), 999),
        Err(DagRunError::NotFound(_))
    ));
    let proj = reopened.load_dag_run_convergence_projection(workspace_id, run.dag_run_id())?;
    assert_eq!(proj.convergence_loop, Some(spec));
    assert_eq!(proj.rounds, vec![round1]);
    assert_eq!(proj.prompt_receipts, vec![saved.clone()]);
    assert_eq!(
        reopened.load_dag_run_edge_prompt_receipt(workspace_id, run.dag_run_id(), 3)?,
        saved
    );
    Ok(())
}
