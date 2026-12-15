//! HTTP contract and boundary integration tests for `B7`:
//! `GET /internal/v1/workspaces/{workspace_id}/situation-board`.

#[path = "organization_http/harness.rs"]
#[expect(
    dead_code,
    reason = "shared harness; this test suite does not spawn mock DAG workers"
)]
mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis, WorkspaceId};
use harness::{
    TestHost, TestResult, create_test_profile, register_test_workspace_scope, send_json_request,
};
use heterarchy_contracts::{ExecutionPlanKind, StaffingPolicyKind};
use heterarchy_orchestration_operations::dag_run::{
    AddDagRunMemberCommand, ClaimDagRunTurnCommand, CreateDagRunCommand, DagRunCommitOid,
    DagRunEventAuthor, DagRunMemberIdentity, DagRunRoleKind, DagRunTurnFailureDisposition,
    DagRunWorkspaceMode, FailOrSuspendDagRunTurnCommand, PostDagRunEventCommand,
    RecordDagRunConvergenceCommand,
};
use heterarchy_orchestration_operations::organization::governance::{
    OrganizationGovernanceCommand, OrganizationGovernanceRequest, OwnerDecisionKind,
};
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionCandidateResponse, MissionEvidenceKind,
    MissionObligationInput, MissionVerdictInput, OrganizationMissionCommand,
    OrganizationMissionRequest, PublishMissionPlan, RecordMissionCandidateEvidence,
    RecordMissionSubmission, RecordMissionVerdict,
};
use heterarchy_orchestration_operations::organization::{
    BindDagRunOrganizationStaffingCommand, CreateOrganizationCommand,
    CreateOrganizationTeamCommand, OrganizationId, OrganizationStaffingCoordinatorKind,
    OrganizationStaffingMember, OrganizationStaffingRole, OrganizationTeamMemberInput,
    RemoveOrganizationTeamMemberCommand,
};
use heterarchy_orchestration_operations::{OperationsError, WorkspaceParticipationId};
use heterarchy_orchestration_runtime::OrchestrationRuntime;
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use hyper::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const MODEL: &str = "gemini-4-hydrogen";
const NOOP_CLI_PY: &str = "print('noop')\n";
const HOUR_MS: i64 = 3_600_000;

const ROOT_KEYS: [&str; 7] = [
    "workspaceId",
    "organizationId",
    "organizationName",
    "generatedAtMs",
    "counts",
    "items",
    "upcoming",
];
const COUNTS_KEYS: [&str; 5] = [
    "needsOwner",
    "readyForReview",
    "inProgress",
    "blocked",
    "completed",
];
const ITEM_KEYS: [&str; 17] = [
    "itemId",
    "kind",
    "bucket",
    "waitReason",
    "title",
    "stateLabel",
    "statusDetail",
    "teamId",
    "teamName",
    "organizationId",
    "subjectId",
    "artifactHint",
    "startedAtMs",
    "waitingOwnerSinceMs",
    "lastActivityAtMs",
    "nextDeadlineAtMs",
    "drillDown",
];
const DRILL_DOWN_KEYS: [&str; 8] = [
    "target",
    "dagRunId",
    "organizationId",
    "teamId",
    "decisionId",
    "missionId",
    "discussionSessionId",
    "scheduleId",
];
const UPCOMING_KEYS: [&str; 7] = [
    "eventId", "kind", "title", "dueAtMs", "teamId", "teamName", "itemId",
];

fn now_ms() -> TestResult<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn ts(ms: i64) -> TestResult<TimestampMillis> {
    Ok(TimestampMillis::new(ms)?)
}

fn clock(ms: i64) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || TimestampMillis::new(ms).map_err(|_| OperationsError::Bounds("test clock"))
}

fn pg_bytea(id: Uuid) -> String {
    format!("'\\x{}'::bytea", id.simple())
}

fn b7_path(workspace_id: &str) -> String {
    format!("/internal/v1/workspaces/{workspace_id}/situation-board")
}

fn assert_keys(value: &Value, keys: &[&str]) {
    let object = value.as_object().map(serde_json::Map::len);
    assert_eq!(object, Some(keys.len()), "unexpected keys: {value}");
    for key in keys {
        assert!(value.get(*key).is_some(), "missing key {key}: {value}");
    }
}

fn bucket_rank(bucket: &str) -> TestResult<u8> {
    match bucket {
        "NEEDS_OWNER" => Ok(0),
        "READY_FOR_REVIEW" => Ok(1),
        "IN_PROGRESS" => Ok(2),
        "BLOCKED" => Ok(3),
        "COMPLETED" => Ok(4),
        other => Err(format!("unknown bucket {other}").into()),
    }
}

fn assert_section5_invariants(body: &Value) -> TestResult {
    assert_keys(body, &ROOT_KEYS);
    assert_keys(&body["counts"], &COUNTS_KEYS);
    assert_eq!(
        body["organizationId"].is_null(),
        body["organizationName"].is_null(),
        "organizationId/organizationName mismatch: {body}"
    );
    assert!(
        body["generatedAtMs"].as_i64().is_some_and(|v| v >= 0),
        "invalid generatedAtMs: {body}"
    );
    let items = body["items"].as_array().ok_or("items array")?;
    let (seen_item_ids, histogram) = assert_items_invariants(items)?;
    assert_counts_match(&body["counts"], &histogram);
    let upcoming = body["upcoming"].as_array().ok_or("upcoming array")?;
    assert_upcoming_invariants(upcoming, &seen_item_ids)
}

fn assert_items_invariants(items: &[Value]) -> TestResult<(BTreeSet<&str>, BTreeMap<&str, u64>)> {
    let mut seen_item_ids = BTreeSet::new();
    let mut histogram: BTreeMap<&str, u64> = BTreeMap::new();
    let mut prev_rank: Option<u8> = None;
    let mut prev_item: Option<&Value> = None;
    for item in items {
        assert_keys(item, &ITEM_KEYS);
        assert_keys(&item["drillDown"], &DRILL_DOWN_KEYS);
        assert_ne!(item["kind"], json!("SCHEDULE"), "B7 forbids SCHEDULE");
        assert_ne!(
            item["drillDown"]["target"],
            json!("SCHEDULE"),
            "B7 forbids SCHEDULE drillDown"
        );
        assert!(item["drillDown"]["scheduleId"].is_null(), "{item}");
        let item_id = item["itemId"].as_str().ok_or("itemId")?;
        assert!(!item_id.is_empty());
        assert!(seen_item_ids.insert(item_id), "duplicate itemId {item_id}");
        assert_eq!(
            item["teamId"].is_null(),
            item["teamName"].is_null(),
            "teamId/teamName mismatch: {item}"
        );
        let started = item["startedAtMs"].as_i64().ok_or("startedAtMs")?;
        let last_act = item["lastActivityAtMs"]
            .as_i64()
            .ok_or("lastActivityAtMs")?;
        assert!(
            started >= 0 && last_act >= started,
            "clock invariant: {item}"
        );
        let bucket = item["bucket"].as_str().ok_or("bucket")?;
        let wait_reason = item["waitReason"].as_str().ok_or("waitReason")?;
        let expects_waiting = bucket == "NEEDS_OWNER"
            || (bucket == "READY_FOR_REVIEW" && wait_reason == "OWNER_SETTLEMENT");
        assert_eq!(
            !item["waitingOwnerSinceMs"].is_null(),
            expects_waiting,
            "waitingOwnerSinceMs invariant: {item}"
        );
        *histogram.entry(bucket).or_insert(0) += 1;

        let rank = bucket_rank(bucket)?;
        if let (Some(pr), Some(prev)) = (prev_rank, prev_item) {
            assert!(rank >= pr, "bucket ordering violation: {prev} -> {item}");
            if rank == pr {
                assert_same_bucket_order(bucket, prev, item)?;
            }
        }
        prev_rank = Some(rank);
        prev_item = Some(item);
    }
    Ok((seen_item_ids, histogram))
}

fn assert_counts_match(counts: &Value, histogram: &BTreeMap<&str, u64>) {
    for (field, bucket) in [
        ("needsOwner", "NEEDS_OWNER"),
        ("readyForReview", "READY_FOR_REVIEW"),
        ("inProgress", "IN_PROGRESS"),
        ("blocked", "BLOCKED"),
        ("completed", "COMPLETED"),
    ] {
        assert_eq!(
            counts[field],
            json!(histogram.get(bucket).copied().unwrap_or(0))
        );
    }
}

fn assert_upcoming_invariants(upcoming: &[Value], seen_item_ids: &BTreeSet<&str>) -> TestResult {
    assert!(upcoming.len() <= 64);
    let mut seen_events = BTreeSet::new();
    let mut prev_due: Option<(i64, &str)> = None;
    for event in upcoming {
        assert_keys(event, &UPCOMING_KEYS);
        assert_ne!(
            event["kind"],
            json!("SCHEDULE_NEXT_RUN"),
            "B7 forbids SCHEDULE_NEXT_RUN"
        );
        let event_id = event["eventId"].as_str().ok_or("eventId")?;
        assert!(seen_events.insert(event_id), "duplicate eventId {event_id}");
        let due = event["dueAtMs"].as_i64().ok_or("dueAtMs")?;
        assert!(due >= 0);
        assert_eq!(event["teamId"].is_null(), event["teamName"].is_null());
        if let Some(item_id) = event["itemId"].as_str() {
            assert!(
                seen_item_ids.contains(item_id),
                "upcoming references missing itemId {item_id}"
            );
        }
        if let Some((prev_ms, prev_id)) = prev_due {
            assert!(
                (prev_ms, prev_id) <= (due, event_id),
                "upcoming ordering violation"
            );
        }
        prev_due = Some((due, event_id));
    }
    Ok(())
}

fn assert_same_bucket_order(bucket: &str, prev: &Value, curr: &Value) -> TestResult {
    let p_id = prev["itemId"].as_str().ok_or("prev itemId")?;
    let c_id = curr["itemId"].as_str().ok_or("curr itemId")?;
    let p_start = prev["startedAtMs"].as_i64().ok_or("prev started")?;
    let c_start = curr["startedAtMs"].as_i64().ok_or("curr started")?;
    match bucket {
        "NEEDS_OWNER" => {
            let p_wait = prev["waitingOwnerSinceMs"].as_i64().ok_or("prev wait")?;
            let c_wait = curr["waitingOwnerSinceMs"].as_i64().ok_or("curr wait")?;
            assert!(
                (p_wait, p_start, p_id) <= (c_wait, c_start, c_id),
                "NEEDS_OWNER ordering violation"
            );
        }
        "COMPLETED" => {
            let p_act = prev["lastActivityAtMs"].as_i64().ok_or("prev act")?;
            let c_act = curr["lastActivityAtMs"].as_i64().ok_or("curr act")?;
            assert!(
                p_act > c_act || (p_act == c_act && p_id <= c_id),
                "COMPLETED ordering violation"
            );
        }
        _ => {
            assert!(
                (p_start, p_id) <= (c_start, c_id),
                "non-terminal ordering violation"
            );
        }
    }
    Ok(())
}

fn new_profile(runtime: &OrchestrationRuntime, label: &str) -> TestResult<AgentProfileId> {
    let id = create_test_profile(
        runtime,
        label,
        &format!("{label} agent"),
        CliEngine::Agy,
        MODEL,
    )?;
    Ok(AgentProfileId::from_uuid(id)?)
}

fn create_team(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    name: &str,
    profiles: &[AgentProfileId],
    at_ms: i64,
) -> TestResult<(Uuid, Vec<WorkspaceParticipationId>, u64)> {
    let team_id = Uuid::now_v7();
    let receipt = runtime.create_organization_team(&CreateOrganizationTeamCommand {
        request_id: Uuid::now_v7(),
        organization_id: org,
        team_id,
        name: name.to_owned(),
        purpose: format!("Purpose for {name}"),
        max_members: 4,
        members: profiles
            .iter()
            .copied()
            .map(|profile_id| OrganizationTeamMemberInput {
                profile_id,
                role: None,
                persona_skill_id: None,
            })
            .collect(),
        observed_at: ts(at_ms)?,
    })??;
    let participations = profiles
        .iter()
        .map(|profile| {
            receipt
                .team
                .members()
                .iter()
                .find(|member| member.profile_id() == Some(profile.into_uuid()))
                .map(heterarchy_orchestration_operations::TeamMemberRecord::participation_id)
                .ok_or_else(|| "missing team member participation".into())
        })
        .collect::<TestResult<Vec<_>>>()?;
    Ok((team_id, participations, receipt.team.team().revision()))
}

fn exec_mission(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    team_id: Uuid,
    mission_id: Uuid,
    command: OrganizationMissionCommand,
    at_ms: i64,
) -> TestResult {
    let request = OrganizationMissionRequest {
        request_id: Uuid::now_v7(),
        organization_id: org,
        team_id,
        mission_id,
        command,
    };
    let _ = runtime.execute_organization_mission(&request, clock(at_ms))??;
    Ok(())
}

fn record_merit_evidence(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    team_id: Uuid,
    mission_id: Uuid,
    leader: WorkspaceParticipationId,
    at_ms: i64,
) -> TestResult {
    for kind in [
        MissionEvidenceKind::SubstantiveWork,
        MissionEvidenceKind::Qualification,
    ] {
        exec_mission(
            runtime,
            org,
            team_id,
            mission_id,
            OrganizationMissionCommand::RecordCandidateEvidence(RecordMissionCandidateEvidence {
                participation_id: leader,
                evidence_id: Uuid::now_v7(),
                kind,
                summary: "Verified evidence".to_owned(),
                submission_id: None,
                dag_run_id: None,
            }),
            at_ms,
        )?;
    }
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::RecordCandidateResponse {
            participation_id: leader,
            response: MissionCandidateResponse::Accepted,
        },
        at_ms + 1_000,
    )
}

fn seat_leader_via_merit(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    team_id: Uuid,
    orchestrator: WorkspaceParticipationId,
    leader: WorkspaceParticipationId,
    at_ms: i64,
) -> TestResult<Uuid> {
    let mission_id = Uuid::now_v7();
    let obligation_id = Uuid::now_v7();
    let submission_id = Uuid::now_v7();
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::Create {
            purpose: "Initial merit mission".to_owned(),
        },
        at_ms,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::PublishPlan(PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: at_ms + 20_000,
            t2_checkpoint_ms: at_ms + 30_000,
            candidate_participation_ids: vec![leader],
            obligations: vec![MissionObligationInput {
                obligation_id,
                assignee_participation_id: leader,
                weight: 1,
                acceptance_criteria: "Ship baseline".to_owned(),
            }],
        }),
        at_ms,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        },
        at_ms + 1_000,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
            submission_id,
            obligation_id,
            summary: "Delivered".to_owned(),
            dag_run_id: None,
        }),
        at_ms + 2_000,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
            verdict_id: Uuid::now_v7(),
            obligation_id,
            expected_verdict_sequence: 0,
            verdict: MissionVerdictInput::Accepted { submission_id },
            verifier_participation_id: orchestrator,
            rationale: "Accepted".to_owned(),
        }),
        at_ms + 3_000,
    )?;
    record_merit_evidence(runtime, org, team_id, mission_id, leader, at_ms + 4_000)?;
    let view = runtime.organization_mission(org, team_id, mission_id)??;
    let fact_revision = view.plan.ok_or("missing plan")?.fact_revision;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: fact_revision,
            expected_leadership_revision: 1,
            revalidated_eligible_candidate_ids: None,
        }),
        at_ms + 30_000,
    )?;
    Ok(mission_id)
}

fn deliver_accepted_obligations(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    team_id: Uuid,
    orchestrator: WorkspaceParticipationId,
    assignee: WorkspaceParticipationId,
    weights: &[u64],
    at_ms: i64,
) -> TestResult {
    let mission_id = Uuid::now_v7();
    let obligations: Vec<(Uuid, u64)> = weights.iter().map(|&w| (Uuid::now_v7(), w)).collect();
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::Create {
            purpose: "Qualifying delivery mission".to_owned(),
        },
        at_ms,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::PublishPlan(PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: at_ms + 20_000,
            t2_checkpoint_ms: at_ms + 30_000,
            candidate_participation_ids: vec![],
            obligations: obligations
                .iter()
                .map(|(id, weight)| MissionObligationInput {
                    obligation_id: *id,
                    assignee_participation_id: assignee,
                    weight: *weight,
                    acceptance_criteria: "Verified delivery".to_owned(),
                })
                .collect(),
        }),
        at_ms,
    )?;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        },
        at_ms + 1_000,
    )?;
    for (obligation_id, _) in &obligations {
        let submission_id = Uuid::now_v7();
        exec_mission(
            runtime,
            org,
            team_id,
            mission_id,
            OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
                submission_id,
                obligation_id: *obligation_id,
                summary: "Delivered".to_owned(),
                dag_run_id: None,
            }),
            at_ms + 2_000,
        )?;
        exec_mission(
            runtime,
            org,
            team_id,
            mission_id,
            OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
                verdict_id: Uuid::now_v7(),
                obligation_id: *obligation_id,
                expected_verdict_sequence: 0,
                verdict: MissionVerdictInput::Accepted { submission_id },
                verifier_participation_id: orchestrator,
                rationale: "Accepted".to_owned(),
            }),
            at_ms + 3_000,
        )?;
    }
    let view = runtime.organization_mission(org, team_id, mission_id)??;
    let fact_revision = view.plan.ok_or("missing plan")?.fact_revision;
    exec_mission(
        runtime,
        org,
        team_id,
        mission_id,
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: fact_revision,
            expected_leadership_revision: 2,
            revalidated_eligible_candidate_ids: None,
        }),
        at_ms + 30_000,
    )
}

fn qualify_successor_candidate(
    runtime: &OrchestrationRuntime,
    org: OrganizationId,
    team_id: Uuid,
    orchestrator: WorkspaceParticipationId,
    candidate: WorkspaceParticipationId,
    at_ms: i64,
) -> TestResult {
    deliver_accepted_obligations(
        runtime,
        org,
        team_id,
        orchestrator,
        candidate,
        &[5, 5],
        at_ms,
    )?;
    deliver_accepted_obligations(
        runtime,
        org,
        team_id,
        orchestrator,
        candidate,
        &[1, 1, 1],
        at_ms + 60_000,
    )
}

fn create_run(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    title: &str,
    created_at_ms: i64,
) -> TestResult<Uuid> {
    let run = runtime.create_dag_run(&CreateDagRunCommand {
        request_id: Uuid::now_v7(),
        workspace_id,
        title: title.to_owned(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: StaffingPolicyKind::Manual,
        max_members: 4,
        max_spawn_depth: 1,
        max_total_turns: 20,
        required_verifier_quorum: 1,
        excluded_models: BTreeSet::new(),
        baseline_commit_oid: DagRunCommitOid::new("a".repeat(40))?,
        baseline_tree_blake3: [0x11; 32],
        created_at_ms,
    })??;
    Ok(run.dag_run_id())
}

fn add_coordinator(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    profile_id: AgentProfileId,
    added_at_ms: i64,
) -> TestResult<Uuid> {
    let member_id = Uuid::now_v7();
    let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::now_v7()));
    let identity = DagRunMemberIdentity::new(profile_id, Uuid::now_v7(), principal)?;
    runtime.add_dag_run_member(&AddDagRunMemberCommand {
        member_id,
        workspace_id,
        dag_run_id,
        roster_name: "coordinator".to_owned(),
        role_kind: DagRunRoleKind::Coordinator,
        parent_member_id: None,
        workspace_mode: DagRunWorkspaceMode::Inherit,
        worktree_path: None,
        identity,
        added_at_ms,
    })??;
    Ok(member_id)
}

fn wake_and_claim(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    at_ms: i64,
) -> TestResult<Uuid> {
    runtime.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::now_v7(),
        workspace_id,
        dag_run_id,
        author: DagRunEventAuthor::System,
        body: "@coordinator begin work".to_owned(),
        created_at_ms: at_ms,
    })??;
    let snapshot_id = Uuid::now_v7();
    runtime.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
        workspace_id,
        dag_run_id,
        member_id,
        snapshot_id,
        claimed_at_ms: at_ms + 10,
    })??;
    Ok(snapshot_id)
}

struct DiscussionRowSeed<'a> {
    workspace_id: Uuid,
    session_id: &'a str,
    title: &'a str,
    status: &'a str,
    pending_extension_json: Option<&'a str>,
    started_at_ms: i64,
    updated_at_ms: i64,
}

fn seed_discussion_row(host: &TestHost, seed: &DiscussionRowSeed<'_>) -> TestResult {
    let models_json = json!({
        "a": { "id": "a", "provider": "codex", "modelId": "gpt-5.4", "effect": "high" },
        "moderator": { "id": "mod", "provider": "codex", "modelId": "gpt-5.4", "effect": "high" },
        "b": { "id": "b", "provider": "codex", "modelId": "gpt-5.4", "effect": "high" }
    })
    .to_string();
    let pending_sql = match seed.pending_extension_json {
        Some(raw) => format!("'{}'", raw.replace('\'', "''")),
        None => "NULL".to_owned(),
    };
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO discussion_sessions(
            session_id, request_id, title, goal, preset_id, harness_version, status,
            workspace_id, models_json, attached_skills_json, skill_instructions_json,
            enable_web_search, round_counter, max_rounds, steps_json,
            stopped_by_user, favorite, revision, started_at_ms, created_at_ms, updated_at_ms,
            pending_extension_json
        ) VALUES (
            '{session_id}', '{req}', '{title}', 'Test goal', 'default', 'v1', '{status}',
            '{workspace_id}', '{models}', '[]', '{{}}',
            0, 1, 3, '[]',
            0, 0, 1, {started_at_ms}, {started_at_ms}, {updated_at_ms},
            {pending_sql}
        );",
        session_id = seed.session_id,
        req = Uuid::now_v7(),
        title = seed.title,
        status = seed.status,
        workspace_id = seed.workspace_id,
        models = models_json.replace('\'', "''"),
        started_at_ms = seed.started_at_ms,
        updated_at_ms = seed.updated_at_ms,
    ))?;
    Ok(())
}

fn seed_active_board_dag_runs(
    host: &TestHost,
    workspace_id: Uuid,
    first_sequence: u16,
    last_sequence: u16,
) -> TestResult {
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO ops_dag_runs(
            dag_run_id, workspace_id, request_id, payload_digest, title, state,
            max_members, max_spawn_depth, max_total_turns, required_verifier_quorum,
            baseline_commit_oid, baseline_tree_blake3, revision, created_at_ms, updated_at_ms
        )
        SELECT
            decode(md5('b7-cap-run-' || n::text), 'hex'),
            decode('{workspace_id}', 'hex'),
            decode(md5('b7-cap-request-' || n::text), 'hex'),
            decode(md5('b7-cap-payload-a-' || n::text) || md5('b7-cap-payload-b-' || n::text), 'hex'),
            'Situation board cap run', 'ACTIVE',
            1, 0, 1, 1,
            repeat('a', 40),
            decode(md5('b7-cap-tree-a-' || n::text) || md5('b7-cap-tree-b-' || n::text), 'hex'),
            1, 1000, 1000
        FROM generate_series({first_sequence}::bigint, {last_sequence}::bigint) AS series(n);",
        workspace_id = workspace_id.simple(),
    ))?;
    Ok(())
}

#[tokio::test]
async fn b7_auth_identity_and_unknown_workspace() -> TestResult {
    let host = TestHost::start_with_runner("b7-auth", NOOP_CLI_PY, None, false).await?;

    let unknown_ws = Uuid::now_v7();
    let (status, body) = send_json_request(
        host.address,
        "GET",
        &b7_path(&unknown_ws.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {body}");
    assert_section5_invariants(&body)?;
    assert_eq!(body["workspaceId"], json!(unknown_ws));
    assert!(body["organizationId"].is_null());
    assert!(body["organizationName"].is_null());
    assert_eq!(body["items"], json!([]));
    assert_eq!(body["upcoming"], json!([]));
    assert_eq!(
        body["counts"],
        json!({
            "needsOwner": 0,
            "readyForReview": 0,
            "inProgress": 0,
            "blocked": 0,
            "completed": 0
        })
    );

    let non_operator = host.issue_non_operator_bearer("b7-non-op")?;
    let (status, body) = send_json_request(
        host.address,
        "GET",
        &b7_path(&unknown_ws.to_string()),
        &non_operator,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "unexpected body: {body}");
    assert_eq!(body["code"], json!("FORBIDDEN"));

    for bad in [
        "not-a-uuid".to_owned(),
        unknown_ws.to_string().to_uppercase(),
        Uuid::nil().to_string(),
    ] {
        let (status, body) =
            send_json_request(host.address, "GET", &b7_path(&bad), &host.bearer, None).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "unexpected body: {body}");
        assert_eq!(body["code"], json!("INVALID_IDENTITY"));
    }

    host.shutdown().await
}

#[tokio::test]
async fn b7_accepts_256_active_items_and_rejects_the_257th() -> TestResult {
    let host = TestHost::start_with_runner("b7-active-cap", NOOP_CLI_PY, None, false).await?;
    let workspace_id = register_test_workspace_scope(&host.runtime)?;
    seed_active_board_dag_runs(&host, workspace_id, 1, 256)?;

    let (status, body) = send_json_request(
        host.address,
        "GET",
        &b7_path(&workspace_id.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {body}");
    assert_section5_invariants(&body)?;
    assert_eq!(body["items"].as_array().map(Vec::len), Some(256));
    assert_eq!(body["counts"]["blocked"], json!(256));

    seed_active_board_dag_runs(&host, workspace_id, 257, 257)?;
    let (status, body) = send_json_request(
        host.address,
        "GET",
        &b7_path(&workspace_id.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "unexpected body: {body}"
    );
    assert_eq!(body["code"], json!("INTERNAL_ERROR"));

    host.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn b7_five_buckets_subjects_and_dag_event_activity_clock() -> TestResult {
    let host = TestHost::start_with_runner("b7-five-buckets", NOOP_CLI_PY, None, false).await?;
    let now = now_ms()?;
    let base = now - 6 * HOUR_MS;

    let ws_uuid = register_test_workspace_scope(&host.runtime)?;
    let workspace_id = WorkspaceId::from_uuid(ws_uuid);
    let org_id = OrganizationId::from_uuid(Uuid::now_v7())?;
    let orch_profile = new_profile(&host.runtime, "b7-orch")?;
    let created_org = host
        .runtime
        .create_organization(&CreateOrganizationCommand {
            request_id: Uuid::now_v7(),
            organization_id: org_id,
            workspace_id,
            display_name: "Board Org".to_owned(),
            purpose: "Exercise Situation Board".to_owned(),
            orchestrator_profile_id: orch_profile,
            observed_at: ts(base)?,
        })??;
    let orchestrator = created_org.organization.orchestrator_participation_id();

    // Team Alpha (4 members, seated leader -> open started mission + open recall motion + staffed DAG run).
    let alpha_profiles = (0..4)
        .map(|i| new_profile(&host.runtime, &format!("alpha-{i}")))
        .collect::<TestResult<Vec<_>>>()?;
    let (alpha_team_id, alpha_parts, alpha_rev) =
        create_team(&host.runtime, org_id, "Alpha", &alpha_profiles, base)?;
    seat_leader_via_merit(
        &host.runtime,
        org_id,
        alpha_team_id,
        orchestrator,
        alpha_parts[0],
        base + HOUR_MS,
    )?;

    // OPEN started Mission on Alpha with future T1 & T2 deadlines.
    let started_mission_id = Uuid::now_v7();
    let t1_future = now + HOUR_MS;
    let t2_future = now + 2 * HOUR_MS;
    exec_mission(
        &host.runtime,
        org_id,
        alpha_team_id,
        started_mission_id,
        OrganizationMissionCommand::Create {
            purpose: "Ship P3 situation board".to_owned(),
        },
        base + 2 * HOUR_MS,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        alpha_team_id,
        started_mission_id,
        OrganizationMissionCommand::PublishPlan(PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: t1_future,
            t2_checkpoint_ms: t2_future,
            candidate_participation_ids: vec![],
            obligations: vec![MissionObligationInput {
                obligation_id: Uuid::now_v7(),
                assignee_participation_id: alpha_parts[1],
                weight: 2,
                acceptance_criteria: "Ship backend endpoint".to_owned(),
            }],
        }),
        base + 2 * HOUR_MS,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        alpha_team_id,
        started_mission_id,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        },
        base + 2 * HOUR_MS + 1_000,
    )?;

    // OPEN Recall Motion on Alpha -> GOVERNANCE_PROCEDURE in IN_PROGRESS with upcoming opinions deadline.
    let recall_motion_id = Uuid::now_v7();
    host.runtime.execute_organization_governance(
        &OrganizationGovernanceRequest {
            request_id: Uuid::now_v7(),
            organization_id: org_id,
            team_id: alpha_team_id,
            motion_id: recall_motion_id,
            command: OrganizationGovernanceCommand::OpenRecall {
                expected_leadership_revision: 2,
                grounds: Some("Review team coordination".to_owned()),
            },
        },
        clock(now - 60_000),
    )??;

    // Team Beta reaches the 3-member leader line, so evaluation records HOLD.
    let beta_profiles = (0..3)
        .map(|i| new_profile(&host.runtime, &format!("beta-{i}")))
        .collect::<TestResult<Vec<_>>>()?;
    let (beta_team_id, beta_parts, _) =
        create_team(&host.runtime, org_id, "Beta", &beta_profiles, base)?;
    let hold_mission_id = Uuid::now_v7();
    let beta_ob = Uuid::now_v7();
    let beta_sub = Uuid::now_v7();
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::Create {
            purpose: "Beta leadership evaluation".to_owned(),
        },
        base + HOUR_MS,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::PublishPlan(PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: base + HOUR_MS + 10_000,
            t2_checkpoint_ms: base + HOUR_MS + 20_000,
            candidate_participation_ids: vec![beta_parts[0]],
            obligations: vec![MissionObligationInput {
                obligation_id: beta_ob,
                assignee_participation_id: beta_parts[0],
                weight: 1,
                acceptance_criteria: "Complete work".to_owned(),
            }],
        }),
        base + HOUR_MS,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        },
        base + HOUR_MS + 1_000,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
            submission_id: beta_sub,
            obligation_id: beta_ob,
            summary: "Submitted".to_owned(),
            dag_run_id: None,
        }),
        base + HOUR_MS + 2_000,
    )?;
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
            verdict_id: Uuid::now_v7(),
            obligation_id: beta_ob,
            expected_verdict_sequence: 0,
            verdict: MissionVerdictInput::Accepted {
                submission_id: beta_sub,
            },
            verifier_participation_id: orchestrator,
            rationale: "Accepted".to_owned(),
        }),
        base + HOUR_MS + 3_000,
    )?;
    // Evaluate at T2 without candidate evidence/response -> produces HOLD disposition.
    let beta_view = host
        .runtime
        .organization_mission(org_id, beta_team_id, hold_mission_id)??;
    let beta_fact_rev = beta_view.plan.ok_or("beta plan")?.fact_revision;
    exec_mission(
        &host.runtime,
        org_id,
        beta_team_id,
        hold_mission_id,
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: beta_fact_rev,
            expected_leadership_revision: 1,
            revalidated_eligible_candidate_ids: None,
        }),
        base + HOUR_MS + 25_000,
    )?;

    // Team Gamma (4 members, seated leader -> retire verifier + remove leader -> OPEN Owner Decision).
    let gamma_profiles = (0..4)
        .map(|i| new_profile(&host.runtime, &format!("gamma-{i}")))
        .collect::<TestResult<Vec<_>>>()?;
    let (gamma_team_id, gamma_parts, gamma_rev) =
        create_team(&host.runtime, org_id, "Gamma", &gamma_profiles, base)?;
    seat_leader_via_merit(
        &host.runtime,
        org_id,
        gamma_team_id,
        orchestrator,
        gamma_parts[0],
        base + HOUR_MS,
    )?;
    qualify_successor_candidate(
        &host.runtime,
        org_id,
        gamma_team_id,
        orchestrator,
        gamma_parts[1],
        base + 2 * HOUR_MS,
    )?;
    // Retire orchestrator and alpha's leader so Gamma has no available verifier, then remove Gamma's leader.
    host.runtime
        .retire_agent_profile(orch_profile.into_uuid(), 1, base + 3 * HOUR_MS)?;
    host.runtime.retire_agent_profile(
        alpha_profiles[0].into_uuid(),
        1,
        base + 3 * HOUR_MS + 100,
    )?;
    host.runtime
        .remove_organization_team_member(&RemoveOrganizationTeamMemberCommand {
            request_id: Uuid::now_v7(),
            organization_id: org_id,
            team_id: gamma_team_id,
            expected_team_revision: gamma_rev,
            participation_id: gamma_parts[0],
            observed_at: ts(base + 3 * HOUR_MS + 200)?,
        })??;
    host.runtime
        .governance_driver_step(org_id, gamma_team_id, ts(base + 3 * HOUR_MS + 500)?)??;
    let gamma_gov = host.runtime.organization_team_governance(
        org_id,
        gamma_team_id,
        ts(base + 3 * HOUR_MS + 600)?,
    )??;
    let owner_decision = gamma_gov
        .owner_decision
        .ok_or("expected OPEN VERIFIER_UNAVAILABLE decision")?;
    assert_eq!(owner_decision.kind, OwnerDecisionKind::VerifierUnavailable);

    // DAG Run 1: CANDIDATE_READY staffed by Team Alpha -> READY_FOR_REVIEW / OWNER_SETTLEMENT.
    let candidate_run_id = create_run(&host.runtime, workspace_id, "Candidate run", base + 4_000)?;
    host.runtime
        .bind_dag_run_organization_staffing(&BindDagRunOrganizationStaffingCommand {
            dag_run_id: candidate_run_id,
            run_workspace_id: workspace_id,
            organization_id: org_id,
            team_id: alpha_team_id,
            coordinator_kind: OrganizationStaffingCoordinatorKind::TeamLeader,
            coordinator_participation_id: alpha_parts[0],
            team_revision: alpha_rev,
            team_leadership_revision: 2,
            organization_revision: 1,
            members: vec![
                OrganizationStaffingMember {
                    participation_id: alpha_parts[0],
                    participant_id: Uuid::now_v7(),
                    role: OrganizationStaffingRole::Coordinator,
                },
                OrganizationStaffingMember {
                    participation_id: alpha_parts[1],
                    participant_id: Uuid::now_v7(),
                    role: OrganizationStaffingRole::Worker,
                },
                OrganizationStaffingMember {
                    participation_id: alpha_parts[2],
                    participant_id: Uuid::now_v7(),
                    role: OrganizationStaffingRole::Worker,
                },
                OrganizationStaffingMember {
                    participation_id: alpha_parts[3],
                    participant_id: Uuid::now_v7(),
                    role: OrganizationStaffingRole::Worker,
                },
            ],
            bound_at_ms: base + 4_100,
        })??;
    let candidate_commit = format!("deadbeef{}", "1".repeat(32));
    let candidate_updated = base + 5_000;
    host.runtime
        .record_dag_run_convergence_candidate(&RecordDagRunConvergenceCommand {
            workspace_id,
            dag_run_id: candidate_run_id,
            converged_commit_oid: DagRunCommitOid::new(candidate_commit)?,
            converged_tree_blake3: [0x22; 32],
            converged_diff_digest: [0x33; 32],
            recorded_at_ms: candidate_updated,
        })??;

    // DAG Run 2: ACTIVE with WORKING member -> IN_PROGRESS / NONE.
    let active_run_id = create_run(&host.runtime, workspace_id, "Working run", base + 10_000)?;
    let active_coord = add_coordinator(
        &host.runtime,
        workspace_id,
        active_run_id,
        alpha_profiles[1],
        base + 10_050,
    )?;
    let _active_snap = wake_and_claim(
        &host.runtime,
        workspace_id,
        active_run_id,
        active_coord,
        base + 10_100,
    )?;

    // DAG Run 3: ACTIVE with SUSPENDED_QUOTA member and no WORKING -> BLOCKED / PROVIDER_RATE_LIMIT.
    let quota_run_id = create_run(&host.runtime, workspace_id, "Quota run", base + 12_000)?;
    let quota_coord = add_coordinator(
        &host.runtime,
        workspace_id,
        quota_run_id,
        alpha_profiles[2],
        base + 12_050,
    )?;
    let quota_snap = wake_and_claim(
        &host.runtime,
        workspace_id,
        quota_run_id,
        quota_coord,
        base + 12_100,
    )?;
    host.runtime
        .fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
            workspace_id,
            dag_run_id: quota_run_id,
            member_id: quota_coord,
            expected_snapshot_id: quota_snap,
            disposition: DagRunTurnFailureDisposition::QuotaExceeded,
            consume_turn: false,
            observed_at_ms: base + 12_200,
        })??;

    // DAG Run 4 (ABORTED) & DAG Run 5 (SETTLED) -> COMPLETED / NONE.
    let aborted_run_id = create_run(&host.runtime, workspace_id, "Aborted run", base + 14_000)?;
    host.runtime
        .abort_dag_run(workspace_id, aborted_run_id, base + 14_500)??;

    let settled_run_id = create_run(&host.runtime, workspace_id, "Settled run", base + 15_000)?;
    host.runtime
        .record_dag_run_convergence_candidate(&RecordDagRunConvergenceCommand {
            workspace_id,
            dag_run_id: settled_run_id,
            converged_commit_oid: DagRunCommitOid::new("b".repeat(40))?,
            converged_tree_blake3: [0x44; 32],
            converged_diff_digest: [0x55; 32],
            recorded_at_ms: base + 15_200,
        })??;
    host.pg_schema.exec_sql(&format!(
        "UPDATE ops_dag_runs SET state='SETTLED', settlement_request_id={req}, updated_at_ms={ts_ms} WHERE dag_run_id={run};",
        req = pg_bytea(Uuid::now_v7()),
        ts_ms = base + 15_500,
        run = pg_bytea(settled_run_id),
    ))?;

    // Discussions in the same workspace: one NEEDS_OWNER (pending_extension), one COMPLETED.
    let pending_ext = json!({
        "epochNumber": 1,
        "suggestedExtraRounds": 2,
        "reason": "Need extra round",
        "triggerKind": "max_rounds",
        "requestedAtMs": base + 20_000
    })
    .to_string();
    seed_discussion_row(
        &host,
        &DiscussionRowSeed {
            workspace_id: ws_uuid,
            session_id: "disc-needs-owner",
            title: "Architecture trade-offs",
            status: "partial",
            pending_extension_json: Some(&pending_ext),
            started_at_ms: base + 18_000,
            updated_at_ms: base + 19_000,
        },
    )?;
    seed_discussion_row(
        &host,
        &DiscussionRowSeed {
            workspace_id: ws_uuid,
            session_id: "disc-completed",
            title: "Completed ADR review",
            status: "completed",
            pending_extension_json: None,
            started_at_ms: base + 16_000,
            updated_at_ms: base + 30_000,
        },
    )?;

    // Two hundred newer terminal sessions must not bury the pending extension.
    host.pg_schema.exec_sql(
        "INSERT INTO discussion_sessions (
             session_id, request_id, title, goal, preset_id, harness_version, status,
             workspace_id, models_json, attached_skills_json, skill_instructions_json,
             enable_web_search, round_counter, max_rounds, steps_json,
             stopped_by_user, favorite, revision, started_at_ms, created_at_ms, updated_at_ms
         )
         SELECT 'history-' || n, gen_random_uuid()::text, title, goal, preset_id, harness_version, status,
                workspace_id, models_json, attached_skills_json, skill_instructions_json,
                enable_web_search, round_counter, max_rounds, steps_json,
                stopped_by_user, favorite, revision, started_at_ms, created_at_ms, updated_at_ms - n
           FROM discussion_sessions CROSS JOIN generate_series(1, 200) n
          WHERE session_id = 'disc-completed'",
    )?;

    // Fetch B7 before posting a newer event on active_run_id.
    let (status, before) = send_json_request(
        host.address,
        "GET",
        &b7_path(&ws_uuid.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {before}");
    assert_section5_invariants(&before)?;
    assert_eq!(before["organizationId"], json!(org_id.into_uuid()));
    assert_eq!(before["organizationName"], json!("Board Org"));

    let find = |body: &Value, item_id: &str| -> TestResult<Value> {
        body["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .find(|item| item["itemId"] == json!(item_id))
            .cloned()
            .ok_or_else(|| format!("missing {item_id} in {body}").into())
    };

    // 1. CANDIDATE_READY DAG run
    let cand = find(&before, &format!("dag-run:{candidate_run_id}"))?;
    assert_eq!(cand["kind"], json!("DAG_RUN"));
    assert_eq!(cand["bucket"], json!("READY_FOR_REVIEW"));
    assert_eq!(cand["waitReason"], json!("OWNER_SETTLEMENT"));
    assert_eq!(cand["waitingOwnerSinceMs"], json!(candidate_updated));
    assert_eq!(cand["artifactHint"], json!("deadbeef"));
    assert_eq!(cand["teamId"], json!(alpha_team_id));
    assert_eq!(cand["teamName"], json!("Alpha"));
    assert_eq!(cand["organizationId"], json!(org_id.into_uuid()));

    // 2. ACTIVE working DAG run
    let working_before = find(&before, &format!("dag-run:{active_run_id}"))?;
    assert_eq!(working_before["bucket"], json!("IN_PROGRESS"));
    assert_eq!(working_before["waitReason"], json!("NONE"));
    let old_last_activity = working_before["lastActivityAtMs"]
        .as_i64()
        .ok_or("old lastActivityAtMs")?;

    // 3. SUSPENDED_QUOTA DAG run
    let quota = find(&before, &format!("dag-run:{quota_run_id}"))?;
    assert_eq!(quota["bucket"], json!("BLOCKED"));
    assert_eq!(quota["waitReason"], json!("PROVIDER_RATE_LIMIT"));

    // 4. SETTLED & ABORTED DAG runs
    assert_eq!(
        find(&before, &format!("dag-run:{settled_run_id}"))?["bucket"],
        json!("COMPLETED")
    );
    assert_eq!(
        find(&before, &format!("dag-run:{aborted_run_id}"))?["bucket"],
        json!("COMPLETED")
    );

    // 5. Missions: OPEN started (+ T1/T2 in upcoming) & HOLD (-> BLOCKED)
    let started_m = find(&before, &format!("mission:{started_mission_id}"))?;
    assert_eq!(started_m["kind"], json!("MISSION"));
    assert_eq!(started_m["bucket"], json!("IN_PROGRESS"));
    assert_eq!(started_m["waitReason"], json!("NONE"));
    assert_eq!(started_m["nextDeadlineAtMs"], json!(t1_future));
    assert_eq!(started_m["drillDown"]["target"], json!("MISSION"));
    assert_eq!(
        started_m["drillDown"]["missionId"],
        json!(started_mission_id)
    );

    let hold_m = find(&before, &format!("mission:{hold_mission_id}"))?;
    assert_eq!(hold_m["bucket"], json!("BLOCKED"));
    assert_eq!(hold_m["stateLabel"], json!("HOLD"));

    // 6. Governance Owner Decision -> NEEDS_OWNER / OWNER_DECISION / DECISION_INBOX
    let dec = find(
        &before,
        &format!("owner-decision:{}", owner_decision.decision_id),
    )?;
    assert_eq!(dec["kind"], json!("GOVERNANCE_DECISION"));
    assert_eq!(dec["bucket"], json!("NEEDS_OWNER"));
    assert_eq!(dec["waitReason"], json!("OWNER_DECISION"));
    assert_eq!(
        dec["waitingOwnerSinceMs"],
        json!(owner_decision.opened_at_ms)
    );
    assert_eq!(dec["drillDown"]["target"], json!("DECISION_INBOX"));
    assert_eq!(
        dec["drillDown"]["decisionId"],
        json!(owner_decision.decision_id)
    );

    // 7. Governance Procedure (OPEN recall motion) -> IN_PROGRESS / AGENT_RESPONSE
    let proc_item = find(&before, &format!("team-motion:{recall_motion_id}"))?;
    assert_eq!(proc_item["kind"], json!("GOVERNANCE_PROCEDURE"));
    assert_eq!(proc_item["bucket"], json!("IN_PROGRESS"));
    assert_eq!(proc_item["waitReason"], json!("AGENT_RESPONSE"));
    assert!(proc_item["waitingOwnerSinceMs"].is_null());
    assert!(proc_item["nextDeadlineAtMs"].is_i64());

    // 8. Discussions: all open work and only the most recent 15 completed sessions.
    let discussions = before["items"]
        .as_array()
        .ok_or("items")?
        .iter()
        .filter(|item| item["kind"] == "DISCUSSION")
        .count();
    assert_eq!(discussions, 16);
    let disc_owner = find(&before, "discussion:disc-needs-owner")?;
    assert_eq!(disc_owner["kind"], json!("DISCUSSION"));
    assert_eq!(disc_owner["bucket"], json!("NEEDS_OWNER"));
    assert_eq!(disc_owner["waitReason"], json!("OWNER_DECISION"));
    assert_eq!(disc_owner["waitingOwnerSinceMs"], json!(base + 20_000));
    assert_eq!(
        find(&before, "discussion:disc-completed")?["bucket"],
        json!("COMPLETED")
    );

    // Upcoming must include T1, T2, and recall opinions deadline!
    let upcoming_kinds: BTreeSet<&str> = before["upcoming"]
        .as_array()
        .ok_or("upcoming")?
        .iter()
        .filter_map(|e| e["kind"].as_str())
        .collect();
    assert!(upcoming_kinds.contains("MISSION_SUBMISSION_CUTOFF"));
    assert!(upcoming_kinds.contains("MISSION_CHECKPOINT"));
    assert!(upcoming_kinds.contains("GOVERNANCE_OPINIONS_DEADLINE"));

    // Prove posting an ops_dag_run_events message advances lastActivityAtMs beyond ops_dag_runs.updated_at_ms!
    let event_ts = old_last_activity + 90_000;
    host.runtime.post_dag_run_event(&PostDagRunEventCommand {
        event_id: Uuid::now_v7(),
        workspace_id,
        dag_run_id: active_run_id,
        author: DagRunEventAuthor::System,
        body: "Progress checkpoint posted to event log".to_owned(),
        created_at_ms: event_ts,
    })??;
    let run_snapshot = host
        .runtime
        .get_dag_run(workspace_id, active_run_id)??
        .ok_or("active run")?;
    assert!(
        event_ts > run_snapshot.updated_at_ms(),
        "event timestamp must exceed ops_dag_runs.updated_at_ms"
    );

    let (status, after) = send_json_request(
        host.address,
        "GET",
        &b7_path(&ws_uuid.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {after}");
    assert_section5_invariants(&after)?;
    let working_after = find(&after, &format!("dag-run:{active_run_id}"))?;
    assert_eq!(working_after["lastActivityAtMs"], json!(event_ts));

    host.shutdown().await
}

async fn assert_only_workspace_dag_run_visible(
    host: &TestHost,
    workspace_id: Uuid,
    expected_run_id: Uuid,
) -> TestResult {
    let (status, body) = send_json_request(
        host.address,
        "GET",
        &b7_path(&workspace_id.to_string()),
        &host.bearer,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {body}");
    assert_section5_invariants(&body)?;
    assert!(body["organizationId"].is_null());
    assert!(body["organizationName"].is_null());
    let items = body["items"].as_array().ok_or("items")?;
    assert_eq!(items.len(), 1, "org items must be excluded: {body}");
    assert_eq!(
        items[0]["itemId"],
        json!(format!("dag-run:{expected_run_id}"))
    );
    assert_eq!(items[0]["kind"], json!("DAG_RUN"));
    Ok(())
}

#[tokio::test]
async fn b7_excludes_archived_and_unlinked_org_keeps_workspace_dag_runs() -> TestResult {
    let host =
        TestHost::start_with_runner("b7-archived-unlinked", NOOP_CLI_PY, None, false).await?;
    let base = now_ms()? - 4 * HOUR_MS;

    // Workspace A: linked Organization with a historical CLOSED mission, then ARCHIVED, plus a workspace DAG run.
    let archived_ws_uuid = register_test_workspace_scope(&host.runtime)?;
    let archived_ws = WorkspaceId::from_uuid(archived_ws_uuid);
    let org_a = OrganizationId::from_uuid(Uuid::now_v7())?;
    let orch_a = new_profile(&host.runtime, "arch-orch")?;
    let created_a = host
        .runtime
        .create_organization(&CreateOrganizationCommand {
            request_id: Uuid::now_v7(),
            organization_id: org_a,
            workspace_id: archived_ws,
            display_name: "Archived Org".to_owned(),
            purpose: "Will be archived".to_owned(),
            orchestrator_profile_id: orch_a,
            observed_at: ts(base)?,
        })??;
    let team_a_profiles = [
        new_profile(&host.runtime, "arch-m0")?,
        new_profile(&host.runtime, "arch-m1")?,
    ];
    let (team_a_id, team_a_parts, _) =
        create_team(&host.runtime, org_a, "Delta", &team_a_profiles, base)?;
    let _closed_mission = seat_leader_via_merit(
        &host.runtime,
        org_a,
        team_a_id,
        created_a.organization.orchestrator_participation_id(),
        team_a_parts[0],
        base + HOUR_MS,
    )?;
    let archive_path = format!("/internal/v1/organizations/{}/archive", org_a.into_uuid());
    let (status, archived_body) = send_json_request(
        host.address,
        "POST",
        &archive_path,
        &host.bearer,
        Some(&json!({ "requestId": Uuid::now_v7() })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "unexpected body: {archived_body}");
    let archived_ws_run = create_run(
        &host.runtime,
        archived_ws,
        "Standalone run in A",
        base + 2 * HOUR_MS,
    )?;
    assert_only_workspace_dag_run_visible(&host, archived_ws_uuid, archived_ws_run).await?;

    // Workspace B: unlinked ACTIVE org exists in DB + workspace B has a DAG run.
    let unlinked_ws_uuid = register_test_workspace_scope(&host.runtime)?;
    let unlinked_ws = WorkspaceId::from_uuid(unlinked_ws_uuid);
    let unlinked_org = Uuid::now_v7();
    let unlinked_orch_prof = new_profile(&host.runtime, "unlinked-orch")?;
    let unlinked_orch_part = Uuid::now_v7();
    let unlinked_team = Uuid::now_v7();
    host.pg_schema.exec_sql(&format!(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES({org},{prof},{part},1000,1);
         INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES({org},'Unlinked Org','Pre-P1','ACTIVE',{part},1,{req1},1000,1000);
         INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_at_ms,updated_at_ms,formed_at_ms) VALUES({team},{org},'Legacy Team','Legacy','ACTIVE',1,'operator','Local operator',1000,1000,1000);
         INSERT INTO ops_org_team_settings(organization_id,team_id,max_members,revision) VALUES({org},{team},4,1);
         INSERT INTO ops_org_team_leadership(organization_id,team_id,state,leader_participation_id,revision,basis,basis_ref,updated_at_ms) VALUES({org},{team},'LEADERLESS',NULL,1,'CREATED',NULL,1000);
         INSERT INTO ops_org_owner_decisions(decision_id,organization_id,team_id,kind,sequence,state,leadership_revision_at_open,opening_selection_id,opened_at_ms) VALUES({td},{org},{team},'VERIFIER_UNAVAILABLE',1,'OPEN',1,NULL,1500);",
        org = pg_bytea(unlinked_org),
        prof = pg_bytea(unlinked_orch_prof.into_uuid()),
        part = pg_bytea(unlinked_orch_part),
        req1 = pg_bytea(Uuid::now_v7()),
        team = pg_bytea(unlinked_team),
        td = pg_bytea(Uuid::now_v7()),
    ))?;
    let unlinked_ws_run = create_run(
        &host.runtime,
        unlinked_ws,
        "Standalone run in B",
        base + 2 * HOUR_MS,
    )?;
    assert_only_workspace_dag_run_visible(&host, unlinked_ws_uuid, unlinked_ws_run).await?;

    host.shutdown().await
}
