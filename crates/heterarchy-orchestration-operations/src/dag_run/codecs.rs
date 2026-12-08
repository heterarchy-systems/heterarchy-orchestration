//! Database row readers, decoders, and lookup helpers for DAG runs, members,
//! and structured `(dag_run_id, seq)` event records.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use heterarchy_contracts::{ExecutionPlanKind, StaffingPolicyKind};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::sql::{
    SELECT_DAG_RUN_BY_ID_SQL, SELECT_DAG_RUN_BY_REQUEST_ID_SQL, SELECT_DAG_RUN_EVENT_BY_ID_SQL,
    SELECT_DAG_RUN_EVENTS_RECENT_SQL, SELECT_DAG_RUN_EVENTS_SINCE_SQL,
    SELECT_DAG_RUN_MEMBER_BY_ID_SQL, SELECT_DAG_RUN_MEMBER_BY_ROSTER_SQL,
    SELECT_DAG_RUN_MEMBERS_BY_RUN_SQL,
};
use super::types::{
    DagRunEventAuthorKind, DagRunEventRecord, DagRunMemberRecord, DagRunMemberState, DagRunRecord,
    DagRunRoleKind, DagRunState, DagRunWorkspaceMode,
};
use super::{
    DagRunCommitOid, DagRunError, DagRunMemberIdentity, MAX_DAG_RUN_MEMBERS_PER_RUN,
    MAX_DAG_RUN_SPAWN_DEPTH, validate_roster_name, validate_title,
};
use crate::pg_db::{Connection, OptionalExtension, Row, params};
use crate::sqlite_codecs::{
    decode_non_negative_u64, decode_non_nil_uuid, decode_non_zero_digest,
    decode_optional_non_nil_uuid, decode_positive_u32, decode_positive_u64, decode_principal,
    decode_utf8,
};
use crate::{ForgeWorktreeRef, MAX_MESSAGE_BODY_BYTES, OperationsError};

pub(super) struct RawRunRow {
    dag_run_id: Vec<u8>,
    workspace_id: Vec<u8>,
    _request_id: Vec<u8>,
    payload_digest: Vec<u8>,
    title_bytes: Vec<u8>,
    state: String,
    max_members: i64,
    max_spawn_depth: i64,
    max_total_turns: i64,
    total_turns_used: i64,
    required_verifier_quorum: i64,
    baseline_commit_oid_bytes: Vec<u8>,
    baseline_tree_blake3: Vec<u8>,
    converged_commit_oid_bytes: Option<Vec<u8>>,
    converged_tree_blake3: Option<Vec<u8>>,
    converged_diff_digest: Option<Vec<u8>>,
    settlement_request_id: Option<Vec<u8>>,
    revision: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    execution_plan: Option<String>,
    staffing_policy: Option<String>,
}

pub(super) fn read_raw_run_row(row: &Row<'_>) -> crate::pg_db::Result<RawRunRow> {
    Ok(RawRunRow {
        dag_run_id: row.get(0)?,
        workspace_id: row.get(1)?,
        _request_id: row.get(2)?,
        payload_digest: row.get(3)?,
        title_bytes: row.get(4)?,
        state: row.get(5)?,
        max_members: row.get(6)?,
        max_spawn_depth: row.get(7)?,
        max_total_turns: row.get(8)?,
        total_turns_used: row.get(9)?,
        required_verifier_quorum: row.get(10)?,
        baseline_commit_oid_bytes: row.get(11)?,
        baseline_tree_blake3: row.get(12)?,
        converged_commit_oid_bytes: row.get(13)?,
        converged_tree_blake3: row.get(14)?,
        converged_diff_digest: row.get(15)?,
        settlement_request_id: row.get(16)?,
        revision: row.get(17)?,
        created_at_ms: row.get(18)?,
        updated_at_ms: row.get(19)?,
        execution_plan: row.get(20)?,
        staffing_policy: row.get(21)?,
    })
}

pub(super) fn decode_run_row_with_digest(
    raw: RawRunRow,
) -> Result<(DagRunRecord, [u8; 32]), OperationsError> {
    let dag_run_id = decode_non_nil_uuid(&raw.dag_run_id, "dag_run_id")?;
    let workspace_id = WorkspaceId::from_uuid(decode_non_nil_uuid(
        &raw.workspace_id,
        "dag_run workspace_id",
    )?);
    let payload_digest = decode_non_zero_digest(&raw.payload_digest, "dag_run payload_digest")?;
    let title = decode_utf8(raw.title_bytes, "dag_run title")?;
    validate_title(&title).map_err(|_| OperationsError::Corrupt("dag_run title"))?;
    let state = DagRunState::parse(&raw.state)?;
    let max_members = decode_positive_u32(raw.max_members, "dag_run max_members")?;
    let max_spawn_depth = u8::try_from(raw.max_spawn_depth)
        .ok()
        .filter(|d| *d <= MAX_DAG_RUN_SPAWN_DEPTH)
        .ok_or(OperationsError::Corrupt("dag_run max_spawn_depth"))?;
    let max_total_turns = decode_positive_u64(raw.max_total_turns, "dag_run max_total_turns")?;
    let total_turns_used =
        decode_non_negative_u64(raw.total_turns_used, "dag_run total_turns_used")?;
    let required_verifier_quorum = decode_positive_u32(
        raw.required_verifier_quorum,
        "dag_run required_verifier_quorum",
    )?;
    let baseline_commit_oid = DagRunCommitOid::new(decode_utf8(
        raw.baseline_commit_oid_bytes,
        "dag_run baseline_commit_oid",
    )?)
    .map_err(|_| OperationsError::Corrupt("dag_run baseline_commit_oid"))?;
    let baseline_tree_blake3 =
        decode_non_zero_digest(&raw.baseline_tree_blake3, "dag_run baseline_tree_blake3")?;
    let converged = decode_converged_fields(
        raw.converged_commit_oid_bytes,
        raw.converged_tree_blake3.as_deref(),
        raw.converged_diff_digest.as_deref(),
    )?;
    let settlement_request_id = decode_optional_non_nil_uuid(
        raw.settlement_request_id.as_deref(),
        "dag_run settlement_request_id",
    )?;
    let revision = decode_positive_u64(raw.revision, "dag_run revision")?;
    if raw.created_at_ms < 0 || raw.updated_at_ms < raw.created_at_ms {
        return Err(OperationsError::Corrupt("dag_run timestamps"));
    }
    let execution_plan = raw
        .execution_plan
        .as_deref()
        .ok_or(OperationsError::Corrupt("dag_run execution_plan"))?
        .parse::<ExecutionPlanKind>()
        .map_err(|_| OperationsError::Corrupt("dag_run execution_plan"))?;
    let staffing_policy = raw
        .staffing_policy
        .as_deref()
        .ok_or(OperationsError::Corrupt("dag_run staffing_policy"))?
        .parse::<StaffingPolicyKind>()
        .map_err(|_| OperationsError::Corrupt("dag_run staffing_policy"))?;
    Ok((
        DagRunRecord {
            dag_run_id,
            workspace_id,
            title,
            execution_plan,
            staffing_policy,
            state,
            max_members,
            max_spawn_depth,
            max_total_turns,
            total_turns_used,
            required_verifier_quorum,
            baseline_commit_oid,
            baseline_tree_blake3,
            converged_commit_oid: converged.commit_oid,
            converged_tree_blake3: converged.tree_blake3,
            converged_diff_digest: converged.diff_digest,
            settlement_request_id,
            revision,
            created_at_ms: raw.created_at_ms,
            updated_at_ms: raw.updated_at_ms,
            replayed: false,
            excluded_models: BTreeSet::new(),
        },
        payload_digest,
    ))
}

struct ConvergedFields {
    commit_oid: Option<DagRunCommitOid>,
    tree_blake3: Option<[u8; 32]>,
    diff_digest: Option<[u8; 32]>,
}

fn decode_converged_fields(
    commit_bytes: Option<Vec<u8>>,
    tree_bytes: Option<&[u8]>,
    digest_bytes: Option<&[u8]>,
) -> Result<ConvergedFields, OperationsError> {
    let commit_oid = commit_bytes
        .map(|bytes| {
            DagRunCommitOid::new(decode_utf8(bytes, "dag_run converged_commit_oid")?)
                .map_err(|_| OperationsError::Corrupt("dag_run converged_commit_oid"))
        })
        .transpose()?;
    let tree_blake3 = tree_bytes
        .map(|bytes| decode_non_zero_digest(bytes, "dag_run converged_tree_blake3"))
        .transpose()?;
    let diff_digest = digest_bytes
        .map(|bytes| decode_non_zero_digest(bytes, "dag_run converged_diff_digest"))
        .transpose()?;
    Ok(ConvergedFields {
        commit_oid,
        tree_blake3,
        diff_digest,
    })
}

pub(super) fn decode_run_row(raw: RawRunRow) -> Result<DagRunRecord, OperationsError> {
    decode_run_row_with_digest(raw).map(|(record, _)| record)
}

pub(super) fn load_run_replay(
    conn: &Connection,
    request_id: Uuid,
    expected_digest: [u8; 32],
) -> Result<Option<DagRunRecord>, DagRunError> {
    let Some((mut record, stored_digest)) = load_run_request_with_digest(conn, request_id)? else {
        return Ok(None);
    };
    if stored_digest != expected_digest {
        return Err(OperationsError::Conflict(
            "dag_run request_id reused with different payload",
        )
        .into());
    }
    record.replayed = true;
    Ok(Some(record))
}

pub(super) fn load_run_request_with_digest(
    conn: &Connection,
    request_id: Uuid,
) -> Result<Option<(DagRunRecord, [u8; 32])>, DagRunError> {
    let raw = conn
        .query_row(
            SELECT_DAG_RUN_BY_REQUEST_ID_SQL,
            params![request_id.as_bytes()],
            read_raw_run_row,
        )
        .optional()
        .map_err(OperationsError::from)?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    Ok(Some(decode_run_row_with_digest(raw)?))
}

pub(in crate::dag_run) fn load_run_by_id(
    conn: &Connection,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Option<DagRunRecord>, OperationsError> {
    let raw = conn
        .query_row(
            SELECT_DAG_RUN_BY_ID_SQL,
            params![workspace_id.into_uuid().as_bytes(), dag_run_id.as_bytes()],
            read_raw_run_row,
        )
        .optional()?;
    raw.map(decode_run_row).transpose()
}

pub(in crate::dag_run) fn require_run_by_id(
    conn: &Connection,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<DagRunRecord, DagRunError> {
    load_run_by_id(conn, workspace_id, dag_run_id)?.ok_or(DagRunError::NotFound("dag_run"))
}

pub(super) struct RawMemberRow {
    member_id: Vec<u8>,
    dag_run_id: Vec<u8>,
    workspace_id: Vec<u8>,
    roster_name_bytes: Vec<u8>,
    role_kind: String,
    parent_member_id: Option<Vec<u8>>,
    spawn_depth: i64,
    workspace_mode: String,
    worktree_path_bytes: Option<Vec<u8>>,
    member_state: String,
    profile_id: Vec<u8>,
    participant_id: Vec<u8>,
    principal_kind: i64,
    principal_id: Option<Vec<u8>>,
    committed_seen_seq: i64,
    inflight_target_seq: i64,
    queued_wake_seq: i64,
    active_snapshot_id: Option<Vec<u8>>,
    attempt_epoch: i64,
    turns_used: i64,
    last_output_commit_oid_bytes: Option<Vec<u8>>,
    last_output_tree_blake3: Option<Vec<u8>>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

pub(super) fn read_raw_member_row(row: &Row<'_>) -> crate::pg_db::Result<RawMemberRow> {
    Ok(RawMemberRow {
        member_id: row.get(0)?,
        dag_run_id: row.get(1)?,
        workspace_id: row.get(2)?,
        roster_name_bytes: row.get(3)?,
        role_kind: row.get(4)?,
        parent_member_id: row.get(5)?,
        spawn_depth: row.get(6)?,
        workspace_mode: row.get(7)?,
        worktree_path_bytes: row.get(8)?,
        member_state: row.get(9)?,
        profile_id: row.get(10)?,
        participant_id: row.get(11)?,
        principal_kind: row.get(12)?,
        principal_id: row.get(13)?,
        committed_seen_seq: row.get(14)?,
        inflight_target_seq: row.get(15)?,
        queued_wake_seq: row.get(16)?,
        active_snapshot_id: row.get(17)?,
        attempt_epoch: row.get(18)?,
        turns_used: row.get(19)?,
        last_output_commit_oid_bytes: row.get(20)?,
        last_output_tree_blake3: row.get(21)?,
        created_at_ms: row.get(22)?,
        updated_at_ms: row.get(23)?,
    })
}

pub(super) fn decode_member_row(raw: RawMemberRow) -> Result<DagRunMemberRecord, OperationsError> {
    let member_id = decode_non_nil_uuid(&raw.member_id, "dag_run member_id")?;
    let dag_run_id = decode_non_nil_uuid(&raw.dag_run_id, "dag_run_id")?;
    let workspace_id = WorkspaceId::from_uuid(decode_non_nil_uuid(
        &raw.workspace_id,
        "dag_run workspace_id",
    )?);
    let roster_name = decode_utf8(raw.roster_name_bytes, "dag_run roster_name")?;
    validate_roster_name(&roster_name)
        .map_err(|_| OperationsError::Corrupt("dag_run roster_name"))?;
    let role_kind = DagRunRoleKind::parse(&raw.role_kind)?;
    let parent_member_id =
        decode_optional_non_nil_uuid(raw.parent_member_id.as_deref(), "dag_run parent_member_id")?;
    let spawn_depth = u8::try_from(raw.spawn_depth)
        .ok()
        .filter(|d| *d <= MAX_DAG_RUN_SPAWN_DEPTH)
        .ok_or(OperationsError::Corrupt("dag_run spawn_depth"))?;
    let workspace_mode = DagRunWorkspaceMode::parse(&raw.workspace_mode)?;
    let worktree_path = raw
        .worktree_path_bytes
        .map(|bytes| {
            let text = decode_utf8(bytes, "dag_run worktree_path")?;
            ForgeWorktreeRef::new(text.into())
                .map_err(|_| OperationsError::Corrupt("dag_run worktree_path"))
        })
        .transpose()?;
    let member_state = DagRunMemberState::parse(&raw.member_state)?;
    let profile_uuid = decode_non_nil_uuid(&raw.profile_id, "dag_run member profile_id")?;
    let profile_id = AgentProfileId::from_uuid(profile_uuid)
        .map_err(|_| OperationsError::Corrupt("dag_run member profile_id"))?;
    let participant_id =
        decode_non_nil_uuid(&raw.participant_id, "dag_run member participant_id")?;
    let principal = decode_principal(
        raw.principal_kind,
        raw.principal_id.as_deref(),
        "dag_run member principal",
    )?;
    let identity = DagRunMemberIdentity::new(profile_id, participant_id, principal)
        .map_err(|_| OperationsError::Corrupt("dag_run member identity"))?;
    let committed_seen_seq =
        decode_non_negative_u64(raw.committed_seen_seq, "dag_run committed_seen_seq")?;
    let inflight_target_seq =
        decode_non_negative_u64(raw.inflight_target_seq, "dag_run inflight_target_seq")?;
    let queued_wake_seq =
        decode_non_negative_u64(raw.queued_wake_seq, "dag_run queued_wake_seq")?;
    let active_snapshot_id = decode_optional_non_nil_uuid(
        raw.active_snapshot_id.as_deref(),
        "dag_run active_snapshot_id",
    )?;
    let attempt_epoch = decode_non_negative_u64(raw.attempt_epoch, "dag_run attempt_epoch")?;
    let turns_used = decode_non_negative_u64(raw.turns_used, "dag_run turns_used")?;
    let last_output_commit_oid = raw
        .last_output_commit_oid_bytes
        .map(|bytes| {
            DagRunCommitOid::new(decode_utf8(bytes, "dag_run last_output_commit_oid")?)
                .map_err(|_| OperationsError::Corrupt("dag_run last_output_commit_oid"))
        })
        .transpose()?;
    let last_output_tree_blake3 = raw
        .last_output_tree_blake3
        .as_deref()
        .map(|bytes| decode_non_zero_digest(bytes, "dag_run last_output_tree_blake3"))
        .transpose()?;
    if raw.created_at_ms < 0 || raw.updated_at_ms < raw.created_at_ms {
        return Err(OperationsError::Corrupt("dag_run member timestamps"));
    }
    Ok(DagRunMemberRecord {
        member_id,
        dag_run_id,
        workspace_id,
        roster_name,
        role_kind,
        parent_member_id,
        spawn_depth,
        workspace_mode,
        worktree_path,
        member_state,
        identity,
        committed_seen_seq,
        inflight_target_seq,
        queued_wake_seq,
        active_snapshot_id,
        attempt_epoch,
        turns_used,
        last_output_commit_oid,
        last_output_tree_blake3,
        created_at_ms: raw.created_at_ms,
        updated_at_ms: raw.updated_at_ms,
    })
}

pub(super) fn load_member_by_id(
    conn: &Connection,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> Result<Option<DagRunMemberRecord>, OperationsError> {
    let raw = conn
        .query_row(
            SELECT_DAG_RUN_MEMBER_BY_ID_SQL,
            params![dag_run_id.as_bytes(), member_id.as_bytes()],
            read_raw_member_row,
        )
        .optional()?;
    raw.map(decode_member_row).transpose()
}

pub(in crate::dag_run) fn require_member_by_id(
    conn: &Connection,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> Result<DagRunMemberRecord, DagRunError> {
    load_member_by_id(conn, dag_run_id, member_id)?.ok_or(DagRunError::NotFound("dag_run member"))
}

pub(super) fn load_member_by_roster(
    conn: &Connection,
    dag_run_id: Uuid,
    roster_name: &str,
) -> Result<Option<DagRunMemberRecord>, OperationsError> {
    let raw = conn
        .query_row(
            SELECT_DAG_RUN_MEMBER_BY_ROSTER_SQL,
            params![dag_run_id.as_bytes(), roster_name],
            read_raw_member_row,
        )
        .optional()?;
    raw.map(decode_member_row).transpose()
}

pub(in crate::dag_run) fn load_members_by_run(
    conn: &Connection,
    dag_run_id: Uuid,
) -> Result<Vec<DagRunMemberRecord>, OperationsError> {
    let limit = i64::try_from(MAX_DAG_RUN_MEMBERS_PER_RUN * 2)
        .map_err(|_| OperationsError::Bounds("dag_run members query limit"))?;
    let mut stmt = conn.prepare(SELECT_DAG_RUN_MEMBERS_BY_RUN_SQL)?;
    let raw_rows = stmt
        .query_map(params![dag_run_id.as_bytes(), limit], read_raw_member_row)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw_rows.into_iter().map(decode_member_row).collect()
}

pub(super) struct RawEventRow {
    event_id: Vec<u8>,
    workspace_id: Vec<u8>,
    dag_run_id: Vec<u8>,
    seq: i64,
    author_kind: String,
    author_member_id: Option<Vec<u8>>,
    author_name_bytes: Vec<u8>,
    author_epoch: Option<i64>,
    body_bytes: Vec<u8>,
    created_at_ms: i64,
}

pub(super) fn read_raw_event_row(row: &Row<'_>) -> crate::pg_db::Result<RawEventRow> {
    Ok(RawEventRow {
        event_id: row.get(0)?,
        workspace_id: row.get(1)?,
        dag_run_id: row.get(2)?,
        seq: row.get(3)?,
        author_kind: row.get(4)?,
        author_member_id: row.get(5)?,
        author_name_bytes: row.get(6)?,
        author_epoch: row.get(7)?,
        body_bytes: row.get(8)?,
        created_at_ms: row.get(9)?,
    })
}

pub(super) fn decode_event_row(raw: RawEventRow) -> Result<DagRunEventRecord, OperationsError> {
    let event_id = decode_non_nil_uuid(&raw.event_id, "dag_run event_id")?;
    let workspace_id = WorkspaceId::from_uuid(decode_non_nil_uuid(
        &raw.workspace_id,
        "dag_run workspace_id",
    )?);
    let dag_run_id = decode_non_nil_uuid(&raw.dag_run_id, "dag_run_id")?;
    let seq = decode_positive_u64(raw.seq, "dag_run event seq")?;
    let author_kind = DagRunEventAuthorKind::parse(&raw.author_kind)?;
    let author_member_id = decode_optional_non_nil_uuid(
        raw.author_member_id.as_deref(),
        "dag_run author_member_id",
    )?;
    let author_name = decode_utf8(raw.author_name_bytes, "dag_run author_name")?;
    let author_epoch = raw
        .author_epoch
        .map(|value| decode_non_negative_u64(value, "dag_run author_epoch"))
        .transpose()?;
    let body = decode_utf8(raw.body_bytes, "dag_run event body")?;
    if body.is_empty() || body.len() > MAX_MESSAGE_BODY_BYTES {
        return Err(OperationsError::Corrupt("dag_run event body bounds"));
    }
    if raw.created_at_ms < 0 {
        return Err(OperationsError::Corrupt("dag_run event created_at_ms"));
    }
    Ok(DagRunEventRecord {
        event_id,
        workspace_id,
        dag_run_id,
        seq,
        author_kind,
        author_member_id,
        author_name,
        author_epoch,
        body,
        created_at_ms: raw.created_at_ms,
    })
}

pub(super) fn load_dag_run_event_by_id(
    conn: &Connection,
    event_id: Uuid,
) -> Result<Option<DagRunEventRecord>, OperationsError> {
    let raw = conn
        .query_row(
            SELECT_DAG_RUN_EVENT_BY_ID_SQL,
            params![event_id.as_bytes()],
            read_raw_event_row,
        )
        .optional()?;
    raw.map(decode_event_row).transpose()
}

pub(super) fn query_dag_run_events_since(
    conn: &Connection,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<DagRunEventRecord>, OperationsError> {
    let mut stmt = conn.prepare(SELECT_DAG_RUN_EVENTS_SINCE_SQL)?;
    let raw_rows = stmt
        .query_map(
            params![
                workspace_id.into_uuid().as_bytes(),
                dag_run_id.as_bytes(),
                after_seq,
                limit,
            ],
            read_raw_event_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw_rows.into_iter().map(decode_event_row).collect()
}

pub(super) fn query_recent_dag_run_events(
    conn: &Connection,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    limit: i64,
) -> Result<Vec<DagRunEventRecord>, OperationsError> {
    let mut stmt = conn.prepare(SELECT_DAG_RUN_EVENTS_RECENT_SQL)?;
    let raw_rows = stmt
        .query_map(
            params![
                workspace_id.into_uuid().as_bytes(),
                dag_run_id.as_bytes(),
                limit,
            ],
            read_raw_event_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw_rows.into_iter().map(decode_event_row).collect()
}
