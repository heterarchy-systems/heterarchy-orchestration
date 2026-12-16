//! Transactional persistence operations for 2-tier Organization collaborations.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use uuid::Uuid;

use crate::OperationsError;
use crate::dag_run::DagRunState;
use crate::organization::{OrganizationId, OrganizationState};
use crate::pg_db::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use crate::sqlite_codecs::{
    decode_bool_flag, decode_non_nil_uuid, decode_optional_non_nil_uuid, decode_positive_u32,
    decode_positive_u64,
};
use crate::static_sql::StaticSql;

use super::types::{
    AppendOrganizationCollabDelegationReceiptCommand, AppendOrganizationCollabPacketCommand,
    CreateOrganizationCollabSessionCommand, DelegatedDecisionTriggerReason,
    MAX_ORG_COLLAB_ACCEPTANCE_JSON_BYTES, MAX_ORG_COLLAB_BODY_BYTES,
    MAX_ORG_COLLAB_COMMIT_OID_BYTES, MAX_ORG_COLLAB_DISPLAY_NAME_BYTES, MAX_ORG_COLLAB_LIST_LIMIT,
    MAX_ORG_COLLAB_SELECTED_TEAMS, MAX_ORG_COLLAB_SUMMARY_BYTES, MAX_ORG_COLLAB_TITLE_BYTES,
    MAX_ORG_COLLAB_WORKTREE_REF_BYTES, MAX_PEER_REJECTION_ROUNDS, OrganizationCollabCreateReceipt,
    OrganizationCollabDelegationReceiptRecord, OrganizationCollabError,
    OrganizationCollabInspection, OrganizationCollabPacketKind, OrganizationCollabPacketRecord,
    OrganizationCollabSelectionMode, OrganizationCollabSessionRecord, OrganizationCollabState,
    OrganizationCollabTeamRunRecord, OrganizationCollabUnitKind,
    RecordOrganizationCollabTeamRunCommand, SettleOrganizationCollabTeamRunCommand,
    TransitionOrganizationCollabSessionCommand,
};

const LABEL: &str = "organization collaboration";

const SELECT_ORG_STATE_AND_WORKSPACE_SQL: &str = StaticSql::dml(
    "SELECT r.state,l.workspace_id \
     FROM ops_org_registry r \
     LEFT JOIN ops_org_workspace_links l ON l.organization_id=r.organization_id \
     WHERE r.organization_id=?1",
)
.as_str();

const SESSION_COLUMNS: &str = "collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms";

const SELECT_SESSION_BY_REQUEST_SQL: &str = StaticSql::dml(
    "SELECT collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms \
     FROM ops_org_collab_sessions \
     WHERE organization_id=?1 AND request_id=?2",
)
.as_str();

const SELECT_SESSION_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms \
     FROM ops_org_collab_sessions \
     WHERE organization_id=?1 AND collab_session_id=?2",
)
.as_str();

const SELECT_SESSION_BY_ID_ONLY_SQL: &str = StaticSql::dml(
    "SELECT collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms \
     FROM ops_org_collab_sessions \
     WHERE collab_session_id=?1",
)
.as_str();

const LIST_SESSIONS_BY_ORG_SQL: &str = StaticSql::dml(
    "SELECT collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms \
     FROM ops_org_collab_sessions \
     WHERE organization_id=?1 \
     ORDER BY created_at_ms DESC,collab_session_id DESC \
     LIMIT ?2",
)
.as_str();

const LIST_HUMAN_REVIEW_SESSIONS_BY_ORG_SQL: &str = StaticSql::dml(
    "SELECT collab_session_id,organization_id,workspace_id,request_id,title,prompt,selection_mode,selected_team_ids_json,ceo_full_delegation,max_peer_rejection_rounds,peer_rejection_count,state,human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms \
     FROM ops_org_collab_sessions \
     WHERE organization_id=?1 AND state='HUMAN_REVIEW' \
     ORDER BY updated_at_ms ASC,collab_session_id ASC \
     LIMIT ?2",
)
.as_str();

const INSERT_SESSION_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_org_collab_sessions(\
        collab_session_id,organization_id,workspace_id,request_id,title,prompt,\
        selection_mode,selected_team_ids_json,ceo_full_delegation,\
        max_peer_rejection_rounds,peer_rejection_count,state,\
        human_review_reason,owner_inbox_item_id,created_at_ms,updated_at_ms\
     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,0,'PLANNING',NULL,NULL,?11,?11)",
)
.as_str();

const UPDATE_SESSION_TRANSITION_SQL: &str = StaticSql::dml(
    "UPDATE ops_org_collab_sessions \
     SET state=?3,peer_rejection_count=?4,human_review_reason=?5,owner_inbox_item_id=?6,updated_at_ms=?7 \
     WHERE organization_id=?1 AND collab_session_id=?2",
)
.as_str();

const VERIFY_STAFFED_TEAM_DAG_RUN_SQL: &str = StaticSql::dml(
    "SELECT EXISTS(\
        SELECT 1 FROM ops_org_dag_run_staffing \
        WHERE dag_run_id=?1 AND organization_id=?2 AND team_id=?3\
     )",
)
.as_str();

const VERIFY_STAFFED_ORG_DAG_RUN_SQL: &str = StaticSql::dml(
    "SELECT EXISTS(\
        SELECT 1 FROM ops_org_dag_run_staffing \
        WHERE dag_run_id=?1 AND organization_id=?2\
     )",
)
.as_str();

const NEXT_TEAM_RUN_ORDINAL_SQL: &str = StaticSql::dml(
    "SELECT COALESCE(MAX(team_run_ordinal),0)+1 FROM ops_org_collab_team_runs WHERE collab_session_id=?1",
)
.as_str();

const INSERT_TEAM_RUN_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_org_collab_team_runs(\
        collab_session_id,team_run_ordinal,team_id,team_name,dag_run_id,\
        attempt_round,worktree_ref,promoted_commit_oid,started_at_ms,settled_at_ms\
     ) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,?8,NULL)",
)
.as_str();

const SETTLE_TEAM_RUN_SQL: &str = StaticSql::dml(
    "UPDATE ops_org_collab_team_runs \
     SET promoted_commit_oid=?3,settled_at_ms=?4 \
     WHERE collab_session_id=?1 AND team_run_ordinal=?2",
)
.as_str();

const SELECT_TEAM_RUNS_SQL: &str = StaticSql::dml(
    "SELECT tr.collab_session_id,tr.team_run_ordinal,tr.team_id,tr.team_name,tr.dag_run_id,\
            tr.attempt_round,dr.state,tr.worktree_ref,tr.promoted_commit_oid,\
            tr.started_at_ms,tr.settled_at_ms \
     FROM ops_org_collab_team_runs tr \
     JOIN ops_dag_runs dr ON dr.dag_run_id=tr.dag_run_id \
     WHERE tr.collab_session_id=?1 \
     ORDER BY tr.team_run_ordinal ASC",
)
.as_str();

const SELECT_SINGLE_TEAM_RUN_SQL: &str = StaticSql::dml(
    "SELECT tr.collab_session_id,tr.team_run_ordinal,tr.team_id,tr.team_name,tr.dag_run_id,\
            tr.attempt_round,dr.state,tr.worktree_ref,tr.promoted_commit_oid,\
            tr.started_at_ms,tr.settled_at_ms \
     FROM ops_org_collab_team_runs tr \
     JOIN ops_dag_runs dr ON dr.dag_run_id=tr.dag_run_id \
     WHERE tr.collab_session_id=?1 AND tr.team_run_ordinal=?2",
)
.as_str();

const NEXT_PACKET_SEQ_SQL: &str = StaticSql::dml(
    "SELECT COALESCE(MAX(seq),0)+1 FROM ops_org_collab_packets WHERE collab_session_id=?1",
)
.as_str();

const INSERT_PACKET_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_org_collab_packets(\
        collab_session_id,seq,packet_id,packet_kind,source_dag_run_id,\
        from_unit_kind,from_team_id,from_display_name,\
        to_unit_kind,to_team_id,to_display_name,\
        summary,body_markdown,decision_request,risk_and_status,\
        acceptance_criteria_json,worktree_snapshot_oid,created_at_ms\
     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
)
.as_str();

const SELECT_PACKETS_SQL: &str = StaticSql::dml(
    "SELECT packet_id,collab_session_id,seq,packet_kind,source_dag_run_id,\
            from_unit_kind,from_team_id,from_display_name,\
            to_unit_kind,to_team_id,to_display_name,\
            summary,body_markdown,decision_request,risk_and_status,\
            acceptance_criteria_json,worktree_snapshot_oid,created_at_ms \
     FROM ops_org_collab_packets \
     WHERE collab_session_id=?1 \
     ORDER BY seq ASC",
)
.as_str();

const NEXT_RECEIPT_SEQ_SQL: &str = StaticSql::dml(
    "SELECT COALESCE(MAX(seq),0)+1 FROM ops_org_collab_delegation_receipts WHERE collab_session_id=?1",
)
.as_str();

const INSERT_RECEIPT_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_org_collab_delegation_receipts(\
        collab_session_id,seq,receipt_id,trigger_reason,decision_summary,\
        rationale_markdown,within_workspace_sandbox,recorded_at_ms\
     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();

const SELECT_RECEIPTS_SQL: &str = StaticSql::dml(
    "SELECT receipt_id,collab_session_id,seq,trigger_reason,decision_summary,\
            rationale_markdown,within_workspace_sandbox,recorded_at_ms \
     FROM ops_org_collab_delegation_receipts \
     WHERE collab_session_id=?1 \
     ORDER BY seq ASC",
)
.as_str();

fn validate_non_empty_bounded<'a>(
    value: &'a str,
    max_bytes: usize,
    label: &'static str,
) -> Result<&'a str, OrganizationCollabError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || value.len() > max_bytes {
        return Err(OrganizationCollabError::InvalidInput(label));
    }
    Ok(trimmed)
}

fn validate_optional_non_empty_bounded(
    value: Option<&str>,
    max_bytes: usize,
    label: &'static str,
) -> Result<Option<String>, OrganizationCollabError> {
    match value {
        None => Ok(None),
        Some(raw) => Ok(Some(
            validate_non_empty_bounded(raw, max_bytes, label)?.to_owned(),
        )),
    }
}

fn encode_team_ids_json(team_ids: &[Uuid]) -> Result<String, OrganizationCollabError> {
    if team_ids.is_empty() || team_ids.len() > MAX_ORG_COLLAB_SELECTED_TEAMS {
        return Err(OrganizationCollabError::InvalidInput("selected_team_ids"));
    }
    let mut seen = BTreeSet::new();
    let mut strings = Vec::with_capacity(team_ids.len());
    for &team_id in team_ids {
        if team_id.is_nil() || !seen.insert(team_id) {
            return Err(OrganizationCollabError::InvalidInput("selected_team_ids"));
        }
        strings.push(team_id.to_string());
    }
    let json = serde_json::to_string(&strings)
        .map_err(|_| OrganizationCollabError::InvalidInput("selected_team_ids"))?;
    if json.len() > 4_096 {
        return Err(OrganizationCollabError::InvalidInput("selected_team_ids"));
    }
    Ok(json)
}

fn decode_team_ids_json(raw: &str) -> Result<Vec<Uuid>, OperationsError> {
    let parsed: Vec<String> = serde_json::from_str(raw)
        .map_err(|_| OperationsError::Corrupt("selected_team_ids_json"))?;
    let mut ids = Vec::with_capacity(parsed.len());
    for item in parsed {
        let id = Uuid::parse_str(&item)
            .map_err(|_| OperationsError::Corrupt("selected_team_ids_json"))?;
        if id.is_nil() {
            return Err(OperationsError::Corrupt("selected_team_ids_json"));
        }
        ids.push(id);
    }
    Ok(ids)
}

fn encode_acceptance_criteria_json(criteria: &[String]) -> Result<String, OrganizationCollabError> {
    let mut cleaned = Vec::with_capacity(criteria.len());
    for entry in criteria {
        let trimmed = entry.trim();
        if !trimmed.is_empty() {
            cleaned.push(trimmed.to_owned());
        }
    }
    let json = serde_json::to_string(&cleaned)
        .map_err(|_| OrganizationCollabError::InvalidInput("acceptance_criteria"))?;
    if json.len() > MAX_ORG_COLLAB_ACCEPTANCE_JSON_BYTES {
        return Err(OrganizationCollabError::InvalidInput("acceptance_criteria"));
    }
    Ok(json)
}

fn decode_acceptance_criteria_json(raw: &str) -> Result<Vec<String>, OperationsError> {
    serde_json::from_str(raw).map_err(|_| OperationsError::Corrupt("acceptance_criteria_json"))
}

fn decode_u8_count(value: i64, label: &'static str) -> Result<u8, OperationsError> {
    u8::try_from(value).map_err(|_| OperationsError::Corrupt(label))
}

fn decode_session_row(row: &Row<'_>) -> Result<OrganizationCollabSessionRecord, OperationsError> {
    let _ = SESSION_COLUMNS;
    let collab_session_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(0)?, LABEL)?;
    let org_uuid = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(1)?, LABEL)?;
    let organization_id =
        OrganizationId::from_uuid(org_uuid).map_err(|_| OperationsError::Corrupt(LABEL))?;
    let workspace_id =
        WorkspaceId::from_uuid(decode_non_nil_uuid(&row.get::<_, Vec<u8>>(2)?, LABEL)?);
    let request_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(3)?, LABEL)?;
    let title: String = row.get(4)?;
    let prompt: String = row.get(5)?;
    let selection_mode = OrganizationCollabSelectionMode::decode(&row.get::<_, String>(6)?)?;
    let selected_team_ids = decode_team_ids_json(&row.get::<_, String>(7)?)?;
    let ceo_full_delegation = decode_bool_flag(row.get(8)?, "ceo_full_delegation")?;
    let max_peer_rejection_rounds = decode_u8_count(row.get(9)?, "max_peer_rejection_rounds")?;
    let peer_rejection_count = decode_u8_count(row.get(10)?, "peer_rejection_count")?;
    let state = OrganizationCollabState::decode(&row.get::<_, String>(11)?)?;
    let human_review_reason: Option<String> = row.get(12)?;
    let owner_inbox_bytes: Option<Vec<u8>> = row.get(13)?;
    let owner_inbox_item_id =
        decode_optional_non_nil_uuid(owner_inbox_bytes.as_deref(), "owner_inbox_item_id")?;
    let created_at_ms: i64 = row.get(14)?;
    let updated_at_ms: i64 = row.get(15)?;
    if created_at_ms < 0 || updated_at_ms < created_at_ms {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(OrganizationCollabSessionRecord {
        collab_session_id,
        organization_id,
        workspace_id,
        request_id,
        title,
        prompt,
        selection_mode,
        selected_team_ids,
        ceo_full_delegation,
        max_peer_rejection_rounds,
        peer_rejection_count,
        state,
        human_review_reason,
        owner_inbox_item_id,
        created_at_ms,
        updated_at_ms,
    })
}

fn decode_team_run_row(row: &Row<'_>) -> Result<OrganizationCollabTeamRunRecord, OperationsError> {
    let collab_session_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(0)?, LABEL)?;
    let team_run_ordinal = decode_positive_u32(row.get(1)?, "team_run_ordinal")?;
    let team_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(2)?, LABEL)?;
    let team_name: String = row.get(3)?;
    let dag_run_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(4)?, LABEL)?;
    let attempt_round = decode_positive_u32(row.get(5)?, "attempt_round")?;
    let raw_state: String = row.get(6)?;
    let run_state = DagRunState::parse(&raw_state)?;
    let worktree_ref: Option<String> = row.get(7)?;
    let promoted_commit_oid: Option<String> = row.get(8)?;
    let started_at_ms: i64 = row.get(9)?;
    let settled_at_ms: Option<i64> = row.get(10)?;
    if started_at_ms < 0 || settled_at_ms.is_some_and(|ts| ts < started_at_ms) {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(OrganizationCollabTeamRunRecord {
        collab_session_id,
        team_run_ordinal,
        team_id,
        team_name,
        dag_run_id,
        attempt_round,
        run_state,
        worktree_ref,
        promoted_commit_oid,
        started_at_ms,
        settled_at_ms,
    })
}

fn decode_packet_row(row: &Row<'_>) -> Result<OrganizationCollabPacketRecord, OperationsError> {
    let packet_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(0)?, LABEL)?;
    let collab_session_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(1)?, LABEL)?;
    let seq = decode_positive_u64(row.get(2)?, "packet seq")?;
    let packet_kind = OrganizationCollabPacketKind::decode(&row.get::<_, String>(3)?)?;
    let source_run_bytes: Option<Vec<u8>> = row.get(4)?;
    let source_dag_run_id =
        decode_optional_non_nil_uuid(source_run_bytes.as_deref(), "source_dag_run_id")?;
    let from_unit_kind = OrganizationCollabUnitKind::decode(&row.get::<_, String>(5)?)?;
    let from_team_bytes: Option<Vec<u8>> = row.get(6)?;
    let from_team_id = decode_optional_non_nil_uuid(from_team_bytes.as_deref(), "from_team_id")?;
    let from_display_name: String = row.get(7)?;
    let to_unit_kind = OrganizationCollabUnitKind::decode(&row.get::<_, String>(8)?)?;
    let to_team_bytes: Option<Vec<u8>> = row.get(9)?;
    let to_team_id = decode_optional_non_nil_uuid(to_team_bytes.as_deref(), "to_team_id")?;
    let to_display_name: String = row.get(10)?;
    let summary: String = row.get(11)?;
    let body_markdown: String = row.get(12)?;
    let decision_request: Option<String> = row.get(13)?;
    let risk_and_status: Option<String> = row.get(14)?;
    let acceptance_criteria = decode_acceptance_criteria_json(&row.get::<_, String>(15)?)?;
    let worktree_snapshot_oid: Option<String> = row.get(16)?;
    let created_at_ms: i64 = row.get(17)?;
    if created_at_ms < 0 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(OrganizationCollabPacketRecord {
        packet_id,
        collab_session_id,
        seq,
        packet_kind,
        source_dag_run_id,
        from_unit_kind,
        from_team_id,
        from_display_name,
        to_unit_kind,
        to_team_id,
        to_display_name,
        summary,
        body_markdown,
        decision_request,
        risk_and_status,
        acceptance_criteria,
        worktree_snapshot_oid,
        created_at_ms,
    })
}

fn decode_receipt_row(
    row: &Row<'_>,
) -> Result<OrganizationCollabDelegationReceiptRecord, OperationsError> {
    let receipt_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(0)?, LABEL)?;
    let collab_session_id = decode_non_nil_uuid(&row.get::<_, Vec<u8>>(1)?, LABEL)?;
    let seq = decode_positive_u64(row.get(2)?, "receipt seq")?;
    let trigger_reason = DelegatedDecisionTriggerReason::decode(&row.get::<_, String>(3)?)?;
    let decision_summary: String = row.get(4)?;
    let rationale_markdown: String = row.get(5)?;
    let within_workspace_sandbox = decode_bool_flag(row.get(6)?, "within_workspace_sandbox")?;
    let recorded_at_ms: i64 = row.get(7)?;
    if recorded_at_ms < 0 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(OrganizationCollabDelegationReceiptRecord {
        receipt_id,
        collab_session_id,
        seq,
        trigger_reason,
        decision_summary,
        rationale_markdown,
        within_workspace_sandbox,
        recorded_at_ms,
    })
}

fn ensure_active_linked_organization(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    workspace_id: WorkspaceId,
) -> Result<(), OrganizationCollabError> {
    let row = tx
        .query_row(
            SELECT_ORG_STATE_AND_WORKSPACE_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<Vec<u8>>>(1)?)),
        )
        .optional()
        .map_err(OperationsError::Database)?;
    let Some((raw_state, raw_workspace)) = row else {
        return Err(OrganizationCollabError::OrganizationNotFound);
    };
    if raw_state != OrganizationState::Active.as_str() {
        return Err(OrganizationCollabError::OrganizationNotFound);
    }
    let linked_workspace =
        decode_optional_non_nil_uuid(raw_workspace.as_deref(), LABEL)?.map(WorkspaceId::from_uuid);
    let Some(linked_workspace) = linked_workspace else {
        return Err(OrganizationCollabError::OrganizationNotFound);
    };
    if linked_workspace != workspace_id {
        return Err(OrganizationCollabError::ProjectMismatch);
    }
    Ok(())
}

fn load_session_by_request(
    connection: &Connection,
    organization_id: OrganizationId,
    request_id: Uuid,
) -> Result<Option<OrganizationCollabSessionRecord>, OperationsError> {
    connection
        .query_row(
            SELECT_SESSION_BY_REQUEST_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                request_id.as_bytes()
            ],
            |row| Ok(decode_session_row(row)),
        )
        .optional()?
        .transpose()
}

fn load_session_by_id(
    connection: &Connection,
    organization_id: OrganizationId,
    collab_session_id: Uuid,
) -> Result<Option<OrganizationCollabSessionRecord>, OperationsError> {
    connection
        .query_row(
            SELECT_SESSION_BY_ID_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                collab_session_id.as_bytes()
            ],
            |row| Ok(decode_session_row(row)),
        )
        .optional()?
        .transpose()
}

fn load_session_by_id_only(
    connection: &Connection,
    collab_session_id: Uuid,
) -> Result<Option<OrganizationCollabSessionRecord>, OperationsError> {
    connection
        .query_row(
            SELECT_SESSION_BY_ID_ONLY_SQL,
            params![collab_session_id.as_bytes()],
            |row| Ok(decode_session_row(row)),
        )
        .optional()?
        .transpose()
}

fn load_team_runs(
    connection: &Connection,
    collab_session_id: Uuid,
) -> Result<Vec<OrganizationCollabTeamRunRecord>, OperationsError> {
    let mut stmt = connection.prepare(SELECT_TEAM_RUNS_SQL)?;
    let rows = stmt
        .query_map(params![collab_session_id.as_bytes()], |row| {
            Ok(decode_team_run_row(row))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().collect()
}

fn load_packets(
    connection: &Connection,
    collab_session_id: Uuid,
) -> Result<Vec<OrganizationCollabPacketRecord>, OperationsError> {
    let mut stmt = connection.prepare(SELECT_PACKETS_SQL)?;
    let rows = stmt
        .query_map(params![collab_session_id.as_bytes()], |row| {
            Ok(decode_packet_row(row))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().collect()
}

fn load_receipts(
    connection: &Connection,
    collab_session_id: Uuid,
) -> Result<Vec<OrganizationCollabDelegationReceiptRecord>, OperationsError> {
    let mut stmt = connection.prepare(SELECT_RECEIPTS_SQL)?;
    let rows = stmt
        .query_map(params![collab_session_id.as_bytes()], |row| {
            Ok(decode_receipt_row(row))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().collect()
}

pub(super) fn create_session(
    connection: &mut Connection,
    command: &CreateOrganizationCollabSessionCommand,
) -> Result<OrganizationCollabCreateReceipt, OrganizationCollabError> {
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.workspace_id.into_uuid().is_nil() {
        return Err(OrganizationCollabError::InvalidInput("workspace_id"));
    }
    if command.request_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("request_id"));
    }
    if command.created_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("created_at_ms"));
    }
    if command.max_peer_rejection_rounds > MAX_PEER_REJECTION_ROUNDS {
        return Err(OrganizationCollabError::InvalidInput(
            "max_peer_rejection_rounds",
        ));
    }
    let title = validate_non_empty_bounded(&command.title, MAX_ORG_COLLAB_TITLE_BYTES, "title")?;
    let prompt = validate_non_empty_bounded(&command.prompt, MAX_ORG_COLLAB_BODY_BYTES, "prompt")?;
    let team_ids_json = encode_team_ids_json(&command.selected_team_ids)?;

    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    ensure_active_linked_organization(&tx, command.organization_id, command.workspace_id)?;

    if let Some(existing) =
        load_session_by_request(&tx, command.organization_id, command.request_id)?
    {
        let payload_matches = existing.workspace_id == command.workspace_id
            && existing.title == title
            && existing.prompt == prompt
            && existing.selection_mode == command.selection_mode
            && existing.selected_team_ids == command.selected_team_ids
            && existing.ceo_full_delegation == command.ceo_full_delegation
            && existing.max_peer_rejection_rounds == command.max_peer_rejection_rounds;
        tx.commit().map_err(OperationsError::Database)?;
        if payload_matches {
            return Ok(OrganizationCollabCreateReceipt {
                session: existing,
                replayed: true,
            });
        }
        return Err(OrganizationCollabError::RequestIdReused);
    }

    tx.execute(
        INSERT_SESSION_SQL,
        params![
            command.collab_session_id.as_bytes(),
            command.organization_id.into_uuid().as_bytes(),
            command.workspace_id.into_uuid().as_bytes(),
            command.request_id.as_bytes(),
            title,
            prompt,
            command.selection_mode.as_str(),
            team_ids_json,
            i64::from(command.ceo_full_delegation),
            i64::from(command.max_peer_rejection_rounds),
            command.created_at_ms,
        ],
    )
    .map_err(OperationsError::Database)?;

    let session = load_session_by_id(&tx, command.organization_id, command.collab_session_id)?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    tx.commit().map_err(OperationsError::Database)?;
    Ok(OrganizationCollabCreateReceipt {
        session,
        replayed: false,
    })
}

pub(super) fn get_session(
    connection: &Connection,
    organization_id: OrganizationId,
    collab_session_id: Uuid,
) -> Result<Option<OrganizationCollabSessionRecord>, OperationsError> {
    if collab_session_id.is_nil() {
        return Ok(None);
    }
    let tx = connection.unchecked_transaction()?;
    let session = load_session_by_id(&tx, organization_id, collab_session_id)?;
    tx.commit()?;
    Ok(session)
}

pub(super) fn get_inspection(
    connection: &Connection,
    organization_id: OrganizationId,
    collab_session_id: Uuid,
) -> Result<Option<OrganizationCollabInspection>, OperationsError> {
    if collab_session_id.is_nil() {
        return Ok(None);
    }
    let tx = connection.unchecked_transaction()?;
    let Some(session) = load_session_by_id(&tx, organization_id, collab_session_id)? else {
        tx.commit()?;
        return Ok(None);
    };
    let team_runs = load_team_runs(&tx, collab_session_id)?;
    let packets = load_packets(&tx, collab_session_id)?;
    let delegated_receipts = load_receipts(&tx, collab_session_id)?;
    tx.commit()?;
    Ok(Some(OrganizationCollabInspection {
        session,
        team_runs,
        packets,
        delegated_receipts,
    }))
}

pub(super) fn list_sessions(
    connection: &Connection,
    organization_id: OrganizationId,
    limit: usize,
) -> Result<Vec<OrganizationCollabSessionRecord>, OperationsError> {
    let bounded = limit.clamp(1, MAX_ORG_COLLAB_LIST_LIMIT);
    let bounded_i64 = i64::try_from(bounded).map_err(|_| OperationsError::Bounds(LABEL))?;
    let tx = connection.unchecked_transaction()?;
    let mut stmt = tx.prepare(LIST_SESSIONS_BY_ORG_SQL)?;
    let rows = stmt
        .query_map(
            params![organization_id.into_uuid().as_bytes(), bounded_i64],
            |row| Ok(decode_session_row(row)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    tx.commit()?;
    rows.into_iter().collect()
}

pub(super) fn list_open_human_review_sessions(
    connection: &Connection,
    organization_id: OrganizationId,
    limit: usize,
) -> Result<Vec<OrganizationCollabSessionRecord>, OperationsError> {
    let bounded = limit.clamp(1, MAX_ORG_COLLAB_LIST_LIMIT);
    let bounded_i64 = i64::try_from(bounded).map_err(|_| OperationsError::Bounds(LABEL))?;
    let tx = connection.unchecked_transaction()?;
    let mut stmt = tx.prepare(LIST_HUMAN_REVIEW_SESSIONS_BY_ORG_SQL)?;
    let rows = stmt
        .query_map(
            params![organization_id.into_uuid().as_bytes(), bounded_i64],
            |row| Ok(decode_session_row(row)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    tx.commit()?;
    rows.into_iter().collect()
}

pub(super) fn transition_session(
    connection: &mut Connection,
    command: &TransitionOrganizationCollabSessionCommand,
) -> Result<OrganizationCollabSessionRecord, OrganizationCollabError> {
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.updated_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("updated_at_ms"));
    }
    let validated_reason = validate_optional_non_empty_bounded(
        command.human_review_reason.as_deref(),
        MAX_ORG_COLLAB_SUMMARY_BYTES,
        "human_review_reason",
    )?;
    if command.owner_inbox_item_id.is_some_and(|id| id.is_nil()) {
        return Err(OrganizationCollabError::InvalidInput("owner_inbox_item_id"));
    }

    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    let Some(existing) =
        load_session_by_id(&tx, command.organization_id, command.collab_session_id)?
    else {
        return Err(OrganizationCollabError::SessionNotFound);
    };

    if existing.state.is_terminal() {
        return Err(OrganizationCollabError::InvalidStateTransition(
            "terminal collaboration session cannot transition",
        ));
    }
    if command.next_state == OrganizationCollabState::Planning
        && existing.state != OrganizationCollabState::Planning
    {
        return Err(OrganizationCollabError::InvalidStateTransition(
            "cannot transition back to PLANNING",
        ));
    }

    let next_rejections = command
        .peer_rejection_count
        .unwrap_or(existing.peer_rejection_count);
    if next_rejections < existing.peer_rejection_count
        || next_rejections > existing.max_peer_rejection_rounds
    {
        return Err(OrganizationCollabError::InvalidInput(
            "peer_rejection_count",
        ));
    }

    let next_reason = validated_reason.or(existing.human_review_reason);
    let next_inbox_id = command.owner_inbox_item_id.or(existing.owner_inbox_item_id);
    if command.next_state == OrganizationCollabState::HumanReview
        && (next_reason.is_none() || next_inbox_id.is_none())
    {
        return Err(OrganizationCollabError::InvalidInput(
            "HUMAN_REVIEW requires human_review_reason and owner_inbox_item_id",
        ));
    }

    let updated_at_ms = command.updated_at_ms.max(existing.updated_at_ms);
    let inbox_bytes = next_inbox_id.map(Uuid::into_bytes);
    tx.execute(
        UPDATE_SESSION_TRANSITION_SQL,
        params![
            command.organization_id.into_uuid().as_bytes(),
            command.collab_session_id.as_bytes(),
            command.next_state.as_str(),
            i64::from(next_rejections),
            next_reason,
            inbox_bytes,
            updated_at_ms,
        ],
    )
    .map_err(OperationsError::Database)?;

    let updated = load_session_by_id(&tx, command.organization_id, command.collab_session_id)?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    tx.commit().map_err(OperationsError::Database)?;
    Ok(updated)
}

pub(super) fn record_team_run(
    connection: &mut Connection,
    command: &RecordOrganizationCollabTeamRunCommand,
) -> Result<OrganizationCollabTeamRunRecord, OrganizationCollabError> {
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.team_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("team_id"));
    }
    if command.dag_run_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("dag_run_id"));
    }
    if command.attempt_round == 0 {
        return Err(OrganizationCollabError::InvalidInput("attempt_round"));
    }
    if command.started_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("started_at_ms"));
    }
    let team_name = validate_non_empty_bounded(
        &command.team_name,
        MAX_ORG_COLLAB_DISPLAY_NAME_BYTES,
        "team_name",
    )?;
    let worktree_ref = validate_optional_non_empty_bounded(
        command.worktree_ref.as_deref(),
        MAX_ORG_COLLAB_WORKTREE_REF_BYTES,
        "worktree_ref",
    )?;

    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    let Some(session) =
        load_session_by_id(&tx, command.organization_id, command.collab_session_id)?
    else {
        return Err(OrganizationCollabError::SessionNotFound);
    };
    if session.state.is_terminal() {
        return Err(OrganizationCollabError::InvalidStateTransition(
            "cannot record team run on terminal collaboration session",
        ));
    }

    let staffed: bool = tx
        .query_row(
            VERIFY_STAFFED_TEAM_DAG_RUN_SQL,
            params![
                command.dag_run_id.as_bytes(),
                command.organization_id.into_uuid().as_bytes(),
                command.team_id.as_bytes(),
            ],
            |row| row.get::<_, i64>(0),
        )
        .map(|count| count != 0)
        .map_err(OperationsError::Database)?;
    if !staffed {
        return Err(OrganizationCollabError::UnstaffedTeamDagRun);
    }

    let ordinal: i64 = tx
        .query_row(
            NEXT_TEAM_RUN_ORDINAL_SQL,
            params![command.collab_session_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::Database)?;

    tx.execute(
        INSERT_TEAM_RUN_SQL,
        params![
            command.collab_session_id.as_bytes(),
            ordinal,
            command.team_id.as_bytes(),
            team_name,
            command.dag_run_id.as_bytes(),
            i64::from(command.attempt_round),
            worktree_ref,
            command.started_at_ms,
        ],
    )
    .map_err(OperationsError::Database)?;

    let record = tx
        .query_row(
            SELECT_SINGLE_TEAM_RUN_SQL,
            params![command.collab_session_id.as_bytes(), ordinal],
            |row| Ok(decode_team_run_row(row)),
        )
        .map_err(OperationsError::Database)??;
    tx.commit().map_err(OperationsError::Database)?;
    Ok(record)
}

pub(super) fn settle_team_run(
    connection: &mut Connection,
    command: &SettleOrganizationCollabTeamRunCommand,
) -> Result<OrganizationCollabTeamRunRecord, OrganizationCollabError> {
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.team_run_ordinal == 0 {
        return Err(OrganizationCollabError::InvalidInput("team_run_ordinal"));
    }
    if command.settled_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("settled_at_ms"));
    }
    let promoted_commit_oid = validate_optional_non_empty_bounded(
        command.promoted_commit_oid.as_deref(),
        MAX_ORG_COLLAB_COMMIT_OID_BYTES,
        "promoted_commit_oid",
    )?;

    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    let existing = tx
        .query_row(
            SELECT_SINGLE_TEAM_RUN_SQL,
            params![
                command.collab_session_id.as_bytes(),
                i64::from(command.team_run_ordinal),
            ],
            |row| Ok(decode_team_run_row(row)),
        )
        .optional()
        .map_err(OperationsError::Database)?
        .transpose()?;
    let Some(existing) = existing else {
        return Err(OrganizationCollabError::TeamRunNotFound);
    };

    let settled_at_ms = command.settled_at_ms.max(existing.started_at_ms);
    let updated = tx
        .execute(
            SETTLE_TEAM_RUN_SQL,
            params![
                command.collab_session_id.as_bytes(),
                i64::from(command.team_run_ordinal),
                promoted_commit_oid,
                settled_at_ms,
            ],
        )
        .map_err(OperationsError::Database)?;
    if updated != 1 {
        return Err(OrganizationCollabError::TeamRunNotFound);
    }

    let record = tx
        .query_row(
            SELECT_SINGLE_TEAM_RUN_SQL,
            params![
                command.collab_session_id.as_bytes(),
                i64::from(command.team_run_ordinal),
            ],
            |row| Ok(decode_team_run_row(row)),
        )
        .map_err(OperationsError::Database)??;
    tx.commit().map_err(OperationsError::Database)?;
    Ok(record)
}

struct ValidatedPacketFields<'a> {
    from_display_name: &'a str,
    to_display_name: &'a str,
    summary: &'a str,
    body_markdown: &'a str,
    decision_request: Option<String>,
    risk_and_status: Option<String>,
    acceptance_criteria_json: String,
    worktree_snapshot_oid: Option<String>,
}

fn validate_packet_command(
    command: &AppendOrganizationCollabPacketCommand,
) -> Result<ValidatedPacketFields<'_>, OrganizationCollabError> {
    if command.packet_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("packet_id"));
    }
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.created_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("created_at_ms"));
    }
    if command.source_dag_run_id.is_some_and(|id| id.is_nil()) {
        return Err(OrganizationCollabError::InvalidInput("source_dag_run_id"));
    }
    validate_unit_endpoint(command.from_unit_kind, command.from_team_id, "from_team_id")?;
    validate_unit_endpoint(command.to_unit_kind, command.to_team_id, "to_team_id")?;

    Ok(ValidatedPacketFields {
        from_display_name: validate_non_empty_bounded(
            &command.from_display_name,
            MAX_ORG_COLLAB_DISPLAY_NAME_BYTES,
            "from_display_name",
        )?,
        to_display_name: validate_non_empty_bounded(
            &command.to_display_name,
            MAX_ORG_COLLAB_DISPLAY_NAME_BYTES,
            "to_display_name",
        )?,
        summary: validate_non_empty_bounded(
            &command.summary,
            MAX_ORG_COLLAB_SUMMARY_BYTES,
            "summary",
        )?,
        body_markdown: validate_non_empty_bounded(
            &command.body_markdown,
            MAX_ORG_COLLAB_BODY_BYTES,
            "body_markdown",
        )?,
        decision_request: validate_optional_non_empty_bounded(
            command.decision_request.as_deref(),
            MAX_ORG_COLLAB_SUMMARY_BYTES,
            "decision_request",
        )?,
        risk_and_status: validate_optional_non_empty_bounded(
            command.risk_and_status.as_deref(),
            MAX_ORG_COLLAB_SUMMARY_BYTES,
            "risk_and_status",
        )?,
        acceptance_criteria_json: encode_acceptance_criteria_json(&command.acceptance_criteria)?,
        worktree_snapshot_oid: validate_optional_non_empty_bounded(
            command.worktree_snapshot_oid.as_deref(),
            MAX_ORG_COLLAB_COMMIT_OID_BYTES,
            "worktree_snapshot_oid",
        )?,
    })
}

pub(super) fn append_packet(
    connection: &mut Connection,
    command: &AppendOrganizationCollabPacketCommand,
) -> Result<OrganizationCollabPacketRecord, OrganizationCollabError> {
    let fields = validate_packet_command(command)?;
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    let Some(session) = load_session_by_id_only(&tx, command.collab_session_id)? else {
        return Err(OrganizationCollabError::SessionNotFound);
    };
    if let Some(source_run_id) = command.source_dag_run_id {
        let staffed: bool = tx
            .query_row(
                VERIFY_STAFFED_ORG_DAG_RUN_SQL,
                params![
                    source_run_id.as_bytes(),
                    session.organization_id.into_uuid().as_bytes(),
                ],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count != 0)
            .map_err(OperationsError::Database)?;
        if !staffed {
            return Err(OrganizationCollabError::UnstaffedTeamDagRun);
        }
    }

    let seq: i64 = tx
        .query_row(
            NEXT_PACKET_SEQ_SQL,
            params![command.collab_session_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::Database)?;

    tx.execute(
        INSERT_PACKET_SQL,
        params![
            command.collab_session_id.as_bytes(),
            seq,
            command.packet_id.as_bytes(),
            command.packet_kind.as_str(),
            command.source_dag_run_id.map(Uuid::into_bytes),
            command.from_unit_kind.as_str(),
            command.from_team_id.map(Uuid::into_bytes),
            fields.from_display_name,
            command.to_unit_kind.as_str(),
            command.to_team_id.map(Uuid::into_bytes),
            fields.to_display_name,
            fields.summary,
            fields.body_markdown,
            fields.decision_request.clone(),
            fields.risk_and_status.clone(),
            fields.acceptance_criteria_json,
            fields.worktree_snapshot_oid.clone(),
            command.created_at_ms,
        ],
    )
    .map_err(OperationsError::Database)?;

    let seq_u64 = decode_positive_u64(seq, "packet seq")?;
    let acceptance_criteria = command
        .acceptance_criteria
        .iter()
        .map(|entry| entry.trim())
        .filter(|entry| !entry.is_empty())
        .map(str::to_owned)
        .collect();
    tx.commit().map_err(OperationsError::Database)?;
    Ok(OrganizationCollabPacketRecord {
        packet_id: command.packet_id,
        collab_session_id: command.collab_session_id,
        seq: seq_u64,
        packet_kind: command.packet_kind,
        source_dag_run_id: command.source_dag_run_id,
        from_unit_kind: command.from_unit_kind,
        from_team_id: command.from_team_id,
        from_display_name: fields.from_display_name.to_owned(),
        to_unit_kind: command.to_unit_kind,
        to_team_id: command.to_team_id,
        to_display_name: fields.to_display_name.to_owned(),
        summary: fields.summary.to_owned(),
        body_markdown: fields.body_markdown.to_owned(),
        decision_request: fields.decision_request,
        risk_and_status: fields.risk_and_status,
        acceptance_criteria,
        worktree_snapshot_oid: fields.worktree_snapshot_oid,
        created_at_ms: command.created_at_ms,
    })
}

pub(super) fn append_delegation_receipt(
    connection: &mut Connection,
    command: &AppendOrganizationCollabDelegationReceiptCommand,
) -> Result<OrganizationCollabDelegationReceiptRecord, OrganizationCollabError> {
    if command.receipt_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("receipt_id"));
    }
    if command.collab_session_id.is_nil() {
        return Err(OrganizationCollabError::InvalidInput("collab_session_id"));
    }
    if command.recorded_at_ms < 0 {
        return Err(OrganizationCollabError::InvalidInput("recorded_at_ms"));
    }
    if !command.within_workspace_sandbox {
        return Err(OrganizationCollabError::OutsideWorkspaceSandbox);
    }
    let decision_summary = validate_non_empty_bounded(
        &command.decision_summary,
        MAX_ORG_COLLAB_SUMMARY_BYTES,
        "decision_summary",
    )?;
    let rationale_markdown = validate_non_empty_bounded(
        &command.rationale_markdown,
        MAX_ORG_COLLAB_BODY_BYTES,
        "rationale_markdown",
    )?;

    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(OperationsError::Database)?;

    let Some(session) = load_session_by_id_only(&tx, command.collab_session_id)? else {
        return Err(OrganizationCollabError::SessionNotFound);
    };
    if !session.ceo_full_delegation {
        return Err(OrganizationCollabError::DelegationNotAuthorized);
    }

    let seq: i64 = tx
        .query_row(
            NEXT_RECEIPT_SEQ_SQL,
            params![command.collab_session_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::Database)?;

    tx.execute(
        INSERT_RECEIPT_SQL,
        params![
            command.collab_session_id.as_bytes(),
            seq,
            command.receipt_id.as_bytes(),
            command.trigger_reason.as_str(),
            decision_summary,
            rationale_markdown,
            i64::from(command.within_workspace_sandbox),
            command.recorded_at_ms,
        ],
    )
    .map_err(OperationsError::Database)?;

    let seq_u64 = decode_positive_u64(seq, "receipt seq")?;
    tx.commit().map_err(OperationsError::Database)?;
    Ok(OrganizationCollabDelegationReceiptRecord {
        receipt_id: command.receipt_id,
        collab_session_id: command.collab_session_id,
        seq: seq_u64,
        trigger_reason: command.trigger_reason,
        decision_summary: decision_summary.to_owned(),
        rationale_markdown: rationale_markdown.to_owned(),
        within_workspace_sandbox: command.within_workspace_sandbox,
        recorded_at_ms: command.recorded_at_ms,
    })
}

fn validate_unit_endpoint(
    kind: OrganizationCollabUnitKind,
    team_id: Option<Uuid>,
    label: &'static str,
) -> Result<(), OrganizationCollabError> {
    match (kind, team_id) {
        (OrganizationCollabUnitKind::Orchestrator, None) => Ok(()),
        (OrganizationCollabUnitKind::Team, Some(id)) if !id.is_nil() => Ok(()),
        _ => Err(OrganizationCollabError::InvalidInput(label)),
    }
}
