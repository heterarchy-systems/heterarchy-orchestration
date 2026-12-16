//! Canonical schema objects for 2-tier Organization collaboration sessions,
//! child Team DAG-run bindings, external audience-separated packets, and
//! fail-closed CEO delegation receipts.
//!
//! Every table is part of the canonical Operations schema (included via
//! `crate::organization::schema`) and is also created `IF NOT EXISTS` on
//! existing version-7 catalogs.

use crate::OperationsError;
use crate::pg_db::Transaction;
use crate::static_sql::StaticSql;

macro_rules! collab_table {
    ($canonical:ident, $sidecar:ident, $body:literal) => {
        pub(crate) const $canonical: &str =
            StaticSql::ddl(concat!("CREATE TABLE ", $body)).as_str();
        const $sidecar: &str =
            StaticSql::ddl(concat!("CREATE TABLE IF NOT EXISTS ", $body)).as_str();
    };
}

collab_table!(
    COLLAB_SESSIONS_SQL,
    COLLAB_SESSIONS_IF_NOT_EXISTS_SQL,
    "ops_org_collab_sessions (\
        collab_session_id BLOB PRIMARY KEY NOT NULL CHECK(length(collab_session_id)=16 AND collab_session_id!=zeroblob(16)), \
        organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), \
        workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), \
        request_id BLOB NOT NULL CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), \
        title TEXT NOT NULL CHECK(length(CAST(title AS BLOB)) BETWEEN 1 AND 256 AND length(trim(title))>=1), \
        prompt TEXT NOT NULL CHECK(length(CAST(prompt AS BLOB)) BETWEEN 1 AND 65536 AND length(trim(prompt))>=1), \
        selection_mode TEXT NOT NULL CHECK(selection_mode IN('CEO_AUTONOMOUS','EXPLICIT_TEAMS')), \
        selected_team_ids_json TEXT NOT NULL CHECK(length(CAST(selected_team_ids_json AS BLOB)) BETWEEN 2 AND 4096), \
        ceo_full_delegation INTEGER NOT NULL CHECK(ceo_full_delegation IN(0,1)), \
        max_peer_rejection_rounds INTEGER NOT NULL CHECK(max_peer_rejection_rounds BETWEEN 0 AND 4), \
        peer_rejection_count INTEGER NOT NULL CHECK(peer_rejection_count>=0 AND peer_rejection_count<=max_peer_rejection_rounds), \
        state TEXT NOT NULL CHECK(state IN('PLANNING','ACTIVE','HUMAN_REVIEW','SETTLED','FAILED','ABORTED')), \
        human_review_reason TEXT CHECK(human_review_reason IS NULL OR (length(CAST(human_review_reason AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(human_review_reason))>=1)), \
        owner_inbox_item_id BLOB CHECK(owner_inbox_item_id IS NULL OR (length(owner_inbox_item_id)=16 AND owner_inbox_item_id!=zeroblob(16))), \
        created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), \
        updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=created_at_ms), \
        UNIQUE(organization_id,request_id), \
        CHECK(state!='HUMAN_REVIEW' OR (human_review_reason IS NOT NULL AND owner_inbox_item_id IS NOT NULL))\
    )"
);

collab_table!(
    COLLAB_TEAM_RUNS_SQL,
    COLLAB_TEAM_RUNS_IF_NOT_EXISTS_SQL,
    "ops_org_collab_team_runs (\
        collab_session_id BLOB NOT NULL REFERENCES ops_org_collab_sessions(collab_session_id) CHECK(length(collab_session_id)=16 AND collab_session_id!=zeroblob(16)), \
        team_run_ordinal INTEGER NOT NULL CHECK(team_run_ordinal>=1), \
        team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), \
        team_name TEXT NOT NULL CHECK(length(CAST(team_name AS BLOB)) BETWEEN 1 AND 128 AND length(trim(team_name))>=1), \
        dag_run_id BLOB NOT NULL UNIQUE REFERENCES ops_org_dag_run_staffing(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), \
        attempt_round INTEGER NOT NULL CHECK(attempt_round>=1), \
        worktree_ref TEXT CHECK(worktree_ref IS NULL OR (length(CAST(worktree_ref AS BLOB)) BETWEEN 1 AND 4096 AND length(trim(worktree_ref))>=1)), \
        promoted_commit_oid TEXT CHECK(promoted_commit_oid IS NULL OR (length(CAST(promoted_commit_oid AS BLOB)) BETWEEN 1 AND 128 AND length(trim(promoted_commit_oid))>=1)), \
        started_at_ms INTEGER NOT NULL CHECK(started_at_ms>=0), \
        settled_at_ms INTEGER CHECK(settled_at_ms IS NULL OR settled_at_ms>=started_at_ms), \
        PRIMARY KEY(collab_session_id,team_run_ordinal)\
    )"
);

collab_table!(
    COLLAB_PACKETS_SQL,
    COLLAB_PACKETS_IF_NOT_EXISTS_SQL,
    "ops_org_collab_packets (\
        collab_session_id BLOB NOT NULL REFERENCES ops_org_collab_sessions(collab_session_id) CHECK(length(collab_session_id)=16 AND collab_session_id!=zeroblob(16)), \
        seq INTEGER NOT NULL CHECK(seq>=1), \
        packet_id BLOB NOT NULL UNIQUE CHECK(length(packet_id)=16 AND packet_id!=zeroblob(16)), \
        packet_kind TEXT NOT NULL CHECK(packet_kind IN('CEO_DISPATCH','EXECUTIVE_REPORT','PEER_HANDOFF','PEER_REJECTION','CEO_ARBITRATION')), \
        source_dag_run_id BLOB REFERENCES ops_org_dag_run_staffing(dag_run_id) CHECK(source_dag_run_id IS NULL OR (length(source_dag_run_id)=16 AND source_dag_run_id!=zeroblob(16))), \
        from_unit_kind TEXT NOT NULL CHECK(from_unit_kind IN('ORCHESTRATOR','TEAM')), \
        from_team_id BLOB CHECK(from_team_id IS NULL OR (length(from_team_id)=16 AND from_team_id!=zeroblob(16))), \
        from_display_name TEXT NOT NULL CHECK(length(CAST(from_display_name AS BLOB)) BETWEEN 1 AND 128 AND length(trim(from_display_name))>=1), \
        to_unit_kind TEXT NOT NULL CHECK(to_unit_kind IN('ORCHESTRATOR','TEAM')), \
        to_team_id BLOB CHECK(to_team_id IS NULL OR (length(to_team_id)=16 AND to_team_id!=zeroblob(16))), \
        to_display_name TEXT NOT NULL CHECK(length(CAST(to_display_name AS BLOB)) BETWEEN 1 AND 128 AND length(trim(to_display_name))>=1), \
        summary TEXT NOT NULL CHECK(length(CAST(summary AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(summary))>=1), \
        body_markdown TEXT NOT NULL CHECK(length(CAST(body_markdown AS BLOB)) BETWEEN 1 AND 65536 AND length(trim(body_markdown))>=1), \
        decision_request TEXT CHECK(decision_request IS NULL OR (length(CAST(decision_request AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(decision_request))>=1)), \
        risk_and_status TEXT CHECK(risk_and_status IS NULL OR (length(CAST(risk_and_status AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(risk_and_status))>=1)), \
        acceptance_criteria_json TEXT NOT NULL CHECK(length(CAST(acceptance_criteria_json AS BLOB)) BETWEEN 2 AND 16384), \
        worktree_snapshot_oid TEXT CHECK(worktree_snapshot_oid IS NULL OR (length(CAST(worktree_snapshot_oid AS BLOB)) BETWEEN 1 AND 128 AND length(trim(worktree_snapshot_oid))>=1)), \
        created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), \
        PRIMARY KEY(collab_session_id,seq), \
        CHECK((from_unit_kind='TEAM')=(from_team_id IS NOT NULL)), \
        CHECK((to_unit_kind='TEAM')=(to_team_id IS NOT NULL))\
    )"
);

collab_table!(
    COLLAB_DELEGATION_RECEIPTS_SQL,
    COLLAB_DELEGATION_RECEIPTS_IF_NOT_EXISTS_SQL,
    "ops_org_collab_delegation_receipts (\
        collab_session_id BLOB NOT NULL REFERENCES ops_org_collab_sessions(collab_session_id) CHECK(length(collab_session_id)=16 AND collab_session_id!=zeroblob(16)), \
        seq INTEGER NOT NULL CHECK(seq>=1), \
        receipt_id BLOB NOT NULL UNIQUE CHECK(length(receipt_id)=16 AND receipt_id!=zeroblob(16)), \
        trigger_reason TEXT NOT NULL CHECK(trigger_reason IN('PEER_REJECTION_BUDGET_EXHAUSTED','CROSS_TEAM_VETO_DEADLOCK','FINAL_COLLAB_SIGN_OFF')), \
        decision_summary TEXT NOT NULL CHECK(length(CAST(decision_summary AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(decision_summary))>=1), \
        rationale_markdown TEXT NOT NULL CHECK(length(CAST(rationale_markdown AS BLOB)) BETWEEN 1 AND 65536 AND length(trim(rationale_markdown))>=1), \
        within_workspace_sandbox INTEGER NOT NULL CHECK(within_workspace_sandbox IN(0,1)), \
        recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), \
        PRIMARY KEY(collab_session_id,seq)\
    )"
);

pub(crate) const COLLAB_SESSIONS_ORG_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_org_collab_sessions_org_idx ON ops_org_collab_sessions(organization_id,created_at_ms,collab_session_id)",
)
.as_str();

const COLLAB_SESSIONS_ORG_IDX_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS ops_org_collab_sessions_org_idx ON ops_org_collab_sessions(organization_id,created_at_ms,collab_session_id)",
)
.as_str();

/// Create the 2-tier Organization collaboration sidecar tables and index
/// `IF NOT EXISTS` inside an existing version-7 catalog.
pub(crate) fn ensure_pg_sidecar_tables(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for sql in [
        COLLAB_SESSIONS_IF_NOT_EXISTS_SQL,
        COLLAB_TEAM_RUNS_IF_NOT_EXISTS_SQL,
        COLLAB_PACKETS_IF_NOT_EXISTS_SQL,
        COLLAB_DELEGATION_RECEIPTS_IF_NOT_EXISTS_SQL,
        COLLAB_SESSIONS_ORG_IDX_IF_NOT_EXISTS_SQL,
    ] {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}
