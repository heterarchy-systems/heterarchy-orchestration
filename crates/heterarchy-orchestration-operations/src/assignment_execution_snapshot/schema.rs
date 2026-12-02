use crate::OperationsError;
use rusqlite::Transaction;

use super::sql::{
    LAUNCH_LEDGER_NO_DELETE_SQL, LAUNCH_LEDGER_SQL, LAUNCH_LEDGER_STATE_IDX_SQL,
    SNAPSHOTS_NO_DELETE_SQL, SNAPSHOTS_NO_UPDATE_SQL, SNAPSHOTS_SQL,
};

pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        ("table", "ops_assignment_execution_snapshots", SNAPSHOTS_SQL),
        ("table", "ops_assignment_launch_ledger", LAUNCH_LEDGER_SQL),
        (
            "index",
            "ops_assignment_launch_ledger_state_idx",
            LAUNCH_LEDGER_STATE_IDX_SQL,
        ),
        (
            "trigger",
            "ops_assignment_execution_snapshots_no_update",
            SNAPSHOTS_NO_UPDATE_SQL,
        ),
        (
            "trigger",
            "ops_assignment_execution_snapshots_no_delete",
            SNAPSHOTS_NO_DELETE_SQL,
        ),
        (
            "trigger",
            "ops_assignment_launch_ledger_no_delete",
            LAUNCH_LEDGER_NO_DELETE_SQL,
        ),
    ]
}

pub(crate) fn create_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

pub(crate) fn migrate_v3_provider_model_receipt(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    transaction.execute_batch(
        "ALTER TABLE ops_assignment_launch_ledger
             ADD COLUMN output_capture_closed INTEGER NOT NULL DEFAULT 0
                 CHECK(output_capture_closed IN(0,1)
                     AND (output_capture_closed=0 OR state IN('EXITED','UNKNOWN')));
         ALTER TABLE ops_assignment_launch_ledger
             ADD COLUMN output_capture_truncated INTEGER NOT NULL DEFAULT 0
                 CHECK(output_capture_truncated IN(0,1));
         ALTER TABLE ops_assignment_launch_ledger
             ADD COLUMN provider_reported_model TEXT
                 CHECK(provider_reported_model IS NULL
                     OR (output_capture_closed=1 AND output_capture_truncated=0
                         AND state IN('EXITED','UNKNOWN')
                         AND length(trim(provider_reported_model))>=1
                         AND length(CAST(provider_reported_model AS BLOB)) BETWEEN 1 AND 128));",
    )?;
    Ok(())
}

pub(crate) fn migrate_v4_claude_engine_constraint(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    let create_staging = SNAPSHOTS_SQL.replacen(
        "CREATE TABLE ops_assignment_execution_snapshots",
        "CREATE TABLE ops_assignment_execution_snapshots__v5",
        1,
    );
    transaction.execute_batch(&create_staging)?;
    transaction.execute_batch(
        "INSERT INTO ops_assignment_execution_snapshots__v5(
             snapshot_id,request_id,payload_digest,workspace_id,goal_id,dag_revision,node_id,
             assignment_id,attempt,activity_id,profile_id,profile_revision,resolved_engine,
             resolved_model,resolved_reasoning,role_prompt_digest,worktree_path,lease_id,
             lease_revision,lease_expires_at_ms,mcp_grant_token_id,mcp_grant_issued_at_ms,
             mcp_grant_expires_at_ms,allow_workspace_write,allow_local_shell,allow_network,
             startup_timeout_ms,execution_timeout_ms,termination_grace_ms,committed_at_ms
         )
         SELECT
             snapshot_id,request_id,payload_digest,workspace_id,goal_id,dag_revision,node_id,
             assignment_id,attempt,activity_id,profile_id,profile_revision,resolved_engine,
             resolved_model,resolved_reasoning,role_prompt_digest,worktree_path,lease_id,
             lease_revision,lease_expires_at_ms,mcp_grant_token_id,mcp_grant_issued_at_ms,
             mcp_grant_expires_at_ms,allow_workspace_write,allow_local_shell,allow_network,
             startup_timeout_ms,execution_timeout_ms,termination_grace_ms,committed_at_ms
         FROM ops_assignment_execution_snapshots;
         DROP TABLE ops_assignment_execution_snapshots;
         ALTER TABLE ops_assignment_execution_snapshots__v5
             RENAME TO ops_assignment_execution_snapshots;",
    )?;
    transaction.execute_batch(SNAPSHOTS_NO_UPDATE_SQL)?;
    transaction.execute_batch(SNAPSHOTS_NO_DELETE_SQL)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::*;

    #[test]
    fn provider_model_v3_migration_preserves_process_ledger_and_leaves_model_unknown()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut connection = Connection::open_in_memory()?;
        connection.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE ops_assignment_execution_snapshots(snapshot_id BLOB PRIMARY KEY);
             CREATE TABLE ops_assignment_launch_ledger(
                 snapshot_id BLOB PRIMARY KEY, workspace_id BLOB NOT NULL, goal_id BLOB NOT NULL,
                 dag_revision INTEGER NOT NULL, node_id BLOB NOT NULL, assignment_id BLOB NOT NULL,
                 attempt INTEGER NOT NULL, state TEXT NOT NULL, pid INTEGER, pgid INTEGER,
                 process_start_time TEXT, boot_id TEXT, exit_code INTEGER, unknown_reason TEXT,
                 state_recorded_at_ms INTEGER, revision INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
                 FOREIGN KEY(snapshot_id) REFERENCES ops_assignment_execution_snapshots(snapshot_id)
             );
             CREATE INDEX ops_assignment_launch_ledger_state_idx
                 ON ops_assignment_launch_ledger(state,workspace_id);
             CREATE TRIGGER ops_assignment_launch_ledger_no_delete
                 BEFORE DELETE ON ops_assignment_launch_ledger
                 BEGIN SELECT RAISE(ABORT,'assignment launch ledger rows cannot be deleted'); END;
             INSERT INTO ops_assignment_execution_snapshots VALUES(x'00000000000000000000000000000001');
             INSERT INTO ops_assignment_launch_ledger VALUES(
                 x'00000000000000000000000000000001',
                 x'00000000000000000000000000000002',
                 x'00000000000000000000000000000003',1,
                 x'00000000000000000000000000000004',
                 x'00000000000000000000000000000005',1,'EXITED',123,123,
                 'start-123','boot-1',0,NULL,100,2,100
             );",
        )?;

        let transaction = connection.transaction()?;
        migrate_v3_provider_model_receipt(&transaction)?;
        transaction.commit()?;

        let row: (String, i64, i64, i64, Option<String>) = connection.query_row(
            "SELECT state,revision,output_capture_closed,output_capture_truncated,
                provider_reported_model
             FROM ops_assignment_launch_ledger
             WHERE snapshot_id=x'00000000000000000000000000000001'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
        assert_eq!(row, ("EXITED".to_owned(), 2, 0, 0, None));
        let retained_trigger: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger'
             AND name='ops_assignment_launch_ledger_no_delete'",
            [],
            |row| row.get(0),
        )?;
        let retained_index: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='index'
             AND name='ops_assignment_launch_ledger_state_idx'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(retained_trigger, 1);
        assert_eq!(retained_index, 1);
        let mut foreign_keys = connection.prepare("PRAGMA foreign_key_check")?;
        let mut violations = foreign_keys.query([])?;
        assert!(violations.next()?.is_none());
        Ok(())
    }
}
