//! Automatic, atomic, zero-loss one-time legacy SQLite -> PostgreSQL importer.
//!
//! When an authoritative PostgreSQL catalog opens for the first time alongside a
//! legacy `<data_root>/agent-operations.sqlite3` file, this module validates
//! the legacy file (upgrading a temporary copy in memory/tempdir if `user_version < 7`
//! without touching the original file on disk), imports all 135 `ops_*` tables
//! in topological foreign-key order inside a single PostgreSQL transaction,
//! verifies exact row-count parity for every table, and seals the one-time
//! `ops_legacy_sqlite_imports` marker.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection as SqliteConnection, OpenFlags, types::ValueRef};
use uuid::Uuid;

use crate::pg_db::{
    self, Connection as PgConnection, OptionalExtension, PgParam, TransactionBehavior,
};
use crate::{OperationsError, wire};

const APPLICATION_ID: i64 = 0x484F_4F50;
const CANONICAL_VERSION: i64 = 7;
/// PostgreSQL-only sidecar tables introduced after legacy SQLite v7 that may be
/// absent in existing on-disk v7 SQLite backups without breaking zero-loss parity.
const PG_ONLY_OPTIONAL_TABLES: &[&str] = &[
    "ops_dag_run_organization_bindings",
    "ops_dag_run_acceptance_criteria",
    "ops_dag_run_criterion_observations",
    "ops_org_registry",
    "ops_org_workspace_links",
    "ops_org_requests",
    "ops_org_team_settings",
    "ops_org_team_leadership",
    "ops_org_team_member_personas",
    "ops_org_dag_run_staffing",
    "ops_org_dag_run_staffing_members",
    "ops_org_collab_sessions",
    "ops_org_collab_team_runs",
    "ops_org_collab_packets",
    "ops_org_collab_delegation_receipts",
    "ops_org_missions",
    "ops_org_mission_plans",
    "ops_org_mission_plan_versions",
    "ops_org_mission_obligations",
    "ops_org_mission_candidates",
    "ops_org_mission_submissions",
    "ops_org_mission_verdicts",
    "ops_org_mission_candidate_responses",
    "ops_org_mission_candidate_evidence",
    "ops_org_mission_dispositions",
    "ops_org_mission_disposition_members",
    "ops_org_motions",
    "ops_org_motion_electorate",
    "ops_org_motion_ballots",
    "ops_org_successor_selections",
    "ops_org_successor_selection_members",
    "ops_org_governance_turns",
    "ops_org_successor_statements",
    "ops_org_successor_judgments",
    "ops_org_owner_decisions",
];

/// DDL for the one-time legacy SQLite import sentinel table.
pub(crate) const LEGACY_SQLITE_IMPORTS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS ops_legacy_sqlite_imports (\
         singleton BIGINT PRIMARY KEY CHECK (singleton = 1),\
         destination_id BYTEA NOT NULL CHECK (octet_length(destination_id) = 16),\
         imported_at_ms BIGINT NOT NULL CHECK (imported_at_ms >= 0),\
         table_count BIGINT NOT NULL CHECK (table_count >= 0),\
         total_rows BIGINT NOT NULL CHECK (total_rows >= 0)\
     )";

/// Schema-scoped advisory lock key matching `APPLICATION_ID` (`0x484F_4F50`).
const ADVISORY_LOCK_SQL: &str =
    "SELECT pg_advisory_xact_lock(1213157200::int4, hashtext(current_schema()))";
const CHECK_IMPORT_SENTINEL_SQL: &str =
    "SELECT singleton FROM ops_legacy_sqlite_imports WHERE singleton = 1";
const INSERT_IMPORT_SENTINEL_SQL: &str = "INSERT INTO ops_legacy_sqlite_imports(singleton, destination_id, imported_at_ms, table_count, total_rows) \
     VALUES ($1, $2, $3, $4, $5)";

/// Summary returned when a legacy SQLite catalog is imported into PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacySqliteImportReport {
    /// Number of canonical `ops_*` tables verified during import.
    pub table_count: usize,
    /// Total rows copied across all canonical tables.
    pub total_rows: usize,
    /// Exact per-table row counts copied and verified for parity.
    pub per_table_rows: BTreeMap<String, usize>,
}

/// Inspect `legacy_sqlite_path` and atomically import all rows into PostgreSQL
/// if the sentinel table has not yet recorded an import.
///
/// Leaves `legacy_sqlite_path` untouched on disk as a backup.
///
/// # Errors
/// Fails closed on symlink/non-regular paths, corrupt SQLite files, foreign
/// application identities, mismatched destinations, constraint failures, or
/// row-count parity mismatches.
pub(crate) fn maybe_import_legacy_sqlite(
    pg_conn: &mut PgConnection,
    legacy_sqlite_path: &Path,
    destination: Uuid,
    canonical_tables: &[&str],
) -> Result<Option<LegacySqliteImportReport>, OperationsError> {
    match fs::symlink_metadata(legacy_sqlite_path) {
        Ok(meta) if !meta.is_file() || meta.file_type().is_symlink() => {
            return Err(OperationsError::Conflict("catalog file kind"));
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(source.into()),
        Ok(_) => {}
    }

    let tx = pg_conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_raw(ADVISORY_LOCK_SQL, [])?;
    let already_imported: Option<i64> = tx
        .query_row_raw(CHECK_IMPORT_SENTINEL_SQL, [], |row| row.get(0))
        .optional()?;
    if already_imported.is_some() {
        tx.commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: destination,
                source,
            })?;
        return Ok(None);
    }

    let source_handle = open_validated_sqlite_source(legacy_sqlite_path, destination)?;
    let Some(source_handle) = source_handle else {
        tx.commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: destination,
                source,
            })?;
        return Ok(None);
    };

    let ordered_tables = topological_table_order(&source_handle.conn, canonical_tables)?;
    toggle_user_triggers(&tx, &ordered_tables, false)?;
    let per_table_rows = copy_all_tables(&source_handle.conn, &tx, &ordered_tables)?;
    toggle_user_triggers(&tx, &ordered_tables, true)?;
    verify_row_count_parity(&tx, &per_table_rows)?;

    let table_count = per_table_rows.len();
    let total_rows: usize = per_table_rows.values().sum();
    let imported_at_ms = now_unix_millis();
    tx.execute_raw(
        INSERT_IMPORT_SENTINEL_SQL,
        pg_db::params![
            1_i64,
            destination.as_bytes(),
            imported_at_ms,
            i64::try_from(table_count).map_err(|_| OperationsError::Bounds("table count"))?,
            i64::try_from(total_rows).map_err(|_| OperationsError::Bounds("row count"))?,
        ],
    )?;
    tx.commit()
        .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
            destination_id: destination,
            source,
        })?;
    Ok(Some(LegacySqliteImportReport {
        table_count,
        total_rows,
        per_table_rows,
    }))
}

struct ValidatedSqliteSource {
    conn: SqliteConnection,
    _temp_dir: Option<TempDirGuard>,
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn open_validated_sqlite_source(
    path: &Path,
    destination: Uuid,
) -> Result<Option<ValidatedSqliteSource>, OperationsError> {
    let conn = SqliteConnection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(map_sqlite_err)?;
    let app_id: i64 = conn
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .map_err(map_sqlite_err)?;
    let user_version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(map_sqlite_err)?;
    let obj_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
            [],
            |row| row.get(0),
        )
        .map_err(map_sqlite_err)?;

    if app_id == 0 && user_version == 0 && obj_count == 0 {
        return Ok(None);
    }
    if app_id != APPLICATION_ID || !(1..=CANONICAL_VERSION).contains(&user_version) {
        return Err(OperationsError::Conflict("foreign catalog"));
    }

    let stored_destination: Vec<u8> = conn
        .query_row(
            "SELECT substr(destination_id,1,17) FROM ops_catalog_identity WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(map_sqlite_err)?;
    if wire::id(stored_destination)? != destination.into_bytes() {
        return Err(OperationsError::Conflict("destination identity"));
    }

    if user_version == CANONICAL_VERSION {
        return Ok(Some(ValidatedSqliteSource {
            conn,
            _temp_dir: None,
        }));
    }

    drop(conn);
    upgrade_legacy_copy(path, user_version).map(Some)
}

fn upgrade_legacy_copy(
    source_path: &Path,
    from_version: i64,
) -> Result<ValidatedSqliteSource, OperationsError> {
    let temp_dir = std::env::temp_dir().join(format!("ops-sqlite-upgrade-{}", Uuid::now_v7()));
    fs::create_dir_all(&temp_dir)?;
    let guard = TempDirGuard(temp_dir.clone());
    let copy_path = temp_dir.join("agent-operations.sqlite3");
    fs::copy(source_path, &copy_path)?;
    copy_optional_sidecar(source_path, &copy_path, "-wal")?;
    copy_optional_sidecar(source_path, &copy_path, "-shm")?;

    let mut conn = SqliteConnection::open(&copy_path).map_err(map_sqlite_err)?;
    conn.pragma_update(None, "foreign_keys", false)
        .map_err(map_sqlite_err)?;
    apply_legacy_sqlite_migrations(&mut conn, from_version)?;
    conn.pragma_update(None, "foreign_keys", true)
        .map_err(map_sqlite_err)?;
    let fk_violation: Option<String> = conn
        .query_row("PRAGMA foreign_key_check", [], |row| row.get(0))
        .map_or_else(
            |err| match err {
                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                other => Err(map_sqlite_err(other)),
            },
            |table: String| Ok(Some(table)),
        )?;
    if fk_violation.is_some() {
        return Err(OperationsError::Corrupt("catalog migration foreign key"));
    }
    Ok(ValidatedSqliteSource {
        conn,
        _temp_dir: Some(guard),
    })
}

fn copy_optional_sidecar(source: &Path, dest: &Path, suffix: &str) -> Result<(), OperationsError> {
    let mut src_os = source.as_os_str().to_os_string();
    src_os.push(suffix);
    let src_sidecar = PathBuf::from(src_os);
    if src_sidecar.is_file() {
        let mut dst_os = dest.as_os_str().to_os_string();
        dst_os.push(suffix);
        fs::copy(&src_sidecar, PathBuf::from(dst_os))?;
    }
    Ok(())
}

fn apply_legacy_sqlite_migrations(
    conn: &mut SqliteConnection,
    from_version: i64,
) -> Result<(), OperationsError> {
    let tx = conn.transaction().map_err(map_sqlite_err)?;
    if from_version <= 1 {
        migrate_sqlite_v1(&tx)?;
    }
    if from_version <= 2 {
        migrate_sqlite_v2(&tx)?;
    }
    if from_version <= 3 {
        migrate_sqlite_v3(&tx)?;
    }
    if from_version <= 4 {
        migrate_sqlite_v4(&tx)?;
    }
    if from_version <= 5 {
        migrate_sqlite_v5(&tx)?;
    }
    if from_version <= 6 {
        migrate_sqlite_v6(&tx)?;
    }
    tx.pragma_update(None, "user_version", CANONICAL_VERSION)
        .map_err(map_sqlite_err)?;
    tx.commit().map_err(map_sqlite_err)
}

fn migrate_sqlite_v1(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    for (_, name, sql) in crate::dag_run::schema::schema_objects() {
        if *name == "ops_dag_run_excluded_models" {
            tx.execute_batch(sql).map_err(map_sqlite_err)?;
        }
    }
    for (_, _, sql) in crate::workspace_model_policy::schema_objects() {
        tx.execute_batch(sql).map_err(map_sqlite_err)?;
    }
    Ok(())
}

fn migrate_sqlite_v2(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    tx.pragma_update(None, "defer_foreign_keys", true)
        .map_err(map_sqlite_err)?;
    tx.execute_batch(
        "CREATE TEMP TABLE ops_team_capacity_events_v2_backup AS \
         SELECT * FROM ops_team_capacity_events; \
         DROP TABLE ops_team_capacity_events;",
    )
    .map_err(map_sqlite_err)?;
    for (_, name, sql) in crate::team_expansion::schema_objects() {
        if name.starts_with("ops_team_capacity_events") {
            tx.execute_batch(sql).map_err(map_sqlite_err)?;
        }
    }
    tx.execute_batch(
        "INSERT INTO ops_team_capacity_events \
         SELECT * FROM ops_team_capacity_events_v2_backup; \
         DROP TABLE ops_team_capacity_events_v2_backup;",
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn migrate_sqlite_v3(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    tx.execute_batch(
        "ALTER TABLE ops_assignment_launch_ledger \
             ADD COLUMN output_capture_closed INTEGER NOT NULL DEFAULT 0 \
                 CHECK(output_capture_closed IN(0,1) \
                     AND (output_capture_closed=0 OR state IN('EXITED','UNKNOWN'))); \
         ALTER TABLE ops_assignment_launch_ledger \
             ADD COLUMN output_capture_truncated INTEGER NOT NULL DEFAULT 0 \
                 CHECK(output_capture_truncated IN(0,1)); \
         ALTER TABLE ops_assignment_launch_ledger \
             ADD COLUMN provider_reported_model TEXT \
                 CHECK(provider_reported_model IS NULL \
                     OR (output_capture_closed=1 AND output_capture_truncated=0 \
                         AND state IN('EXITED','UNKNOWN') \
                         AND length(trim(provider_reported_model))>=1 \
                         AND length(CAST(provider_reported_model AS BLOB)) BETWEEN 1 AND 128));",
    )
    .map_err(map_sqlite_err)
}

fn migrate_sqlite_v4(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    let snapshots_ddl = crate::assignment_execution_snapshot::schema::schema_objects()
        .iter()
        .find(|(kind, name, _)| *kind == "table" && *name == "ops_assignment_execution_snapshots")
        .map(|(_, _, sql)| *sql)
        .ok_or(OperationsError::Corrupt("missing execution snapshot DDL"))?;
    let staging = snapshots_ddl.replacen(
        "CREATE TABLE ops_assignment_execution_snapshots",
        "CREATE TABLE ops_assignment_execution_snapshots__v5",
        1,
    );
    tx.execute_batch(&staging).map_err(map_sqlite_err)?;
    tx.execute_batch(
        "INSERT INTO ops_assignment_execution_snapshots__v5(\
             snapshot_id,request_id,payload_digest,workspace_id,goal_id,dag_revision,node_id,\
             assignment_id,attempt,activity_id,profile_id,profile_revision,resolved_engine,\
             resolved_model,resolved_reasoning,role_prompt_digest,worktree_path,lease_id,\
             lease_revision,lease_expires_at_ms,mcp_grant_token_id,mcp_grant_issued_at_ms,\
             mcp_grant_expires_at_ms,allow_workspace_write,allow_local_shell,allow_network,\
             startup_timeout_ms,execution_timeout_ms,termination_grace_ms,committed_at_ms\
         ) SELECT \
             snapshot_id,request_id,payload_digest,workspace_id,goal_id,dag_revision,node_id,\
             assignment_id,attempt,activity_id,profile_id,profile_revision,resolved_engine,\
             resolved_model,resolved_reasoning,role_prompt_digest,worktree_path,lease_id,\
             lease_revision,lease_expires_at_ms,mcp_grant_token_id,mcp_grant_issued_at_ms,\
             mcp_grant_expires_at_ms,allow_workspace_write,allow_local_shell,allow_network,\
             startup_timeout_ms,execution_timeout_ms,termination_grace_ms,committed_at_ms \
         FROM ops_assignment_execution_snapshots; \
         DROP TABLE ops_assignment_execution_snapshots; \
         ALTER TABLE ops_assignment_execution_snapshots__v5 \
             RENAME TO ops_assignment_execution_snapshots;",
    )
    .map_err(map_sqlite_err)?;
    for (kind, name, sql) in crate::assignment_execution_snapshot::schema::schema_objects() {
        if *kind == "trigger" && name.starts_with("ops_assignment_execution_snapshots_") {
            tx.execute_batch(sql).map_err(map_sqlite_err)?;
        }
    }
    Ok(())
}

fn migrate_sqlite_v5(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    tx.execute_batch(
        "DROP TRIGGER IF EXISTS ops_team_create_roster_insert_closed;\
         DROP TRIGGER IF EXISTS ops_team_member_events_insert_closed;\
         DROP TABLE IF EXISTS ops_team_create_source_legacy;\
         DROP TABLE IF EXISTS ops_team_expansion_workspace_hold_bindings;\
         DROP TABLE IF EXISTS ops_team_expansion_legacy_slot_recoveries;\
         DROP TABLE IF EXISTS ops_team_expansion_workspace_hold_pre_hold_decisions;\
         DROP TABLE IF EXISTS ops_leadership_work_exchanges;\
         DROP TABLE IF EXISTS ops_legacy_adoptions;\
         DROP TABLE IF EXISTS ops_home_acceptance_work_reservations;\
         DROP TABLE IF EXISTS ops_home_acceptance_resolutions;\
         DROP TABLE IF EXISTS ops_home_acceptance_admissions;\
         DROP TABLE IF EXISTS ops_home_acceptance_intents;\
         DROP TABLE IF EXISTS ops_leadership_work_roster_sessions;\
         DROP TABLE IF EXISTS ops_leadership_work_roster_barriers;\
         DROP TABLE IF EXISTS ops_leadership_work_rosters;\
         DROP TABLE IF EXISTS ops_binding_rejection_attempt_resolutions;\
         DROP TABLE IF EXISTS ops_agent_provision_uncertainty_retirements;\
         DROP TABLE IF EXISTS ops_agent_provision_failures;\
         DROP TABLE IF EXISTS ops_agent_provision_operations;\
         DROP TABLE IF EXISTS ops_agent_request_fulfillments;\
         DROP TABLE IF EXISTS ops_agent_request_resolutions;\
         DROP TABLE IF EXISTS ops_provider_message_unknown_isolations;\
         DROP TABLE IF EXISTS ops_governance_invitations;\
         DROP TABLE IF EXISTS ops_provider_message_outbox;\
         DROP TABLE IF EXISTS ops_provider_message_routes;",
    )
    .map_err(map_sqlite_err)?;
    for (kind, name, sql) in crate::team_create_source::schema_objects() {
        if *kind == "trigger"
            && (*name == "ops_team_create_roster_insert_closed"
                || *name == "ops_team_member_events_insert_closed")
        {
            tx.execute_batch(sql).map_err(map_sqlite_err)?;
        }
    }
    Ok(())
}

fn migrate_sqlite_v6(tx: &rusqlite::Transaction<'_>) -> Result<(), OperationsError> {
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='ops_dag_run_execution_plans')",
            [],
            |row| row.get(0),
        )
        .map_err(map_sqlite_err)?;
    if !exists {
        for (kind, name, sql) in crate::dag_run::schema::schema_objects() {
            if *kind == "table" && *name == "ops_dag_run_execution_plans" {
                tx.execute_batch(sql).map_err(map_sqlite_err)?;
            }
        }
    }
    tx.execute(
        "INSERT OR IGNORE INTO ops_dag_run_execution_plans(\
             dag_run_id,execution_plan,staffing_policy,created_at_ms\
         ) SELECT dag_run_id, 'GRAPH', 'AUTO', created_at_ms FROM ops_dag_runs",
        [],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn topological_table_order(
    sqlite: &SqliteConnection,
    canonical_tables: &[&str],
) -> Result<Vec<String>, OperationsError> {
    let canonical_set: BTreeSet<String> = canonical_tables
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let mut dependents: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut in_degree: BTreeMap<String, usize> = BTreeMap::new();
    for table in &canonical_set {
        dependents.insert(table.clone(), BTreeSet::new());
        in_degree.insert(table.clone(), 0);
    }

    for table in &canonical_set {
        let parents = sqlite_fk_parents(sqlite, table)?;
        for parent in parents {
            if parent != *table
                && canonical_set.contains(&parent)
                && dependents.entry(parent).or_default().insert(table.clone())
                && let Some(deg) = in_degree.get_mut(table)
            {
                *deg += 1;
            }
        }
    }

    let mut ready: VecDeque<String> = in_degree
        .iter()
        .filter(|&(_, deg)| *deg == 0)
        .map(|(name, _)| name.clone())
        .collect();
    let mut ordered = Vec::with_capacity(canonical_set.len());

    while let Some(table) = ready.pop_front() {
        ordered.push(table.clone());
        if let Some(children) = dependents.get(&table) {
            for child in children {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        ready.push_back(child.clone());
                    }
                }
            }
        }
    }
    if ordered.len() != canonical_set.len() {
        for table in &canonical_set {
            if !ordered.contains(table) {
                ordered.push(table.clone());
            }
        }
    }
    Ok(ordered)
}

fn sqlite_fk_parents(
    sqlite: &SqliteConnection,
    table: &str,
) -> Result<BTreeSet<String>, OperationsError> {
    ensure_safe_ident(table)?;
    let mut pragma = String::from("PRAGMA foreign_key_list(");
    pragma.push_str(table);
    pragma.push(')');
    let mut stmt = sqlite.prepare(&pragma).map_err(map_sqlite_err)?;
    let mut rows = stmt.query([]).map_err(map_sqlite_err)?;
    let mut parents = BTreeSet::new();
    while let Some(row) = rows.next().map_err(map_sqlite_err)? {
        let parent: String = row.get(2).map_err(map_sqlite_err)?;
        parents.insert(parent);
    }
    Ok(parents)
}

fn toggle_user_triggers(
    tx: &pg_db::Transaction<'_>,
    tables: &[String],
    enable: bool,
) -> Result<(), OperationsError> {
    let verb = if enable {
        " ENABLE TRIGGER USER"
    } else {
        " DISABLE TRIGGER USER"
    };
    for table in tables {
        ensure_safe_ident(table)?;
        let mut sql = String::from("ALTER TABLE ");
        sql.push_str(table);
        sql.push_str(verb);
        tx.execute_batch_raw(&sql)?;
    }
    Ok(())
}

fn copy_all_tables(
    sqlite: &SqliteConnection,
    tx: &pg_db::Transaction<'_>,
    ordered_tables: &[String],
) -> Result<BTreeMap<String, usize>, OperationsError> {
    let mut counts = BTreeMap::new();
    for table in ordered_tables {
        let copied = copy_single_table(sqlite, tx, table)?;
        counts.insert(table.clone(), copied);
    }
    Ok(counts)
}

fn copy_single_table(
    sqlite: &SqliteConnection,
    tx: &pg_db::Transaction<'_>,
    table: &str,
) -> Result<usize, OperationsError> {
    ensure_safe_ident(table)?;
    let columns = sqlite_table_columns(sqlite, table)?;
    if columns.is_empty() {
        if PG_ONLY_OPTIONAL_TABLES.contains(&table) {
            return Ok(0);
        }
        return Err(OperationsError::Corrupt("legacy sqlite table missing"));
    }

    let select_sql = build_sqlite_select_sql(table, &columns)?;
    let insert_sql = build_pg_insert_sql(table, &columns, table == "ops_catalog_identity");

    let mut stmt = sqlite.prepare(&select_sql).map_err(map_sqlite_err)?;
    let mut rows = stmt.query([]).map_err(map_sqlite_err)?;
    let mut row_count = 0_usize;
    while let Some(row) = rows.next().map_err(map_sqlite_err)? {
        let mut params = Vec::with_capacity(columns.len());
        for col_idx in 0..columns.len() {
            let value = row.get_ref(col_idx).map_err(map_sqlite_err)?;
            params.push(sqlite_value_to_pg_param(value));
        }
        tx.execute_raw(&insert_sql, params)?;
        row_count += 1;
    }
    Ok(row_count)
}

fn sqlite_table_columns(
    sqlite: &SqliteConnection,
    table: &str,
) -> Result<Vec<String>, OperationsError> {
    ensure_safe_ident(table)?;
    let mut pragma = String::from("PRAGMA table_info(");
    pragma.push_str(table);
    pragma.push(')');
    let mut stmt = sqlite.prepare(&pragma).map_err(map_sqlite_err)?;
    let mut rows = stmt.query([]).map_err(map_sqlite_err)?;
    let mut columns = Vec::new();
    while let Some(row) = rows.next().map_err(map_sqlite_err)? {
        let col_name: String = row.get(1).map_err(map_sqlite_err)?;
        ensure_safe_ident(&col_name)?;
        columns.push(col_name);
    }
    Ok(columns)
}

fn build_sqlite_select_sql(table: &str, columns: &[String]) -> Result<String, OperationsError> {
    ensure_safe_ident(table)?;
    let mut sql = String::from("SELECT ");
    for (idx, col) in columns.iter().enumerate() {
        ensure_safe_ident(col)?;
        if idx > 0 {
            sql.push(',');
        }
        sql.push_str(col);
    }
    sql.push_str(" FROM ");
    sql.push_str(table);
    sql.push_str(" ORDER BY rowid ASC");
    Ok(sql)
}

fn build_pg_insert_sql(table: &str, columns: &[String], ignore_conflict: bool) -> String {
    let mut sql = String::from("INSERT INTO ");
    sql.push_str(table);
    sql.push('(');
    for (idx, col) in columns.iter().enumerate() {
        if idx > 0 {
            sql.push(',');
        }
        sql.push_str(col);
    }
    sql.push_str(") VALUES(");
    for idx in 0..columns.len() {
        if idx > 0 {
            sql.push(',');
        }
        let _ = write!(sql, "${}", idx + 1);
    }
    sql.push(')');
    if ignore_conflict {
        sql.push_str(" ON CONFLICT DO NOTHING");
    }
    sql
}

fn verify_row_count_parity(
    tx: &pg_db::Transaction<'_>,
    expected_counts: &BTreeMap<String, usize>,
) -> Result<(), OperationsError> {
    for (table, expected) in expected_counts {
        ensure_safe_ident(table)?;
        let mut sql = String::from("SELECT COUNT(*) FROM ");
        sql.push_str(table);
        let actual: i64 = tx.query_row_raw(&sql, [], |row| row.get(0))?;
        if usize::try_from(actual).ok() != Some(*expected) {
            return Err(OperationsError::Corrupt(
                "legacy sqlite import row count parity",
            ));
        }
    }
    Ok(())
}

fn sqlite_value_to_pg_param(value: ValueRef<'_>) -> PgParam {
    match value {
        ValueRef::Null => PgParam::Null(None),
        ValueRef::Integer(v) => PgParam::Int(v),
        ValueRef::Real(v) => PgParam::Float(v),
        ValueRef::Text(bytes) => PgParam::Text(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => PgParam::Blob(bytes.to_vec()),
    }
}

fn ensure_safe_ident(ident: &str) -> Result<(), OperationsError> {
    if ident.is_empty()
        || !ident
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(OperationsError::Corrupt("invalid SQL identifier"));
    }
    Ok(())
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "used directly as a Result::map_err callback for rusqlite::Error"
)]
fn map_sqlite_err(error: rusqlite::Error) -> OperationsError {
    OperationsError::Database(pg_db::Error::LegacySqlite(error.to_string()))
}

fn now_unix_millis() -> i64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis());
    i64::try_from(millis).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OperationsCatalog;
    use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;

    fn sqlite_table_row_counts(
        sqlite_path: &Path,
        tables: &[&str],
    ) -> Result<BTreeMap<String, usize>, Box<dyn std::error::Error>> {
        let conn =
            SqliteConnection::open_with_flags(sqlite_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut counts = BTreeMap::new();
        for table in tables {
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                rusqlite::params![*table],
                |row| row.get(0),
            )?;
            if !exists && PG_ONLY_OPTIONAL_TABLES.contains(table) {
                counts.insert((*table).to_owned(), 0);
                continue;
            }
            let sql = format!("SELECT COUNT(*) FROM {table}");
            let count: i64 = conn.query_row(&sql, [], |row| row.get(0))?;
            counts.insert((*table).to_owned(), usize::try_from(count)?);
        }
        Ok(counts)
    }

    #[test]
    fn legacy_sqlite_import_is_atomic_exact_and_idempotent()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("ops-sqlite-import-test-{}", Uuid::now_v7()));
        fs::create_dir_all(&dir)?;
        let _guard = TempDirGuard(dir.clone());
        let sqlite_path = dir.join("agent-operations.sqlite3");
        let dest = Uuid::now_v7();

        let sqlite = SqliteConnection::open(&sqlite_path)?;
        sqlite.pragma_update(None, "application_id", APPLICATION_ID)?;
        sqlite.pragma_update(None, "user_version", CANONICAL_VERSION)?;
        for (_, _, ddl) in crate::catalog::canonical_schema_objects() {
            sqlite.execute_batch(&ddl)?;
        }
        sqlite.execute(
            "INSERT INTO ops_catalog_identity(singleton, destination_id) VALUES(1, ?1)",
            rusqlite::params![dest.as_bytes().as_slice()],
        )?;
        let workspace_id = Uuid::from_u128(0xABCD_0001);
        let migration_id = Uuid::from_u128(0xABCD_0003);
        let msg_id = Uuid::from_u128(0xABCD_0002);
        sqlite.execute(
            "INSERT INTO ops_imports(\
                migration_id,workspace_id,destination_id,source_revision,phase,\
                next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest\
             ) VALUES(?1,?2,?3,1,2,NULL,5,0,?4,5,?4)",
            rusqlite::params![
                migration_id.as_bytes().as_slice(),
                workspace_id.as_bytes().as_slice(),
                dest.as_bytes().as_slice(),
                [0_u8; 32].as_slice(),
            ],
        )?;
        sqlite.execute(
            "INSERT INTO ops_workspace_messages(\
                message_id,workspace_id,channel_kind,author_kind,author_display_name,\
                origin_kind,body,sequence,submitted_at_ms\
             ) VALUES(?1,?2,0,0,'Operator',0,'migrated from sqlite',1,1234)",
            rusqlite::params![
                msg_id.as_bytes().as_slice(),
                workspace_id.as_bytes().as_slice()
            ],
        )?;
        drop(sqlite);
        let before_bytes = fs::read(&sqlite_path)?;

        let schema = TestPostgresSchema::create()?;
        let (catalog, first_report) = OperationsCatalog::open_postgres_with_legacy_sqlite_report(
            schema.database_url(),
            Some(&sqlite_path),
            dest,
        )?;
        let report = first_report.ok_or("expected initial legacy sqlite import report")?;
        assert_eq!(report.table_count, 189);
        assert_eq!(report.total_rows, 3);
        assert_eq!(report.per_table_rows.get("ops_catalog_identity"), Some(&1));
        assert_eq!(report.per_table_rows.get("ops_imports"), Some(&1));
        assert_eq!(
            report.per_table_rows.get("ops_workspace_messages"),
            Some(&1)
        );
        let page = catalog.read_workspace_messages(
            forge_domain::WorkspaceId::from_uuid(workspace_id),
            crate::MessageReadScope::Channel(crate::MessageChannel::Workspace),
            None,
            10,
        )?;
        assert_eq!(page.messages().len(), 1);
        assert_eq!(page.messages()[0].message_id(), msg_id);
        assert_eq!(page.messages()[0].body(), "migrated from sqlite");
        drop(catalog);

        let (_reopened, second_report) =
            OperationsCatalog::open_postgres_with_legacy_sqlite_report(
                schema.database_url(),
                Some(&sqlite_path),
                dest,
            )?;
        assert!(second_report.is_none());
        assert_eq!(fs::read(&sqlite_path)?, before_bytes);
        Ok(())
    }

    #[test]
    #[ignore = "reads read-only copy of local operator live agent-operations.sqlite3"]
    fn live_copy_dry_run_parity_proof() -> Result<(), Box<dyn std::error::Error>> {
        let live_dir = Path::new("/Users/imhaneul/.heterarchy/runtime/state/orchestration");
        let live_sqlite = live_dir.join("agent-operations.sqlite3");
        let live_dest_path = live_dir.join("agent-operations-destination");
        let dest_bytes = fs::read(&live_dest_path)?;
        let destination = Uuid::from_slice(&dest_bytes)?;

        let scratch_dir = PathBuf::from("/Volumes/256.SSD/RustBuild/tmp")
            .join(format!("ops-live-dry-run-{}", Uuid::now_v7()));
        fs::create_dir_all(&scratch_dir)?;
        let _guard = TempDirGuard(scratch_dir.clone());
        let copy_path = scratch_dir.join("agent-operations.sqlite3");
        fs::copy(&live_sqlite, &copy_path)?;
        copy_optional_sidecar(&live_sqlite, &copy_path, "-wal")?;
        copy_optional_sidecar(&live_sqlite, &copy_path, "-shm")?;

        let tables = crate::catalog::canonical_table_names();
        let expected = sqlite_table_row_counts(&copy_path, &tables)?;
        let expected_total: usize = expected.values().sum();

        let schema = TestPostgresSchema::create()?;
        let (catalog, first_report) = OperationsCatalog::open_postgres_with_legacy_sqlite_report(
            schema.database_url(),
            Some(&copy_path),
            destination,
        )?;
        let report = first_report.ok_or("expected live dry-run import report")?;
        assert_eq!(report.table_count, tables.len());
        assert_eq!(report.total_rows, expected_total);
        assert_eq!(report.per_table_rows, expected);
        drop(catalog);

        let (_reopened, second_report) =
            OperationsCatalog::open_postgres_with_legacy_sqlite_report(
                schema.database_url(),
                Some(&copy_path),
                destination,
            )?;
        assert!(second_report.is_none());

        eprintln!(
            "LIVE_DRY_RUN_PARITY_OK: tables={} total_rows={} non_empty_tables={}",
            report.table_count,
            report.total_rows,
            report.per_table_rows.values().filter(|&&c| c > 0).count()
        );
        for (table, count) in &report.per_table_rows {
            if *count > 0 {
                eprintln!("  {table}: {count}");
            }
        }
        Ok(())
    }
}
