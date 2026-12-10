//! Catalog identity, normalized canonical schema and durable import progress.

mod sql;

use crate::operational_messages;
use crate::pg_db::{self, Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::sqlite_import::{
    LEGACY_SQLITE_IMPORTS_TABLE_SQL, LegacySqliteImportReport, maybe_import_legacy_sqlite,
};
use crate::{
    OperationsError, activation, agent_request, approval, binding_rejection, cursor, departure,
    effect_binding, effect_fact, election_subject, events, inbox, leadership, members, membership,
    node_team, presence, registration, replacement_registration, session_replacement, teams, wire,
    work_credit, work_credit_subject, workspace_participation,
};
use forge_domain::WorkspaceId;
use forge_wire::persistence::{
    AgentOperationsExportCursor as Cursor, AgentOperationsFreeze, AgentOperationsFreezeState,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const APPLICATION_ID: i64 = 0x484F_4F50;
const SCHEMA_COMPONENT: &str = "agent_operations";
const SCHEMA_VERSION_I32: i32 = 7;

/// Single canonical schema version for the Operations catalog.
pub const OPERATIONS_SCHEMA_VERSION: i64 = 7;
pub(crate) const VERSION: i64 = OPERATIONS_SCHEMA_VERSION;

use sql::{
    ADVISORY_LOCK_SQL, COUNT_OPS_SCHEMA_OBJECTS_SQL, EXISTS_ACTIVE_WORKSPACE_IMPORT_SQL,
    IDENTITY_SQL, IMPORT_INDEX_SQL, IMPORTS_SQL, INSERT_CATALOG_IDENTITY_SQL, INSERT_IMPORT_SQL,
    LIST_OPS_SCHEMA_OBJECTS_SQL, PAGES_SQL, PROBE_CATALOG_SQL, SCHEMA_MIGRATIONS_EXISTS_SQL,
    SCHEMA_MIGRATIONS_TABLE_SQL, SELECT_CATALOG_DESTINATION_SQL, SELECT_IMPORT_PROGRESS_SQL,
    SELECT_SCHEMA_VERSION_SQL, SELECT_VERIFIED_IMPORT_MIGRATION_SQL, UPSERT_SCHEMA_VERSION_SQL,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportPhase {
    Importing,
    Imported,
    Verified,
    Aborted,
}

impl ImportPhase {
    pub(crate) fn decode(value: i64) -> Result<Self, OperationsError> {
        match value {
            0 => Ok(Self::Importing),
            1 => Ok(Self::Imported),
            2 => Ok(Self::Verified),
            3 => Ok(Self::Aborted),
            _ => Err(OperationsError::Corrupt("import phase")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportProgress {
    pub(crate) migration: Uuid,
    pub(crate) workspace: WorkspaceId,
    pub(crate) destination: Uuid,
    pub(crate) source_revision: u64,
    pub(crate) phase: ImportPhase,
    pub(crate) next: Option<Cursor>,
    pub(crate) pages: u64,
    pub(crate) records: u64,
    pub(crate) digest: [u8; 32],
    pub(crate) verified_pages: u64,
    pub(crate) verify_digest: [u8; 32],
}

impl ImportProgress {
    #[must_use]
    pub const fn migration_id(&self) -> Uuid {
        self.migration
    }

    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace
    }

    #[must_use]
    pub const fn destination_id(&self) -> Uuid {
        self.destination
    }

    #[must_use]
    pub const fn source_revision(&self) -> u64 {
        self.source_revision
    }

    #[must_use]
    pub const fn phase(&self) -> ImportPhase {
        self.phase
    }

    #[must_use]
    pub const fn next_cursor(&self) -> Option<Cursor> {
        self.next
    }

    #[must_use]
    pub const fn page_count(&self) -> u64 {
        self.pages
    }

    #[must_use]
    pub const fn record_count(&self) -> u64 {
        self.records
    }

    #[must_use]
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    #[must_use]
    pub const fn verified_pages(&self) -> u64 {
        self.verified_pages
    }

    #[must_use]
    pub const fn verify_digest(&self) -> [u8; 32] {
        self.verify_digest
    }
}

/// Single-owner synchronous persistence; place it on an owned bounded worker.
pub struct OperationsCatalog {
    pub(super) connection: Connection,
    pub(super) destination: Uuid,
}

impl OperationsCatalog {
    /// Open this destination's authoritative PostgreSQL catalog without legacy
    /// SQLite import.
    ///
    /// # Errors
    /// Rejects nil destinations, invalid URLs, foreign or damaged catalogs,
    /// mismatched destination identities, and PostgreSQL storage failures.
    pub fn open_postgres(database_url: &str, destination: Uuid) -> Result<Self, OperationsError> {
        Self::open_postgres_with_legacy_sqlite(database_url, None, destination)
    }

    /// Open this destination's authoritative PostgreSQL catalog, performing a
    /// one-time atomic zero-loss import from `legacy_sqlite_path` if that file
    /// exists on disk and has not yet been imported.
    ///
    /// # Errors
    /// Rejects nil destinations, invalid URLs, foreign or damaged legacy or
    /// PostgreSQL catalogs, mismatched destinations, and storage failures.
    pub fn open_postgres_with_legacy_sqlite(
        database_url: &str,
        legacy_sqlite_path: Option<&Path>,
        destination: Uuid,
    ) -> Result<Self, OperationsError> {
        Self::open_postgres_with_legacy_sqlite_report(database_url, legacy_sqlite_path, destination)
            .map(|(catalog, _)| catalog)
    }

    /// Open this destination's authoritative PostgreSQL catalog and return any
    /// one-time legacy SQLite import parity report.
    ///
    /// # Errors
    /// Rejects nil destinations, invalid URLs, foreign or damaged catalogs,
    /// mismatched destination identities, parity mismatches, and storage errors.
    pub fn open_postgres_with_legacy_sqlite_report(
        database_url: &str,
        legacy_sqlite_path: Option<&Path>,
        destination: Uuid,
    ) -> Result<(Self, Option<LegacySqliteImportReport>), OperationsError> {
        if destination.is_nil() {
            return Err(OperationsError::Conflict("catalog identity/path"));
        }
        let connection = Connection::open_postgres(database_url)?;
        open_initialized_postgres(connection, legacy_sqlite_path, destination)
    }

    /// Open an already-initialized PostgreSQL Operations catalog in read-only
    /// mode without creating tables, migrating schemas, or importing legacy files.
    ///
    /// # Errors
    /// Rejects nil destinations, invalid URLs, uninitialized or non-current
    /// schema versions, destination mismatches, and damaged schemas.
    pub fn open_existing_postgres_read_only(
        database_url: &str,
        destination: Uuid,
    ) -> Result<Self, OperationsError> {
        if destination.is_nil() {
            return Err(OperationsError::Conflict("catalog identity/path"));
        }
        let connection = Connection::open_postgres_read_only(database_url)?;
        validate_existing_postgres_read_only(&connection, destination)?;
        Ok(Self {
            connection,
            destination,
        })
    }

    /// Open this destination's catalog mapped to an isolated PostgreSQL test
    /// schema keyed by `path`, automatically importing any existing legacy
    /// SQLite file at `path`.
    ///
    /// # Errors
    /// Rejects invalid/symlink paths, nil destinations, foreign or damaged
    /// catalogs, mismatched destination identities, and storage failures.
    pub fn open(path: &Path, destination: Uuid) -> Result<Self, OperationsError> {
        validate_catalog_path(path, destination, false)?;
        let parent = path.parent().filter(|dir| dir.is_dir()).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "catalog parent directory missing",
            )
        })?;
        let _ = parent;
        let schema = pg_db::registry::get_or_create_schema_for_path(path)?;
        let url = schema.database_url().to_owned();
        let connection =
            Connection::open_postgres_with_keepalive(&url, "pg-operations-test", Some(schema))?;
        let (catalog, _) = open_initialized_postgres(connection, Some(path), destination)?;
        Ok(catalog)
    }

    /// Open an existing path-mapped PostgreSQL catalog in read-only mode
    /// without creating or mutating any schema state.
    ///
    /// # Errors
    /// Rejects missing/non-regular/symlink paths, uninitialized or non-current
    /// catalogs, mismatched destinations, and storage failures.
    pub fn open_existing_read_only(
        path: &Path,
        destination: Uuid,
    ) -> Result<Self, OperationsError> {
        if !path.is_absolute() || destination.is_nil() {
            return Err(OperationsError::Conflict("catalog identity/path"));
        }
        match std::fs::symlink_metadata(path) {
            Ok(metadata) if !metadata.is_file() || metadata.file_type().is_symlink() => {
                return Err(OperationsError::Conflict("catalog file kind"));
            }
            Ok(_) | Err(_) => {}
        }
        let Some(schema) = pg_db::registry::lookup_schema_for_path(path) else {
            return match std::fs::symlink_metadata(path) {
                Ok(_) => Err(OperationsError::Conflict("catalog migration required")),
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                    Err(OperationsError::Conflict("catalog path"))
                }
                Err(source) => Err(source.into()),
            };
        };
        let url = schema.database_url().to_owned();
        let connection = Connection::open_postgres_read_only_with_keepalive(
            &url,
            "pg-operations-ro",
            Some(schema),
        )?;
        validate_existing_postgres_read_only(&connection, destination)?;
        Ok(Self {
            connection,
            destination,
        })
    }

    #[must_use]
    pub const fn destination_id(&self) -> Uuid {
        self.destination
    }

    /// Perform a lightweight `SELECT 1` database round-trip proving this
    /// operations catalog's PostgreSQL worker is live.
    ///
    /// # Errors
    /// Returns storage or transport errors when the catalog worker cannot
    /// execute a query.
    pub fn probe(&self) -> Result<(), OperationsError> {
        let value: i64 = self
            .connection
            .query_row_raw(PROBE_CATALOG_SQL, [], |row| row.get(0))?;
        if value == 1 {
            Ok(())
        } else {
            Err(OperationsError::Conflict("catalog probe"))
        }
    }

    #[doc(hidden)]
    pub fn backend_pid(&self) -> Result<i32, OperationsError> {
        self.connection.backend_pid().map_err(Into::into)
    }

    /// Returns whether agent-initiated recall elections are currently admitted (`INV-R5`).
    ///
    /// Stored connection-locally so every new connection fails closed (`false`) by default.
    ///
    /// # Errors
    /// Never fails for the connection-local gate flag.
    pub fn agent_recall_runtime_enabled(&self) -> Result<bool, OperationsError> {
        Ok(self.connection.agent_recall_runtime_enabled())
    }

    /// Toggle the `INV-R5` recall admission gate on this catalog connection.
    ///
    /// # Errors
    /// Never fails for the connection-local gate flag.
    pub fn set_agent_recall_runtime_enabled(
        &mut self,
        enabled: bool,
    ) -> Result<(), OperationsError> {
        self.connection.set_agent_recall_runtime_enabled(enabled);
        Ok(())
    }

    /// Read durable import progress for one migration identity.
    ///
    /// # Errors
    /// Rejects malformed stored progress and database read failures.
    pub fn progress(&self, migration: Uuid) -> Result<Option<ImportProgress>, OperationsError> {
        load_progress(&self.connection, migration)
    }

    /// Read the unique active, verified import for an exact Workspace.
    /// Historical aborted imports are excluded by the same ownership boundary
    /// enforced by the catalog's unique active-Workspace index.
    ///
    /// # Errors
    /// Rejects invalid identities, corrupt progress and storage/readback failure.
    pub fn verified_workspace_import(
        &self,
        workspace: WorkspaceId,
    ) -> Result<Option<ImportProgress>, OperationsError> {
        if workspace.into_uuid().is_nil() {
            return Err(OperationsError::Bounds("verified import Workspace"));
        }
        let tx = self.connection.unchecked_transaction()?;
        let migration = tx
            .query_row(
                SELECT_VERIFIED_IMPORT_MIGRATION_SQL,
                params![
                    workspace.into_uuid().as_bytes(),
                    self.destination.as_bytes()
                ],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        let progress = migration
            .map(|bytes| {
                let migration = Uuid::from_bytes(wire::id(bytes)?);
                load_progress(&tx, migration)?
                    .ok_or(OperationsError::Corrupt("verified import disappeared"))
            })
            .transpose()?;
        if progress.as_ref().is_some_and(|row| {
            row.phase() != ImportPhase::Verified
                || row.workspace_id() != workspace
                || row.destination_id() != self.destination
        }) {
            return Err(OperationsError::Corrupt(
                "verified import Workspace identity",
            ));
        }
        commit_read(tx, self.destination)?;
        Ok(progress)
    }

    /// Start or resume import under a real frozen source identity. This never activates it.
    ///
    /// # Errors
    /// Rejects a released or foreign source, conflicting ownership and uncertain database commits.
    pub fn prepare(
        &mut self,
        source: &AgentOperationsFreeze,
    ) -> Result<ImportProgress, OperationsError> {
        if source.state() != AgentOperationsFreezeState::Frozen
            || source.destination_id() != self.destination
        {
            return Err(OperationsError::Conflict("source freeze/destination"));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = load_progress(&tx, source.migration_id())? {
            if existing.workspace != source.workspace_id()
                || existing.destination != source.destination_id()
                || existing.source_revision != source.revision()
            {
                return Err(OperationsError::Conflict("import identity"));
            }
            return Ok(existing);
        }
        let occupied: bool = tx.query_row(
            EXISTS_ACTIVE_WORKSPACE_IMPORT_SQL,
            params![source.workspace_id().into_uuid().as_bytes()],
            |r| r.get(0),
        )?;
        if occupied {
            return Err(OperationsError::Conflict("workspace import owner"));
        }
        if crate::organization::is_registered_organization(&tx, source.workspace_id())? {
            return Err(OperationsError::Conflict(
                "workspace identity is a native organization",
            ));
        }
        tx.execute(
            INSERT_IMPORT_SQL,
            params![
                source.migration_id().as_bytes(),
                source.workspace_id().into_uuid().as_bytes(),
                source.destination_id().as_bytes(),
                signed(source.revision())?,
                cursor::encode(Cursor::default())?,
                [0u8; 32].as_slice()
            ],
        )?;
        let result = load_progress(&tx, source.migration_id())?
            .ok_or(OperationsError::Corrupt("import insert"))?;
        commit(tx, source.migration_id())?;
        Ok(result)
    }
}

impl OperationsCatalog {
    /// Create a scoped Team and preserve exact creator provenance.
    ///
    /// # Errors
    /// Rejects invalid scope, replay conflicts, bounds and unconfirmed commits.
    pub fn create_team(
        &mut self,
        command: crate::TeamCreateCommand,
    ) -> Result<crate::TeamMutationRecord, OperationsError> {
        teams::create_team(&mut self.connection, command)
    }

    /// Read one exact durable Team mutation, including legacy unformed results.
    /// Reading neither repeats the mutation nor assigns missing historical roles.
    ///
    /// # Errors
    /// Rejects invalid scope, unverified Workspace and corrupt stored receipts.
    pub fn team_mutation(
        &self,
        workspace_id: WorkspaceId,
        team_id: Uuid,
        request_id: Uuid,
    ) -> Result<Option<crate::TeamMutationRecord>, OperationsError> {
        teams::read_team_mutation(&self.connection, workspace_id, team_id, request_id)
    }

    /// Join the authenticated logical participant to one exact Team revision.
    ///
    /// # Errors
    /// Rejects non-participants, stale scope, conflicts and storage failures.
    pub fn join_team(
        &mut self,
        command: crate::TeamJoinCommand,
    ) -> Result<crate::TeamMutationRecord, OperationsError> {
        teams::join_team(&mut self.connection, command)
    }

    /// Leave a Team while retaining the membership audit trail.
    ///
    /// # Errors
    /// Rejects invalid membership, stale revision, conflicts and storage failures.
    pub fn leave_team(
        &mut self,
        command: crate::TeamLeaveCommand,
    ) -> Result<crate::TeamMutationRecord, OperationsError> {
        teams::leave_team(&mut self.connection, command)
    }

    /// Retire a Team through the trusted local operator boundary.
    ///
    /// # Errors
    /// Rejects unauthorized actors, stale revisions and storage failures.
    pub fn retire_team(
        &mut self,
        command: crate::TeamRetireCommand,
    ) -> Result<crate::TeamMutationRecord, OperationsError> {
        teams::retire_team(&mut self.connection, command)
    }

    /// Read one exact Workspace-scoped Team.
    ///
    /// # Errors
    /// Rejects malformed identity and corrupt or unavailable storage.
    pub fn team(
        &self,
        workspace_id: WorkspaceId,
        team_id: Uuid,
    ) -> Result<Option<crate::TeamRecord>, OperationsError> {
        teams::read_team(&self.connection, workspace_id, team_id)
    }

    /// Read a bounded Team prefix with explicit truncation.
    ///
    /// # Errors
    /// Rejects invalid limits and corrupt or unavailable storage.
    pub fn teams(
        &self,
        workspace_id: WorkspaceId,
        limit: u32,
    ) -> Result<crate::TeamReadSet<crate::TeamRecord>, OperationsError> {
        teams::list_teams(&self.connection, workspace_id, limit)
    }

    /// Read logical Team memberships without multiplying Runtime Sessions.
    ///
    /// # Errors
    /// Rejects wrong Team scope, invalid limits and storage failures.
    pub fn team_members(
        &self,
        workspace_id: WorkspaceId,
        team_id: Uuid,
        limit: u32,
    ) -> Result<crate::TeamReadSet<crate::TeamMemberRecord>, OperationsError> {
        teams::list_team_members(&self.connection, workspace_id, team_id, limit)
    }

    /// Count the current JOINED members per Team for one Workspace in a
    /// single bounded read.
    ///
    /// # Errors
    /// Rejects wrong Workspace scope and storage failures.
    pub fn team_member_counts(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<std::collections::HashMap<Uuid, u64>, OperationsError> {
        teams::team_member_counts(&self.connection, workspace_id)
    }
}

fn validate_catalog_path(
    path: &Path,
    destination: Uuid,
    existing_only: bool,
) -> Result<(), OperationsError> {
    if !path.is_absolute() || destination.is_nil() {
        return Err(OperationsError::Conflict("catalog identity/path"));
    }
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() || metadata.file_type().is_symlink() => {
            Err(OperationsError::Conflict("catalog file kind"))
        }
        Err(source) if existing_only && source.kind() == std::io::ErrorKind::NotFound => {
            Err(OperationsError::Conflict("catalog path"))
        }
        Err(source) if existing_only => Err(source.into()),
        Ok(_) | Err(_) => Ok(()),
    }
}

fn open_initialized_postgres(
    mut connection: Connection,
    legacy_sqlite_path: Option<&Path>,
    destination: Uuid,
) -> Result<(OperationsCatalog, Option<LegacySqliteImportReport>), OperationsError> {
    connection.busy_timeout(std::time::Duration::from_secs(5))?;
    initialize_catalog(&mut connection, destination)?;
    let report = if let Some(path) = legacy_sqlite_path {
        let tables = canonical_table_names();
        maybe_import_legacy_sqlite(&mut connection, path, destination, &tables)?
    } else {
        None
    };
    validate_schema(&connection)?;
    Ok((
        OperationsCatalog {
            connection,
            destination,
        },
        report,
    ))
}

fn validate_existing_postgres_read_only(
    connection: &Connection,
    destination: Uuid,
) -> Result<(), OperationsError> {
    let migrations_exists: bool =
        connection.query_row_raw(SCHEMA_MIGRATIONS_EXISTS_SQL, [], |row| row.get(0))?;
    if !migrations_exists {
        return Err(OperationsError::Conflict("catalog migration required"));
    }
    let version: Option<i64> = connection
        .query_row_raw(
            SELECT_SCHEMA_VERSION_SQL,
            params![SCHEMA_COMPONENT],
            |row| row.get(0),
        )
        .optional()?;
    match version {
        None => return Err(OperationsError::Conflict("catalog migration required")),
        Some(v) if v < VERSION => {
            return Err(OperationsError::Conflict("catalog migration required"));
        }
        Some(v) if v > VERSION => return Err(OperationsError::Conflict("foreign catalog")),
        Some(_) => {}
    }
    validate_schema(connection)?;
    let stored: Vec<u8> = connection.query_row(SELECT_CATALOG_DESTINATION_SQL, [], |r| r.get(0))?;
    if wire::id(stored)? != destination.into_bytes() {
        return Err(OperationsError::Conflict("destination identity"));
    }
    Ok(())
}

fn ddl_concurrency_gate() -> &'static (std::sync::Mutex<usize>, std::sync::Condvar) {
    use std::sync::{Condvar, Mutex, OnceLock};
    static GATE: OnceLock<(Mutex<usize>, Condvar)> = OnceLock::new();
    GATE.get_or_init(|| (Mutex::new(0), Condvar::new()))
}

struct SchemaInitGateGuard;

impl SchemaInitGateGuard {
    fn acquire() -> Self {
        const MAX_CONCURRENT_INIT: usize = 2;
        let (lock, cv) = ddl_concurrency_gate();
        if let Ok(mut active) = lock.lock() {
            while *active >= MAX_CONCURRENT_INIT {
                match cv.wait(active) {
                    Ok(guard) => active = guard,
                    Err(_) => return Self,
                }
            }
            *active += 1;
        }
        Self
    }
}

impl Drop for SchemaInitGateGuard {
    fn drop(&mut self) {
        let (lock, cv) = ddl_concurrency_gate();
        if let Ok(mut active) = lock.lock() {
            *active = active.saturating_sub(1);
            cv.notify_one();
        }
    }
}

fn initialize_catalog(
    connection: &mut Connection,
    destination: Uuid,
) -> Result<(), OperationsError> {
    for attempt in 0_u8..4 {
        let outcome = {
            let _ddl_gate = SchemaInitGateGuard::acquire();
            initialize_catalog_once(connection, destination)
        };
        match outcome {
            Err(OperationsError::Database(pg_db::Error::Postgres(ref db, _)))
                if db.sqlstate.as_deref() == Some("53200") && attempt < 3 =>
            {
                std::thread::sleep(std::time::Duration::from_millis(
                    150 * u64::from(attempt + 1),
                ));
            }
            other => return other,
        }
    }
    initialize_catalog_once(connection, destination)
}

fn initialize_catalog_once(
    connection: &mut Connection,
    destination: Uuid,
) -> Result<(), OperationsError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_raw(ADVISORY_LOCK_SQL, params![APPLICATION_ID])?;
    tx.execute_batch_raw(SCHEMA_MIGRATIONS_TABLE_SQL)?;

    let existing_version: Option<i64> = tx
        .query_row_raw(
            SELECT_SCHEMA_VERSION_SQL,
            params![SCHEMA_COMPONENT],
            |row| row.get(0),
        )
        .optional()?;
    match existing_version {
        None => {
            let existing_ops: i64 =
                tx.query_row_raw(COUNT_OPS_SCHEMA_OBJECTS_SQL, [], |row| row.get(0))?;
            if existing_ops > 0 {
                return Err(OperationsError::Conflict("foreign catalog"));
            }
            create_canonical_core_schema(&tx)?;
            create_canonical_governance_schema(&tx)?;
            create_autonomy_schema(&tx)?;
            tx.execute_batch_raw(LEGACY_SQLITE_IMPORTS_TABLE_SQL)?;
            seal_catalog_identity(&tx, destination)?;
        }
        Some(version) if version == VERSION => {
            tx.execute_batch_raw(LEGACY_SQLITE_IMPORTS_TABLE_SQL)?;
            crate::dag_run::schema::ensure_pg_sidecar_tables(&tx)?;
            crate::organization::schema::ensure_pg_sidecar_tables(&tx)?;
            validate_schema(&tx)?;
            let stored: Vec<u8> =
                tx.query_row(SELECT_CATALOG_DESTINATION_SQL, [], |row| row.get(0))?;
            if wire::id(stored)? != destination.into_bytes() {
                return Err(OperationsError::Conflict("destination identity"));
            }
        }
        Some(_) => return Err(OperationsError::Conflict("foreign catalog")),
    }
    validate_schema(&tx)?;
    tx.commit()
        .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
            destination_id: destination,
            source,
        })
}

fn create_canonical_core_schema(tx: &Transaction<'_>) -> Result<(), OperationsError> {
    for (_, _, sql) in base_objects() {
        tx.execute_batch(sql)?;
    }
    members::create_schema(tx)?;
    events::create_schema(tx)?;
    registration::create_schema(tx)?;
    membership::create_schema(tx)?;
    activation::create_schema(tx)?;
    binding_rejection::create_schema(tx)?;
    presence::create_schema(tx)?;
    inbox::create_schema(tx)?;
    effect_binding::create_schema(tx)?;
    departure::create_schema(tx)?;
    effect_fact::create_schema(tx)?;
    work_credit::create_schema(tx)?;
    leadership::create_schema(tx)?;
    election_subject::create_schema(tx)?;
    work_credit_subject::create_schema(tx)?;
    approval::create_schema(tx)?;
    crate::approval_versions::create_schema(tx)?;
    workspace_participation::create_schema(tx)?;
    session_replacement::create_schema(tx)?;
    replacement_registration::create_schema(tx)?;
    agent_request::create_schema(tx)?;
    Ok(())
}

fn create_canonical_governance_schema(tx: &Transaction<'_>) -> Result<(), OperationsError> {
    teams::create_schema(tx)?;
    operational_messages::create_schema(tx)?;
    crate::import_handoff::create_schema(tx)?;
    crate::team_assignment::create_schema(tx)?;
    node_team::create_schema(tx)?;
    leadership::governance::create_schema(tx)?;
    crate::registration_profile::create_schema(tx)?;
    crate::mission_evaluation::create_schema(tx)?;
    crate::mission_evaluation::create_checkpoint_schema(tx)?;
    crate::mission_evidence::create_schema(tx)?;
    crate::temporary_dispatch::create_schema(tx)?;
    crate::reviewer_qualification_rule::create_schema(tx)?;
    crate::temporary_dispatch::lifecycle::create_lifecycle_schema(tx)?;
    crate::reviewer_participation::create_schema(tx)?;
    crate::team_expansion::create_schema(tx)?;
    crate::team_create_source::create_schema(tx)?;
    crate::team_expansion::create_workspace_hold_schema(tx)?;
    crate::team_expansion::create_existing_home_transfer_schema(tx)?;
    crate::team_permanent_transfer::schema::create_schema(tx)?;
    crate::team_permanent_transfer::generation::create_schema(tx)?;
    crate::team_permanent_transfer::preparation::schema::create_schema(tx)?;
    crate::team_permanent_transfer::source::schema::create_schema(tx)?;
    Ok(())
}

fn create_autonomy_schema(tx: &Transaction<'_>) -> Result<(), OperationsError> {
    crate::workspace_scope_registry::schema::create_schema(tx)?;
    crate::reviewer_assignment::schema::create_schema(tx)?;
    crate::assignment_execution_snapshot::schema::create_schema(tx)?;
    effect_fact::create_dag_settlement_schema(tx)?;
    crate::dag_run::schema::create_schema(tx)?;
    crate::workspace_model_policy::create_schema(tx)?;
    crate::organization::schema::create_schema(tx)?;
    Ok(())
}

fn autonomy_schema_objects() -> Vec<(&'static str, &'static str, &'static str)> {
    let mut objects = crate::workspace_scope_registry::schema::schema_objects().to_vec();
    objects.extend_from_slice(crate::reviewer_assignment::schema::schema_objects());
    objects.extend_from_slice(crate::assignment_execution_snapshot::schema::schema_objects());
    objects.extend_from_slice(effect_fact::dag_settlement_schema_objects());
    objects.extend_from_slice(crate::dag_run::schema::schema_objects());
    objects.extend_from_slice(crate::workspace_model_policy::schema_objects());
    objects.extend_from_slice(crate::organization::schema::schema_objects());
    objects.extend_from_slice(crate::organization::schema::mission_schema_objects());
    objects.extend_from_slice(crate::organization::schema::governance_schema_objects());
    objects
}

fn seal_catalog_identity(tx: &Transaction<'_>, destination: Uuid) -> Result<(), OperationsError> {
    tx.execute(INSERT_CATALOG_IDENTITY_SQL, params![destination.as_bytes()])?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0_i64, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        });
    tx.execute_raw(
        UPSERT_SCHEMA_VERSION_SQL,
        params![SCHEMA_COMPONENT, SCHEMA_VERSION_I32, now_ms],
    )?;
    Ok(())
}

pub(crate) fn canonical_table_names() -> Vec<&'static str> {
    canonical_schema_objects()
        .into_iter()
        .filter(|(kind, _, _)| *kind == "table")
        .map(|(_, name, _)| name)
        .collect()
}

pub(crate) fn signed(value: u64) -> Result<i64, OperationsError> {
    i64::try_from(value).map_err(|_| OperationsError::Bounds("counter"))
}

pub(crate) fn commit(tx: Transaction<'_>, migration_id: Uuid) -> Result<(), OperationsError> {
    tx.commit()
        .map_err(|source| OperationsError::CommitUnconfirmed {
            migration_id,
            source,
        })
}

pub(crate) fn commit_read(
    transaction: Transaction<'_>,
    destination: Uuid,
) -> Result<(), OperationsError> {
    transaction
        .commit()
        .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
            destination_id: destination,
            source,
        })
}

pub(crate) fn load_progress(
    c: &Connection,
    migration: Uuid,
) -> Result<Option<ImportProgress>, OperationsError> {
    let raw = c
        .query_row(
            SELECT_IMPORT_PROGRESS_SQL,
            params![migration.as_bytes()],
            |r| {
                Ok(RawProgress {
                    workspace: r.get(0)?,
                    destination: r.get(1)?,
                    revision: r.get(2)?,
                    phase: r.get(3)?,
                    next: r.get(4)?,
                    pages: r.get(5)?,
                    records: r.get(6)?,
                    digest: r.get(7)?,
                    verified: r.get(8)?,
                    verify_digest: r.get(9)?,
                })
            },
        )
        .optional()?;
    raw.map(|v| decode_progress(migration, v)).transpose()
}

fn decode_progress(migration: Uuid, v: RawProgress) -> Result<ImportProgress, OperationsError> {
    let phase = ImportPhase::decode(v.phase)?;
    let next = v.next.as_deref().map(cursor::decode).transpose()?;
    let pages = u64::try_from(v.pages).map_err(|_| OperationsError::Corrupt("page count"))?;
    let verified =
        u64::try_from(v.verified).map_err(|_| OperationsError::Corrupt("verified count"))?;
    let digest: [u8; 32] = v
        .digest
        .try_into()
        .map_err(|_| OperationsError::Corrupt("digest"))?;
    let verify_digest: [u8; 32] = v
        .verify_digest
        .try_into()
        .map_err(|_| OperationsError::Corrupt("verify digest"))?;
    if verified > pages
        || v.revision < 1
        || (phase == ImportPhase::Importing && next.is_none())
        || (matches!(phase, ImportPhase::Imported | ImportPhase::Verified) && next.is_some())
        || (phase == ImportPhase::Verified && (verified != pages || digest != verify_digest))
    {
        return Err(OperationsError::Corrupt("import progress shape"));
    }
    Ok(ImportProgress {
        migration,
        workspace: WorkspaceId::from_uuid(Uuid::from_bytes(wire::id(v.workspace)?)),
        destination: Uuid::from_bytes(wire::id(v.destination)?),
        source_revision: u64::try_from(v.revision)
            .map_err(|_| OperationsError::Corrupt("source revision"))?,
        phase,
        next,
        pages,
        records: u64::try_from(v.records).map_err(|_| OperationsError::Corrupt("record count"))?,
        digest,
        verified_pages: verified,
        verify_digest,
    })
}

struct RawProgress {
    workspace: Vec<u8>,
    destination: Vec<u8>,
    revision: i64,
    phase: i64,
    next: Option<Vec<u8>>,
    pages: i64,
    records: i64,
    digest: Vec<u8>,
    verified: i64,
    verify_digest: Vec<u8>,
}

fn base_objects() -> [(&'static str, &'static str, &'static str); 4] {
    [
        ("table", "ops_catalog_identity", IDENTITY_SQL),
        ("table", "ops_imports", IMPORTS_SQL),
        ("index", "ops_imports_workspace_owner_idx", IMPORT_INDEX_SQL),
        ("table", "ops_import_pages", PAGES_SQL),
    ]
}

fn extend_owned(
    objects: &mut Vec<(&'static str, &'static str, String)>,
    extra: impl IntoIterator<Item = (&'static str, &'static str, &'static str)>,
) {
    objects.extend(
        extra
            .into_iter()
            .map(|(kind, name, sql)| (kind, name, sql.to_owned())),
    );
}

fn base_objects_owned() -> Vec<(&'static str, &'static str, String)> {
    base_objects()
        .into_iter()
        .map(|(kind, name, sql)| (kind, name, sql.to_owned()))
        .collect()
}

pub(crate) fn canonical_schema_objects() -> Vec<(&'static str, &'static str, String)> {
    let mut objects = base_objects_owned();
    append_core_schema_objects(&mut objects);
    append_governance_schema_objects(&mut objects);
    extend_owned(&mut objects, autonomy_schema_objects());
    objects
}

fn append_core_schema_objects(objects: &mut Vec<(&'static str, &'static str, String)>) {
    extend_owned(objects, members::schema_objects());
    extend_owned(objects, events::schema_objects());
    extend_owned(objects, registration::schema_objects());
    extend_owned(objects, membership::schema_objects());
    extend_owned(objects, activation::schema_objects());
    extend_owned(objects, binding_rejection::schema_objects());
    extend_owned(objects, presence::schema_objects());
    extend_owned(objects, inbox::schema_objects());
    extend_owned(objects, effect_binding::schema_objects());
    extend_owned(objects, departure::schema_objects());
    objects.extend(effect_fact::schema_objects_owned());
    extend_owned(objects, work_credit::schema_objects());
    extend_owned(objects, leadership::schema_objects());
    extend_owned(objects, election_subject::schema_objects());
    extend_owned(objects, work_credit_subject::schema_objects());
    extend_owned(objects, approval::schema_objects());
    extend_owned(objects, crate::approval_versions::schema_objects());
    extend_owned(objects, workspace_participation::schema_objects());
    extend_owned(objects, session_replacement::schema_objects());
    extend_owned(objects, replacement_registration::schema_objects());
    extend_owned(objects, agent_request::schema_objects());
}

fn append_governance_schema_objects(objects: &mut Vec<(&'static str, &'static str, String)>) {
    extend_owned(objects, teams::schema_objects());
    extend_owned(
        objects,
        operational_messages::schema_objects().iter().copied(),
    );
    extend_owned(objects, crate::import_handoff::schema_objects());
    extend_owned(objects, crate::team_assignment::schema_objects());
    extend_owned(objects, node_team::schema_objects());
    extend_owned(objects, leadership::governance::schema_objects());
    extend_owned(objects, crate::registration_profile::schema_objects());
    extend_owned(objects, crate::mission_evaluation::schema_objects());
    extend_owned(
        objects,
        crate::mission_evaluation::checkpoint_schema_objects(),
    );
    extend_owned(objects, crate::mission_evidence::schema_objects());
    extend_owned(objects, crate::temporary_dispatch::schema_objects());
    extend_owned(
        objects,
        crate::reviewer_qualification_rule::schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::temporary_dispatch::lifecycle::lifecycle_schema_objects(),
    );
    extend_owned(
        objects,
        crate::reviewer_participation::schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_expansion::schema_objects().iter().copied(),
    );
    extend_owned(
        objects,
        crate::team_create_source::schema_objects().iter().copied(),
    );
    extend_owned(
        objects,
        crate::team_expansion::workspace_hold_schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_expansion::existing_home_transfer_schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_permanent_transfer::schema::schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_permanent_transfer::generation::schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_permanent_transfer::preparation::schema::schema_objects()
            .iter()
            .copied(),
    );
    extend_owned(
        objects,
        crate::team_permanent_transfer::source::schema::schema_objects()
            .iter()
            .copied(),
    );
}

fn validate_schema(c: &Connection) -> Result<(), OperationsError> {
    crate::team_permanent_transfer::source::schema::validate_schema(c)?;
    validate_exact_schema_objects(c, &canonical_schema_objects())
}

fn validate_exact_schema_objects<S: AsRef<str>>(
    connection: &Connection,
    objects: &[(&str, &str, S)],
) -> Result<(), OperationsError> {
    let rows = connection.query_rows_raw(LIST_OPS_SCHEMA_OBJECTS_SQL, [])?;
    let mut actual: BTreeSet<(String, String)> = BTreeSet::new();
    for row in &rows {
        let kind: String = row.get(0)?;
        let name: String = row.get(1)?;
        actual.insert((kind, name));
    }
    let expected: BTreeSet<(String, String)> = objects
        .iter()
        .map(|(kind, name, _)| ((*kind).to_owned(), (*name).to_owned()))
        .collect();
    if actual.len() != expected.len() {
        return Err(OperationsError::Corrupt("schema inventory"));
    }
    if actual != expected {
        return Err(OperationsError::Corrupt("schema object"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
    use rusqlite::{Connection as SqliteConnection, params as sqlite_params};

    fn create_legacy_sqlite_v7(
        path: &Path,
        destination: Uuid,
    ) -> Result<SqliteConnection, Box<dyn std::error::Error>> {
        let conn = SqliteConnection::open(path)?;
        conn.pragma_update(None, "foreign_keys", true)?;
        for (_, _, sql) in canonical_schema_objects() {
            conn.execute_batch(&sql)?;
        }
        conn.execute(
            "INSERT INTO ops_catalog_identity(singleton,destination_id) VALUES(1,?1)",
            sqlite_params![destination.as_bytes()],
        )?;
        conn.pragma_update(None, "application_id", APPLICATION_ID)?;
        conn.pragma_update(None, "user_version", OPERATIONS_SCHEMA_VERSION)?;
        Ok(conn)
    }

    #[test]
    fn fresh_open_initializes_canonical_schema_version_seven_and_reopens_idempotently()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(OPERATIONS_SCHEMA_VERSION, 7);
        assert_eq!(VERSION, 7);
        let pg_schema = TestPostgresSchema::create()?;
        let destination = Uuid::now_v7();

        let catalog = OperationsCatalog::open_postgres(pg_schema.database_url(), destination)?;
        assert_eq!(catalog.destination_id(), destination);
        assert_eq!(
            catalog
                .connection
                .pragma_query_value(None, "application_id", |row| row.get::<_, i64>(0))?,
            APPLICATION_ID
        );
        assert_eq!(
            catalog
                .connection
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?,
            OPERATIONS_SCHEMA_VERSION
        );
        validate_schema(&catalog.connection)?;
        let table_count: i64 = catalog.connection.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'ops_%' AND name <> 'ops_legacy_sqlite_imports'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(table_count, 184);
        drop(catalog);

        let reopened = OperationsCatalog::open_postgres(pg_schema.database_url(), destination)?;
        assert_eq!(
            reopened
                .connection
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?,
            OPERATIONS_SCHEMA_VERSION
        );
        validate_schema(&reopened.connection)?;
        Ok(())
    }

    #[test]
    fn open_migrates_version_five_legacy_sqlite_by_dropping_retired_tables_and_importing()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("operations-v5-migration-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let path = root.join("operations.sqlite3");
        let destination = Uuid::now_v7();
        let raw = create_legacy_sqlite_v7(&path, destination)?;
        raw.pragma_update(None, "foreign_keys", false)?;
        raw.execute_batch(
            "CREATE TABLE ops_team_expansion_workspace_hold_bindings(id INTEGER PRIMARY KEY);
             CREATE TABLE ops_team_create_source_legacy(request_id BLOB PRIMARY KEY, workspace_id BLOB NOT NULL, team_id BLOB NOT NULL);
             DROP TRIGGER ops_team_create_roster_insert_closed;
             DROP TRIGGER ops_team_member_events_insert_closed;
             CREATE TRIGGER ops_team_create_roster_insert_closed BEFORE INSERT ON ops_team_create_roster BEGIN SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM ops_team_create_source_legacy WHERE request_id=NEW.request_id) THEN RAISE(ABORT,'legacy') END; END;
             CREATE TRIGGER ops_team_member_events_insert_closed BEFORE INSERT ON ops_team_member_events WHEN NEW.event_kind='CREATE' BEGIN SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM ops_team_create_source_legacy WHERE request_id=NEW.request_id) THEN RAISE(ABORT,'legacy') END; END;",
        )?;
        raw.pragma_update(None, "user_version", 5_i64)?;
        drop(raw);

        let pg_schema = TestPostgresSchema::create()?;
        let (migrated, report) = OperationsCatalog::open_postgres_with_legacy_sqlite_report(
            pg_schema.database_url(),
            Some(&path),
            destination,
        )?;
        let report = report.ok_or("expected legacy SQLite import report")?;
        assert_eq!(report.table_count, 184);
        assert_eq!(report.total_rows, 1);
        validate_schema(&migrated.connection)?;
        drop(migrated);

        // Original legacy SQLite file on disk must remain untouched (still v5).
        let check_raw = SqliteConnection::open(&path)?;
        assert_eq!(
            check_raw.pragma_query_value::<i64, _>(None, "user_version", |row| row.get(0))?,
            5
        );
        drop(check_raw);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn open_migrates_version_six_legacy_sqlite_and_backfills_dag_run_execution_plans()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::{ExecutionPlanKind, StaffingPolicyKind};

        let root = std::env::temp_dir().join(format!("operations-v6-migration-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let path = root.join("operations.sqlite3");
        let destination = Uuid::now_v7();
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x6601));
        let run_id = Uuid::from_u128(0x6620);

        let raw = create_legacy_sqlite_v7(&path, destination)?;
        raw.execute(
            "INSERT INTO ops_dag_runs(dag_run_id,workspace_id,request_id,payload_digest,title,state,max_members,max_spawn_depth,max_total_turns,total_turns_used,required_verifier_quorum,baseline_commit_oid,baseline_tree_blake3,revision,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,'Legacy DAG run','ACTIVE',4,2,20,0,1,'0123456789abcdef0123456789abcdef01234567',?5,1,1000,1000)",
            sqlite_params![
                run_id.as_bytes(),
                workspace_id.into_uuid().as_bytes(),
                Uuid::from_u128(0x6602).as_bytes(),
                [0x11_u8; 32].as_slice(),
                [0x12_u8; 32].as_slice(),
            ],
        )?;
        raw.execute_batch("DROP TABLE ops_dag_run_execution_plans;")?;
        raw.pragma_update(None, "user_version", 6_i64)?;
        drop(raw);

        let pg_schema = TestPostgresSchema::create()?;
        let (migrated, report) = OperationsCatalog::open_postgres_with_legacy_sqlite_report(
            pg_schema.database_url(),
            Some(&path),
            destination,
        )?;
        assert!(report.is_some());
        validate_schema(&migrated.connection)?;

        let loaded = migrated
            .get_dag_run(workspace_id, run_id)?
            .ok_or("missing backfilled dag_run")?;
        assert_eq!(loaded.execution_plan(), ExecutionPlanKind::Graph);
        assert_eq!(loaded.staffing_policy(), StaffingPolicyKind::Auto);
        drop(migrated);

        // Second open is idempotent and does not re-import.
        let (_, second_report) = OperationsCatalog::open_postgres_with_legacy_sqlite_report(
            pg_schema.database_url(),
            Some(&path),
            destination,
        )?;
        assert!(second_report.is_none());
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn open_migrates_version_three_and_four_legacy_sqlite_losslessly()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_sessions::CliEngine;

        let root = std::env::temp_dir().join(format!("operations-v3-v4-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let path = root.join("operations.sqlite3");
        let destination = Uuid::now_v7();
        let raw = create_legacy_sqlite_v7(&path, destination)?;
        raw.execute_batch(
            "ALTER TABLE ops_assignment_launch_ledger DROP COLUMN provider_reported_model;
             ALTER TABLE ops_assignment_launch_ledger DROP COLUMN output_capture_truncated;
             ALTER TABLE ops_assignment_launch_ledger DROP COLUMN output_capture_closed;",
        )?;
        raw.pragma_update(None, "user_version", 3_i64)?;
        drop(raw);

        let pg_schema = TestPostgresSchema::create()?;
        let mut migrated = OperationsCatalog::open_postgres_with_legacy_sqlite(
            pg_schema.database_url(),
            Some(&path),
            destination,
        )?;
        validate_schema(&migrated.connection)?;

        let claude_snapshot =
            sample_migration_snapshot(0x4110, CliEngine::Claude, "claude-sonnet-5-5", 2_000)?;
        let (committed, _) = migrated
            .commit_assignment_execution_snapshot(Uuid::from_u128(0x4115), &claude_snapshot)?;
        assert_eq!(committed.resolved_engine(), CliEngine::Claude);
        assert!(
            migrated
                .connection
                .execute(
                    "DELETE FROM ops_assignment_execution_snapshots WHERE snapshot_id=?1",
                    params![committed.snapshot_id().as_bytes()],
                )
                .is_err()
        );
        drop(migrated);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    fn sample_migration_snapshot(
        seed: u128,
        engine: heterarchy_orchestration_sessions::CliEngine,
        model: &str,
        committed_at_ms: i64,
    ) -> Result<crate::AssignmentExecutionSnapshot, Box<dyn std::error::Error>> {
        use crate::{
            AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
            ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
        };
        use forge_domain::{ActivityId, AgentAssignmentId, DagNodeId, DagRevisionNumber, GoalId};
        use heterarchy_orchestration_sessions::{
            AgentProfileId, AgentProfileRevision, ExecutionPreference,
        };

        let attempt_key = ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(Uuid::from_u128(0x4101)),
            GoalId::from_uuid(Uuid::from_u128(0x4102)),
            DagRevisionNumber::new(1)?,
            DagNodeId::from_uuid(Uuid::from_u128(0x4103)),
            AgentAssignmentId::from_uuid(Uuid::from_u128(seed)),
            1,
        )?;
        let profile_rev = AgentProfileRevision::new(1)?;
        let pref = ExecutionPreference::new(
            engine,
            model.to_owned(),
            Some("high".to_owned()),
            Vec::new(),
            None,
        )?;
        Ok(AssignmentExecutionSnapshot::resolve_from_profile(
            AssignmentExecutionSnapshotParts {
                snapshot_id: Uuid::from_u128(seed + 1),
                attempt_key,
                activity_id: ActivityId::from_uuid(Uuid::from_u128(seed + 2)),
                profile_id: AgentProfileId::from_uuid(Uuid::from_u128(seed + 3))?,
                profile_revision: profile_rev,
                resolved_engine: engine,
                resolved_model: model.to_owned(),
                resolved_reasoning: Some("high".to_owned()),
                role_prompt_digest: None,
                worktree: ForgeWorktreeRef::new(std::path::PathBuf::from("/tmp/het-v4-migration"))?,
                lease: LeaseRef::new(Uuid::from_u128(seed + 4), 1, 10_000)?,
                mcp_grant: None,
                permissions: ExecutionPermissions::new(false, false, true),
                timeouts: ExecutionTimeouts::new(5_000, 60_000, 2_000)?,
                committed_at_ms,
            },
            Some(&pref),
            profile_rev,
        )?)
    }

    #[test]
    fn open_existing_read_only_rejects_missing_uninitialized_and_non_current()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("operations-readonly-v1-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let missing = root.join("missing.sqlite3");
        let destination = Uuid::now_v7();
        assert!(matches!(
            OperationsCatalog::open_existing_read_only(&missing, destination),
            Err(OperationsError::Conflict("catalog path"))
        ));
        assert!(!missing.exists());

        let empty_schema = TestPostgresSchema::create()?;
        assert!(matches!(
            OperationsCatalog::open_existing_postgres_read_only(
                empty_schema.database_url(),
                destination
            ),
            Err(OperationsError::Conflict("catalog migration required"))
        ));

        let pg_schema = TestPostgresSchema::create()?;
        drop(OperationsCatalog::open_postgres(
            pg_schema.database_url(),
            destination,
        )?);
        let readonly = OperationsCatalog::open_existing_postgres_read_only(
            pg_schema.database_url(),
            destination,
        )?;
        assert_eq!(readonly.destination_id(), destination);
        drop(readonly);

        pg_schema.exec_sql(
            "UPDATE orchestration_schema_migrations SET schema_version = 2 WHERE component = 'agent_operations'",
        )?;
        assert!(matches!(
            OperationsCatalog::open_existing_postgres_read_only(
                pg_schema.database_url(),
                destination
            ),
            Err(OperationsError::Conflict("catalog migration required"))
        ));
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn open_rejects_non_canonical_version_foreign_schema_and_mismatched_destination()
    -> Result<(), Box<dyn std::error::Error>> {
        let pg_schema = TestPostgresSchema::create()?;
        let destination = Uuid::from_u128(0xD101);
        drop(OperationsCatalog::open_postgres(
            pg_schema.database_url(),
            destination,
        )?);

        assert!(matches!(
            OperationsCatalog::open_postgres(pg_schema.database_url(), Uuid::from_u128(0xD102)),
            Err(OperationsError::Conflict("destination identity"))
        ));

        pg_schema.exec_sql(
            "UPDATE orchestration_schema_migrations SET schema_version = 70 WHERE component = 'agent_operations'",
        )?;
        assert!(matches!(
            OperationsCatalog::open_postgres(pg_schema.database_url(), destination),
            Err(OperationsError::Conflict("foreign catalog"))
        ));

        let foreign_schema = TestPostgresSchema::create()?;
        foreign_schema.exec_sql("CREATE TABLE ops_unrelated (id BIGINT PRIMARY KEY)")?;
        assert!(matches!(
            OperationsCatalog::open_postgres(foreign_schema.database_url(), destination),
            Err(OperationsError::Conflict("foreign catalog"))
        ));
        Ok(())
    }

    #[test]
    fn concurrent_initializers_accept_already_sealed_canonical_catalog()
    -> Result<(), Box<dyn std::error::Error>> {
        let pg_schema = TestPostgresSchema::create()?;
        let destination = Uuid::now_v7();

        let mut first = Connection::open_postgres(pg_schema.database_url())?;
        let mut second = Connection::open_postgres(pg_schema.database_url())?;
        initialize_catalog(&mut first, destination)?;
        initialize_catalog(&mut second, destination)?;
        validate_schema(&second)?;
        Ok(())
    }
}
