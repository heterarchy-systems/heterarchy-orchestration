//! PostgreSQL authority for local MCP bearer-token metadata.
//!
//! Raw bearer values and the keyed-hash pepper are intentionally absent from
//! this schema and API. The synchronous `postgres::Client` lives exclusively
//! on a dedicated non-Tokio OS thread so callers can safely invoke this catalog
//! from both synchronous CLIs and Tokio async/blocking runtimes without nested
//! runtime panics.

use std::env;
use std::fmt;
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use forge_domain::{TimestampMillis, TimestampMillisError};
use postgres::{Client, Config, NoTls};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    McpTokenDigest, McpTokenId, McpTokenLabel, McpTokenLabelError, McpTokenRecordParts,
    McpTokenRevision, McpTokenRevisionError, McpTokenState, McpTokenTransitionError,
    RegisteredMcpToken,
};

mod sql;

use self::sql::{
    COUNT_TOKENS_SQL, DELETE_TOKEN_SQL, FIND_ACTIVE_BY_DIGEST_SQL, INSERT_MIGRATION_VERSION_SQL,
    INSERT_TOKEN_SQL, LIST_TOKEN_IDS_SQL, LOAD_TOKEN_SQL, SCHEMA_MIGRATIONS_TABLE_SQL,
    SELECT_BACKEND_PID_SQL, SELECT_MIGRATION_VERSION_SQL, TABLE_EXISTS_SQL, TOKENS_INDEX_SQL,
    TOKENS_TABLE_SQL, UPDATE_TERMINAL_TOKEN_SQL,
};

/// Maximum number of token metadata records returned by a single bounded list query.
pub const MAX_MCP_TOKEN_CATALOG_RESULTS: usize = 256;

/// Primary environment variable selecting the authoritative PostgreSQL database URL.
pub const DATABASE_URL_ENV: &str = "HETERARCHY_ORCHESTRATION_DATABASE_URL";

/// Secondary alias environment variable selecting the authoritative PostgreSQL database URL.
pub const POSTGRES_URL_ENV: &str = "HETERARCHY_ORCHESTRATION_POSTGRES_URL";

const PG_COMPONENT_NAME: &str = "auth_tokens";
const PG_APPLICATION_ID: i64 = 0x4846_544b;
const PG_SCHEMA_VERSION: i32 = 1;
const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PG_KEEPALIVES_IDLE: Duration = Duration::from_secs(30);
const PG_KEEPALIVES_INTERVAL: Duration = Duration::from_secs(10);
const PG_KEEPALIVES_RETRIES: u32 = 3;
const PG_WORKER_QUEUE_CAPACITY: usize = 16;
const MAX_DATABASE_URL_BYTES: usize = 2048;
const WORKER_THREAD_NAME: &str = "heterarchy-auth-pg";

/// Validated PostgreSQL connection URL with redacted `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresDatabaseUrl(String);

impl PostgresDatabaseUrl {
    /// Parse and validate a `postgres://` or `postgresql://` connection URL.
    ///
    /// # Errors
    /// Returns [`McpTokenCatalogError::InvalidDatabaseUrl`] for empty, oversized,
    /// control-character, non-PostgreSQL, or unparseable connection strings.
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, McpTokenCatalogError> {
        let raw = raw.as_ref();
        if raw.chars().any(char::is_control) {
            return Err(McpTokenCatalogError::InvalidDatabaseUrl);
        }
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_DATABASE_URL_BYTES
            || !(trimmed.starts_with("postgresql://") || trimmed.starts_with("postgres://"))
        {
            return Err(McpTokenCatalogError::InvalidDatabaseUrl);
        }
        let parsed = trimmed
            .parse::<Config>()
            .map_err(|_| McpTokenCatalogError::InvalidDatabaseUrl)?;
        if parsed.get_hosts().is_empty() {
            return Err(McpTokenCatalogError::InvalidDatabaseUrl);
        }
        Ok(Self(trimmed.to_owned()))
    }

    /// Resolve `HETERARCHY_ORCHESTRATION_DATABASE_URL` (or alias
    /// `HETERARCHY_ORCHESTRATION_POSTGRES_URL`) from the process environment.
    ///
    /// Returns `Ok(None)` when neither variable is set, and fails closed if a
    /// configured variable is non-UTF-8, empty, or malformed.
    ///
    /// # Errors
    /// Returns [`McpTokenCatalogError::InvalidDatabaseUrl`] for invalid values.
    pub fn from_env() -> Result<Option<Self>, McpTokenCatalogError> {
        let raw = match env::var_os(DATABASE_URL_ENV) {
            Some(value) => Some(value),
            None => env::var_os(POSTGRES_URL_ENV),
        };
        let Some(raw) = raw else {
            return Ok(None);
        };
        let text = raw
            .into_string()
            .map_err(|_| McpTokenCatalogError::InvalidDatabaseUrl)?;
        Self::parse(text).map(Some)
    }

    /// Resolve the required PostgreSQL URL from the process environment.
    ///
    /// # Errors
    /// Returns [`McpTokenCatalogError::InvalidDatabaseUrl`] when absent or malformed.
    pub fn require_from_env() -> Result<Self, McpTokenCatalogError> {
        Self::from_env()?.ok_or(McpTokenCatalogError::InvalidDatabaseUrl)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for PostgresDatabaseUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PostgresDatabaseUrl(<redacted>)")
    }
}

#[derive(Clone, Copy)]
enum OpenMode {
    CreateOrValidate,
    ExistingOnly,
}

enum PgTokenCommand {
    Issue {
        token: Box<RegisteredMcpToken>,
        reply: SyncSender<Result<(), McpTokenCatalogError>>,
    },
    Get {
        id: McpTokenId,
        reply: SyncSender<Result<Option<RegisteredMcpToken>, McpTokenCatalogError>>,
    },
    FindActiveByDigest {
        digest: McpTokenDigest,
        reply: SyncSender<Result<Option<RegisteredMcpToken>, McpTokenCatalogError>>,
    },
    List {
        limit: usize,
        reply: SyncSender<Result<Vec<RegisteredMcpToken>, McpTokenCatalogError>>,
    },
    Count {
        reply: SyncSender<Result<usize, McpTokenCatalogError>>,
    },
    BackendPid {
        reply: SyncSender<Result<i32, McpTokenCatalogError>>,
    },
    Delete {
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        reply: SyncSender<Result<(), McpTokenCatalogError>>,
    },
    Revoke {
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        disabled_at: TimestampMillis,
        reply: SyncSender<Result<RegisteredMcpToken, McpTokenCatalogError>>,
    },
    Rotate {
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        replacement: Box<RegisteredMcpToken>,
        disabled_at: TimestampMillis,
        reply: SyncSender<Result<(RegisteredMcpToken, RegisteredMcpToken), McpTokenCatalogError>>,
    },
}

/// Authoritative PostgreSQL-backed catalog for MCP bearer-token metadata.
pub struct McpTokenCatalog {
    sender: Option<SyncSender<PgTokenCommand>>,
    join: Option<JoinHandle<()>>,
}

impl fmt::Debug for McpTokenCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpTokenCatalog")
            .field("connected", &self.sender.is_some())
            .finish_non_exhaustive()
    }
}

impl Drop for McpTokenCatalog {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(join) = self.join.take() {
            let _ignored = join.join();
        }
    }
}

impl McpTokenCatalog {
    /// Open or initialize the PostgreSQL token catalog at `database_url`.
    ///
    /// # Errors
    /// Rejects invalid connection URLs, connectivity failures, foreign schema
    /// versions, or worker thread spawn failures.
    pub fn open(database_url: &PostgresDatabaseUrl) -> Result<Self, McpTokenCatalogError> {
        Self::open_with_mode(database_url, OpenMode::CreateOrValidate)?
            .ok_or_else(|| McpTokenCatalogError::Postgres("token schema unavailable".to_owned()))
    }

    /// Open an already-initialized PostgreSQL token catalog without creating
    /// tables. Returns `Ok(None)` when `mcp_tokens` has not been created yet.
    ///
    /// # Errors
    /// Rejects connectivity failures, incompatible schema versions, or worker
    /// thread spawn failures.
    pub fn open_existing(
        database_url: &PostgresDatabaseUrl,
    ) -> Result<Option<Self>, McpTokenCatalogError> {
        Self::open_with_mode(database_url, OpenMode::ExistingOnly)
    }

    fn open_with_mode(
        database_url: &PostgresDatabaseUrl,
        mode: OpenMode,
    ) -> Result<Option<Self>, McpTokenCatalogError> {
        let mut config = database_url
            .as_str()
            .parse::<Config>()
            .map_err(|_| McpTokenCatalogError::InvalidDatabaseUrl)?;
        config
            .connect_timeout(PG_CONNECT_TIMEOUT)
            .keepalives(true)
            .keepalives_idle(PG_KEEPALIVES_IDLE)
            .keepalives_interval(PG_KEEPALIVES_INTERVAL)
            .keepalives_retries(PG_KEEPALIVES_RETRIES);

        let (cmd_tx, cmd_rx) = mpsc::sync_channel::<PgTokenCommand>(PG_WORKER_QUEUE_CAPACITY);
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<bool, McpTokenCatalogError>>(1);

        let join = thread::Builder::new()
            .name(WORKER_THREAD_NAME.to_owned())
            .spawn(move || run_worker(&config, mode, &init_tx, &cmd_rx))
            .map_err(|error| {
                McpTokenCatalogError::Postgres(format!("worker spawn failed: {error}"))
            })?;

        match init_rx.recv() {
            Ok(Ok(true)) => Ok(Some(Self {
                sender: Some(cmd_tx),
                join: Some(join),
            })),
            Ok(Ok(false)) => {
                drop(cmd_tx);
                let _ignored = join.join();
                Ok(None)
            }
            Ok(Err(error)) => {
                drop(cmd_tx);
                let _ignored = join.join();
                Err(error)
            }
            Err(_) => {
                drop(cmd_tx);
                let _ignored = join.join();
                Err(McpTokenCatalogError::Postgres(
                    "PostgreSQL token worker terminated during startup".to_owned(),
                ))
            }
        }
    }

    fn call<T>(
        &self,
        build: impl FnOnce(SyncSender<Result<T, McpTokenCatalogError>>) -> PgTokenCommand,
    ) -> Result<T, McpTokenCatalogError> {
        let sender = self.sender.as_ref().ok_or_else(|| {
            McpTokenCatalogError::Postgres("PostgreSQL token worker is closed".to_owned())
        })?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        sender.send(build(reply_tx)).map_err(|_| {
            McpTokenCatalogError::Postgres("PostgreSQL token worker channel closed".to_owned())
        })?;
        reply_rx.recv().map_err(|_| {
            McpTokenCatalogError::Postgres("PostgreSQL token worker dropped reply".to_owned())
        })?
    }

    /// Persist a new active revision-1 token.
    ///
    /// # Errors
    /// Returns validation or PostgreSQL transaction errors.
    pub fn issue(&mut self, token: &RegisteredMcpToken) -> Result<(), McpTokenCatalogError> {
        if token.state() != McpTokenState::Active || token.revision() != McpTokenRevision::INITIAL {
            return Err(McpTokenCatalogError::InvalidIssueState);
        }
        let token = Box::new(token.clone());
        self.call(|reply| PgTokenCommand::Issue { token, reply })
    }

    /// Load one durable token record by identity.
    ///
    /// # Errors
    /// Returns PostgreSQL query or stored-record validation errors.
    pub fn get(&self, id: McpTokenId) -> Result<Option<RegisteredMcpToken>, McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::Get { id, reply })
    }

    /// Look up one active token by keyed digest.
    ///
    /// # Errors
    /// Returns PostgreSQL query or stored-record validation errors.
    pub fn find_active_by_digest(
        &self,
        digest: McpTokenDigest,
    ) -> Result<Option<RegisteredMcpToken>, McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::FindActiveByDigest { digest, reply })
    }

    /// Read a bounded metadata listing ordered newest-first.
    ///
    /// # Errors
    /// Rejects invalid limits and returns PostgreSQL query or decoding errors.
    pub fn list(&self, limit: usize) -> Result<Vec<RegisteredMcpToken>, McpTokenCatalogError> {
        if limit == 0 || limit > MAX_MCP_TOKEN_CATALOG_RESULTS {
            return Err(McpTokenCatalogError::InvalidLimit(limit));
        }
        self.call(|reply| PgTokenCommand::List { limit, reply })
    }

    /// Count durable token rows currently stored in PostgreSQL.
    ///
    /// # Errors
    /// Returns PostgreSQL query errors.
    pub fn count(&self) -> Result<usize, McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::Count { reply })
    }

    #[doc(hidden)]
    pub fn backend_pid(&self) -> Result<i32, McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::BackendPid { reply })
    }

    /// Permanently delete one token under its exact expected revision.
    ///
    /// # Errors
    /// Returns missing-token, revision-conflict, or PostgreSQL errors.
    pub fn delete(
        &mut self,
        id: McpTokenId,
        expected_revision: McpTokenRevision,
    ) -> Result<(), McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::Delete {
            id,
            expected_revision,
            reply,
        })
    }

    /// Transition an active token to terminal revoked state under exact revision fencing.
    ///
    /// # Errors
    /// Returns missing-token, transition, revision-conflict, or PostgreSQL errors.
    pub fn revoke(
        &mut self,
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        disabled_at: TimestampMillis,
    ) -> Result<RegisteredMcpToken, McpTokenCatalogError> {
        self.call(|reply| PgTokenCommand::Revoke {
            id,
            expected_revision,
            disabled_at,
            reply,
        })
    }

    /// Atomically insert a replacement token and transition its predecessor to rotated state.
    ///
    /// # Errors
    /// Returns validation, missing-token, transition, revision-conflict, or PostgreSQL errors.
    pub fn rotate(
        &mut self,
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        replacement: &RegisteredMcpToken,
        disabled_at: TimestampMillis,
    ) -> Result<(RegisteredMcpToken, RegisteredMcpToken), McpTokenCatalogError> {
        if replacement.state() != McpTokenState::Active
            || replacement.revision() != McpTokenRevision::INITIAL
        {
            return Err(McpTokenCatalogError::InvalidIssueState);
        }
        let replacement = Box::new(replacement.clone());
        self.call(|reply| PgTokenCommand::Rotate {
            id,
            expected_revision,
            replacement,
            disabled_at,
            reply,
        })
    }
}

fn connect_and_initialize(
    config: &Config,
    mode: OpenMode,
) -> Result<Option<Client>, McpTokenCatalogError> {
    let mut client = config
        .connect(NoTls)
        .map_err(|error| pg_error("connect", &error))?;
    if initialize_or_validate(&mut client, mode)? {
        Ok(Some(client))
    } else {
        Ok(None)
    }
}

fn run_worker(
    config: &Config,
    mode: OpenMode,
    init_tx: &SyncSender<Result<bool, McpTokenCatalogError>>,
    cmd_rx: &mpsc::Receiver<PgTokenCommand>,
) {
    let mut client = match connect_and_initialize(config, mode) {
        Ok(Some(client)) => {
            if init_tx.send(Ok(true)).is_err() {
                return;
            }
            Some(client)
        }
        Ok(None) => {
            let _ = init_tx.send(Ok(false));
            return;
        }
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    while let Ok(command) = cmd_rx.recv() {
        if client.as_ref().is_none_or(Client::is_closed) {
            client = None;
            match connect_and_initialize(config, mode) {
                Ok(Some(reconnected)) => {
                    client = Some(reconnected);
                }
                Ok(None) => {
                    reply_command_error(command, McpTokenCatalogError::Schema("mcp_tokens"));
                    continue;
                }
                Err(error) => {
                    reply_command_error(command, error);
                    continue;
                }
            }
        }
        if let Some(ref mut active_client) = client
            && handle_command(active_client, command)
        {
            client = None;
        }
    }
}

fn initialize_or_validate(
    client: &mut Client,
    mode: OpenMode,
) -> Result<bool, McpTokenCatalogError> {
    match mode {
        OpenMode::ExistingOnly => {
            let row = client
                .query_one(TABLE_EXISTS_SQL, &[])
                .map_err(|error| pg_error("schema_exists", &error))?;
            let exists: bool = row.get(0);
            if !exists {
                return Ok(false);
            }
            let version = client
                .query_opt(SELECT_MIGRATION_VERSION_SQL, &[&PG_COMPONENT_NAME])
                .map_err(|error| pg_error("schema_version", &error))?
                .map(|row| row.get::<_, i32>(0));
            match version {
                None => Ok(false),
                Some(PG_SCHEMA_VERSION) => Ok(true),
                Some(other) => Err(McpTokenCatalogError::Ownership {
                    application_id: PG_APPLICATION_ID,
                    user_version: i64::from(other),
                }),
            }
        }
        OpenMode::CreateOrValidate => {
            let mut tx = client
                .transaction()
                .map_err(|error| pg_error("begin_schema", &error))?;
            tx.batch_execute(SCHEMA_MIGRATIONS_TABLE_SQL)
                .map_err(|error| pg_error("create_migrations", &error))?;
            let existing = tx
                .query_opt(SELECT_MIGRATION_VERSION_SQL, &[&PG_COMPONENT_NAME])
                .map_err(|error| pg_error("select_migration", &error))?
                .map(|row| row.get::<_, i32>(0));
            match existing {
                None => {
                    tx.batch_execute(TOKENS_TABLE_SQL)
                        .map_err(|error| pg_error("create_tokens_table", &error))?;
                    tx.batch_execute(TOKENS_INDEX_SQL)
                        .map_err(|error| pg_error("create_tokens_index", &error))?;
                    let applied_at_ms = now_millis();
                    tx.execute(
                        INSERT_MIGRATION_VERSION_SQL,
                        &[&PG_COMPONENT_NAME, &PG_SCHEMA_VERSION, &applied_at_ms],
                    )
                    .map_err(|error| pg_error("record_migration", &error))?;
                }
                Some(PG_SCHEMA_VERSION) => {
                    let row = tx
                        .query_one(TABLE_EXISTS_SQL, &[])
                        .map_err(|error| pg_error("validate_tokens_table", &error))?;
                    let exists: bool = row.get(0);
                    if !exists {
                        return Err(McpTokenCatalogError::Schema("mcp_tokens"));
                    }
                }
                Some(other) => {
                    return Err(McpTokenCatalogError::Ownership {
                        application_id: PG_APPLICATION_ID,
                        user_version: i64::from(other),
                    });
                }
            }
            tx.commit()
                .map_err(|error| pg_error("commit_schema", &error))?;
            Ok(true)
        }
    }
}

fn reply_command_error(command: PgTokenCommand, error: McpTokenCatalogError) {
    match command {
        PgTokenCommand::Issue { reply, .. } | PgTokenCommand::Delete { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::Get { reply, .. } | PgTokenCommand::FindActiveByDigest { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::List { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::Count { reply } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::BackendPid { reply } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::Revoke { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        PgTokenCommand::Rotate { reply, .. } => {
            let _ = reply.send(Err(error));
        }
    }
}

fn is_connection_fatal_catalog_error(error: &McpTokenCatalogError) -> bool {
    let McpTokenCatalogError::Postgres(detail) = error else {
        return false;
    };
    ["(SQLSTATE 57P01)", "(SQLSTATE 57P02)", "(SQLSTATE 57P03)"]
        .iter()
        .any(|marker| detail.ends_with(marker))
        || detail.contains("(SQLSTATE 08")
}

fn send_command_outcome<T>(
    client: &Client,
    reply: &SyncSender<Result<T, McpTokenCatalogError>>,
    outcome: Result<T, McpTokenCatalogError>,
) -> bool {
    let should_drop = client.is_closed()
        || outcome
            .as_ref()
            .err()
            .is_some_and(is_connection_fatal_catalog_error);
    let _ = reply.send(outcome);
    should_drop
}

fn handle_command(client: &mut Client, command: PgTokenCommand) -> bool {
    match command {
        PgTokenCommand::Issue { token, reply } => {
            let outcome = exec_issue(client, &token);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::Get { id, reply } => {
            let outcome = exec_get(client, id);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::FindActiveByDigest { digest, reply } => {
            let outcome = exec_find_active_by_digest(client, digest);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::List { limit, reply } => {
            let outcome = exec_list(client, limit);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::Count { reply } => {
            let outcome = exec_count(client);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::BackendPid { reply } => {
            let outcome = exec_backend_pid(client);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::Delete {
            id,
            expected_revision,
            reply,
        } => {
            let outcome = exec_delete(client, id, expected_revision);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::Revoke {
            id,
            expected_revision,
            disabled_at,
            reply,
        } => {
            let outcome = exec_revoke(client, id, expected_revision, disabled_at);
            send_command_outcome(client, &reply, outcome)
        }
        PgTokenCommand::Rotate {
            id,
            expected_revision,
            replacement,
            disabled_at,
            reply,
        } => {
            let outcome = exec_rotate(client, id, expected_revision, &replacement, disabled_at);
            send_command_outcome(client, &reply, outcome)
        }
    }
}

fn exec_issue(client: &mut Client, token: &RegisteredMcpToken) -> Result<(), McpTokenCatalogError> {
    let mut tx = client
        .transaction()
        .map_err(|error| pg_error("begin_issue", &error))?;
    insert_token(&mut tx, token)?;
    tx.commit()
        .map_err(|error| pg_error("commit_issue", &error))?;
    Ok(())
}

fn exec_get(
    client: &mut Client,
    id: McpTokenId,
) -> Result<Option<RegisteredMcpToken>, McpTokenCatalogError> {
    let id_bytes = id.into_uuid().into_bytes();
    let row = client
        .query_opt(LOAD_TOKEN_SQL, &[&id_bytes.as_slice()])
        .map_err(|error| pg_error("load_token", &error))?;
    row.map(|row| decode_pg_row(id, &row)).transpose()
}

fn exec_find_active_by_digest(
    client: &mut Client,
    digest: McpTokenDigest,
) -> Result<Option<RegisteredMcpToken>, McpTokenCatalogError> {
    let digest_bytes = digest.into_bytes();
    let id = client
        .query_opt(FIND_ACTIVE_BY_DIGEST_SQL, &[&digest_bytes.as_slice()])
        .map_err(|error| pg_error("find_active_by_digest", &error))?
        .map(|row| {
            let bytes: Vec<u8> = row.get(0);
            decode_token_id(&bytes)
        })
        .transpose()?;
    id.map(|token_id| exec_get(client, token_id))
        .transpose()
        .map(Option::flatten)
}

fn exec_list(
    client: &mut Client,
    limit: usize,
) -> Result<Vec<RegisteredMcpToken>, McpTokenCatalogError> {
    let limit = i64::try_from(limit).map_err(|_| McpTokenCatalogError::InvalidLimit(limit))?;
    let rows = client
        .query(LIST_TOKEN_IDS_SQL, &[&limit])
        .map_err(|error| pg_error("list_token_ids", &error))?;
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let id_bytes: Vec<u8> = row.get(0);
        let id = decode_token_id(&id_bytes)?;
        let record = exec_get(client, id)?.ok_or(McpTokenCatalogError::TokenMissing(id))?;
        records.push(record);
    }
    Ok(records)
}

fn exec_count(client: &mut Client) -> Result<usize, McpTokenCatalogError> {
    let row = client
        .query_one(COUNT_TOKENS_SQL, &[])
        .map_err(|error| pg_error("count_tokens", &error))?;
    let count: i64 = row.get(0);
    usize::try_from(count).map_err(|_| McpTokenCatalogError::Integrity)
}

fn exec_backend_pid(client: &mut Client) -> Result<i32, McpTokenCatalogError> {
    let row = client
        .query_one(SELECT_BACKEND_PID_SQL, &[])
        .map_err(|error| pg_error("backend_pid", &error))?;
    Ok(row.get(0))
}

fn exec_delete(
    client: &mut Client,
    id: McpTokenId,
    expected_revision: McpTokenRevision,
) -> Result<(), McpTokenCatalogError> {
    let mut tx = client
        .transaction()
        .map_err(|error| pg_error("begin_delete", &error))?;
    let id_bytes = id.into_uuid().into_bytes();
    let expected = expected_revision.get();
    let changed = tx
        .execute(DELETE_TOKEN_SQL, &[&id_bytes.as_slice(), &expected])
        .map_err(|error| pg_error("delete_token", &error))?;
    if changed != 1 {
        let exists = load_token_in_tx(&mut tx, id)?.is_some();
        return Err(if exists {
            McpTokenCatalogError::RevisionConflict
        } else {
            McpTokenCatalogError::TokenMissing(id)
        });
    }
    tx.commit()
        .map_err(|error| pg_error("commit_delete", &error))?;
    Ok(())
}

fn exec_revoke(
    client: &mut Client,
    id: McpTokenId,
    expected_revision: McpTokenRevision,
    disabled_at: TimestampMillis,
) -> Result<RegisteredMcpToken, McpTokenCatalogError> {
    let mut tx = client
        .transaction()
        .map_err(|error| pg_error("begin_revoke", &error))?;
    let current = load_token_in_tx(&mut tx, id)?.ok_or(McpTokenCatalogError::TokenMissing(id))?;
    let updated = current.revoke(expected_revision, disabled_at)?;
    update_terminal(&mut tx, &updated, expected_revision)?;
    tx.commit()
        .map_err(|error| pg_error("commit_revoke", &error))?;
    Ok(updated)
}

fn exec_rotate(
    client: &mut Client,
    id: McpTokenId,
    expected_revision: McpTokenRevision,
    replacement: &RegisteredMcpToken,
    disabled_at: TimestampMillis,
) -> Result<(RegisteredMcpToken, RegisteredMcpToken), McpTokenCatalogError> {
    let mut tx = client
        .transaction()
        .map_err(|error| pg_error("begin_rotate", &error))?;
    let current = load_token_in_tx(&mut tx, id)?.ok_or(McpTokenCatalogError::TokenMissing(id))?;
    let rotated = current.rotate(replacement.id(), expected_revision, disabled_at)?;
    insert_token(&mut tx, replacement)?;
    update_terminal(&mut tx, &rotated, expected_revision)?;
    tx.commit()
        .map_err(|error| pg_error("commit_rotate", &error))?;
    Ok((rotated, replacement.clone()))
}

fn load_token_in_tx(
    tx: &mut postgres::Transaction<'_>,
    id: McpTokenId,
) -> Result<Option<RegisteredMcpToken>, McpTokenCatalogError> {
    let id_bytes = id.into_uuid().into_bytes();
    let row = tx
        .query_opt(LOAD_TOKEN_SQL, &[&id_bytes.as_slice()])
        .map_err(|error| pg_error("load_token", &error))?;
    row.map(|row| decode_pg_row(id, &row)).transpose()
}

fn insert_token(
    tx: &mut postgres::Transaction<'_>,
    token: &RegisteredMcpToken,
) -> Result<(), McpTokenCatalogError> {
    let id_bytes = token.id().into_uuid().into_bytes();
    let digest_bytes = token.digest().into_bytes();
    let state = encode_state(token.state());
    let label = token.label().as_str();
    let created_at_ms = token.created_at().get();
    let disabled_at_ms = token.disabled_at().map(TimestampMillis::get);
    let replacement = token
        .replacement_token_id()
        .map(|id| id.into_uuid().into_bytes().to_vec());
    let revision = token.revision().get();
    tx.execute(
        INSERT_TOKEN_SQL,
        &[
            &id_bytes.as_slice(),
            &digest_bytes.as_slice(),
            &state,
            &label,
            &created_at_ms,
            &disabled_at_ms,
            &replacement.as_deref(),
            &revision,
        ],
    )
    .map_err(|error| pg_error("insert_token", &error))?;
    Ok(())
}

fn update_terminal(
    tx: &mut postgres::Transaction<'_>,
    token: &RegisteredMcpToken,
    expected_revision: McpTokenRevision,
) -> Result<(), McpTokenCatalogError> {
    let state = encode_state(token.state());
    let disabled_at_ms = token.disabled_at().map(TimestampMillis::get);
    let replacement = token
        .replacement_token_id()
        .map(|id| id.into_uuid().into_bytes().to_vec());
    let revision = token.revision().get();
    let id_bytes = token.id().into_uuid().into_bytes();
    let expected = expected_revision.get();
    let changed = tx
        .execute(
            UPDATE_TERMINAL_TOKEN_SQL,
            &[
                &state,
                &disabled_at_ms,
                &replacement.as_deref(),
                &revision,
                &id_bytes.as_slice(),
                &expected,
            ],
        )
        .map_err(|error| pg_error("update_terminal_token", &error))?;
    if changed != 1 {
        return Err(McpTokenCatalogError::RevisionConflict);
    }
    Ok(())
}

fn decode_pg_row(
    id: McpTokenId,
    row: &postgres::Row,
) -> Result<RegisteredMcpToken, McpTokenCatalogError> {
    let digest: Vec<u8> = row.get(0);
    let state: i64 = row.get(1);
    let label: String = row.get(2);
    let created_at: i64 = row.get(3);
    let disabled_at: Option<i64> = row.get(4);
    let replacement_token_id: Option<Vec<u8>> = row.get(5);
    let revision: i64 = row.get(6);
    decode_token_parts(
        id,
        digest,
        state,
        label,
        created_at,
        disabled_at,
        replacement_token_id,
        revision,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_token_parts(
    id: McpTokenId,
    digest: Vec<u8>,
    state: i64,
    label: String,
    created_at: i64,
    disabled_at: Option<i64>,
    replacement_token_id: Option<Vec<u8>>,
    revision: i64,
) -> Result<RegisteredMcpToken, McpTokenCatalogError> {
    let digest_length = digest.len();
    let digest = digest
        .try_into()
        .map_err(|_| McpTokenCatalogError::InvalidDigestLength(digest_length))?;
    RegisteredMcpToken::from_parts(McpTokenRecordParts {
        id,
        label: McpTokenLabel::new(label)?,
        digest: McpTokenDigest::new(digest),
        state: decode_state(state)?,
        created_at: TimestampMillis::new(created_at)?,
        disabled_at: disabled_at.map(TimestampMillis::new).transpose()?,
        replacement_token_id: replacement_token_id
            .map(|bytes| decode_token_id(&bytes))
            .transpose()?,
        revision: McpTokenRevision::new(revision)?,
    })
    .map_err(McpTokenCatalogError::Transition)
}

fn decode_token_id(bytes: &[u8]) -> Result<McpTokenId, McpTokenCatalogError> {
    Uuid::from_slice(bytes)
        .map(McpTokenId::from_uuid)
        .map_err(|source| McpTokenCatalogError::Uuid {
            field: "token_id",
            source,
        })
}

const fn encode_state(state: McpTokenState) -> i64 {
    match state {
        McpTokenState::Active => 1,
        McpTokenState::Revoked => 2,
        McpTokenState::Rotated => 3,
    }
}

const fn decode_state(value: i64) -> Result<McpTokenState, McpTokenCatalogError> {
    match value {
        1 => Ok(McpTokenState::Active),
        2 => Ok(McpTokenState::Revoked),
        3 => Ok(McpTokenState::Rotated),
        _ => Err(McpTokenCatalogError::InvalidState(value)),
    }
}

fn pg_error(operation: &'static str, error: &postgres::Error) -> McpTokenCatalogError {
    let code = error.code().map(|sqlstate| sqlstate.code().to_owned());
    let detail = match code {
        Some(sqlstate) => format!("{operation} failed (SQLSTATE {sqlstate})"),
        None => format!("{operation} failed"),
    };
    McpTokenCatalogError::Postgres(detail)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

/// Typed failures from the PostgreSQL MCP token catalog.
#[derive(Debug, Error)]
pub enum McpTokenCatalogError {
    #[error("PostgreSQL token catalog error: {0}")]
    Postgres(String),
    #[error("PostgreSQL token catalog URL is invalid")]
    InvalidDatabaseUrl,
    #[error(
        "MCP token catalog ownership is invalid: application_id={application_id}, user_version={user_version}"
    )]
    Ownership {
        application_id: i64,
        user_version: i64,
    },
    #[error("MCP token catalog is missing required schema object {0}")]
    Schema(&'static str),
    #[error("MCP token catalog integrity check failed")]
    Integrity,
    #[error("MCP token issue requires a new active revision-one token")]
    InvalidIssueState,
    #[error("MCP token list limit is invalid: {0}")]
    InvalidLimit(usize),
    #[error("MCP token was not found: {0}")]
    TokenMissing(McpTokenId),
    #[error("MCP token revision conflict")]
    RevisionConflict,
    #[error("MCP token digest length is invalid: {0}")]
    InvalidDigestLength(usize),
    #[error("MCP token persisted state is invalid: {0}")]
    InvalidState(i64),
    #[error("MCP token UUID field {field} is invalid")]
    Uuid {
        field: &'static str,
        #[source]
        source: uuid::Error,
    },
    #[error(transparent)]
    Label(#[from] McpTokenLabelError),
    #[error(transparent)]
    Timestamp(#[from] TimestampMillisError),
    #[error(transparent)]
    Revision(#[from] McpTokenRevisionError),
    #[error(transparent)]
    Transition(#[from] McpTokenTransitionError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_postgres::TestPostgresSchema;

    #[test]
    fn postgres_database_url_validates_scheme_and_redacts_debug() {
        assert!(matches!(
            PostgresDatabaseUrl::parse("sqlite:///tmp/tokens.sqlite3"),
            Err(McpTokenCatalogError::InvalidDatabaseUrl)
        ));
        assert!(matches!(
            PostgresDatabaseUrl::parse("postgresql://user:pass@127.0.0.1:5433/db\n"),
            Err(McpTokenCatalogError::InvalidDatabaseUrl)
        ));
        let url = PostgresDatabaseUrl::parse(
            "postgresql://heterarchy:secret-pw@127.0.0.1:5433/heterarchy_orchestration_test",
        );
        assert!(url.is_ok());
        if let Ok(url) = url {
            let rendered = format!("{url:?}");
            assert!(!rendered.contains("secret-pw"));
            assert!(rendered.contains("redacted"));
        }
    }

    #[test]
    fn postgres_token_lifecycle_revision_fencing_and_reopen_are_durable()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        assert!(McpTokenCatalog::open_existing(schema.url())?.is_none());

        let mut pg = McpTokenCatalog::open(schema.url())?;
        let first_id = Uuid::now_v7();
        let second_id = Uuid::now_v7();
        let first = RegisteredMcpToken::issue(
            McpTokenId::from_uuid(first_id),
            McpTokenLabel::new("pg-first".to_owned())?,
            McpTokenDigest::new(*blake3::hash(first_id.as_bytes()).as_bytes()),
            TimestampMillis::new(1000)?,
        )?;
        let replacement = RegisteredMcpToken::issue(
            McpTokenId::from_uuid(second_id),
            McpTokenLabel::new("pg-second".to_owned())?,
            McpTokenDigest::new(*blake3::hash(second_id.as_bytes()).as_bytes()),
            TimestampMillis::new(1001)?,
        )?;

        pg.issue(&first)?;
        assert_eq!(pg.get(first.id())?, Some(first.clone()));
        assert_eq!(
            pg.find_active_by_digest(first.digest())?,
            Some(first.clone())
        );
        assert_eq!(pg.count()?, 1);

        let (rotated, inserted) = pg.rotate(
            first.id(),
            first.revision(),
            &replacement,
            TimestampMillis::new(1005)?,
        )?;
        assert_eq!(rotated.state(), McpTokenState::Rotated);
        assert_eq!(inserted, replacement);
        assert!(pg.find_active_by_digest(first.digest())?.is_none());
        assert!(matches!(
            pg.delete(rotated.id(), first.revision()),
            Err(McpTokenCatalogError::RevisionConflict)
        ));

        let revoked = pg.revoke(
            inserted.id(),
            inserted.revision(),
            TimestampMillis::new(1010)?,
        )?;
        assert_eq!(revoked.state(), McpTokenState::Revoked);
        drop(pg);

        let mut reopened = McpTokenCatalog::open_existing(schema.url())?
            .ok_or("reopened catalog was unexpectedly absent")?;
        assert_eq!(reopened.list(10)?.len(), 2);
        reopened.delete(rotated.id(), rotated.revision())?;
        reopened.delete(revoked.id(), revoked.revision())?;
        assert_eq!(reopened.count()?, 0);
        Ok(())
    }

    #[test]
    fn postgres_non_v1_schema_version_fails_closed() -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        drop(McpTokenCatalog::open(schema.url())?);
        schema.exec_sql(
            "UPDATE orchestration_schema_migrations SET schema_version = 99 WHERE component = 'auth_tokens'",
        )?;
        assert!(matches!(
            McpTokenCatalog::open(schema.url()),
            Err(McpTokenCatalogError::Ownership {
                user_version: 99,
                ..
            })
        ));
        assert!(matches!(
            McpTokenCatalog::open_existing(schema.url()),
            Err(McpTokenCatalogError::Ownership {
                user_version: 99,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn postgres_worker_fails_first_command_after_backend_termination_and_reconnects_on_next()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let mut pg = McpTokenCatalog::open(schema.url())?;
        let token_uuid = Uuid::now_v7();
        let token = RegisteredMcpToken::issue(
            McpTokenId::from_uuid(token_uuid),
            McpTokenLabel::new("reconnect-proof".to_owned())?,
            McpTokenDigest::new(*blake3::hash(token_uuid.as_bytes()).as_bytes()),
            TimestampMillis::new(2000)?,
        )?;
        pg.issue(&token)?;
        assert_eq!(pg.count()?, 1);

        let pid1 = pg.backend_pid()?;
        assert!(schema.terminate_backend_pid(pid1)?);

        // First command after termination must fail without automatic retry.
        assert!(matches!(
            pg.find_active_by_digest(token.digest()),
            Err(McpTokenCatalogError::Postgres(_))
        ));

        // Second command reconnects with search_path + schema validation restored.
        assert_eq!(pg.count()?, 1);
        assert_eq!(
            pg.find_active_by_digest(token.digest())?,
            Some(token.clone())
        );
        let pid2 = pg.backend_pid()?;
        assert_ne!(pid2, pid1);
        drop(pg);

        // ExistingOnly mode reconnects when schema remains valid, and fails closed
        // with Schema("mcp_tokens") while keeping the worker alive if dropped.
        let existing = McpTokenCatalog::open_existing(schema.url())?
            .ok_or("expected initialized existing catalog")?;
        let ro_pid1 = existing.backend_pid()?;
        assert!(schema.terminate_backend_pid(ro_pid1)?);
        assert!(matches!(
            existing.count(),
            Err(McpTokenCatalogError::Postgres(_))
        ));
        assert_eq!(existing.count()?, 1);

        let ro_pid2 = existing.backend_pid()?;
        schema.exec_sql("DROP TABLE mcp_tokens")?;
        assert!(schema.terminate_backend_pid(ro_pid2)?);
        assert!(matches!(
            existing.count(),
            Err(McpTokenCatalogError::Postgres(_))
        ));
        assert!(matches!(
            existing.count(),
            Err(McpTokenCatalogError::Schema("mcp_tokens"))
        ));
        Ok(())
    }

    #[test]
    fn postgres_worker_disconnect_on_mutation_fails_once_without_double_apply_and_reconnects()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let mut pg = McpTokenCatalog::open(schema.url())?;
        let observer = McpTokenCatalog::open_existing(schema.url())?
            .ok_or("expected initialized existing catalog")?;

        let token_uuid = Uuid::now_v7();
        let token = RegisteredMcpToken::issue(
            McpTokenId::from_uuid(token_uuid),
            McpTokenLabel::new("mutation-disconnect".to_owned())?,
            McpTokenDigest::new(*blake3::hash(token_uuid.as_bytes()).as_bytes()),
            TimestampMillis::new(3000)?,
        )?;

        let pid1 = pg.backend_pid()?;
        assert!(schema.terminate_backend_pid(pid1)?);

        // First mutation call after disconnect must fail once without silent retry.
        assert!(matches!(
            pg.issue(&token),
            Err(McpTokenCatalogError::Postgres(_))
        ));
        // Independent reader confirms the mutation was not applied on the dead connection.
        assert_eq!(observer.get(token.id())?, None);
        assert_eq!(observer.count()?, 0);

        // Retrying the non-idempotent PK/UNIQUE insert reconnects and succeeds once.
        pg.issue(&token)?;
        assert_eq!(pg.get(token.id())?, Some(token.clone()));
        assert_eq!(observer.get(token.id())?, Some(token));
        assert_eq!(pg.count()?, 1);
        assert_ne!(pg.backend_pid()?, pid1);
        Ok(())
    }
}
