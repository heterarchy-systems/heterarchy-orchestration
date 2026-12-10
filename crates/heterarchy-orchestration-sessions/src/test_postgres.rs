//! Isolated per-test PostgreSQL schema helper for parallel workspace tests.
//!
//! Creates a dedicated `test_<uuid>` schema inside `heterarchy_orchestration_test`
//! (or the database configured via `HETERARCHY_ORCHESTRATION_TEST_DATABASE_URL`),
//! guards live schemas with a process-lifetime PostgreSQL session advisory lock
//! hosted on a dedicated non-Tokio OS thread, sweeps unlocked stale (>1h) leaked
//! schemas once per process on startup, and returns a connection URL pinned to
//! the isolated schema via `options=-c%20search_path%3D<schema>`.
//! Never targets the live daemon database.

use std::collections::{BTreeSet, HashMap};
use std::env;
use std::fmt;
use std::sync::{Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use postgres::{Client, Config, NoTls};
use uuid::Uuid;

use crate::pg_worker::{parse_postgres_url, redact_pg_error};

/// Environment variable overriding the PostgreSQL test database URL.
pub const TEST_DATABASE_URL_ENV: &str = "HETERARCHY_ORCHESTRATION_TEST_DATABASE_URL";
/// Default local PostgreSQL test database URL (never the live daemon database).
pub const DEFAULT_TEST_DATABASE_URL: &str =
    "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration_test";

const PG_TEST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PG_TERMINATE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const PG_TERMINATE_POLL_INTERVAL: Duration = Duration::from_millis(5);
const LOCK_CHANNEL_CAPACITY: usize = 32;
const STALE_SCHEMA_MIN_AGE_MS: u64 = 3_600_000;
const STALE_SWEEP_DROP_CAP: usize = 50;
const TEST_SCHEMA_NAME_LEN: usize = 37;

static STARTUP_SWEEP: OnceLock<()> = OnceLock::new();
static LOCK_WORKER: OnceLock<Mutex<Option<mpsc::SyncSender<LockCommand>>>> = OnceLock::new();

enum LockCommand {
    Acquire {
        base_url: String,
        schema_name: String,
        reply: mpsc::SyncSender<Result<(), String>>,
    },
    Release {
        base_url: String,
        schema_name: String,
        reply: mpsc::SyncSender<()>,
    },
}

#[derive(Default)]
struct LockSessionState {
    client: Option<Client>,
    active_schemas: BTreeSet<String>,
}

/// Owned isolated PostgreSQL schema dropped automatically unless retained.
pub struct TestPostgresSchema {
    base_url: String,
    schema_name: String,
    database_url: String,
    drop_on_drop: bool,
}

impl fmt::Debug for TestPostgresSchema {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TestPostgresSchema")
            .field("schema_name", &self.schema_name)
            .field("drop_on_drop", &self.drop_on_drop)
            .finish_non_exhaustive()
    }
}

impl TestPostgresSchema {
    /// Resolve the configured test database base URL without exposing credentials.
    #[must_use]
    pub fn base_database_url() -> String {
        env::var(TEST_DATABASE_URL_ENV)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_TEST_DATABASE_URL.to_owned())
    }

    /// Create a fresh isolated `test_<uuid>` schema in the test PostgreSQL database.
    ///
    /// # Errors
    /// Returns an error if the test database URL is invalid, refuses connection,
    /// fails to acquire the schema advisory lock, or fails to create the schema.
    pub fn create() -> Result<Self, String> {
        Self::create_in(&Self::base_database_url())
    }

    /// Create a fresh isolated `test_<uuid>` schema in the given PostgreSQL database.
    ///
    /// # Errors
    /// Returns an error if the database URL is invalid, refuses connection,
    /// fails to acquire the schema advisory lock, or fails to create the schema.
    pub fn create_in(base_url: &str) -> Result<Self, String> {
        let base_url = base_url.trim().to_owned();
        let _ = parse_test_postgres_url(&base_url)?;
        ensure_startup_sweep_once();

        let schema_name = format!("test_{}", Uuid::now_v7().simple());
        acquire_schema_lock(&base_url, &schema_name)?;
        let create_sql = format!("CREATE SCHEMA \"{schema_name}\"");
        if let Err(error) = run_pg_batch(&base_url, create_sql) {
            release_schema_lock(&base_url, &schema_name);
            return Err(error);
        }
        let database_url = with_search_path(&base_url, &schema_name);
        Ok(Self {
            base_url,
            schema_name,
            database_url,
            drop_on_drop: true,
        })
    }

    /// Connection URL pinned to this isolated schema via `search_path`.
    #[must_use]
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Name of the isolated PostgreSQL schema.
    #[must_use]
    pub fn schema_name(&self) -> &str {
        &self.schema_name
    }

    /// Execute arbitrary SQL against this isolated schema (for test setup and
    /// negative corruption/tampering tests).
    ///
    /// # Errors
    /// Returns an error if PostgreSQL rejects the SQL or connection fails.
    pub fn exec_sql(&self, sql: &str) -> Result<(), String> {
        run_pg_batch(&self.database_url, sql.to_owned())
    }

    /// Terminate a single PostgreSQL backend PID obtained via
    /// `SELECT pg_backend_pid()` on a worker connected to this test database,
    /// scoping termination to `current_database()` and waiting until the
    /// backend disappears from `pg_stat_activity`.
    ///
    /// # Errors
    /// Rejects non-positive PIDs, non-`*_test` databases, PostgreSQL
    /// connection/query failures, or exit wait timeouts.
    pub fn terminate_backend_pid(&self, pid: i32) -> Result<bool, String> {
        if pid <= 0 {
            return Err(format!(
                "refusing to terminate non-positive backend pid {pid}"
            ));
        }
        let mut config = parse_test_postgres_url(&self.database_url)?;
        config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
        thread::Builder::new()
            .name("test-pg-terminate-pid".to_owned())
            .spawn(move || -> Result<bool, String> {
                let mut client = config
                    .connect(NoTls)
                    .map_err(|error| redact_pg_error("terminate_backend connect", &error))?;
                let terminated = client
                    .query_opt(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = $1 AND datname = current_database()",
                        &[&pid],
                    )
                    .map_err(|error| redact_pg_error("terminate_backend query", &error))?
                    .is_some_and(|row| row.get::<_, bool>(0));
                if !terminated {
                    return Ok(false);
                }
                let deadline = Instant::now() + PG_TERMINATE_WAIT_TIMEOUT;
                loop {
                    let still_present = client
                        .query_opt(
                            "SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND datname = current_database()",
                            &[&pid],
                        )
                        .map_err(|error| redact_pg_error("terminate_backend wait", &error))?
                        .is_some();
                    if !still_present {
                        return Ok(true);
                    }
                    if Instant::now() >= deadline {
                        return Err(format!(
                            "timed out waiting for terminated backend pid {pid} to leave pg_stat_activity"
                        ));
                    }
                    thread::sleep(PG_TERMINATE_POLL_INTERVAL);
                }
            })
            .map_err(|error| {
                format!(
                    "failed to spawn test-pg-terminate-pid thread: {}",
                    error.kind()
                )
            })?
            .join()
            .map_err(|_| "test-pg-terminate-pid thread panicked".to_owned())?
    }

    /// Keep the schema alive after this guard drops (used by multi-process
    /// harnesses that pass the schema URL from a seed step to a serve step and
    /// drop the schema explicitly during teardown).
    pub fn retain(&mut self) {
        self.drop_on_drop = false;
    }

    /// Explicitly drop a named test schema in the given test database.
    ///
    /// # Errors
    /// Rejects schema names outside the `test_` ASCII-alphanumeric prefix or
    /// PostgreSQL drop failures.
    pub fn drop_named_schema(base_url: &str, schema_name: &str) -> Result<(), String> {
        let _ = parse_test_postgres_url(base_url)?;
        if !schema_name.starts_with("test_")
            || !schema_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(format!("refusing to drop non-test schema {schema_name:?}"));
        }
        let drop_sql = format!("DROP SCHEMA IF EXISTS \"{schema_name}\" CASCADE");
        let result = run_pg_batch(base_url, drop_sql);
        if let Err(ref error) = result {
            eprintln!("TestPostgresSchema drop_named_schema failed for {schema_name}: {error}");
        }
        release_schema_lock(base_url, schema_name);
        result
    }
}

impl Drop for TestPostgresSchema {
    fn drop(&mut self) {
        if self.drop_on_drop {
            let drop_sql = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.schema_name);
            if let Err(error) = run_pg_batch(&self.base_url, drop_sql) {
                eprintln!(
                    "TestPostgresSchema drop failed for {}: {error}",
                    self.schema_name
                );
            }
            release_schema_lock(&self.base_url, &self.schema_name);
        }
    }
}

fn parse_test_postgres_url(url: &str) -> Result<Config, String> {
    let config = parse_postgres_url(url).map_err(|error| error.to_string())?;
    let Some(dbname) = config.get_dbname() else {
        return Err(
            "refusing test schema operation without an explicit *_test database name".to_owned(),
        );
    };
    if !dbname.ends_with("_test") {
        return Err(format!(
            "refusing test schema operation against non-test database {dbname:?} (must end with '_test')"
        ));
    }
    Ok(config)
}

fn with_search_path(base_url: &str, schema_name: &str) -> String {
    let separator = if base_url.contains('?') { '&' } else { '?' };
    format!("{base_url}{separator}options=-c%20search_path%3D{schema_name}")
}

fn run_pg_batch(url: &str, sql: String) -> Result<(), String> {
    let mut config = parse_test_postgres_url(url)?;
    config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
    let handle = thread::Builder::new()
        .name("test-pg-schema".to_owned())
        .spawn(move || -> Result<(), String> {
            let mut client: Client = config
                .connect(NoTls)
                .map_err(|error| redact_pg_error("test schema connect", &error))?;
            client
                .batch_execute(&sql)
                .map_err(|error| redact_pg_error("test schema batch_execute", &error))?;
            Ok(())
        })
        .map_err(|error| format!("failed to spawn test-pg-schema thread: {}", error.kind()))?;
    handle
        .join()
        .map_err(|_| "test-pg-schema thread panicked".to_owned())?
}

fn lock_worker_sender() -> Result<mpsc::SyncSender<LockCommand>, String> {
    let slot = LOCK_WORKER.get_or_init(|| Mutex::new(None));
    let mut guard = slot
        .lock()
        .map_err(|_| "test schema lock worker mutex poisoned".to_owned())?;
    if let Some(sender) = guard.as_ref() {
        return Ok(sender.clone());
    }
    let (tx, rx) = mpsc::sync_channel::<LockCommand>(LOCK_CHANNEL_CAPACITY);
    thread::Builder::new()
        .name("heterarchy-test-schema-locks".to_owned())
        .spawn(move || run_lock_worker(&rx))
        .map_err(|error| {
            format!(
                "failed to spawn heterarchy-test-schema-locks thread: {}",
                error.kind()
            )
        })?;
    *guard = Some(tx.clone());
    Ok(tx)
}

fn acquire_schema_lock(base_url: &str, schema_name: &str) -> Result<(), String> {
    let sender = lock_worker_sender()?;
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    sender
        .send(LockCommand::Acquire {
            base_url: base_url.to_owned(),
            schema_name: schema_name.to_owned(),
            reply: reply_tx,
        })
        .map_err(|_| "test schema lock worker channel disconnected".to_owned())?;
    reply_rx
        .recv()
        .map_err(|_| "test schema lock worker reply disconnected".to_owned())?
}

fn release_schema_lock(base_url: &str, schema_name: &str) {
    let Ok(sender) = lock_worker_sender() else {
        return;
    };
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    if sender
        .send(LockCommand::Release {
            base_url: base_url.to_owned(),
            schema_name: schema_name.to_owned(),
            reply: reply_tx,
        })
        .is_ok()
    {
        let _ = reply_rx.recv();
    }
}

fn run_lock_worker(rx: &mpsc::Receiver<LockCommand>) {
    let mut sessions: HashMap<String, LockSessionState> = HashMap::new();
    while let Ok(command) = rx.recv() {
        match command {
            LockCommand::Acquire {
                base_url,
                schema_name,
                reply,
            } => {
                let state = sessions.entry(base_url.clone()).or_default();
                let outcome = handle_lock_acquire(state, &base_url, schema_name);
                let _ = reply.send(outcome);
            }
            LockCommand::Release {
                base_url,
                schema_name,
                reply,
            } => {
                if let Some(state) = sessions.get_mut(&base_url) {
                    handle_lock_release(state, &base_url, &schema_name);
                }
                let _ = reply.send(());
            }
        }
    }
}

fn handle_lock_acquire(
    state: &mut LockSessionState,
    base_url: &str,
    schema_name: String,
) -> Result<(), String> {
    if state.client.as_ref().is_none_or(Client::is_closed) {
        state.client = Some(connect_and_reacquire_locks(
            base_url,
            &state.active_schemas,
        )?);
    }
    let Some(client) = state.client.as_mut() else {
        return Err("test schema lock connection unavailable".to_owned());
    };
    let locked = if let Ok(locked) = query_try_advisory_lock(client, &schema_name) {
        locked
    } else {
        state.client = None;
        let mut fresh = connect_and_reacquire_locks(base_url, &state.active_schemas)?;
        let outcome = query_try_advisory_lock(&mut fresh, &schema_name)
            .map_err(|error| redact_pg_error("test schema advisory lock", &error))?;
        state.client = Some(fresh);
        outcome
    };
    if !locked {
        return Err(format!(
            "test schema advisory lock already held for {schema_name}"
        ));
    }
    state.active_schemas.insert(schema_name);
    Ok(())
}

fn handle_lock_release(state: &mut LockSessionState, base_url: &str, schema_name: &str) {
    if !state.active_schemas.remove(schema_name) {
        return;
    }
    let mut reset_client = false;
    if let Some(client) = state.client.as_mut() {
        if client.is_closed() {
            reset_client = true;
        } else if let Err(error) = client.query_one(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            &[&schema_name],
        ) {
            eprintln!(
                "TestPostgresSchema advisory unlock failed for {schema_name}: {}",
                redact_pg_error("test schema advisory unlock", &error)
            );
            if client.is_closed() {
                reset_client = true;
            }
        }
    }
    if reset_client {
        state.client = None;
        if !state.active_schemas.is_empty() {
            match connect_and_reacquire_locks(base_url, &state.active_schemas) {
                Ok(fresh) => state.client = Some(fresh),
                Err(error) => {
                    eprintln!("TestPostgresSchema lock reconnect failed: {error}");
                }
            }
        }
    }
}

fn query_try_advisory_lock(
    client: &mut Client,
    schema_name: &str,
) -> Result<bool, postgres::Error> {
    let row = client.query_one(
        "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
        &[&schema_name],
    )?;
    Ok(row.get(0))
}

fn connect_and_reacquire_locks(
    base_url: &str,
    active_schemas: &BTreeSet<String>,
) -> Result<Client, String> {
    let mut config = parse_test_postgres_url(base_url)?;
    config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
    let mut client = config
        .connect(NoTls)
        .map_err(|error| redact_pg_error("test schema lock connect", &error))?;
    for schema_name in active_schemas {
        match query_try_advisory_lock(&mut client, schema_name) {
            Ok(true) => {}
            Ok(false) => {
                eprintln!("TestPostgresSchema lock re-acquire contended for {schema_name}");
            }
            Err(error) => {
                return Err(redact_pg_error("test schema lock reacquire", &error));
            }
        }
    }
    Ok(client)
}

fn ensure_startup_sweep_once() {
    STARTUP_SWEEP.get_or_init(|| {
        let base_url = TestPostgresSchema::base_database_url();
        if let Err(error) =
            try_sweep_stale_test_schemas(&base_url, current_unix_ms(), STALE_SWEEP_DROP_CAP)
        {
            eprintln!("TestPostgresSchema startup sweep refused: {error}");
        }
    });
}

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

fn is_eligible_stale_test_schema(nspname: &str, now_ms: u64) -> bool {
    if nspname.len() != TEST_SCHEMA_NAME_LEN {
        return false;
    }
    let Some(hex) = nspname.strip_prefix("test_") else {
        return false;
    };
    if !hex
        .bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return false;
    }
    let Ok(uuid) = Uuid::try_parse(hex) else {
        return false;
    };
    if uuid.get_version_num() != 7 {
        return false;
    }
    let ts_ms = u64::try_from(uuid.as_u128() >> 80).unwrap_or(u64::MAX);
    if ts_ms > now_ms {
        return false;
    }
    now_ms - ts_ms > STALE_SCHEMA_MIN_AGE_MS
}

fn try_sweep_stale_test_schemas(
    base_url: &str,
    now_ms: u64,
    drop_cap: usize,
) -> Result<usize, String> {
    let mut config = parse_test_postgres_url(base_url)?;
    if drop_cap == 0 {
        return Ok(0);
    }
    config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
    let handle = thread::Builder::new()
        .name("test-pg-schema-sweep".to_owned())
        .spawn(move || -> usize {
            let mut client = match config.connect(NoTls) {
                Ok(client) => client,
                Err(error) => {
                    eprintln!(
                        "TestPostgresSchema startup sweep connect failed: {}",
                        redact_pg_error("sweep_connect", &error)
                    );
                    return 0;
                }
            };
            let rows = match client.query(
                "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname LIKE 'test_%' ORDER BY nspname",
                &[],
            ) {
                Ok(rows) => rows,
                Err(error) => {
                    eprintln!(
                        "TestPostgresSchema startup sweep query failed: {}",
                        redact_pg_error("sweep_list_schemas", &error)
                    );
                    return 0;
                }
            };

            let mut dropped = 0_usize;
            for row in rows {
                if dropped >= drop_cap {
                    break;
                }
                let nspname: String = row.get(0);
                if !is_eligible_stale_test_schema(&nspname, now_ms) {
                    continue;
                }
                let locked = match query_try_advisory_lock(&mut client, &nspname) {
                    Ok(locked) => locked,
                    Err(error) => {
                        eprintln!(
                            "TestPostgresSchema startup sweep advisory lock failed for {nspname}: {}",
                            redact_pg_error("sweep_advisory_lock", &error)
                        );
                        if client.is_closed() {
                            break;
                        }
                        continue;
                    }
                };
                if !locked {
                    continue;
                }

                let drop_sql = format!("DROP SCHEMA \"{nspname}\" CASCADE");
                match client.batch_execute(&drop_sql) {
                    Ok(()) => {
                        dropped += 1;
                    }
                    Err(error) => {
                        eprintln!(
                            "TestPostgresSchema startup sweep drop failed for {nspname}: {}",
                            redact_pg_error("sweep_drop_schema", &error)
                        );
                    }
                }
                if let Err(error) = client.query_one(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                    &[&nspname],
                ) {
                    eprintln!(
                        "TestPostgresSchema startup sweep advisory unlock failed for {nspname}: {}",
                        redact_pg_error("sweep_advisory_unlock", &error)
                    );
                    if client.is_closed() {
                        break;
                    }
                }
            }
            dropped
        })
        .map_err(|error| format!("failed to spawn test-pg-schema-sweep thread: {}", error.kind()))?;
    handle
        .join()
        .map_err(|_| "test-pg-schema-sweep thread panicked".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct RawSchemaCleanup {
        base_url: String,
        schema_name: String,
    }

    impl RawSchemaCleanup {
        fn create(base_url: &str, schema_name: String) -> Result<Self, String> {
            run_pg_batch(base_url, format!("CREATE SCHEMA \"{schema_name}\""))?;
            Ok(Self {
                base_url: base_url.to_owned(),
                schema_name,
            })
        }

        fn name(&self) -> &str {
            &self.schema_name
        }
    }

    impl Drop for RawSchemaCleanup {
        fn drop(&mut self) {
            let _ = run_pg_batch(
                &self.base_url,
                format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.schema_name),
            );
        }
    }

    struct IndependentAdvisoryLock {
        release_tx: Option<mpsc::SyncSender<()>>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl IndependentAdvisoryLock {
        fn acquire(base_url: &str, schema_name: &str) -> Result<Self, String> {
            let mut config = parse_postgres_url(base_url).map_err(|error| error.to_string())?;
            config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
            let name = schema_name.to_owned();
            let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);
            let (release_tx, release_rx) = mpsc::sync_channel::<()>(1);
            let handle = thread::Builder::new()
                .name("test-independent-schema-lock".to_owned())
                .spawn(move || {
                    let mut client = match config.connect(NoTls) {
                        Ok(client) => client,
                        Err(error) => {
                            let _ = ready_tx.send(Err(redact_pg_error("connect", &error)));
                            return;
                        }
                    };
                    match query_try_advisory_lock(&mut client, &name) {
                        Ok(true) => {
                            let _ = ready_tx.send(Ok(()));
                        }
                        Ok(false) => {
                            let _ = ready_tx.send(Err(format!("lock already held for {name}")));
                            return;
                        }
                        Err(error) => {
                            let _ = ready_tx.send(Err(redact_pg_error("lock", &error)));
                            return;
                        }
                    }
                    let _ = release_rx.recv();
                    let _ = client.query_one(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        &[&name],
                    );
                })
                .map_err(|error| format!("spawn independent lock failed: {}", error.kind()))?;
            ready_rx
                .recv()
                .map_err(|_| "independent lock thread disconnected".to_owned())??;
            Ok(Self {
                release_tx: Some(release_tx),
                handle: Some(handle),
            })
        }
    }

    impl Drop for IndependentAdvisoryLock {
        fn drop(&mut self) {
            if let Some(tx) = self.release_tx.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn schema_exists(base_url: &str, schema_name: &str) -> Result<bool, String> {
        let mut config = parse_postgres_url(base_url).map_err(|error| error.to_string())?;
        config.connect_timeout(PG_TEST_CONNECT_TIMEOUT);
        let target = schema_name.to_owned();
        thread::Builder::new()
            .name("test-schema-exists".to_owned())
            .spawn(move || -> Result<bool, String> {
                let mut client = config
                    .connect(NoTls)
                    .map_err(|error| redact_pg_error("exists_connect", &error))?;
                let row = client
                    .query_one(
                        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
                        &[&target],
                    )
                    .map_err(|error| redact_pg_error("exists_query", &error))?;
                Ok(row.get(0))
            })
            .map_err(|error| format!("spawn schema_exists failed: {}", error.kind()))?
            .join()
            .map_err(|_| "schema_exists thread panicked".to_owned())?
    }

    fn uuid_v7_with_timestamp_ms(ts_ms: u64) -> Uuid {
        let low_mask = (1_u128 << 80) - 1;
        let base = Uuid::now_v7().as_u128() & low_mask;
        let stamped = ((u128::from(ts_ms) & ((1_u128 << 48) - 1)) << 80) | base;
        Uuid::from_u128(stamped)
    }

    fn uuid_v4_from_entropy() -> Uuid {
        let mut bits = Uuid::now_v7().as_u128();
        // Clear version nibble (bits 76..80) and set version 4 (0b0100).
        bits = (bits & !(0xF_u128 << 76)) | (0x4_u128 << 76);
        Uuid::from_u128(bits)
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn advisory_lock_guards_live_schemas_and_sweep_drops_only_unlocked_stale_uuid_v7()
    -> Result<(), Box<dyn std::error::Error>> {
        let base_url = TestPostgresSchema::base_database_url();
        ensure_startup_sweep_once();

        // 1. Both create_in and sweep refuse database names that do not end with `_test`.
        for non_test_url in [
            "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration",
            "postgresql://heterarchy:heterarchy@127.0.0.1:5433",
        ] {
            assert!(
                TestPostgresSchema::create_in(non_test_url).is_err(),
                "create_in must refuse non-*_test URL"
            );
            assert!(
                try_sweep_stale_test_schemas(
                    non_test_url,
                    current_unix_ms(),
                    STALE_SWEEP_DROP_CAP,
                )
                .is_err(),
                "sweep must refuse non-*_test URL"
            );
        }

        // 2. Live TestPostgresSchema holds its session advisory lock until Drop.
        let live_schema = TestPostgresSchema::create()?;
        let live_name = live_schema.schema_name().to_owned();
        assert!(
            IndependentAdvisoryLock::acquire(&base_url, &live_name).is_err(),
            "second connection must observe live advisory lock held by TestPostgresSchema"
        );
        drop(live_schema);
        assert!(!schema_exists(&base_url, &live_name)?);
        let relocked_after_drop = IndependentAdvisoryLock::acquire(&base_url, &live_name)?;
        drop(relocked_after_drop);

        // 3. Sweep boundary matrix:
        //    Use low epoch timestamps for stale UUIDv7 fixtures so they sort ahead
        //    of any historical `test_019...` schemas under `ORDER BY nspname` + cap 50.
        //    Acquire `stale_locked` BEFORE `CREATE SCHEMA` (zero unlocked window) and
        //    hold `stale_unlocked` across fixture creation until immediately before sweep.
        let now_ms = current_unix_ms();
        let stale_unlocked_name = format!("test_{}", uuid_v7_with_timestamp_ms(10_000).simple());
        let stale_unlocked_setup_lock =
            IndependentAdvisoryLock::acquire(&base_url, &stale_unlocked_name)?;
        let stale_unlocked = RawSchemaCleanup::create(&base_url, stale_unlocked_name)?;
        let stale_capped_name = format!("test_{}", uuid_v7_with_timestamp_ms(15_000).simple());
        let stale_capped_setup_lock =
            IndependentAdvisoryLock::acquire(&base_url, &stale_capped_name)?;
        let stale_capped = RawSchemaCleanup::create(&base_url, stale_capped_name)?;

        let stale_locked_name = format!("test_{}", uuid_v7_with_timestamp_ms(20_000).simple());
        let held_lock = IndependentAdvisoryLock::acquire(&base_url, &stale_locked_name)?;
        let stale_locked = RawSchemaCleanup::create(&base_url, stale_locked_name)?;

        let fresh_unlocked = RawSchemaCleanup::create(
            &base_url,
            format!(
                "test_{}",
                uuid_v7_with_timestamp_ms(now_ms.saturating_sub(60_000)).simple()
            ),
        )?;
        let boundary_1h_unlocked = RawSchemaCleanup::create(
            &base_url,
            format!(
                "test_{}",
                uuid_v7_with_timestamp_ms(now_ms.saturating_sub(STALE_SCHEMA_MIN_AGE_MS)).simple()
            ),
        )?;
        let future_unlocked = RawSchemaCleanup::create(
            &base_url,
            format!(
                "test_{}",
                uuid_v7_with_timestamp_ms(now_ms.saturating_add(600_000)).simple()
            ),
        )?;
        let non_v7_uuid = RawSchemaCleanup::create(
            &base_url,
            format!("test_{}", uuid_v4_from_entropy().simple()),
        )?;
        let suffix = &Uuid::now_v7().simple().to_string()[..8];
        let non_matching_name =
            RawSchemaCleanup::create(&base_url, format!("test_custom_{suffix}"))?;

        drop(stale_unlocked_setup_lock);
        drop(stale_capped_setup_lock);
        // Two eligible schemas, cap 1: one sweep stops at its cap.
        assert_eq!(try_sweep_stale_test_schemas(&base_url, now_ms, 1)?, 1);
        assert!(
            schema_exists(&base_url, stale_capped.name())?,
            "sweep must not drop past its cap"
        );
        let dropped = try_sweep_stale_test_schemas(&base_url, now_ms, STALE_SWEEP_DROP_CAP)?;
        assert!(dropped >= 1, "expected stale_capped to be swept");
        assert!(!schema_exists(&base_url, stale_capped.name())?);

        assert!(
            !schema_exists(&base_url, stale_unlocked.name())?,
            "unlocked >1h-old UUIDv7 test schema must be dropped by sweep"
        );
        assert!(
            schema_exists(&base_url, stale_locked.name())?,
            "advisory-locked >1h-old UUIDv7 test schema must survive sweep"
        );
        assert!(
            schema_exists(&base_url, fresh_unlocked.name())?,
            "unlocked <1h-old UUIDv7 test schema must survive sweep"
        );
        assert!(
            schema_exists(&base_url, boundary_1h_unlocked.name())?,
            "unlocked ==1h-old UUIDv7 test schema must survive sweep"
        );
        assert!(
            schema_exists(&base_url, future_unlocked.name())?,
            "future-timestamp UUIDv7 test schema must survive sweep"
        );
        assert!(
            schema_exists(&base_url, non_v7_uuid.name())?,
            "37-char non-v7 UUID test schema must not be touched"
        );
        assert!(
            schema_exists(&base_url, non_matching_name.name())?,
            "non-UUID test_* schema must not be touched"
        );

        drop(held_lock);
        Ok(())
    }
}
