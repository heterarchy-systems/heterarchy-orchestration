//! Dedicated non-Tokio OS thread owner for a synchronous `postgres::Client`.
//!
//! `postgres::Client` manages an internal Tokio runtime and panics if created
//! or driven directly on a Tokio worker thread. Hosting the client and its
//! prepared-statement cache on a dedicated OS thread keeps synchronous catalog
//! calls safe from both plain threads and Tokio async handlers, while
//! reconnecting closed connections on the next top-level command boundary
//! (`!tx_active`) without silent retries or mid-transaction auto-commits.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use heterarchy_orchestration_sessions::parse_postgres_url;
use postgres::error::SqlState;
use postgres::types::{ToSql, Type as PgType};
use postgres::{Client, Config, NoTls, Row as PgRow, Statement};

use crate::pg_db::error::{Error, is_connection_fatal_pg_error, redact_pg_error};
use crate::pg_db::value::PgParam;

const WORKER_QUEUE_CAPACITY: usize = 16;
const MAX_CACHED_STATEMENTS: usize = 512;
const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

type PgJob = Box<dyn FnOnce(&mut PgWorkerState) + Send + 'static>;
pub(crate) type WriteLockBusyHandler = fn(i32) -> bool;

#[derive(Clone, Copy)]
pub(crate) enum BeginWriteLock {
    None,
    Blocking,
    WithHandler(WriteLockBusyHandler),
}

// Reconnect omits schema re-validation under the operational rule that the backend is stopped before restoring or replacing the DB.
fn connect_and_configure(
    config: &Config,
    read_only: bool,
    lock_timeout_ms: Option<u64>,
) -> Result<Client, Error> {
    let mut client = config
        .connect(NoTls)
        .map_err(|error| Error::Worker(redact_pg_error("connect", &error)))?;
    client
        .batch_execute("SET max_parallel_workers_per_gather = 0")
        .map_err(|error| Error::from_pg("set max_parallel_workers_per_gather", &error))?;
    if read_only {
        client
            .batch_execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            .map_err(|error| Error::from_pg("set read only", &error))?;
    }
    if let Some(ms) = lock_timeout_ms {
        let stmt = format!("SET lock_timeout = '{ms}ms'");
        client
            .batch_execute(&stmt)
            .map_err(|error| Error::from_pg("set lock_timeout", &error))?;
    }
    Ok(client)
}

/// Per-connection PostgreSQL client, session state, and prepared-statement
/// cache owned by the dedicated worker thread.
pub(crate) struct PgWorkerState {
    config: Config,
    read_only: bool,
    lock_timeout_ms: Option<u64>,
    tx_active: bool,
    client: Option<Client>,
    stmt_cache: HashMap<String, Statement>,
}

impl PgWorkerState {
    fn new(config: Config, read_only: bool, client: Client) -> Self {
        Self {
            config,
            read_only,
            lock_timeout_ms: None,
            tx_active: false,
            client: Some(client),
            stmt_cache: HashMap::new(),
        }
    }

    pub(crate) fn clear_cache(&mut self) {
        self.stmt_cache.clear();
    }

    fn drop_client(&mut self) {
        self.stmt_cache.clear();
        self.client = None;
    }

    fn sweep_closed_client(&mut self) {
        if self.client.as_ref().is_some_and(Client::is_closed) {
            self.drop_client();
        }
    }

    fn pg_err(&mut self, operation: &'static str, error: &postgres::Error) -> Error {
        if is_connection_fatal_pg_error(error)
            || self.client.as_ref().is_some_and(Client::is_closed)
        {
            self.drop_client();
        }
        Error::from_pg(operation, error)
    }

    fn ensure_client(&mut self) -> Result<&mut Client, Error> {
        if self.tx_active {
            if self.client.as_ref().is_none_or(Client::is_closed) {
                self.drop_client();
                return Err(Error::Worker("transaction connection closed".to_owned()));
            }
            return self
                .client
                .as_mut()
                .ok_or_else(|| Error::Worker("transaction connection closed".to_owned()));
        }

        if self.client.as_ref().is_none_or(Client::is_closed) {
            self.drop_client();
            let reconnected =
                connect_and_configure(&self.config, self.read_only, self.lock_timeout_ms)?;
            self.client = Some(reconnected);
        }
        self.client
            .as_mut()
            .ok_or_else(|| Error::Worker("worker connection unavailable".to_owned()))
    }

    pub(crate) fn set_lock_timeout_ms(&mut self, ms: u64) -> Result<(), Error> {
        let stmt = format!("SET lock_timeout = '{ms}ms'");
        let result = self.ensure_client()?.batch_execute(&stmt);
        match result {
            Ok(()) => {
                self.lock_timeout_ms = Some(ms);
                Ok(())
            }
            Err(error) => Err(self.pg_err("set lock_timeout", &error)),
        }
    }

    pub(crate) fn begin_tx(&mut self, write_lock: BeginWriteLock) -> Result<(), Error> {
        if self.tx_active {
            return Err(Error::Worker("transaction already active".to_owned()));
        }
        let begin_result = self.ensure_client()?.batch_execute("BEGIN");
        if let Err(error) = begin_result {
            return Err(self.pg_err("begin", &error));
        }
        self.tx_active = true;

        // Every lock-step failure, including a closed client, must reach the cleanup
        // below so `tx_active` never stays set without an owning `Transaction`.
        let lock_outcome = match write_lock {
            BeginWriteLock::None => Ok(()),
            BeginWriteLock::WithHandler(callback) => self.acquire_write_lock_with_handler(callback),
            BeginWriteLock::Blocking => match self.ensure_client() {
                Ok(client) => client
                    .batch_execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':ops_write', 0))",
                    )
                    .map_err(|error| self.pg_err("write lock", &error)),
                Err(error) => Err(error),
            },
        };
        if let Err(error) = lock_outcome {
            self.tx_active = false;
            if self.client.as_ref().is_some_and(Client::is_closed) {
                self.drop_client();
            } else if let Some(client) = self.client.as_mut() {
                if let Err(rollback_error) = client.batch_execute("ROLLBACK") {
                    // Classify (57P01/08*/closed drop the dead client); a non-fatal
                    // ROLLBACK failure also drops it so no BEGIN outlives tx_active=false.
                    let _ = self.pg_err("begin rollback", &rollback_error);
                    self.drop_client();
                } else {
                    self.sweep_closed_client();
                }
            }
            return Err(error);
        }

        Ok(())
    }

    fn acquire_write_lock_with_handler(
        &mut self,
        callback: WriteLockBusyHandler,
    ) -> Result<(), Error> {
        let mut attempts: i32 = 0;
        loop {
            let row_result = self.ensure_client()?.query_one(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema() || ':ops_write', 0))",
                &[],
            );
            let row = match row_result {
                Ok(row) => row,
                Err(error) => return Err(self.pg_err("try write lock", &error)),
            };
            let acquired: bool = row.get(0);
            if acquired {
                return Ok(());
            }
            if !callback(attempts) {
                return Err(Error::Worker("write lock busy handler aborted".to_owned()));
            }
            attempts = attempts.saturating_add(1);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) fn commit_tx(&mut self) -> Result<(), Error> {
        self.tx_active = false;
        let Some(client) = self.client.as_mut() else {
            self.stmt_cache.clear();
            return Err(Error::Worker("commit failed: connection closed".to_owned()));
        };
        if client.is_closed() {
            self.drop_client();
            return Err(Error::Worker("commit failed: connection closed".to_owned()));
        }
        let result = client.batch_execute("COMMIT");
        result.map_err(|error| self.pg_err("commit", &error))
    }

    pub(crate) fn rollback_tx(&mut self) -> Result<(), Error> {
        self.tx_active = false;
        let Some(client) = self.client.as_mut() else {
            self.stmt_cache.clear();
            return Ok(());
        };
        if client.is_closed() {
            self.drop_client();
            return Ok(());
        }
        match client.batch_execute("ROLLBACK") {
            Ok(()) => {
                self.sweep_closed_client();
                Ok(())
            }
            Err(error) => {
                let fatal = is_connection_fatal_pg_error(&error)
                    || self.client.as_ref().is_some_and(Client::is_closed);
                // The session may still be inside the transaction, so never reuse it.
                self.drop_client();
                if fatal {
                    return Ok(());
                }
                Err(Error::from_pg("rollback", &error))
            }
        }
    }

    pub(crate) fn batch_execute(
        &mut self,
        operation: &'static str,
        sql: &str,
    ) -> Result<(), Error> {
        let result = self.ensure_client()?.batch_execute(sql);
        result.map_err(|error| self.pg_err(operation, &error))
    }

    pub(crate) fn execute_statement(
        &mut self,
        stmt: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error> {
        let result = self.ensure_client()?.execute(stmt, params);
        result.map_err(|error| self.pg_err("execute", &error))
    }

    pub(crate) fn query_statement(
        &mut self,
        stmt: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<PgRow>, Error> {
        let result = self.ensure_client()?.query(stmt, params);
        result.map_err(|error| self.pg_err("query", &error))
    }

    pub(crate) fn prepare_cached(
        &mut self,
        sql: &str,
        params: &[PgParam],
    ) -> Result<Statement, Error> {
        let _ = self.ensure_client()?;
        if self.stmt_cache.len() >= MAX_CACHED_STATEMENTS {
            self.stmt_cache.clear();
        }
        let all_typed = !params.is_empty()
            && !params
                .iter()
                .any(|param| matches!(param, PgParam::Null(None)));
        if all_typed {
            let types: Vec<PgType> = params.iter().map(PgParam::inferred_pg_type).collect();
            let typed_key = format_typed_cache_key(sql, &types);
            if let Some(cached) = self.stmt_cache.get(&typed_key) {
                return Ok(cached.clone());
            }
            let prepared = self.ensure_client()?.prepare_typed(sql, &types);
            let stmt = match prepared {
                Ok(stmt) => stmt,
                Err(error) => return Err(self.pg_err("prepare_typed", &error)),
            };
            self.stmt_cache.insert(typed_key, stmt.clone());
            return Ok(stmt);
        }
        if let Some(statement) = self.stmt_cache.get(sql) {
            return Ok(statement.clone());
        }
        let prepared = self.ensure_client()?.prepare(sql);
        let statement = match prepared {
            Ok(stmt) => {
                self.stmt_cache.insert(sql.to_owned(), stmt.clone());
                stmt
            }
            Err(error) if error.code() == Some(&SqlState::INDETERMINATE_DATATYPE) => {
                let types: Vec<PgType> = params.iter().map(PgParam::inferred_pg_type).collect();
                let typed_key = format_typed_cache_key(sql, &types);
                if let Some(cached) = self.stmt_cache.get(&typed_key) {
                    return Ok(cached.clone());
                }
                let typed_res = self.ensure_client()?.prepare_typed(sql, &types);
                let stmt = match typed_res {
                    Ok(stmt) => stmt,
                    Err(err) => return Err(self.pg_err("prepare_typed", &err)),
                };
                self.stmt_cache.insert(typed_key, stmt.clone());
                stmt
            }
            Err(error) => return Err(self.pg_err("prepare", &error)),
        };
        Ok(statement)
    }
}

fn format_typed_cache_key(sql: &str, types: &[PgType]) -> String {
    use std::fmt::Write as _;
    let mut key = String::with_capacity(sql.len() + types.len() * 8 + 4);
    key.push_str(sql);
    key.push('\0');
    for ty in types {
        let _ = write!(key, "{},", ty.oid());
    }
    key
}

/// Dedicated synchronous PostgreSQL connection owner.
pub(crate) struct PgWorker {
    sender: Mutex<Option<mpsc::SyncSender<PgJob>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for PgWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PgWorker").finish_non_exhaustive()
    }
}

impl PgWorker {
    pub(crate) fn connect(
        database_url: &str,
        thread_name: &str,
        read_only: bool,
    ) -> Result<Self, Error> {
        let mut config = parse_postgres_url(database_url).map_err(|_| Error::InvalidDatabaseUrl)?;
        config.connect_timeout(PG_CONNECT_TIMEOUT);

        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), Error>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let mut state = match connect_and_configure(&config, read_only, None) {
                    Ok(client) => {
                        if ready_tx.send(Ok(())).is_err() {
                            return;
                        }
                        PgWorkerState::new(config, read_only, client)
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut state);
                    state.sweep_closed_client();
                }
            })
            .map_err(|error| Error::Worker(format!("spawn failed: {}", error.kind())))?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            }),
            Ok(Err(error)) => {
                drop(job_tx);
                let _ = handle.join();
                Err(error)
            }
            Err(_) => {
                drop(job_tx);
                let _ = handle.join();
                Err(Error::Worker(
                    "worker disconnected during connect".to_owned(),
                ))
            }
        }
    }

    pub(crate) fn exec<T, F>(&self, job: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&mut PgWorkerState) -> Result<T, Error> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, Error>>(1);
        let boxed: PgJob = Box::new(move |state| {
            let outcome = job(state);
            let _ = reply_tx.send(outcome);
        });
        let guard = self
            .sender
            .lock()
            .map_err(|_| Error::Worker("worker sender lock poisoned".to_owned()))?;
        let Some(sender) = guard.as_ref() else {
            return Err(Error::Worker("worker channel closed".to_owned()));
        };
        sender
            .send(boxed)
            .map_err(|_| Error::Worker("worker channel disconnected".to_owned()))?;
        drop(guard);
        reply_rx
            .recv()
            .map_err(|_| Error::Worker("worker reply channel closed".to_owned()))?
    }
}

impl Drop for PgWorker {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.sender.lock() {
            let _ = guard.take();
        }
        if let Ok(mut guard) = self.thread.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
    }
}
