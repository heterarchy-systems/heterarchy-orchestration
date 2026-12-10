//! Synchronous PostgreSQL `Connection`, `Transaction`, `Statement`, and row
//! iterators backed by a dedicated non-Tokio [`PgWorker`].

use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;
use postgres::types::ToSql;

use crate::pg_db::error::Error;
use crate::pg_db::registry::{create_ephemeral_schema, get_or_create_schema_for_path};
use crate::pg_db::translate::{translate_batch, translate_statement};
use crate::pg_db::value::{Params, PgParam, Row, bind_params_for_statement};
use crate::pg_db::worker::{BeginWriteLock, PgWorker};

/// Transaction concurrency behavior mirroring SQLite's deferred vs immediate
/// writer serialization semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionBehavior {
    /// Read snapshot transaction without taking the schema write lock.
    Deferred,
    /// Write transaction serialized per PostgreSQL schema via an advisory
    /// transaction lock (`pg_advisory_xact_lock`).
    Immediate,
    /// Exclusive write transaction (identical serialization to `Immediate`).
    Exclusive,
}

type BusyHandlerFn = fn(i32) -> bool;

/// Synchronous PostgreSQL connection hosted on a dedicated OS thread.
#[derive(Debug)]
pub struct Connection {
    worker: PgWorker,
    in_transaction: AtomicBool,
    recall_gate_enabled: AtomicBool,
    total_changes: AtomicU64,
    busy_handler: Mutex<Option<BusyHandlerFn>>,
    _test_schema_keepalive: Option<Arc<TestPostgresSchema>>,
}

impl Connection {
    /// Open a PostgreSQL connection to `database_url` on a dedicated OS thread.
    ///
    /// # Errors
    /// Rejects invalid URLs or PostgreSQL connection failures without echoing
    /// credentials.
    pub fn open_postgres(database_url: &str) -> Result<Self, Error> {
        Self::open_postgres_named(database_url, "pg-operations", false, None)
    }

    /// Open a read-only PostgreSQL session (`default_transaction_read_only = on`).
    ///
    /// # Errors
    /// Rejects invalid URLs, connection failures, or session configuration errors.
    pub fn open_postgres_read_only(database_url: &str) -> Result<Self, Error> {
        Self::open_postgres_named(database_url, "pg-operations-ro", true, None)
    }

    pub(crate) fn open_postgres_with_keepalive(
        database_url: &str,
        thread_name: &str,
        keepalive: Option<Arc<TestPostgresSchema>>,
    ) -> Result<Self, Error> {
        Self::open_postgres_named(database_url, thread_name, false, keepalive)
    }

    pub(crate) fn open_postgres_read_only_with_keepalive(
        database_url: &str,
        thread_name: &str,
        keepalive: Option<Arc<TestPostgresSchema>>,
    ) -> Result<Self, Error> {
        Self::open_postgres_named(database_url, thread_name, true, keepalive)
    }

    fn open_postgres_named(
        database_url: &str,
        thread_name: &str,
        read_only: bool,
        keepalive: Option<Arc<TestPostgresSchema>>,
    ) -> Result<Self, Error> {
        let worker = PgWorker::connect(database_url, thread_name, read_only)?;
        Ok(Self {
            worker,
            in_transaction: AtomicBool::new(false),
            recall_gate_enabled: AtomicBool::new(false),
            total_changes: AtomicU64::new(0),
            busy_handler: Mutex::new(None),
            _test_schema_keepalive: keepalive,
        })
    }

    /// Open a path-keyed isolated PostgreSQL test schema (used by unit test
    /// fixtures that share a path across connections).
    ///
    /// # Errors
    /// Returns [`Error::Worker`] if schema allocation or connection fails.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, Error> {
        let schema = get_or_create_schema_for_path(path.as_ref())?;
        let url = schema.database_url().to_owned();
        Self::open_postgres_named(&url, "pg-operations-test", false, Some(schema))
    }

    /// Open a fresh ephemeral PostgreSQL test schema (used by unit tests
    /// replacing `rusqlite::Connection::open_in_memory`).
    ///
    /// # Errors
    /// Returns [`Error::Worker`] if schema allocation or connection fails.
    pub fn open_in_memory() -> Result<Self, Error> {
        let schema = create_ephemeral_schema()?;
        let url = schema.database_url().to_owned();
        Self::open_postgres_named(&url, "pg-operations-mem", false, Some(schema))
    }

    /// Connection-scoped `INV-R5` recall runtime admission flag. Resets to
    /// `false` on every fresh connection.
    #[must_use]
    pub fn agent_recall_runtime_enabled(&self) -> bool {
        self.recall_gate_enabled.load(Ordering::Acquire)
    }

    /// Update the connection-scoped `INV-R5` recall runtime admission flag.
    pub fn set_agent_recall_runtime_enabled(&self, enabled: bool) {
        self.recall_gate_enabled.store(enabled, Ordering::Release);
    }

    /// Total rows modified across statements executed on this connection.
    #[must_use]
    pub fn total_changes(&self) -> u64 {
        self.total_changes.load(Ordering::Acquire)
    }

    /// Returns `true` when this connection is not inside an explicit transaction.
    #[must_use]
    pub fn is_autocommit(&self) -> bool {
        !self.in_transaction.load(Ordering::Acquire)
    }

    /// Register a callback invoked when an `Immediate` write transaction waits
    /// on another connection's schema advisory lock.
    ///
    /// # Errors
    /// Returns [`Error::Worker`] if the internal handler lock is poisoned.
    pub fn busy_handler(&self, handler: Option<fn(i32) -> bool>) -> Result<(), Error> {
        let mut guard = self
            .busy_handler
            .lock()
            .map_err(|_| Error::Worker("busy handler lock poisoned".to_owned()))?;
        *guard = handler;
        Ok(())
    }

    /// Configure lock wait timeout (`SET lock_timeout`) on this session.
    ///
    /// # Errors
    /// Returns PostgreSQL session configuration failures.
    pub fn busy_timeout(&self, timeout: Duration) -> Result<(), Error> {
        let ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self.worker.exec(move |state| state.set_lock_timeout_ms(ms))
    }

    /// Begin a deferred transaction (`BEGIN`).
    ///
    /// # Errors
    /// Returns PostgreSQL `BEGIN` errors.
    pub fn transaction(&mut self) -> Result<Transaction<'_>, Error> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    /// Begin a transaction with explicit concurrency behavior.
    ///
    /// # Errors
    /// Returns PostgreSQL `BEGIN` or advisory-lock errors.
    pub fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>, Error> {
        self.begin_transaction(behavior)
    }

    /// Begin a read transaction from a shared `&Connection` reference.
    ///
    /// # Errors
    /// Returns PostgreSQL `BEGIN` errors.
    pub fn unchecked_transaction(&self) -> Result<Transaction<'_>, Error> {
        self.begin_transaction(TransactionBehavior::Deferred)
    }

    fn begin_transaction(&self, behavior: TransactionBehavior) -> Result<Transaction<'_>, Error> {
        let handler = self.busy_handler.lock().ok().and_then(|guard| *guard);
        let write_lock = match (behavior, handler) {
            (TransactionBehavior::Deferred, _) => BeginWriteLock::None,
            (TransactionBehavior::Immediate | TransactionBehavior::Exclusive, Some(callback)) => {
                BeginWriteLock::WithHandler(callback)
            }
            (TransactionBehavior::Immediate | TransactionBehavior::Exclusive, None) => {
                BeginWriteLock::Blocking
            }
        };
        self.worker.exec(move |state| state.begin_tx(write_lock))?;
        self.in_transaction.store(true, Ordering::Release);
        Ok(Transaction {
            conn: self,
            committed: false,
        })
    }

    #[doc(hidden)]
    pub fn backend_pid(&self) -> Result<i32, Error> {
        self.query_row_raw("SELECT pg_backend_pid()", [], |row| row.get(0))
    }

    /// Execute raw PostgreSQL SQL directly without SQLite translation (used for
    /// native `orchestration_schema_migrations` and `pg_catalog` statements).
    ///
    /// # Errors
    /// Returns PostgreSQL execution errors.
    pub(crate) fn execute_raw<P: Params>(&self, sql: &str, params: P) -> Result<usize, Error> {
        let owned_params = params.to_pg_params()?;
        let owned_sql = sql.to_owned();
        self.run_execute(owned_sql, owned_params)
    }

    /// Execute a raw PostgreSQL batch without SQLite translation.
    ///
    /// # Errors
    /// Returns PostgreSQL batch execution errors.
    pub(crate) fn execute_batch_raw(&self, sql: &str) -> Result<(), Error> {
        let owned_sql = sql.to_owned();
        self.worker.exec(move |state| {
            state.clear_cache();
            state.batch_execute("batch_execute_raw", &owned_sql)
        })
    }

    /// Query rows using raw PostgreSQL SQL without SQLite translation.
    ///
    /// # Errors
    /// Returns PostgreSQL query errors.
    pub(crate) fn query_rows_raw<P: Params>(
        &self,
        sql: &str,
        params: P,
    ) -> Result<Vec<Row<'static>>, Error> {
        let owned_params = params.to_pg_params()?;
        let owned_sql = sql.to_owned();
        self.run_query(owned_sql, owned_params)
    }

    /// Query a single row using raw PostgreSQL SQL without SQLite translation.
    ///
    /// # Errors
    /// Returns [`Error::QueryReturnedNoRows`] if empty, or PostgreSQL/decoding errors.
    pub(crate) fn query_row_raw<T, P, F>(&self, sql: &str, params: P, map: F) -> Result<T, Error>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T, Error>,
    {
        let rows = self.query_rows_raw(sql, params)?;
        let Some(first) = rows.first() else {
            return Err(Error::QueryReturnedNoRows);
        };
        map(first)
    }

    /// Execute a single translated SQL statement and return affected row count.
    ///
    /// # Errors
    /// Returns PostgreSQL execution or parameter conversion errors.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> Result<usize, Error> {
        let owned_params = params.to_pg_params()?;
        let translated = translate_statement(sql);
        if translated.trim().is_empty() {
            return Ok(0);
        }
        self.run_execute(translated, owned_params)
    }

    /// Execute a semicolon-delimited SQL batch (translating DDL, triggers, and
    /// DML statements for PostgreSQL).
    ///
    /// # Errors
    /// Returns PostgreSQL execution errors.
    pub fn execute_batch(&self, batch_sql: &str) -> Result<(), Error> {
        let statements = translate_batch(batch_sql);
        if statements.is_empty() {
            return Ok(());
        }
        self.worker.exec(move |state| {
            state.clear_cache();
            for stmt in statements {
                state.batch_execute("batch_execute", &stmt)?;
            }
            Ok(())
        })
    }

    /// Execute a translated query expected to return one row and map it via `map`.
    ///
    /// # Errors
    /// Returns [`Error::QueryReturnedNoRows`] if zero rows match, or PostgreSQL
    /// query/decoding errors.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> Result<T, Error>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T, Error>,
    {
        let owned_params = params.to_pg_params()?;
        let translated = translate_statement(sql);
        let rows = self.run_query(translated, owned_params)?;
        let Some(first) = rows.first() else {
            return Err(Error::QueryReturnedNoRows);
        };
        map(first)
    }

    /// Prepare a translated SQL statement for repeated execution or row iteration.
    ///
    /// # Errors
    /// Always succeeds lazily on construction; SQL preparation occurs on execution.
    pub fn prepare(&self, sql: &str) -> Result<Statement<'_>, Error> {
        Ok(Statement {
            conn: self,
            translated_sql: translate_statement(sql),
        })
    }

    /// Compatibility no-op for SQLite connection PRAGMAs (`foreign_keys`, etc.).
    ///
    /// # Errors
    /// Never fails for supported PostgreSQL no-op pragmas.
    pub fn pragma_update<V>(
        &self,
        _database: Option<&str>,
        _name: &str,
        _value: V,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Compatibility query for catalog metadata pragmas (`user_version` and
    /// `application_id`) mapped onto PostgreSQL `orchestration_schema_migrations`.
    ///
    /// # Errors
    /// Returns PostgreSQL query or decoding errors.
    pub fn pragma_query_value<T, F>(
        &self,
        _database: Option<&str>,
        name: &str,
        map: F,
    ) -> Result<T, Error>
    where
        F: FnOnce(&Row<'_>) -> Result<T, Error>,
    {
        match name {
            "user_version" => self.query_row_raw(
                "SELECT CASE \
                    WHEN to_regclass(format('%I.orchestration_schema_migrations', current_schema())) IS NULL THEN 0::bigint \
                    ELSE COALESCE((SELECT schema_version::bigint FROM orchestration_schema_migrations WHERE component = 'agent_operations'), 0::bigint) \
                 END",
                [],
                map,
            ),
            "application_id" => self.query_row_raw(
                "SELECT CASE \
                    WHEN to_regclass(format('%I.orchestration_schema_migrations', current_schema())) IS NOT NULL \
                     AND EXISTS(SELECT 1 FROM orchestration_schema_migrations WHERE component = 'agent_operations') \
                    THEN 1213157200::bigint \
                    ELSE 0::bigint \
                 END",
                [],
                map,
            ),
            _ => Err(Error::QueryReturnedNoRows),
        }
    }

    /// Drop all `CHECK` constraints on `table_name` in the current schema so
    /// corruption-injection tests can write malformed column values directly.
    ///
    /// # Errors
    /// Returns PostgreSQL DDL errors.
    #[cfg(test)]
    pub(crate) fn drop_check_constraints_for_test(&self, table_name: &str) -> Result<(), Error> {
        let escaped = table_name.replace('\'', "''");
        let mut sql = String::from(
            "DO $ops_drop_chk$ DECLARE _con RECORD; BEGIN \
             FOR _con IN \
               SELECT con.conname \
               FROM pg_catalog.pg_constraint con \
               JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid \
               JOIN pg_catalog.pg_namespace nsp ON nsp.oid = rel.relnamespace \
               WHERE nsp.nspname = current_schema() \
                 AND rel.relname = '",
        );
        sql.push_str(&escaped);
        sql.push_str(
            "' AND con.contype = 'c' \
             LOOP \
               EXECUTE 'ALTER TABLE ' || quote_ident('",
        );
        sql.push_str(&escaped);
        sql.push_str(
            "') || ' DROP CONSTRAINT ' || quote_ident(_con.conname); \
             END LOOP; END $ops_drop_chk$;",
        );
        self.execute_batch_raw(&sql)
    }

    /// Drop all `FOREIGN KEY` constraints on `table_name` in the current schema
    /// so external corruption-injection tests can simulate dangling references.
    ///
    /// # Errors
    /// Returns PostgreSQL DDL errors.
    #[cfg(test)]
    pub(crate) fn drop_foreign_keys_for_test(&self, table_name: &str) -> Result<(), Error> {
        let escaped = table_name.replace('\'', "''");
        let mut sql = String::from(
            "DO $ops_drop_fk$ DECLARE _con RECORD; BEGIN \
             FOR _con IN \
               SELECT con.conname \
               FROM pg_catalog.pg_constraint con \
               JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid \
               JOIN pg_catalog.pg_namespace nsp ON nsp.oid = rel.relnamespace \
               WHERE nsp.nspname = current_schema() \
                 AND rel.relname = '",
        );
        sql.push_str(&escaped);
        sql.push_str(
            "' AND con.contype = 'f' \
             LOOP \
               EXECUTE 'ALTER TABLE ' || quote_ident('",
        );
        sql.push_str(&escaped);
        sql.push_str(
            "') || ' DROP CONSTRAINT ' || quote_ident(_con.conname); \
             END LOOP; END $ops_drop_fk$;",
        );
        self.execute_batch_raw(&sql)
    }

    fn run_execute(&self, sql: String, params: Vec<PgParam>) -> Result<usize, Error> {
        let first = self.run_execute_once(sql.clone(), params.clone());
        if let Err(ref error) = first
            && error.is_cached_plan_invalidation()
        {
            let _ = self.worker.exec(|state| {
                state.clear_cache();
                Ok(())
            });
            return self.run_execute_once(sql, params);
        }
        first
    }

    fn run_execute_once(&self, sql: String, params: Vec<PgParam>) -> Result<usize, Error> {
        let modified = self.worker.exec(move |state| {
            let stmt = state.prepare_cached(&sql, &params)?;
            let bound = bind_params_for_statement(stmt.params(), &params)?;
            let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(Box::as_ref).collect();
            state.execute_statement(&stmt, &refs)
        })?;
        self.total_changes.fetch_add(modified, Ordering::AcqRel);
        usize::try_from(modified).map_err(|_| Error::Worker("row count overflow".to_owned()))
    }

    fn run_query(&self, sql: String, params: Vec<PgParam>) -> Result<Vec<Row<'static>>, Error> {
        let first = self.run_query_once(sql.clone(), params.clone());
        if let Err(ref error) = first
            && error.is_cached_plan_invalidation()
        {
            let _ = self.worker.exec(|state| {
                state.clear_cache();
                Ok(())
            });
            return self.run_query_once(sql, params);
        }
        first
    }

    fn run_query_once(
        &self,
        sql: String,
        params: Vec<PgParam>,
    ) -> Result<Vec<Row<'static>>, Error> {
        self.worker.exec(move |state| {
            let stmt = state.prepare_cached(&sql, &params)?;
            let bound = bind_params_for_statement(stmt.params(), &params)?;
            let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(Box::as_ref).collect();
            let pg_rows = state.query_statement(&stmt, &refs)?;
            let mut rows = Vec::with_capacity(pg_rows.len());
            for pg_row in &pg_rows {
                rows.push(Row::from_pg_row(pg_row)?);
            }
            Ok(rows)
        })
    }
}

/// Active PostgreSQL transaction scoped to a [`Connection`]. Rolls back
/// automatically on `Drop` if [`Transaction::commit`] was not called.
#[derive(Debug)]
pub struct Transaction<'conn> {
    conn: &'conn Connection,
    committed: bool,
}

impl Transaction<'_> {
    /// Commit this transaction (`COMMIT`).
    ///
    /// # Errors
    /// Returns PostgreSQL `COMMIT` errors (uncertain/unconfirmed commit).
    pub fn commit(mut self) -> Result<(), Error> {
        self.committed = true;
        self.conn.in_transaction.store(false, Ordering::Release);
        self.conn
            .worker
            .exec(super::worker::PgWorkerState::commit_tx)
    }

    /// Explicitly roll back this transaction (`ROLLBACK`).
    ///
    /// # Errors
    /// Returns PostgreSQL `ROLLBACK` errors.
    pub fn rollback(mut self) -> Result<(), Error> {
        self.committed = true;
        self.conn.in_transaction.store(false, Ordering::Release);
        self.conn
            .worker
            .exec(super::worker::PgWorkerState::rollback_tx)
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.conn.in_transaction.store(false, Ordering::Release);
            let _ = self
                .conn
                .worker
                .exec(super::worker::PgWorkerState::rollback_tx);
        }
    }
}

/// Prepared statement wrapper borrowing a [`Connection`].
#[derive(Debug)]
pub struct Statement<'conn> {
    conn: &'conn Connection,
    translated_sql: String,
}

impl Statement<'_> {
    /// Execute this statement with `params` and return modified row count.
    ///
    /// # Errors
    /// Returns PostgreSQL execution or parameter conversion errors.
    pub fn execute<P: Params>(&mut self, params: P) -> Result<usize, Error> {
        let owned_params = params.to_pg_params()?;
        if self.translated_sql.trim().is_empty() {
            return Ok(0);
        }
        self.conn
            .run_execute(self.translated_sql.clone(), owned_params)
    }

    /// Execute this query and materialize a [`Rows`] cursor.
    ///
    /// # Errors
    /// Returns PostgreSQL query or parameter conversion errors.
    pub fn query<P: Params>(&mut self, params: P) -> Result<Rows, Error> {
        let owned_params = params.to_pg_params()?;
        let rows = self
            .conn
            .run_query(self.translated_sql.clone(), owned_params)?;
        Ok(Rows { rows, cursor: 0 })
    }

    /// Execute this query and map every row via `map`.
    ///
    /// # Errors
    /// Returns PostgreSQL query or parameter conversion errors.
    pub fn query_map<T, P, F>(&mut self, params: P, map: F) -> Result<MappedRows<T, F>, Error>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> Result<T, Error>,
    {
        let owned_params = params.to_pg_params()?;
        let rows = self
            .conn
            .run_query(self.translated_sql.clone(), owned_params)?;
        Ok(MappedRows {
            rows: rows.into_iter(),
            map,
            _marker: std::marker::PhantomData,
        })
    }

    /// Execute this query expecting a single row and map it via `map`.
    ///
    /// # Errors
    /// Returns [`Error::QueryReturnedNoRows`] if zero rows match, or PostgreSQL
    /// query/decoding errors.
    pub fn query_row<T, P, F>(&mut self, params: P, map: F) -> Result<T, Error>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T, Error>,
    {
        let owned_params = params.to_pg_params()?;
        let rows = self
            .conn
            .run_query(self.translated_sql.clone(), owned_params)?;
        let Some(first) = rows.first() else {
            return Err(Error::QueryReturnedNoRows);
        };
        map(first)
    }
}

/// Cursor over materialized PostgreSQL rows matching `rusqlite::Rows::next`.
#[derive(Debug)]
pub struct Rows {
    rows: Vec<Row<'static>>,
    cursor: usize,
}

impl Rows {
    /// Advance to the next row, returning `Ok(None)` at EOF.
    ///
    /// # Errors
    /// Never fails after rows have been materialized.
    #[allow(
        clippy::should_implement_trait,
        reason = "mirrors rusqlite::Rows::next lending signature returning Result<Option<&Row>>"
    )]
    pub fn next(&mut self) -> Result<Option<&Row<'static>>, Error> {
        if self.cursor < self.rows.len() {
            let idx = self.cursor;
            self.cursor += 1;
            Ok(Some(&self.rows[idx]))
        } else {
            Ok(None)
        }
    }
}

/// Iterator over mapped PostgreSQL rows matching `rusqlite::MappedRows`.
pub struct MappedRows<T, F> {
    rows: std::vec::IntoIter<Row<'static>>,
    map: F,
    _marker: std::marker::PhantomData<T>,
}

impl<T, F> Iterator for MappedRows<T, F>
where
    F: FnMut(&Row<'_>) -> Result<T, Error>,
{
    type Item = Result<T, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rows.next().map(|row| (self.map)(&row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_db::params;

    #[test]
    fn worker_reconnects_after_termination_restoring_session_state_and_fencing_mid_tx_disconnect()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let mut conn = Connection::open_postgres(schema.database_url())?;
        conn.busy_timeout(Duration::from_millis(3456))?;
        conn.execute_batch(
            "CREATE TABLE reconnect_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
        )?;
        conn.execute(
            "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
            params![1_i64, "initial"],
        )?;
        // Prime the prepared-statement cache with a parameterized read before termination.
        let before: String = conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        )?;
        assert_eq!(before, "initial");

        let pid1 = conn.backend_pid()?;
        assert!(schema.terminate_backend_pid(pid1)?);

        // First command after termination (using the cached prepared statement) MUST fail (no retry).
        let first_after_kill: Result<String, Error> = conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        );
        assert!(first_after_kill.is_err());

        // Second command reconnects, clears stale Statement cache, re-prepares, and restores session settings.
        let after_reconnect: String = conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        )?;
        assert_eq!(after_reconnect, "initial");
        // Reuse the newly cached prepared statement on the reconnected client.
        let cached_again: String = conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        )?;
        assert_eq!(cached_again, "initial");

        let pid2 = conn.backend_pid()?;
        assert_ne!(pid2, pid1);
        let parallel_workers: String =
            conn.query_row_raw("SHOW max_parallel_workers_per_gather", [], |row| row.get(0))?;
        assert_eq!(parallel_workers, "0");
        let lock_timeout: String = conn.query_row_raw("SHOW lock_timeout", [], |row| row.get(0))?;
        assert_eq!(lock_timeout, "3456ms");
        let current_schema: String =
            conn.query_row_raw("SELECT current_schema()", [], |row| row.get(0))?;
        assert_eq!(current_schema, schema.schema_name());

        assert_read_only_reconnect(&schema)?;
        assert_mid_tx_disconnect_fences_commits(&mut conn, &schema)?;
        Ok(())
    }

    fn assert_read_only_reconnect(
        schema: &TestPostgresSchema,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let ro_conn = Connection::open_postgres_read_only(schema.database_url())?;
        let ro_pid1 = ro_conn.backend_pid()?;
        assert!(schema.terminate_backend_pid(ro_pid1)?);
        let ro_first: Result<String, Error> = ro_conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        );
        assert!(ro_first.is_err());
        let ro_label: String = ro_conn.query_row(
            "SELECT label FROM reconnect_items WHERE id = ?1",
            [1_i64],
            |row| row.get(0),
        )?;
        assert_eq!(ro_label, "initial");
        let ro_mode: String =
            ro_conn.query_row_raw("SHOW default_transaction_read_only", [], |row| row.get(0))?;
        assert_eq!(ro_mode, "on");
        assert!(
            ro_conn
                .execute(
                    "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                    params![99_i64, "forbidden-ro-write"],
                )
                .is_err()
        );
        Ok(())
    }

    fn assert_mid_tx_disconnect_fences_commits(
        conn: &mut Connection,
        schema: &TestPostgresSchema,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // 1. Mid-tx disconnect fails subsequent statements AND commit without auto-committing.
        {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                params![2_i64, "uncommitted-before-kill"],
            )?;
            let tx_pid = tx.backend_pid()?;
            assert!(schema.terminate_backend_pid(tx_pid)?);

            let stmt_a = tx.execute(
                "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                params![3_i64, "mid-tx-after-kill-a"],
            );
            assert!(stmt_a.is_err());

            // Statement B on the same broken transaction MUST NOT reconnect or auto-commit!
            let stmt_b = tx.execute(
                "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                params![4_i64, "mid-tx-after-kill-b"],
            );
            assert!(stmt_b.is_err());

            assert!(tx.commit().is_err());
        }

        // 2. `Drop for Transaction` after mid-tx disconnect clears tx_active without
        //    reconnecting in Drop, allowing the next top-level command to reconnect cleanly.
        {
            let tx2 = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx2.execute(
                "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                params![5_i64, "uncommitted-drop-path"],
            )?;
            let tx2_pid = tx2.backend_pid()?;
            assert!(schema.terminate_backend_pid(tx2_pid)?);
            assert!(
                tx2.execute(
                    "INSERT INTO reconnect_items(id, label) VALUES (?1, ?2)",
                    params![6_i64, "after-kill-drop-path"],
                )
                .is_err()
            );
        }

        let surviving_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM reconnect_items", [], |row| row.get(0))?;
        assert_eq!(surviving_count, 1);
        let lock_timeout_after_tx: String =
            conn.query_row_raw("SHOW lock_timeout", [], |row| row.get(0))?;
        assert_eq!(lock_timeout_after_tx, "3456ms");
        Ok(())
    }

    #[test]
    fn disconnect_between_last_statement_and_commit_errors_without_committing_and_reconnects()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let mut conn = Connection::open_postgres(schema.database_url())?;
        conn.execute_batch(
            "CREATE TABLE commit_fence_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
        )?;
        conn.execute(
            "INSERT INTO commit_fence_items(id, label) VALUES (?1, ?2)",
            params![1_i64, "committed-baseline"],
        )?;

        {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "INSERT INTO commit_fence_items(id, label) VALUES (?1, ?2)",
                params![2_i64, "uncommitted-pre-commit-kill"],
            )?;
            let tx_pid = tx.backend_pid()?;
            assert!(schema.terminate_backend_pid(tx_pid)?);
            assert!(tx.commit().is_err());
        }

        let count: i64 = conn.query_row("SELECT COUNT(*) FROM commit_fence_items", [], |row| {
            row.get(0)
        })?;
        assert_eq!(count, 1);
        Ok(())
    }

    #[test]
    fn explicit_rollback_on_dead_connection_returns_ok_and_next_command_reconnects()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let mut conn = Connection::open_postgres(schema.database_url())?;
        conn.execute_batch(
            "CREATE TABLE rollback_fence_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
        )?;

        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO rollback_fence_items(id, label) VALUES (?1, ?2)",
            params![1_i64, "uncommitted-explicit-rollback"],
        )?;
        let tx_pid = tx.backend_pid()?;
        assert!(schema.terminate_backend_pid(tx_pid)?);
        tx.rollback()?;

        let count: i64 =
            conn.query_row("SELECT COUNT(*) FROM rollback_fence_items", [], |row| {
                row.get(0)
            })?;
        assert_eq!(count, 0);
        Ok(())
    }

    #[test]
    fn write_lock_failure_in_begin_tx_resets_tx_active_and_reconnects_after_disconnect()
    -> Result<(), Box<dyn std::error::Error>> {
        static BUSY_KILL_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);
        fn abort_after_hook(_attempts: i32) -> bool {
            if let Ok(mut guard) = BUSY_KILL_HOOK.lock()
                && let Some(hook) = guard.take()
            {
                hook();
            }
            false
        }

        let schema = Arc::new(TestPostgresSchema::create()?);
        let mut blocker = Connection::open_postgres(schema.database_url())?;
        let mut conn = Connection::open_postgres(schema.database_url())?;
        conn.execute_batch("CREATE TABLE lock_fail_items (id INTEGER PRIMARY KEY);")?;
        conn.busy_timeout(Duration::from_millis(40))?;

        let _held_write_lock = blocker.transaction_with_behavior(TransactionBehavior::Immediate)?;

        // 1. Blocking write-lock failure (`55P03`) rolls back BEGIN and resets `tx_active = false`,
        //    so a subsequent disconnect fails once and then reconnects cleanly.
        assert!(
            conn.transaction_with_behavior(TransactionBehavior::Immediate)
                .is_err()
        );
        let pid_after_lock_timeout = conn.backend_pid()?;
        assert!(schema.terminate_backend_pid(pid_after_lock_timeout)?);
        let first_after_kill: Result<i64, Error> =
            conn.query_row("SELECT COUNT(*) FROM lock_fail_items", [], |row| row.get(0));
        assert!(first_after_kill.is_err());
        let count_after_reconnect: i64 =
            conn.query_row("SELECT COUNT(*) FROM lock_fail_items", [], |row| row.get(0))?;
        assert_eq!(count_after_reconnect, 0);

        // 2. Try-lock failure where the connection dies before `begin_tx`'s `ROLLBACK` classifies
        //    the fatal `ROLLBACK` error, drops the dead client, resets `tx_active = false`, and
        //    reconnects immediately on the next command without failing a second time.
        let pid_before_busy_kill = conn.backend_pid()?;
        let schema_for_hook = Arc::clone(&schema);
        if let Ok(mut guard) = BUSY_KILL_HOOK.lock() {
            *guard = Some(Box::new(move || {
                let _ = schema_for_hook.terminate_backend_pid(pid_before_busy_kill);
            }));
        }
        conn.busy_handler(Some(abort_after_hook))?;
        assert!(
            conn.transaction_with_behavior(TransactionBehavior::Immediate)
                .is_err()
        );
        let immediate_reconnect: i64 =
            conn.query_row("SELECT COUNT(*) FROM lock_fail_items", [], |row| row.get(0))?;
        assert_eq!(immediate_reconnect, 0);
        assert_ne!(conn.backend_pid()?, pid_before_busy_kill);
        Ok(())
    }

    #[test]
    fn nested_begin_transaction_is_rejected_without_corrupting_outer_transaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let conn = Connection::open_postgres(schema.database_url())?;
        conn.execute_batch("CREATE TABLE nested_tx_items (id INTEGER PRIMARY KEY);")?;

        let outer = conn.unchecked_transaction()?;
        outer.execute("INSERT INTO nested_tx_items(id) VALUES (?1)", [1_i64])?;

        match conn.unchecked_transaction() {
            Err(Error::Worker(detail)) => {
                assert!(
                    detail.contains("transaction already active"),
                    "unexpected nested tx error: {detail}"
                );
            }
            other => return Err(format!("expected Worker error, got {other:?}").into()),
        }

        outer.execute("INSERT INTO nested_tx_items(id) VALUES (?1)", [2_i64])?;
        outer.commit()?;

        let count: i64 =
            conn.query_row("SELECT COUNT(*) FROM nested_tx_items", [], |row| row.get(0))?;
        assert_eq!(count, 2);
        Ok(())
    }
}
