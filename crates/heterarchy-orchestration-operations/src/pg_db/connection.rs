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
use crate::pg_db::worker::PgWorker;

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
        Self::open_postgres_named(database_url, "pg-operations", None)
    }

    /// Open a read-only PostgreSQL session (`default_transaction_read_only = on`).
    ///
    /// # Errors
    /// Rejects invalid URLs, connection failures, or session configuration errors.
    pub fn open_postgres_read_only(database_url: &str) -> Result<Self, Error> {
        let conn = Self::open_postgres_named(database_url, "pg-operations-ro", None)?;
        conn.worker.exec(|state| {
            state
                .client
                .batch_execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                .map_err(|error| Error::from_pg("set read only", &error))
        })?;
        Ok(conn)
    }

    pub(crate) fn open_postgres_with_keepalive(
        database_url: &str,
        thread_name: &str,
        keepalive: Option<Arc<TestPostgresSchema>>,
    ) -> Result<Self, Error> {
        Self::open_postgres_named(database_url, thread_name, keepalive)
    }

    fn open_postgres_named(
        database_url: &str,
        thread_name: &str,
        keepalive: Option<Arc<TestPostgresSchema>>,
    ) -> Result<Self, Error> {
        let worker = PgWorker::connect(database_url, thread_name)?;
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
        Self::open_postgres_named(&url, "pg-operations-test", Some(schema))
    }

    /// Open a fresh ephemeral PostgreSQL test schema (used by unit tests
    /// replacing `rusqlite::Connection::open_in_memory`).
    ///
    /// # Errors
    /// Returns [`Error::Worker`] if schema allocation or connection fails.
    pub fn open_in_memory() -> Result<Self, Error> {
        let schema = create_ephemeral_schema()?;
        let url = schema.database_url().to_owned();
        Self::open_postgres_named(&url, "pg-operations-mem", Some(schema))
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
        let stmt = format!("SET lock_timeout = '{ms}ms'");
        self.worker.exec(move |state| {
            state
                .client
                .batch_execute(&stmt)
                .map_err(|error| Error::from_pg("set lock_timeout", &error))
        })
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
        let handler = self
            .busy_handler
            .lock()
            .ok()
            .and_then(|guard| *guard);
        self.worker.exec(move |state| {
            state
                .client
                .batch_execute("BEGIN")
                .map_err(|error| Error::from_pg("begin", &error))?;
            if matches!(
                behavior,
                TransactionBehavior::Immediate | TransactionBehavior::Exclusive
            ) {
                let lock_result = if let Some(callback) = handler {
                    acquire_write_lock_with_handler(&mut state.client, callback)
                } else {
                    state
                        .client
                        .batch_execute(
                            "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':ops_write', 0))",
                        )
                        .map_err(|error| Error::from_pg("write lock", &error))
                };
                if let Err(error) = lock_result {
                    let _ = state.client.batch_execute("ROLLBACK");
                    return Err(error);
                }
            }
            Ok(())
        })?;
        self.in_transaction.store(true, Ordering::Release);
        Ok(Transaction {
            conn: self,
            committed: false,
        })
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
            state
                .client
                .batch_execute(&owned_sql)
                .map_err(|error| Error::from_pg("batch_execute_raw", &error))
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
                state
                    .client
                    .batch_execute(&stmt)
                    .map_err(|error| Error::from_pg("batch_execute", &error))?;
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
            let modified = state
                .client
                .execute(&stmt, &refs)
                .map_err(|error| Error::from_pg("execute", &error))?;
            Ok(modified)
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

    fn run_query_once(&self, sql: String, params: Vec<PgParam>) -> Result<Vec<Row<'static>>, Error> {
        self.worker.exec(move |state| {
            let stmt = state.prepare_cached(&sql, &params)?;
            let bound = bind_params_for_statement(stmt.params(), &params)?;
            let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(Box::as_ref).collect();
            let pg_rows = state
                .client
                .query(&stmt, &refs)
                .map_err(|error| Error::from_pg("query", &error))?;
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
        self.conn.worker.exec(|state| {
            state
                .client
                .batch_execute("COMMIT")
                .map_err(|error| Error::from_pg("commit", &error))
        })
    }

    /// Explicitly roll back this transaction (`ROLLBACK`).
    ///
    /// # Errors
    /// Returns PostgreSQL `ROLLBACK` errors.
    pub fn rollback(mut self) -> Result<(), Error> {
        self.committed = true;
        self.conn.in_transaction.store(false, Ordering::Release);
        self.conn.worker.exec(|state| {
            state
                .client
                .batch_execute("ROLLBACK")
                .map_err(|error| Error::from_pg("rollback", &error))
        })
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
            let _ = self.conn.worker.exec(|state| {
                state
                    .client
                    .batch_execute("ROLLBACK")
                    .map_err(|error| Error::from_pg("rollback", &error))
            });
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

fn acquire_write_lock_with_handler(
    client: &mut postgres::Client,
    callback: fn(i32) -> bool,
) -> Result<(), Error> {
    let mut attempts: i32 = 0;
    loop {
        let acquired: bool = client
            .query_one(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema() || ':ops_write', 0))",
                &[],
            )
            .map_err(|error| Error::from_pg("try write lock", &error))?
            .get(0);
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
