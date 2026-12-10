//! Typed PostgreSQL connection, transaction, and row/parameter wrapper over `PgWorker`.
//!
//! Provides a synchronous, borrow-checked connection and transaction surface that
//! runs every `postgres::Client` call on the dedicated `PgWorker` OS thread,
//! translates positional `?N` / `?` placeholders into PostgreSQL `$N` parameters,
//! and serializes immediate write transactions per schema via a schema-scoped
//! PostgreSQL transaction advisory lock.

use std::ops::Deref;

use postgres::types::{ToSql, Type};

use super::DiscussionStoreError;
use super::pg_worker::{PgWorker, PgWorkerError};

const SCHEMA_TX_LOCK_TAG: i32 = 0x4844_5343;
const IMMEDIATE_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock(hashtext(current_schema()), $1)";

/// Typed PostgreSQL query parameter carrying exact wire type even for `NULL`.
#[derive(Debug, Clone)]
pub enum PgValue {
    Text(Option<String>),
    Int8(Option<i64>),
    Bool(Option<bool>),
}

fn bind_pg_values(
    expected_types: &[Type],
    values: &[PgValue],
) -> Result<Vec<Box<dyn ToSql + Sync>>, DiscussionStoreError> {
    let mut bound: Vec<Box<dyn ToSql + Sync>> = Vec::with_capacity(values.len());
    for (idx, val) in values.iter().enumerate() {
        let target = expected_types.get(idx);
        let boxed: Box<dyn ToSql + Sync> = match val {
            PgValue::Text(Some(text)) => Box::new(text.clone()),
            PgValue::Int8(Some(num)) => match target {
                Some(&Type::INT4) => Box::new(
                    i32::try_from(*num).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ),
                Some(&Type::INT2) => Box::new(
                    i16::try_from(*num).map_err(|_| DiscussionStoreError::CorruptDatabase)?,
                ),
                Some(&Type::BOOL) => Box::new(*num != 0),
                _ => Box::new(*num),
            },
            PgValue::Bool(Some(flag)) => match target {
                Some(&Type::BOOL) => Box::new(*flag),
                Some(&Type::INT4) => Box::new(i32::from(*flag)),
                Some(&Type::INT2) => Box::new(i16::from(*flag)),
                _ => Box::new(i64::from(*flag)),
            },
            PgValue::Text(None) | PgValue::Int8(None) | PgValue::Bool(None) => {
                bind_null_for_type(target)
            }
        };
        bound.push(boxed);
    }
    Ok(bound)
}

fn bind_null_for_type(target: Option<&Type>) -> Box<dyn ToSql + Sync> {
    match target {
        Some(&Type::INT8) => Box::new(None::<i64>),
        Some(&Type::INT4) => Box::new(None::<i32>),
        Some(&Type::INT2) => Box::new(None::<i16>),
        Some(&Type::BOOL) => Box::new(None::<bool>),
        _ => Box::new(None::<String>),
    }
}

/// Conversion from a borrowed Rust value into a typed [`PgValue`] parameter.
pub trait ToPgValue {
    fn to_pg_value(&self) -> PgValue;
}

impl<T: ToPgValue + ?Sized> ToPgValue for &T {
    fn to_pg_value(&self) -> PgValue {
        (**self).to_pg_value()
    }
}

impl ToPgValue for PgValue {
    fn to_pg_value(&self) -> PgValue {
        self.clone()
    }
}

impl ToPgValue for str {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Text(Some(self.to_owned()))
    }
}

impl ToPgValue for String {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Text(Some(self.clone()))
    }
}

impl ToPgValue for Option<&str> {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Text(self.map(str::to_owned))
    }
}

impl ToPgValue for Option<String> {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Text(self.clone())
    }
}

impl ToPgValue for Option<&String> {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Text(self.cloned())
    }
}

impl ToPgValue for i64 {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(Some(*self))
    }
}

impl ToPgValue for i32 {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(Some(i64::from(*self)))
    }
}

impl ToPgValue for u32 {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(Some(i64::from(*self)))
    }
}

impl ToPgValue for Option<i64> {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(*self)
    }
}

impl ToPgValue for bool {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(Some(i64::from(*self)))
    }
}

impl ToPgValue for Option<bool> {
    fn to_pg_value(&self) -> PgValue {
        PgValue::Int8(self.map(i64::from))
    }
}

/// Parameter list conversion accepted by [`PgConn`] and [`PgStmt`] methods.
pub trait IntoPgParams {
    fn into_pg_params(self) -> Vec<PgValue>;
}

impl IntoPgParams for Vec<PgValue> {
    fn into_pg_params(self) -> Vec<PgValue> {
        self
    }
}

impl IntoPgParams for &[PgValue] {
    fn into_pg_params(self) -> Vec<PgValue> {
        self.to_vec()
    }
}

impl<const N: usize> IntoPgParams for [PgValue; N] {
    fn into_pg_params(self) -> Vec<PgValue> {
        self.into_iter().collect()
    }
}

/// Convenience parameter builder producing `Vec<PgValue>`.
#[macro_export]
macro_rules! discussion_pg_params {
    () => {
        Vec::<$crate::discussion::store::pg_db::PgValue>::new()
    };
    ($($value:expr),+ $(,)?) => {
        vec![$( $crate::discussion::store::pg_db::ToPgValue::to_pg_value(&($value)) ),+]
    };
}

/// Materialized PostgreSQL cell transported off the worker thread.
#[derive(Debug, Clone)]
pub enum PgCell {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
}

/// Column index accepted by [`PgRow::get`].
pub trait PgRowIndex {
    fn col_index(self) -> usize;
}

impl PgRowIndex for usize {
    fn col_index(self) -> usize {
        self
    }
}

/// Materialized PostgreSQL result row.
#[derive(Debug, Clone)]
pub struct PgRow {
    cells: Vec<PgCell>,
}

impl PgRow {
    /// Decode column `idx` into a typed Rust value.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError::CorruptDatabase`] when `idx` is out of
    /// bounds or the column type does not match `T`.
    pub fn get<I: PgRowIndex, T: FromPgCell>(&self, idx: I) -> Result<T, DiscussionStoreError> {
        let cell = self
            .cells
            .get(idx.col_index())
            .ok_or(DiscussionStoreError::CorruptDatabase)?;
        T::from_pg_cell(cell)
    }
}

/// Typed extraction from a materialized [`PgCell`].
pub trait FromPgCell: Sized {
    /// Decode one cell into `Self`.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError::CorruptDatabase`] on type mismatch or unexpected `NULL`.
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError>;
}

impl FromPgCell for String {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Text(value) => Ok(value.clone()),
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for Option<String> {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Null => Ok(None),
            PgCell::Text(value) => Ok(Some(value.clone())),
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for i64 {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Int(value) => Ok(*value),
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for Option<i64> {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Null => Ok(None),
            PgCell::Int(value) => Ok(Some(*value)),
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for i32 {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Int(value) => {
                Self::try_from(*value).map_err(|_| DiscussionStoreError::CorruptDatabase)
            }
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for bool {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Bool(value) => Ok(*value),
            PgCell::Int(value) => Ok(*value != 0),
            _ => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

impl FromPgCell for Option<bool> {
    fn from_pg_cell(cell: &PgCell) -> Result<Self, DiscussionStoreError> {
        match cell {
            PgCell::Null => Ok(None),
            PgCell::Bool(value) => Ok(Some(*value)),
            PgCell::Int(value) => Ok(Some(*value != 0)),
            PgCell::Text(_) => Err(DiscussionStoreError::CorruptDatabase),
        }
    }
}

/// Cursor over materialized [`PgRow`] results.
pub struct PgRows {
    rows: Vec<PgRow>,
    index: usize,
}

impl PgRows {
    /// Advance to the next row, returning `Ok(None)` when exhausted.
    ///
    /// # Errors
    /// Infallible once materialized, preserving the ergonomic `while let Some(row) = rows.next()?` form.
    #[allow(clippy::should_implement_trait, clippy::unnecessary_wraps)]
    pub fn next(&mut self) -> Result<Option<&PgRow>, DiscussionStoreError> {
        if self.index < self.rows.len() {
            let current = self.index;
            self.index += 1;
            Ok(self.rows.get(current))
        } else {
            Ok(None)
        }
    }
}

/// Error returned by single-row lookups so `.optional()` can distinguish 0 rows from DB failures.
#[derive(Debug)]
pub(crate) enum PgRowError {
    NotFound,
    Store(DiscussionStoreError),
}

impl std::fmt::Display for PgRowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => f.write_str("query returned no rows"),
            Self::Store(error) => std::fmt::Display::fmt(error, f),
        }
    }
}

impl std::error::Error for PgRowError {}

impl From<DiscussionStoreError> for PgRowError {
    fn from(value: DiscussionStoreError) -> Self {
        Self::Store(value)
    }
}

impl From<PgRowError> for DiscussionStoreError {
    fn from(value: PgRowError) -> Self {
        match value {
            PgRowError::NotFound => Self::Postgres("query returned no rows".to_owned()),
            PgRowError::Store(error) => error,
        }
    }
}

/// Optional-row adapter matching `rusqlite::OptionalExtension`.
pub(crate) trait PgOptionalExt<T> {
    fn optional(self) -> Result<Option<T>, DiscussionStoreError>;
}

impl<T> PgOptionalExt<T> for Result<T, PgRowError> {
    fn optional(self) -> Result<Option<T>, DiscussionStoreError> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(PgRowError::NotFound) => Ok(None),
            Err(PgRowError::Store(error)) => Err(error),
        }
    }
}

impl From<PgWorkerError> for DiscussionStoreError {
    fn from(value: PgWorkerError) -> Self {
        Self::Postgres(value.to_string())
    }
}

/// Synchronous PostgreSQL connection wrapper backed by a dedicated [`PgWorker`].
#[derive(Debug)]
pub(crate) struct PgConn {
    worker: PgWorker,
}

impl PgConn {
    pub(crate) fn connect(
        database_url: &str,
        thread_name: &str,
    ) -> Result<Self, DiscussionStoreError> {
        let worker = PgWorker::connect(database_url, thread_name)?;
        Ok(Self { worker })
    }

    pub(crate) fn with_client<T, F>(&self, job: F) -> Result<T, DiscussionStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut postgres::Client) -> Result<T, DiscussionStoreError> + Send + 'static,
    {
        self.worker.exec(move |state| {
            let client = state.ensure_top_level_client()?;
            let outcome = job(client);
            if let Err(DiscussionStoreError::Postgres(ref detail)) = outcome {
                state.drop_if_fatal_detail(detail);
            }
            outcome
        })
    }

    pub(crate) fn execute_batch(&self, sql: &str) -> Result<(), DiscussionStoreError> {
        let owned_sql = sql.to_owned();
        self.worker.exec(move |state| {
            let result = state.ensure_client()?.batch_execute(&owned_sql);
            result.map_err(|error| DiscussionStoreError::Postgres(state.pg_err("batch", &error)))
        })
    }

    pub(crate) fn execute(
        &self,
        sql: &str,
        params: impl IntoPgParams,
    ) -> Result<usize, DiscussionStoreError> {
        let translated = translate_sql_placeholders(sql);
        let values = params.into_pg_params();
        self.worker.exec(move |state| {
            let stmt = match state.ensure_client()?.prepare(&translated) {
                Ok(stmt) => stmt,
                Err(error) => {
                    return Err(DiscussionStoreError::Postgres(
                        state.pg_err("execute", &error),
                    ));
                }
            };
            let bound = bind_pg_values(stmt.params(), &values)?;
            let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(AsRef::as_ref).collect();
            let changed = match state.ensure_client()?.execute(&stmt, &refs) {
                Ok(changed) => changed,
                Err(error) => {
                    return Err(DiscussionStoreError::Postgres(
                        state.pg_err("execute", &error),
                    ));
                }
            };
            usize::try_from(changed).map_err(|_| DiscussionStoreError::CorruptDatabase)
        })
    }

    pub(crate) fn query_all(
        &self,
        sql: &str,
        params: impl IntoPgParams,
    ) -> Result<Vec<PgRow>, DiscussionStoreError> {
        let translated = translate_sql_placeholders(sql);
        let values = params.into_pg_params();
        self.worker.exec(move |state| {
            let stmt = match state.ensure_client()?.prepare(&translated) {
                Ok(stmt) => stmt,
                Err(error) => {
                    return Err(DiscussionStoreError::Postgres(
                        state.pg_err("query", &error),
                    ));
                }
            };
            let bound = bind_pg_values(stmt.params(), &values)?;
            let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(AsRef::as_ref).collect();
            let raw_rows = match state.ensure_client()?.query(&stmt, &refs) {
                Ok(rows) => rows,
                Err(error) => {
                    return Err(DiscussionStoreError::Postgres(
                        state.pg_err("query", &error),
                    ));
                }
            };
            raw_rows.iter().map(decode_pg_row).collect()
        })
    }

    pub(crate) fn query_row<T, F>(
        &self,
        sql: &str,
        params: impl IntoPgParams,
        map: F,
    ) -> Result<T, PgRowError>
    where
        F: FnOnce(&PgRow) -> Result<T, DiscussionStoreError>,
    {
        let rows = self.query_all(sql, params)?;
        let Some(first) = rows.first() else {
            return Err(PgRowError::NotFound);
        };
        map(first).map_err(PgRowError::Store)
    }

    #[allow(clippy::unnecessary_wraps)]
    pub(crate) fn prepare(&self, sql: &str) -> Result<PgStmt<'_>, DiscussionStoreError> {
        Ok(PgStmt {
            conn: self,
            sql: translate_sql_placeholders(sql),
        })
    }

    pub(crate) fn transaction(&mut self) -> Result<PgTx<'_>, DiscussionStoreError> {
        self.worker
            .exec(|state| state.begin_tx(None).map_err(DiscussionStoreError::from))?;
        Ok(PgTx {
            conn: self,
            finished: false,
        })
    }

    pub(crate) fn begin_immediate(&mut self) -> Result<PgTx<'_>, DiscussionStoreError> {
        self.worker.exec(|state| {
            state
                .begin_tx(Some((IMMEDIATE_LOCK_SQL, SCHEMA_TX_LOCK_TAG)))
                .map_err(DiscussionStoreError::from)
        })?;
        Ok(PgTx {
            conn: self,
            finished: false,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn backend_pid(&self) -> Result<i32, DiscussionStoreError> {
        self.query_row("SELECT pg_backend_pid()", [], |row| row.get(0))
            .map_err(Into::into)
    }
}

/// Prepared-query handle bound to a [`PgConn`] or [`PgTx`].
pub(crate) struct PgStmt<'a> {
    conn: &'a PgConn,
    sql: String,
}

impl PgStmt<'_> {
    pub(crate) fn query(
        &mut self,
        params: impl IntoPgParams,
    ) -> Result<PgRows, DiscussionStoreError> {
        let rows = self.conn.query_all(&self.sql, params)?;
        Ok(PgRows { rows, index: 0 })
    }

    pub(crate) fn query_map<T, F>(
        &mut self,
        params: impl IntoPgParams,
        mut map: F,
    ) -> Result<std::vec::IntoIter<Result<T, DiscussionStoreError>>, DiscussionStoreError>
    where
        F: FnMut(&PgRow) -> Result<T, DiscussionStoreError>,
    {
        let rows = self.conn.query_all(&self.sql, params)?;
        let mapped: Vec<Result<T, DiscussionStoreError>> = rows.iter().map(&mut map).collect();
        Ok(mapped.into_iter())
    }
}

/// Active PostgreSQL transaction that automatically rolls back on drop unless committed.
pub(crate) struct PgTx<'a> {
    conn: &'a mut PgConn,
    finished: bool,
}

impl Deref for PgTx<'_> {
    type Target = PgConn;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl PgTx<'_> {
    pub(crate) fn commit(mut self) -> Result<(), DiscussionStoreError> {
        self.finished = true;
        self.conn
            .worker
            .exec(|state| state.commit_tx().map_err(DiscussionStoreError::from))
    }
}

impl Drop for PgTx<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self
                .conn
                .worker
                .exec(|state| state.rollback_tx().map_err(DiscussionStoreError::from));
        }
    }
}

fn decode_pg_row(row: &postgres::Row) -> Result<PgRow, DiscussionStoreError> {
    let mut cells = Vec::with_capacity(row.len());
    for (idx, column) in row.columns().iter().enumerate() {
        let cell = match *column.type_() {
            Type::BOOL => match row.try_get::<_, Option<bool>>(idx) {
                Ok(Some(value)) => PgCell::Bool(value),
                Ok(None) => PgCell::Null,
                Err(_) => return Err(DiscussionStoreError::CorruptDatabase),
            },
            Type::INT8 => match row.try_get::<_, Option<i64>>(idx) {
                Ok(Some(value)) => PgCell::Int(value),
                Ok(None) => PgCell::Null,
                Err(_) => return Err(DiscussionStoreError::CorruptDatabase),
            },
            Type::INT4 => match row.try_get::<_, Option<i32>>(idx) {
                Ok(Some(value)) => PgCell::Int(i64::from(value)),
                Ok(None) => PgCell::Null,
                Err(_) => return Err(DiscussionStoreError::CorruptDatabase),
            },
            Type::INT2 => match row.try_get::<_, Option<i16>>(idx) {
                Ok(Some(value)) => PgCell::Int(i64::from(value)),
                Ok(None) => PgCell::Null,
                Err(_) => return Err(DiscussionStoreError::CorruptDatabase),
            },
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
                match row.try_get::<_, Option<String>>(idx) {
                    Ok(Some(value)) => PgCell::Text(value),
                    Ok(None) => PgCell::Null,
                    Err(_) => return Err(DiscussionStoreError::CorruptDatabase),
                }
            }
            _ => return Err(DiscussionStoreError::CorruptDatabase),
        };
        cells.push(cell);
    }
    Ok(PgRow { cells })
}

/// Translate SQLite `?N` and bare `?` placeholders into PostgreSQL `$N` placeholders,
/// leaving single-quoted string literals and double-quoted identifiers untouched.
pub(crate) fn translate_sql_placeholders(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 8);
    let mut idx = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut next_auto = 1usize;

    while idx < bytes.len() {
        let byte = bytes[idx];
        if in_single {
            let Some(ch) = sql[idx..].chars().next() else {
                break;
            };
            out.push(ch);
            idx += ch.len_utf8();
            if ch == '\'' {
                if idx < bytes.len() && bytes[idx] == b'\'' {
                    out.push('\'');
                    idx += 1;
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            let Some(ch) = sql[idx..].chars().next() else {
                break;
            };
            out.push(ch);
            idx += ch.len_utf8();
            if ch == '"' {
                if idx < bytes.len() && bytes[idx] == b'"' {
                    out.push('"');
                    idx += 1;
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if byte == b'\'' {
            in_single = true;
            out.push('\'');
            idx += 1;
            continue;
        }
        if byte == b'"' {
            in_double = true;
            out.push('"');
            idx += 1;
            continue;
        }
        if byte == b'?' {
            idx += 1;
            let digits_start = idx;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                idx += 1;
            }
            out.push('$');
            if idx > digits_start {
                out.push_str(&sql[digits_start..idx]);
            } else {
                out.push_str(&next_auto.to_string());
                next_auto += 1;
            }
            continue;
        }
        let Some(ch) = sql[idx..].chars().next() else {
            break;
        };
        out.push(ch);
        idx += ch.len_utf8();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::translate_sql_placeholders;

    #[test]
    fn placeholder_translation_preserves_quotes_and_utf8() {
        let sql = "SELECT 'what? ?1', \"col?2\", '한국어?' FROM t WHERE a = ?1 AND b = ?2 AND c = ? AND d = $4";
        let translated = translate_sql_placeholders(sql);
        assert_eq!(
            translated,
            "SELECT 'what? ?1', \"col?2\", '한국어?' FROM t WHERE a = $1 AND b = $2 AND c = $1 AND d = $4"
        );
    }
}
