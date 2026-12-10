//! PostgreSQL database error types and constraint classification.

use postgres::error::SqlState;
use thiserror::Error;

use crate::pg_db::types::Type;

/// High-level error classification matching SQLite constraint semantics for
/// fail-closed Operations callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    /// Integrity constraint violation (unique, foreign key, check, not-null,
    /// exclusion, or trigger `RAISE EXCEPTION`).
    ConstraintViolation,
    /// Other PostgreSQL database failure.
    DatabaseError,
}

/// Low-level PostgreSQL database failure details.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgDatabaseError {
    /// Classified error code.
    pub code: ErrorCode,
    /// PostgreSQL SQLSTATE code when available (e.g. `23505`, `P0001`).
    pub sqlstate: Option<String>,
}

/// Error returned by the PostgreSQL operations storage engine.
#[derive(Debug, Error)]
pub enum Error {
    /// Query returned zero rows when exactly one row was expected.
    #[error("query returned no rows")]
    QueryReturnedNoRows,
    /// Statement executed via `execute` unexpectedly returned rows.
    #[error("execute returned results")]
    ExecuteReturnedResults,
    /// Invalid PostgreSQL database URL (credentials redacted).
    #[error("invalid PostgreSQL database URL")]
    InvalidDatabaseUrl,
    /// Dedicated PostgreSQL worker thread or connection failure.
    #[error("PostgreSQL worker error: {0}")]
    Worker(String),
    /// PostgreSQL server error with classified constraint status.
    #[error("PostgreSQL error ({sqlstate}): {1}", sqlstate = .0.sqlstate.as_deref().unwrap_or("unknown"))]
    Postgres(PgDatabaseError, String),
    /// Row column decoding failure.
    #[error("column {0} conversion failed ({1:?}): {2}")]
    FromSqlConversionFailure(
        usize,
        Type,
        #[source] Box<dyn std::error::Error + Send + Sync>,
    ),
    /// Parameter encoding failure.
    #[error("parameter conversion failed: {0}")]
    ToSqlConversionFailure(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Legacy SQLite read or import error.
    #[error("legacy SQLite import error: {0}")]
    LegacySqlite(String),
}

impl Error {
    /// Construct a classified `Error::Postgres` from a `postgres::Error` without
    /// leaking connection credentials.
    #[must_use]
    pub(crate) fn from_pg(operation: &'static str, error: &postgres::Error) -> Self {
        let sqlstate = error.code().map(|state| state.code().to_owned());
        let is_constraint = error.code().is_some_and(is_constraint_sqlstate);
        let code = if is_constraint {
            ErrorCode::ConstraintViolation
        } else {
            ErrorCode::DatabaseError
        };
        let detail = error.as_db_error().map_or_else(
            || redact_pg_error(operation, error),
            |db| {
                format!(
                    "{operation} failed ({}): {}",
                    db.code().code(),
                    db.message()
                )
            },
        );
        Self::Postgres(PgDatabaseError { code, sqlstate }, detail)
    }

    /// Returns `true` when this error represents a uniqueness, foreign key,
    /// check, not-null, exclusion, or trigger abort constraint violation.
    #[must_use]
    pub fn is_constraint_violation(&self) -> bool {
        matches!(
            self,
            Self::Postgres(
                PgDatabaseError {
                    code: ErrorCode::ConstraintViolation,
                    ..
                },
                _,
            )
        )
    }

    /// Returns `true` when PostgreSQL reported `0A000` (`FEATURE_NOT_SUPPORTED`)
    /// due to a cached plan whose table definition changed.
    #[must_use]
    pub(crate) fn is_cached_plan_invalidation(&self) -> bool {
        matches!(
            self,
            Self::Postgres(PgDatabaseError { sqlstate: Some(code), .. }, _)
                if code == "0A000"
        )
    }
}

/// Extension trait matching `rusqlite::OptionalExtension` for single-row queries.
pub trait OptionalExtension<T> {
    /// Converts `Err(Error::QueryReturnedNoRows)` into `Ok(None)`.
    ///
    /// # Errors
    /// Propagates any non-empty-result database error unchanged.
    fn optional(self) -> Result<Option<T>, Error>;
}

impl<T> OptionalExtension<T> for Result<T, Error> {
    fn optional(self) -> Result<Option<T>, Error> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Error::QueryReturnedNoRows) => Ok(None),
            Err(other) => Err(other),
        }
    }
}

/// Returns `true` for integrity constraint SQLSTATEs (`23*`) and PL/pgSQL
/// trigger `RAISE EXCEPTION` (`P0001`).
fn is_constraint_sqlstate(state: &SqlState) -> bool {
    let code = state.code();
    code.starts_with("23") || code == "P0001"
}

/// Redact raw driver details so connection parameters or credentials never leak.
pub(crate) fn redact_pg_error(operation: &'static str, error: &postgres::Error) -> String {
    match error.code() {
        Some(sqlstate) => format!("{operation} failed (SQLSTATE {})", sqlstate.code()),
        None => format!("{operation} failed"),
    }
}

/// Returns `true` when `error` indicates a closed connection, transport I/O
/// failure, or PostgreSQL shutdown/connection exception (`57P01`..`57P03`, `08*`).
pub(crate) fn is_connection_fatal_pg_error(error: &postgres::Error) -> bool {
    if error.is_closed() {
        return true;
    }
    if std::error::Error::source(error)
        .is_some_and(<dyn std::error::Error + 'static>::is::<std::io::Error>)
    {
        return true;
    }
    error.code().is_some_and(|state| {
        let code = state.code();
        matches!(code, "57P01" | "57P02" | "57P03") || code.starts_with("08")
    })
}
