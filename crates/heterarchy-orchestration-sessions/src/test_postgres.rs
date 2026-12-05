//! Isolated per-test PostgreSQL schema helper for parallel workspace tests.
//!
//! Creates a dedicated `test_<uuid>` schema inside `heterarchy_orchestration_test`
//! (or the database configured via `HETERARCHY_ORCHESTRATION_TEST_DATABASE_URL`)
//! and returns a connection URL pinned to that schema via
//! `options=-c%20search_path%3D<schema>`. Never targets the live daemon database.

use std::env;
use std::fmt;
use std::thread;

use postgres::{Client, NoTls};
use uuid::Uuid;

use crate::pg_worker::parse_postgres_url;

/// Environment variable overriding the PostgreSQL test database URL.
pub const TEST_DATABASE_URL_ENV: &str = "HETERARCHY_ORCHESTRATION_TEST_DATABASE_URL";
/// Default local PostgreSQL test database URL (never the live daemon database).
pub const DEFAULT_TEST_DATABASE_URL: &str =
    "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration_test";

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
    /// or fails to create the schema.
    pub fn create() -> Result<Self, String> {
        Self::create_in(&Self::base_database_url())
    }

    /// Create a fresh isolated `test_<uuid>` schema in the given PostgreSQL database.
    ///
    /// # Errors
    /// Returns an error if the database URL is invalid, refuses connection, or
    /// fails to create the schema.
    pub fn create_in(base_url: &str) -> Result<Self, String> {
        let base_url = base_url.trim().to_owned();
        let schema_name = format!("test_{}", Uuid::now_v7().simple());
        let create_sql = format!("CREATE SCHEMA \"{schema_name}\"");
        run_pg_batch(&base_url, create_sql)?;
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

    /// Keep the schema alive after this guard drops (used by multi-process
    /// harnesses that pass the schema URL from a seed step to a serve step and
    /// drop the schema explicitly during teardown).
    pub fn retain(&mut self) {
        self.drop_on_drop = false;
    }

    /// Explicitly drop a named test schema in the default test database.
    ///
    /// # Errors
    /// Rejects schema names outside the `test_` ASCII-alphanumeric prefix or
    /// PostgreSQL drop failures.
    pub fn drop_named_schema(base_url: &str, schema_name: &str) -> Result<(), String> {
        if !schema_name.starts_with("test_")
            || !schema_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(format!("refusing to drop non-test schema {schema_name:?}"));
        }
        let drop_sql = format!("DROP SCHEMA IF EXISTS \"{schema_name}\" CASCADE");
        run_pg_batch(base_url, drop_sql)
    }
}

impl Drop for TestPostgresSchema {
    fn drop(&mut self) {
        if self.drop_on_drop {
            let drop_sql = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.schema_name);
            let _ = run_pg_batch(&self.base_url, drop_sql);
        }
    }
}

fn with_search_path(base_url: &str, schema_name: &str) -> String {
    let separator = if base_url.contains('?') { '&' } else { '?' };
    format!("{base_url}{separator}options=-c%20search_path%3D{schema_name}")
}

fn run_pg_batch(url: &str, sql: String) -> Result<(), String> {
    let config = parse_postgres_url(url).map_err(|error| error.to_string())?;
    let handle = thread::Builder::new()
        .name("test-pg-schema".to_owned())
        .spawn(move || -> Result<(), String> {
            let mut client: Client = config
                .connect(NoTls)
                .map_err(|error| format!("PostgreSQL connect failed: {error}"))?;
            client
                .batch_execute(&sql)
                .map_err(|error| format!("PostgreSQL batch_execute failed: {error}"))?;
            Ok(())
        })
        .map_err(|error| format!("failed to spawn test-pg-schema thread: {error}"))?;
    handle
        .join()
        .map_err(|_| "test-pg-schema thread panicked".to_owned())?
}
