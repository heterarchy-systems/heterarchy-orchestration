//! Process-local isolated PostgreSQL test schema registry keyed by canonical `data_root`.
//!
//! Enables `DiscussionStore::open(data_root, now_ms)` and `DiscussionManager::new(data_root)`
//! to transparently share one isolated `TestPostgresSchema` per `data_root` across
//! restart/recovery tests while isolating parallel test directories from each other.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;

use super::DiscussionStoreError;
#[cfg(any(test, feature = "test-support"))]
use super::pg_db::{IntoPgParams, PgConn, PgRow};

static TEST_SCHEMA_REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Arc<TestPostgresSchema>>>> =
    OnceLock::new();

fn registry() -> &'static Mutex<HashMap<PathBuf, Arc<TestPostgresSchema>>> {
    TEST_SCHEMA_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn canonical_data_root_key(data_root: &Path) -> Result<PathBuf, DiscussionStoreError> {
    fs::canonicalize(data_root).map_err(|_| DiscussionStoreError::InvalidPath)
}

/// Resolve or create the isolated [`TestPostgresSchema`] mapped to `data_root`.
pub(crate) fn schema_for_data_root(
    data_root: &Path,
) -> Result<Arc<TestPostgresSchema>, DiscussionStoreError> {
    let key = canonical_data_root_key(data_root)?;
    let mut guard = registry()
        .lock()
        .map_err(|_| DiscussionStoreError::Postgres("test schema registry poisoned".to_owned()))?;
    if let Some(existing) = guard.get(&key) {
        return Ok(Arc::clone(existing));
    }
    let created = Arc::new(
        TestPostgresSchema::create().map_err(DiscussionStoreError::Postgres)?,
    );
    guard.insert(key, Arc::clone(&created));
    Ok(created)
}

/// Remove and drop any isolated [`TestPostgresSchema`] currently mapped to `data_root`
/// so the next open starts against a brand-new empty PostgreSQL schema.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn reset_schema_for_data_root(data_root: &Path) -> Result<(), DiscussionStoreError> {
    let key = canonical_data_root_key(data_root)?;
    let removed = {
        let mut guard = registry().lock().map_err(|_| {
            DiscussionStoreError::Postgres("test schema registry poisoned".to_owned())
        })?;
        guard.remove(&key)
    };
    drop(removed);
    Ok(())
}

/// Direct PostgreSQL test inspection/mutation handle bound to `data_root`'s isolated schema.
#[cfg(any(test, feature = "test-support"))]
pub struct DiscussionTestDb {
    conn: PgConn,
    database_url: String,
}

#[cfg(any(test, feature = "test-support"))]
impl DiscussionTestDb {
    /// Open a direct PostgreSQL handle for the isolated schema backing `data_root`.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when `data_root` cannot be resolved or PostgreSQL connection fails.
    pub fn open(data_root: &Path) -> Result<Self, DiscussionStoreError> {
        let schema = schema_for_data_root(data_root)?;
        let database_url = schema.database_url().to_owned();
        let conn = PgConn::connect(&database_url, "pg-discussions-test")?;
        Ok(Self { conn, database_url })
    }

    /// Open a direct PostgreSQL handle for an explicit `database_url`.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when PostgreSQL connection fails.
    pub fn open_url(database_url: &str) -> Result<Self, DiscussionStoreError> {
        let conn = PgConn::connect(database_url, "pg-discussions-test-url")?;
        Ok(Self {
            conn,
            database_url: database_url.to_owned(),
        })
    }

    /// Return the schema-scoped PostgreSQL URL for this test handle.
    #[must_use]
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Execute one parameterized SQL statement against the isolated PostgreSQL schema.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when PostgreSQL rejects the statement.
    pub fn execute(
        &self,
        sql: &str,
        params: impl IntoPgParams,
    ) -> Result<usize, DiscussionStoreError> {
        self.conn.execute(sql, params)
    }

    /// Execute a multi-statement SQL batch against the isolated PostgreSQL schema.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when PostgreSQL rejects the batch.
    pub fn execute_batch(&self, sql: &str) -> Result<(), DiscussionStoreError> {
        self.conn.execute_batch(sql)
    }

    /// Execute a query returning a single mapped row.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when 0 rows match or PostgreSQL fails.
    pub fn query_row<T, F>(
        &self,
        sql: &str,
        params: impl IntoPgParams,
        map: F,
    ) -> Result<T, DiscussionStoreError>
    where
        F: FnOnce(&PgRow) -> Result<T, DiscussionStoreError>,
    {
        self.conn.query_row(sql, params, map).map_err(Into::into)
    }

    /// Execute a query returning an optional mapped row (`None` if 0 rows matched).
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when PostgreSQL fails or decoding fails.
    pub fn query_row_opt<T, F>(
        &self,
        sql: &str,
        params: impl IntoPgParams,
        map: F,
    ) -> Result<Option<T>, DiscussionStoreError>
    where
        F: FnOnce(&PgRow) -> Result<T, DiscussionStoreError>,
    {
        use super::pg_db::PgOptionalExt;
        self.conn.query_row(sql, params, map).optional()
    }

    /// Execute a query and map every returned row.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when PostgreSQL fails or decoding fails.
    pub fn query_rows<T, F>(
        &self,
        sql: &str,
        params: impl IntoPgParams,
        mut map: F,
    ) -> Result<Vec<T>, DiscussionStoreError>
    where
        F: FnMut(&PgRow) -> Result<T, DiscussionStoreError>,
    {
        let rows = self.conn.query_all(sql, params)?;
        rows.iter().map(&mut map).collect()
    }

    /// Read the recorded schema version for component `"discussions"` in `orchestration_schema_migrations`.
    ///
    /// # Errors
    /// Returns [`DiscussionStoreError`] when the table or row is missing.
    pub fn schema_version(&self) -> Result<i32, DiscussionStoreError> {
        self.query_row(
            "SELECT schema_version FROM orchestration_schema_migrations WHERE component = 'discussions'",
            crate::discussion_pg_params![],
            |row| row.get(0),
        )
    }
}
