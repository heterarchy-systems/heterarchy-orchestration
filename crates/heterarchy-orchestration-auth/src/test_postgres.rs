//! Isolated per-test PostgreSQL schema helper for `heterarchy-orchestration-auth` unit tests.
//!
//! Thin typed wrapper delegating all schema lifecycle, advisory locking, and
//! stale-leak sweeping to [`heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema`].

use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema as SharedTestPostgresSchema;

use crate::PostgresDatabaseUrl;

pub(crate) struct TestPostgresSchema {
    inner: SharedTestPostgresSchema,
    database_url: PostgresDatabaseUrl,
}

impl TestPostgresSchema {
    pub(crate) fn create() -> Result<Self, Box<dyn std::error::Error>> {
        let inner = SharedTestPostgresSchema::create()?;
        let database_url = PostgresDatabaseUrl::parse(inner.database_url())?;
        Ok(Self {
            inner,
            database_url,
        })
    }

    pub(crate) fn url(&self) -> &PostgresDatabaseUrl {
        &self.database_url
    }

    pub(crate) fn exec_sql(&self, sql: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.inner.exec_sql(sql)?;
        Ok(())
    }
}
