//! Isolated per-test PostgreSQL schema helper for `heterarchy-orchestration-auth` unit tests.

use std::thread;

use postgres::{Client, Config, NoTls};
use uuid::Uuid;

use crate::PostgresDatabaseUrl;

const TEST_DATABASE_URL_ENV: &str = "HETERARCHY_ORCHESTRATION_TEST_DATABASE_URL";
const DEFAULT_TEST_DATABASE_URL: &str =
    "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration_test";

pub(crate) struct TestPostgresSchema {
    base_url: String,
    schema_name: String,
    database_url: PostgresDatabaseUrl,
}

impl TestPostgresSchema {
    pub(crate) fn create() -> Result<Self, Box<dyn std::error::Error>> {
        let base_url = std::env::var(TEST_DATABASE_URL_ENV)
            .unwrap_or_else(|_| DEFAULT_TEST_DATABASE_URL.to_owned());
        let schema_name = format!("test_{}", Uuid::now_v7().simple());
        let create_sql = format!(r#"CREATE SCHEMA "{schema_name}""#);
        run_admin_sql(&base_url, &create_sql)?;
        let separator = if base_url.contains('?') { '&' } else { '?' };
        let scoped = format!("{base_url}{separator}options=-c%20search_path%3D{schema_name}");
        let database_url = PostgresDatabaseUrl::parse(scoped)?;
        Ok(Self {
            base_url,
            schema_name,
            database_url,
        })
    }

    pub(crate) fn url(&self) -> &PostgresDatabaseUrl {
        &self.database_url
    }

    pub(crate) fn exec_sql(&self, sql: &str) -> Result<(), Box<dyn std::error::Error>> {
        run_admin_sql(self.database_url.as_str(), sql)
    }
}

impl Drop for TestPostgresSchema {
    fn drop(&mut self) {
        let drop_sql = format!(r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#, self.schema_name);
        let _ = run_admin_sql(&self.base_url, &drop_sql);
    }
}

fn run_admin_sql(url: &str, sql: &str) -> Result<(), Box<dyn std::error::Error>> {
    let config: Config = url.parse()?;
    let sql = sql.to_owned();
    thread::spawn(move || -> Result<(), String> {
        let mut client = Client::connect_config_or_parse(config)?;
        client
            .batch_execute(&sql)
            .map_err(|error| format!("admin SQL failed: {error}"))
    })
    .join()
    .map_err(|_| "postgres test admin thread panicked")?
    .map_err(Into::into)
}

trait ConnectHelper: Sized {
    fn connect_config_or_parse(config: Config) -> Result<Self, String>;
}

impl ConnectHelper for Client {
    fn connect_config_or_parse(config: Config) -> Result<Self, String> {
        config
            .connect(NoTls)
            .map_err(|error| format!("postgres test connect failed: {error}"))
    }
}
