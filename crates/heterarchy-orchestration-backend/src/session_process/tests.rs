use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use super::*;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("session-host-{}", uuid::Uuid::now_v7()));
        fs::create_dir(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        Ok(Self(root.canonicalize()?))
    }

    fn secret(&self) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let path = self.0.join("issuer-secret");
        fs::write(&path, "isolated-test-issuer\n")?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        Ok(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn issuer_secret_rejects_shared_permissions_and_symlink_paths()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = Fixture::new()?;
    let secret = fixture.secret()?;
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o640))?;
    assert!(read_secret(&secret).is_err());
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600))?;
    let alias = fixture.0.join("alias");
    std::os::unix::fs::symlink(&secret, &alias)?;
    assert!(read_secret(&alias).is_err());
    assert_eq!(read_secret(&secret)?, "isolated-test-issuer");
    Ok(())
}

const TEST_DATABASE_URL: &str =
    "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration_test";

fn os_arguments(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

#[test]
fn command_accepts_explicit_flag_and_env_postgres_url() -> Result<(), Box<dyn std::error::Error>> {
    let no_env = |_: &str| None;
    let with_env = |key: &str| {
        (key == heterarchy_orchestration_auth::DATABASE_URL_ENV)
            .then(|| OsString::from(TEST_DATABASE_URL))
    };

    assert!(parse_with_env(&os_arguments(&["--help"]), no_env)?.is_none());

    let valid_flag = os_arguments(&[
        "session-authority",
        "--port",
        "0",
        "--database-url",
        TEST_DATABASE_URL,
        "--issuer-secret-file",
        "/secret",
    ]);
    let options = parse_with_env(&valid_flag, no_env)?.ok_or("missing command")?;
    assert_eq!(options.port, 0);
    assert_eq!(options.database_url.as_str(), TEST_DATABASE_URL);
    assert_eq!(options.secret_path, PathBuf::from("/secret"));

    let valid_env = os_arguments(&[
        "session-authority",
        "--port",
        "8799",
        "--issuer-secret-file",
        "/secret",
    ]);
    let options = parse_with_env(&valid_env, with_env)?.ok_or("missing command from env")?;
    assert_eq!(options.port, 8799);
    assert_eq!(options.database_url.as_str(), TEST_DATABASE_URL);

    // Missing both --database-url and env fails closed.
    assert!(matches!(
        parse_with_env(&valid_env, no_env),
        Err(SessionAuthorityProcessError::InvalidDatabaseUrl)
    ));
    Ok(())
}

#[test]
fn command_rejects_invalid_flags_and_legacy_catalog_option() {
    let no_env = |_: &str| None;
    let invalid_cases: [&[&str]; 7] = [
        &["session-authority"],
        &[
            "session-authority",
            "--port",
            "65536",
            "--database-url",
            TEST_DATABASE_URL,
            "--issuer-secret-file",
            "/secret",
        ],
        &[
            "session-authority",
            "--port",
            "0",
            "--catalog",
            "/catalog",
            "--issuer-secret-file",
            "/secret",
        ],
        &[
            "session-authority",
            "--port",
            "0",
            "--database-url",
            "sqlite:///tmp/sessions.sqlite3",
            "--issuer-secret-file",
            "/secret",
        ],
        &[
            "session-authority",
            "--port",
            "0",
            "--database-url",
            TEST_DATABASE_URL,
            "--issuer-secret-file",
            "relative",
        ],
        &[
            "session-authority",
            "--port",
            "0",
            "--database-url",
            TEST_DATABASE_URL,
            "--issuer-secret-file",
            "/secret",
            "--port",
            "1",
        ],
        &[
            "session-authority",
            "--port",
            "0",
            "--database-url",
            TEST_DATABASE_URL,
            "--issuer-secret-file",
            "/secret",
            "extra",
        ],
    ];
    for values in invalid_cases {
        assert!(
            parse_with_env(&os_arguments(values), no_env).is_err(),
            "unexpectedly accepted {values:?}"
        );
    }
}

#[tokio::test]
async fn bootstrap_never_creates_a_missing_catalog() -> Result<(), Box<dyn std::error::Error>> {
    use heterarchy_orchestration_sessions::{
        AgentSessionCatalog, test_postgres::TestPostgresSchema,
    };

    let fixture = Fixture::new()?;
    let secret_path = fixture.secret()?;
    let schema = TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(schema.database_url())?;
    let result = run_session_authority_process(SessionAuthorityOptions {
        port: 0,
        database_url,
        secret_path,
    })
    .await;
    assert!(matches!(
        result,
        Err(SessionAuthorityProcessError::CatalogMissing)
    ));
    assert!(AgentSessionCatalog::open_existing_read_only(schema.database_url())?.is_none());
    Ok(())
}
