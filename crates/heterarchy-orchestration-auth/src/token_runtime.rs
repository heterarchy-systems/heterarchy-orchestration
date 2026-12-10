//! Owned local token bootstrap for application consumers.
//!
//! The Backend and OS-owner credential CLI use the same pepper/catalog policy.
//! Keeping that policy in the auth crate prevents any caller from accidentally
//! creating a second token authority or bypassing recovery checks for a missing
//! pepper.

use std::path::Path;

use crate::TokenAuthorityPaths;
#[cfg(all(unix, not(target_os = "linux")))]
use crate::pepper_store::MacOsMcpTokenPepperStore;
#[cfg(unix)]
use crate::pepper_store::{DEFAULT_PEPPER_FILE_NAME, FileMcpTokenPepperStore};
use crate::pepper_store::{McpTokenPepper, McpTokenPepperError};
use forge_domain::TimestampMillis;
use thiserror::Error;

use crate::{
    MCP_TOKEN_DIGEST_BYTES, McpTokenCatalog, McpTokenCatalogError, McpTokenClient,
    McpTokenClientError, McpTokenId, McpTokenIssueRequest, McpTokenIssued, McpTokenMetadata,
    McpTokenRevision, McpTokenRotation, McpTokenService, McpTokenWorker, McpTokenWorkerError,
    PostgresDatabaseUrl,
};

/// Persistence bootstrap policy for the app-global token authority.
///
/// Initializing an empty authority creates the catalog and pepper, but it does
/// not issue a bearer token or grant Workspace access. With no active token,
/// the HTTP transport remains reachable only to return an authentication
/// failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpTokenBootstrapMode {
    /// Require an already initialized catalog and its existing pepper.
    ExistingAuthority,
    /// Permit explicit creation of an empty catalog and pepper.
    InitializeAuthority,
}

impl McpTokenBootstrapMode {
    pub(crate) const fn permits_initialization(self) -> bool {
        matches!(self, Self::InitializeAuthority)
    }
}

/// Public owner of the PostgreSQL-backed token worker.
///
/// The worker owns the durable PostgreSQL token catalog and the control service
/// owns the in-memory pepper. Callers retain only a bounded cloneable client
/// and must call [`Self::shutdown`] when their component lifecycle ends. `Drop`
/// on the underlying worker is a synchronous safety net for error paths.
#[must_use]
#[derive(Debug)]
pub struct McpTokenRuntime {
    client: McpTokenClient,
    worker: Option<McpTokenWorker<McpTokenCatalog>>,
}

impl McpTokenRuntime {
    /// Start the PostgreSQL-backed token worker using the canonical pepper
    /// discovery and bootstrap policy.
    ///
    /// A missing catalog schema is allowed only for explicit authority
    /// initialization. A missing pepper with an existing catalog is always a
    /// recovery error; the runtime never fabricates a replacement authority.
    ///
    /// # Errors
    ///
    /// Returns an error when PostgreSQL connectivity/schema bootstrap, pepper
    /// storage, randomness, or worker startup fails.
    pub fn start(
        database_url: &PostgresDatabaseUrl,
        paths: &TokenAuthorityPaths,
        mode: McpTokenBootstrapMode,
    ) -> Result<Self, McpTokenRuntimeError> {
        let (catalog, pepper) = start_authority(database_url, paths, mode)?;
        let (client, worker) =
            McpTokenWorker::start(McpTokenService::new(pepper.into_bytes(), catalog))
                .map_err(McpTokenRuntimeError::Worker)?;
        Ok(Self {
            client,
            worker: Some(worker),
        })
    }

    /// Assemble an owner from an already-started worker.
    ///
    /// For composition owners that already hold a started worker and client
    /// (test harnesses, embedded composition); production binaries should use
    /// [`Self::start`] so the pepper/catalog bootstrap policy stays centralized.
    pub fn from_parts(client: McpTokenClient, worker: McpTokenWorker<McpTokenCatalog>) -> Self {
        Self {
            client,
            worker: Some(worker),
        }
    }

    /// Return a bounded cloneable client for token issue/authentication and
    /// lifecycle operations.
    #[must_use]
    pub fn client(&self) -> McpTokenClient {
        self.client.clone()
    }

    /// Issue a token through the owned worker.
    ///
    /// # Errors
    ///
    /// Returns the token worker error when the bounded request cannot be
    /// admitted or completed.
    pub fn issue(
        &self,
        request: McpTokenIssueRequest,
    ) -> Result<McpTokenIssued, McpTokenClientError> {
        self.client.issue(request)
    }

    /// Rotate a token through the owned worker.
    ///
    /// # Errors
    ///
    /// Returns the token worker error when the exact token revision or request
    /// cannot be completed.
    pub fn rotate(
        &self,
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        rotated_at: TimestampMillis,
    ) -> Result<McpTokenRotation, McpTokenClientError> {
        self.client.rotate(id, expected_revision, rotated_at)
    }

    /// Revoke a token through the owned worker.
    ///
    /// # Errors
    ///
    /// Returns the token worker error when the exact token revision or request
    /// cannot be completed.
    pub fn revoke(
        &self,
        id: McpTokenId,
        expected_revision: McpTokenRevision,
        disabled_at: TimestampMillis,
    ) -> Result<McpTokenMetadata, McpTokenClientError> {
        self.client.revoke(id, expected_revision, disabled_at)
    }

    /// List non-secret token metadata through the owned worker.
    ///
    /// # Errors
    ///
    /// Returns the token worker error when the bounded list request cannot be
    /// completed.
    pub fn list(&self, limit: usize) -> Result<Vec<McpTokenMetadata>, McpTokenClientError> {
        self.client.list(limit)
    }

    /// Count durable token metadata records through the owned worker.
    ///
    /// # Errors
    ///
    /// Returns the token worker error when the bounded count request cannot be
    /// completed.
    pub fn count(&self) -> Result<usize, McpTokenClientError> {
        self.client.count()
    }

    /// Stop admission, drain the bounded worker, and join its owner thread.
    ///
    /// # Errors
    ///
    /// Returns an error when the owned token worker fails during shutdown.
    pub fn shutdown(&mut self) -> Result<(), McpTokenWorkerError> {
        self.worker
            .as_mut()
            .ok_or(McpTokenWorkerError::AlreadyShutdown)?
            .shutdown()?;
        self.worker = None;
        Ok(())
    }

    /// Whether the token worker still accepts requests.
    pub fn is_accepting(&self) -> bool {
        self.worker
            .as_ref()
            .is_some_and(McpTokenWorker::is_accepting)
    }
}

fn start_authority(
    database_url: &PostgresDatabaseUrl,
    paths: &TokenAuthorityPaths,
    mode: McpTokenBootstrapMode,
) -> Result<(McpTokenCatalog, McpTokenPepper), McpTokenRuntimeError> {
    #[cfg(unix)]
    {
        if let Some(explicit_pepper_file) = paths.pepper_file() {
            return start_file_authority(database_url, explicit_pepper_file, mode);
        }
        let default_pepper_file = paths.application_support().join(DEFAULT_PEPPER_FILE_NAME);
        #[cfg(target_os = "linux")]
        {
            start_file_authority(database_url, &default_pepper_file, mode)
        }
        #[cfg(not(target_os = "linux"))]
        {
            match std::fs::symlink_metadata(&default_pepper_file) {
                Ok(_) => start_file_authority(database_url, &default_pepper_file, mode),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let existing = McpTokenCatalog::open_existing(database_url)
                        .map_err(McpTokenRuntimeError::Catalog)?;
                    if let Some(catalog) = existing {
                        let pepper = MacOsMcpTokenPepperStore
                            .load()
                            .map_err(McpTokenRuntimeError::Pepper)?
                            .ok_or(McpTokenRuntimeError::PepperRecoveryRequired)?;
                        Ok((catalog, pepper))
                    } else {
                        if !mode.permits_initialization() {
                            return Err(McpTokenRuntimeError::NotConfigured);
                        }
                        start_file_authority(database_url, &default_pepper_file, mode)
                    }
                }
                Err(error) => Err(McpTokenRuntimeError::Pepper(McpTokenPepperError::Io(error))),
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (database_url, paths, mode);
        Err(McpTokenRuntimeError::Pepper(
            McpTokenPepperError::UnsupportedPlatform,
        ))
    }
}

#[cfg(unix)]
fn start_file_authority(
    database_url: &PostgresDatabaseUrl,
    pepper_file: &Path,
    mode: McpTokenBootstrapMode,
) -> Result<(McpTokenCatalog, McpTokenPepper), McpTokenRuntimeError> {
    let existing_catalog =
        McpTokenCatalog::open_existing(database_url).map_err(McpTokenRuntimeError::Catalog)?;
    let catalog_exists = existing_catalog.is_some();
    if !catalog_exists && !mode.permits_initialization() {
        return Err(McpTokenRuntimeError::NotConfigured);
    }

    let store = FileMcpTokenPepperStore::prepare_file(pepper_file, mode.permits_initialization())
        .map_err(McpTokenRuntimeError::Pepper)?;
    let stored_pepper = match store.load() {
        Ok(pepper) => pepper,
        Err(McpTokenPepperError::FileSecurity | McpTokenPepperError::CorruptLength { .. })
            if catalog_exists =>
        {
            return Err(McpTokenRuntimeError::PepperRecoveryRequired);
        }
        Err(error) => return Err(McpTokenRuntimeError::Pepper(error)),
    };
    let pepper = match stored_pepper {
        Some(pepper) => pepper,
        None if mode.permits_initialization() && !catalog_exists => {
            let mut bytes = [0_u8; MCP_TOKEN_DIGEST_BYTES];
            getrandom::fill(&mut bytes).map_err(McpTokenRuntimeError::PepperRandomness)?;
            let candidate = McpTokenPepper::new(bytes);
            store
                .store_if_absent(&candidate)
                .map_err(McpTokenRuntimeError::Pepper)?;
            store
                .load()
                .map_err(McpTokenRuntimeError::Pepper)?
                .ok_or(McpTokenRuntimeError::PepperWriteUnconfirmed)?
        }
        None => return Err(McpTokenRuntimeError::PepperRecoveryRequired),
    };

    let catalog = match existing_catalog {
        Some(catalog) => catalog,
        None => McpTokenCatalog::open(database_url).map_err(McpTokenRuntimeError::Catalog)?,
    };
    Ok((catalog, pepper))
}

impl Drop for McpTokenRuntime {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.as_mut() {
            let _ignored = worker.shutdown();
        }
        self.worker = None;
    }
}

/// Failure while bootstrapping the shared token worker.
#[derive(Debug, Error)]
pub enum McpTokenRuntimeError {
    #[error("MCP token connection is not configured")]
    NotConfigured,
    #[error("MCP token catalog failed")]
    Catalog(#[source] McpTokenCatalogError),
    #[error("MCP token pepper storage operation failed")]
    Pepper(#[source] McpTokenPepperError),
    #[error("secure randomness for the MCP token pepper is unavailable")]
    PepperRandomness(#[source] getrandom::Error),
    #[error("the existing token catalog requires its original MCP token pepper")]
    PepperRecoveryRequired,
    #[error("MCP token pepper write could not be confirmed")]
    PepperWriteUnconfirmed,
    #[error("MCP token worker lifecycle failed")]
    Worker(#[source] McpTokenWorkerError),
}

// Keep the module's ownership contract visible to compile-time consumers.
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<McpTokenRuntime>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_postgres::TestPostgresSchema;

    #[cfg(unix)]
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    #[cfg(unix)]
    fn temp_dir(prefix: &str) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
        let base = std::env::temp_dir().canonicalize()?;
        let root = base.join(format!("{prefix}-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        Ok(root)
    }

    #[test]
    fn runtime_error_does_not_expose_token_material() {
        let error = McpTokenRuntimeError::PepperRecoveryRequired;
        assert_eq!(
            error.to_string(),
            "the existing token catalog requires its original MCP token pepper"
        );
    }

    #[test]
    fn worker_shutdown_error_remains_typed() {
        assert_eq!(
            McpTokenWorkerError::AlreadyShutdown.to_string(),
            "MCP token worker is already shut down"
        );
    }

    #[test]
    fn bootstrap_mode_names_empty_authority_initialization_explicitly() {
        assert!(!McpTokenBootstrapMode::ExistingAuthority.permits_initialization());
        assert!(McpTokenBootstrapMode::InitializeAuthority.permits_initialization());
    }

    #[cfg(unix)]
    #[test]
    fn postgres_explicit_initialization_publishes_private_key_before_catalog_and_reopens()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root = temp_dir("unix-token-init")?;
        let application_support = root.join("Heterarchy Forge");
        let paths = TokenAuthorityPaths::for_application_support(application_support.clone());
        let key_path = application_support.join(DEFAULT_PEPPER_FILE_NAME);

        let mut first = McpTokenRuntime::start(
            schema.url(),
            &paths,
            McpTokenBootstrapMode::InitializeAuthority,
        )?;
        let key_before_restart = std::fs::read(&key_path)?;
        assert_eq!(key_before_restart.len(), 32);
        assert_eq!(
            std::fs::metadata(&application_support)?.mode() & 0o7777,
            0o700
        );
        assert_eq!(std::fs::metadata(&key_path)?.mode() & 0o7777, 0o600);
        assert_eq!(
            std::fs::metadata(&key_path)?.uid(),
            rustix::process::geteuid().as_raw()
        );
        assert_eq!(std::fs::metadata(&key_path)?.nlink(), 1);
        first.shutdown()?;

        let mut reopened = McpTokenRuntime::start(
            schema.url(),
            &paths,
            McpTokenBootstrapMode::ExistingAuthority,
        )?;
        assert_eq!(std::fs::read(&key_path)?, key_before_restart);
        assert!(reopened.list(1)?.is_empty());
        reopened.shutdown()?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn postgres_explicit_pepper_file_initializes_and_reopens_independently_of_catalog_dir()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root = temp_dir("unix-explicit-pepper")?;
        let application_support = root.join("Heterarchy Forge");
        let custom_pepper = root
            .join("state")
            .join("auth")
            .join(DEFAULT_PEPPER_FILE_NAME);
        let paths = TokenAuthorityPaths::for_application_support(application_support.clone())
            .with_pepper_file(custom_pepper.clone())?;

        assert!(matches!(
            McpTokenRuntime::start(
                schema.url(),
                &paths,
                McpTokenBootstrapMode::ExistingAuthority
            ),
            Err(McpTokenRuntimeError::NotConfigured)
        ));
        assert!(!custom_pepper.exists());

        let mut initialized = McpTokenRuntime::start(
            schema.url(),
            &paths,
            McpTokenBootstrapMode::InitializeAuthority,
        )?;
        let issued = initialized.issue(McpTokenIssueRequest::new(
            crate::McpTokenLabel::new("explicit-pepper-op".to_owned())?,
            TimestampMillis::new(10)?,
        ))?;
        let expected_id = issued.metadata().id();
        let bearer = format!("Bearer {}", issued.reveal().as_str());
        initialized.shutdown()?;

        assert!(custom_pepper.is_file());
        assert!(!application_support.join(DEFAULT_PEPPER_FILE_NAME).exists());
        std::fs::set_permissions(&custom_pepper, std::fs::Permissions::from_mode(0o400))?;

        let mut reopened = McpTokenRuntime::start(
            schema.url(),
            &paths,
            McpTokenBootstrapMode::ExistingAuthority,
        )?;
        let authenticated = reopened
            .client()
            .authenticate(bearer)?
            .ok_or("issued token did not authenticate after reopen")?;
        assert_eq!(authenticated.token_id(), expected_id);
        reopened.shutdown()?;

        std::fs::set_permissions(&custom_pepper, std::fs::Permissions::from_mode(0o600))?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn postgres_explicit_pepper_file_rejects_existing_catalog_without_pepper_or_symlink_pepper()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root = temp_dir("unix-explicit-pepper-recovery")?;
        let application_support = root.join("Heterarchy Forge");
        std::fs::create_dir(&application_support)?;
        std::fs::set_permissions(&application_support, std::fs::Permissions::from_mode(0o700))?;
        drop(McpTokenCatalog::open(schema.url())?);

        let auth_dir = root.join("auth");
        std::fs::create_dir(&auth_dir)?;
        std::fs::set_permissions(&auth_dir, std::fs::Permissions::from_mode(0o700))?;
        let missing_pepper = auth_dir.join(DEFAULT_PEPPER_FILE_NAME);
        let paths = TokenAuthorityPaths::for_application_support(application_support.clone())
            .with_pepper_file(missing_pepper.clone())?;
        for mode in [
            McpTokenBootstrapMode::ExistingAuthority,
            McpTokenBootstrapMode::InitializeAuthority,
        ] {
            assert!(matches!(
                McpTokenRuntime::start(schema.url(), &paths, mode),
                Err(McpTokenRuntimeError::PepperRecoveryRequired)
            ));
            assert!(!missing_pepper.exists());
        }

        let real_pepper = root.join("real-pepper");
        std::fs::write(&real_pepper, [0x55; 32])?;
        std::fs::set_permissions(&real_pepper, std::fs::Permissions::from_mode(0o600))?;
        symlink(&real_pepper, &missing_pepper)?;
        assert!(matches!(
            McpTokenRuntime::start(
                schema.url(),
                &paths,
                McpTokenBootstrapMode::ExistingAuthority
            ),
            Err(McpTokenRuntimeError::PepperRecoveryRequired)
        ));

        let empty_schema = TestPostgresSchema::create()?;
        assert!(matches!(
            McpTokenRuntime::start(
                empty_schema.url(),
                &paths,
                McpTokenBootstrapMode::InitializeAuthority,
            ),
            Err(McpTokenRuntimeError::Pepper(
                McpTokenPepperError::FileSecurity
            ))
        ));
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn postgres_corrupt_key_for_any_existing_catalog_requires_recovery_without_replacement()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root = temp_dir("unix-token-corrupt-key")?;
        let application_support = root.join("Heterarchy Forge");
        std::fs::create_dir(&application_support)?;
        std::fs::set_permissions(&application_support, std::fs::Permissions::from_mode(0o700))?;
        let paths = TokenAuthorityPaths::for_application_support(application_support.clone());
        let key_path = application_support.join(DEFAULT_PEPPER_FILE_NAME);
        drop(McpTokenCatalog::open(schema.url())?);
        std::fs::write(&key_path, [0x7c; 17])?;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600))?;
        let corrupt_key = std::fs::read(&key_path)?;

        for mode in [
            McpTokenBootstrapMode::ExistingAuthority,
            McpTokenBootstrapMode::InitializeAuthority,
        ] {
            assert!(matches!(
                McpTokenRuntime::start(schema.url(), &paths, mode),
                Err(McpTokenRuntimeError::PepperRecoveryRequired)
            ));
            assert_eq!(std::fs::read(&key_path)?, corrupt_key);
        }
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn postgres_persisted_key_without_catalog_resumes_only_explicit_initialization()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = TestPostgresSchema::create()?;
        let root = temp_dir("unix-token-resume")?;
        let application_support = root.join("Heterarchy Forge");
        let paths = TokenAuthorityPaths::for_application_support(application_support.clone());
        let key_path = application_support.join(DEFAULT_PEPPER_FILE_NAME);
        let store = FileMcpTokenPepperStore::prepare_file(&key_path, true)?;
        let pepper = McpTokenPepper::new([0x6d; 32]);
        store.store_if_absent(&pepper)?;

        assert!(matches!(
            McpTokenRuntime::start(
                schema.url(),
                &paths,
                McpTokenBootstrapMode::ExistingAuthority
            ),
            Err(McpTokenRuntimeError::NotConfigured)
        ));

        let mut resumed = McpTokenRuntime::start(
            schema.url(),
            &paths,
            McpTokenBootstrapMode::InitializeAuthority,
        )?;
        assert_eq!(std::fs::read(&key_path)?, vec![0x6d; 32]);
        assert!(McpTokenCatalog::open_existing(schema.url())?.is_some());
        resumed.shutdown()?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
