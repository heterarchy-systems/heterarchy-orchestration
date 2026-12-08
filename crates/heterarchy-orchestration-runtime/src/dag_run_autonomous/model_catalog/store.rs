//! Fail-closed startup loader and `FileKey`-backed hot-reload store for `config/models.toml`.

use std::env;
use std::fs::{self, File, Metadata};
use std::io::Read as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, RwLock};
use std::time::SystemTime;

use tracing::{debug, info, warn};

use crate::dag_run_autonomous::event_and_assessment::clamp_utf8_text;

use super::schema::{ModelCatalog, ModelCatalogError, parse_and_validate_model_catalog};

/// Optional environment variable pointing to an explicit `models.toml` catalog file.
pub const MODEL_CATALOG_PATH_ENV: &str = "HETERARCHY_MODEL_CATALOG_PATH";

/// Default relative catalog path discovered under `cwd` or `current_exe` ancestors
/// (and `CARGO_MANIFEST_DIR` under `cfg(test)`) when [`MODEL_CATALOG_PATH_ENV`] is unset.
pub const DEFAULT_RELATIVE_MODEL_CATALOG_PATH: &str = "config/models.toml";

/// Optional daemon data-root environment variable checked for `<data_dir>/models.toml`.
const DATA_DIR_ENV: &str = "HETERARCHY_ORCHESTRATION_DATA_DIR";
const DATA_DIR_CATALOG_FILENAME: &str = "models.toml";

/// Upper bound (`128 KiB`) enforced before reading any external `models.toml` file.
pub const MAX_MODEL_CATALOG_BYTES: usize = 128 * 1024;

/// Maximum UTF-8 byte length of redacted refresh errors exposed over HTTP.
pub const MAX_MODEL_CATALOG_HTTP_ERROR_BYTES: usize = 512;

/// Compile-time bundled `config/models.toml` used only when no operator file is configured
/// or discovered on disk.
pub const BUNDLED_MODEL_CATALOG_TOML: &str = include_str!("../../../../../config/models.toml");

/// Resolved source pinned once for the lifetime of a [`ModelCatalogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogSource {
    /// Explicit path configured via `HETERARCHY_MODEL_CATALOG_PATH`.
    EnvPath(PathBuf),
    /// First `config/models.toml` discovered on disk at startup.
    DiscoveredPath(PathBuf),
    /// Compile-time bundled `config/models.toml` (used only when no file exists).
    Bundled,
}

impl CatalogSource {
    #[must_use]
    pub const fn is_file_backed(&self) -> bool {
        !matches!(self, Self::Bundled)
    }

    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        match self {
            Self::EnvPath(path) | Self::DiscoveredPath(path) => Some(path.as_path()),
            Self::Bundled => None,
        }
    }
}

/// Stat-based identity key `(mtime, len, dev, ino)` used to skip redundant re-parses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileKey {
    pub modified: Option<SystemTime>,
    pub len: u64,
    pub dev: u64,
    pub ino: u64,
}

impl FileKey {
    #[must_use]
    pub fn from_metadata(meta: &Metadata) -> Self {
        Self {
            modified: meta.modified().ok(),
            len: meta.len(),
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
}

/// Failure returned when a hot-reload attempt fails while preserving the last-known-good catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCatalogRefreshFailure {
    pub error: Arc<ModelCatalogError>,
    pub lkg_catalog_version: String,
}

impl ModelCatalogRefreshFailure {
    /// Produce a bounded (`<= 512` bytes), redacted error message naming the error/field and
    /// active last-known-good `catalog_version`, with zero raw file contents or host paths.
    #[must_use]
    pub fn redacted_http_message(&self) -> String {
        let raw = format!(
            "Model catalog reload failed ({}; active LKG catalogVersion={}).",
            self.error, self.lkg_catalog_version
        );
        clamp_utf8_text(&raw, MAX_MODEL_CATALOG_HTTP_ERROR_BYTES)
    }
}

#[derive(Debug)]
struct StoreState {
    active: Arc<ModelCatalog>,
    observed_key: Option<FileKey>,
    last_error: Option<Arc<ModelCatalogError>>,
}

/// Thread-safe, hot-reloadable store for one pinned [`CatalogSource`].
#[derive(Debug)]
pub struct ModelCatalogStore {
    source: CatalogSource,
    state: RwLock<StoreState>,
    refresh_gate: Mutex<()>,
}

impl ModelCatalogStore {
    /// Build a [`ModelCatalogStore`] by loading and validating `source` fail-closed.
    ///
    /// Never falls back to [`CatalogSource::Bundled`] when an explicit or discovered file
    /// fails to read, parse, or validate.
    ///
    /// # Errors
    /// Returns [`ModelCatalogError`] when the pinned source cannot be loaded or fails validation.
    pub fn from_source(source: CatalogSource) -> Result<Self, ModelCatalogError> {
        let (catalog, observed_key) = match &source {
            CatalogSource::EnvPath(path) | CatalogSource::DiscoveredPath(path) => {
                let (raw_toml, key) = read_bounded_catalog_file(path)?;
                let parsed = parse_and_validate_model_catalog(&raw_toml)?;
                (parsed, Some(key))
            }
            CatalogSource::Bundled => {
                let parsed = parse_and_validate_model_catalog(BUNDLED_MODEL_CATALOG_TOML)?;
                (parsed, None)
            }
        };

        Ok(Self {
            source,
            state: RwLock::new(StoreState {
                active: Arc::new(catalog),
                observed_key,
                last_error: None,
            }),
            refresh_gate: Mutex::new(()),
        })
    }

    #[must_use]
    pub const fn source(&self) -> &CatalogSource {
        &self.source
    }

    #[must_use]
    pub const fn is_file_backed(&self) -> bool {
        self.source.is_file_backed()
    }

    /// Return a lock-free-style cloned `Arc<ModelCatalog>` snapshot of the active catalog.
    ///
    /// Performs zero filesystem I/O and never panics.
    #[must_use]
    pub fn active(&self) -> Arc<ModelCatalog> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&guard.active)
    }

    /// Stat the pinned file (if file-backed) and reload when its [`FileKey`] changes.
    ///
    /// Blocking filesystem I/O executes strictly outside the state `RwLock`, serialized by
    /// `refresh_gate`. On reload failure, the last-known-good catalog remains active for
    /// in-flight operations while returning `Err` so `GET /v1/model-catalog` reports `503`.
    ///
    /// # Errors
    /// Returns [`ModelCatalogRefreshFailure`] when the file is missing, unreadable, invalid,
    /// or cached in an error state for the current [`FileKey`].
    pub fn refresh_blocking(&self) -> Result<Arc<ModelCatalog>, ModelCatalogRefreshFailure> {
        let Some(path) = self.source.path() else {
            return Ok(self.active());
        };

        let _refresh_guard = self
            .refresh_gate
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        let stat_meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(io_err) => {
                let err = Arc::new(ModelCatalogError::Io {
                    reason: io_err.kind().to_string(),
                });
                return Err(self.record_refresh_error(None, err));
            }
        };
        let stat_key = FileKey::from_metadata(&stat_meta);
        let stat_type = stat_meta.file_type();
        if stat_type.is_symlink() || !stat_type.is_file() {
            let reason = if stat_type.is_symlink() {
                "symlink is not allowed"
            } else {
                "not a regular file"
            };
            let err = Arc::new(ModelCatalogError::Io {
                reason: reason.to_owned(),
            });
            return Err(self.record_refresh_error(Some(stat_key), err));
        }

        {
            let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
            if guard.observed_key == Some(stat_key) {
                if let Some(last_err) = &guard.last_error {
                    return Err(ModelCatalogRefreshFailure {
                        error: Arc::clone(last_err),
                        lkg_catalog_version: guard.active.catalog_version.clone(),
                    });
                }
                return Ok(Arc::clone(&guard.active));
            }
        }

        let loaded = read_bounded_catalog_file(path).and_then(|(raw_toml, actual_key)| {
            parse_and_validate_model_catalog(&raw_toml).map(|catalog| (catalog, actual_key))
        });

        match loaded {
            Ok((parsed, actual_key)) => {
                let new_arc = Arc::new(parsed);
                let (prev_version, recovered) = {
                    let mut guard = self.state.write().unwrap_or_else(PoisonError::into_inner);
                    let prev_version = guard.active.catalog_version.clone();
                    let recovered = guard.last_error.is_some();
                    guard.active = Arc::clone(&new_arc);
                    guard.observed_key = Some(actual_key);
                    guard.last_error = None;
                    (prev_version, recovered)
                };
                if prev_version != new_arc.catalog_version || recovered {
                    info!(
                        previous_version = %prev_version,
                        catalog_version = %new_arc.catalog_version,
                        model_count = new_arc.models.len(),
                        recovered,
                        "reloaded runtime model catalog"
                    );
                } else {
                    debug!(
                        catalog_version = %new_arc.catalog_version,
                        model_count = new_arc.models.len(),
                        "reloaded runtime model catalog"
                    );
                }
                Ok(new_arc)
            }
            Err(err) => Err(self.record_refresh_error(Some(stat_key), Arc::new(err))),
        }
    }

    fn record_refresh_error(
        &self,
        observed_key: Option<FileKey>,
        error: Arc<ModelCatalogError>,
    ) -> ModelCatalogRefreshFailure {
        let (should_warn, lkg_catalog_version) = {
            let mut guard = self.state.write().unwrap_or_else(PoisonError::into_inner);
            let should_warn = guard.observed_key != observed_key
                || guard.last_error.as_deref() != Some(error.as_ref());
            guard.observed_key = observed_key;
            guard.last_error = Some(Arc::clone(&error));
            (should_warn, guard.active.catalog_version.clone())
        };
        if should_warn {
            warn!(
                error = %error,
                lkg_catalog_version = %lkg_catalog_version,
                "model catalog reload failed; preserving last-known-good catalog"
            );
        }
        ModelCatalogRefreshFailure {
            error,
            lkg_catalog_version,
        }
    }
}

fn read_bounded_catalog_file(path: &Path) -> Result<(String, FileKey), ModelCatalogError> {
    let link_meta = fs::symlink_metadata(path).map_err(|err| ModelCatalogError::Io {
        reason: err.kind().to_string(),
    })?;
    let link_type = link_meta.file_type();
    if link_type.is_symlink() {
        return Err(ModelCatalogError::Io {
            reason: "symlink is not allowed".to_owned(),
        });
    }
    if !link_type.is_file() {
        return Err(ModelCatalogError::Io {
            reason: "not a regular file".to_owned(),
        });
    }
    let file = File::open(path).map_err(|err| ModelCatalogError::Io {
        reason: err.kind().to_string(),
    })?;
    let meta = file.metadata().map_err(|err| ModelCatalogError::Io {
        reason: err.kind().to_string(),
    })?;
    if !meta.is_file() {
        return Err(ModelCatalogError::Io {
            reason: "not a regular file".to_owned(),
        });
    }
    if meta.dev() != link_meta.dev() || meta.ino() != link_meta.ino() {
        return Err(ModelCatalogError::Io {
            reason: "catalog file identity changed during open".to_owned(),
        });
    }
    let max_bytes_u64 = u64::try_from(MAX_MODEL_CATALOG_BYTES).unwrap_or(u64::MAX);
    if meta.len() > max_bytes_u64 {
        return Err(ModelCatalogError::FileTooLarge {
            max_bytes: MAX_MODEL_CATALOG_BYTES,
        });
    }
    let mut bytes = Vec::new();
    file.take(max_bytes_u64.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| ModelCatalogError::Io {
            reason: err.kind().to_string(),
        })?;
    if bytes.len() > MAX_MODEL_CATALOG_BYTES {
        return Err(ModelCatalogError::FileTooLarge {
            max_bytes: MAX_MODEL_CATALOG_BYTES,
        });
    }
    let text = String::from_utf8(bytes).map_err(|_| ModelCatalogError::InvalidUtf8)?;
    Ok((text, FileKey::from_metadata(&meta)))
}

/// Resolve the process-level [`CatalogSource`] in deterministic precedence order:
/// 1. `HETERARCHY_MODEL_CATALOG_PATH` (explicit env override)
/// 2. `<HETERARCHY_ORCHESTRATION_DATA_DIR>/models.toml` when present as a regular non-symlink file
/// 3. First `config/models.toml` under `cwd` or `current_exe` ancestors (`CARGO_MANIFEST_DIR` in tests)
/// 4. [`CatalogSource::Bundled`] only when neither env override nor disk file exists.
///
/// # Errors
/// Returns [`ModelCatalogError::InvalidEnvPath`] when `HETERARCHY_MODEL_CATALOG_PATH` is set
/// but empty, non-UTF-8, or contains NUL bytes.
pub fn resolve_catalog_source() -> Result<CatalogSource, ModelCatalogError> {
    if let Some(raw_env) = env::var_os(MODEL_CATALOG_PATH_ENV) {
        let value = raw_env
            .into_string()
            .map_err(|_| ModelCatalogError::InvalidEnvPath)?;
        let trimmed = value.trim();
        if trimmed.is_empty() || trimmed.contains('\0') {
            return Err(ModelCatalogError::InvalidEnvPath);
        }
        return Ok(CatalogSource::EnvPath(PathBuf::from(trimmed)));
    }

    if let Some(data_dir) = env::var_os(DATA_DIR_ENV).filter(|raw| !raw.is_empty()) {
        let data_candidate = PathBuf::from(data_dir).join(DATA_DIR_CATALOG_FILENAME);
        if fs::symlink_metadata(&data_candidate).is_ok_and(|meta| {
            let ft = meta.file_type();
            !ft.is_symlink() && ft.is_file()
        }) {
            return Ok(CatalogSource::DiscoveredPath(data_candidate));
        }
    }

    let mut roots = Vec::with_capacity(3);
    if let Ok(cwd) = env::current_dir() {
        roots.push(cwd);
    }
    if let Ok(exe) = env::current_exe() {
        roots.push(exe);
    }
    #[cfg(test)]
    roots.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")));

    for root in roots {
        for ancestor in root.ancestors() {
            let candidate = ancestor.join(DEFAULT_RELATIVE_MODEL_CATALOG_PATH);
            if fs::symlink_metadata(&candidate).is_ok_and(|meta| {
                let ft = meta.file_type();
                !ft.is_symlink() && ft.is_file()
            }) {
                return Ok(CatalogSource::DiscoveredPath(candidate));
            }
        }
    }

    Ok(CatalogSource::Bundled)
}

static GLOBAL_STORE: OnceLock<ModelCatalogStore> = OnceLock::new();

static BUNDLED_FALLBACK_CATALOG: LazyLock<Arc<ModelCatalog>> = LazyLock::new(|| {
    Arc::new(
        parse_and_validate_model_catalog(BUNDLED_MODEL_CATALOG_TOML)
            .unwrap_or_else(|_| ModelCatalog::empty_fallback()),
    )
});

/// Initialize and pin the process-global [`ModelCatalogStore`] fail-closed at backend startup.
///
/// Subsequent calls after successful initialization return the currently active snapshot.
///
/// # Errors
/// Returns [`ModelCatalogError`] if the configured or discovered `config/models.toml` cannot
/// be read or fails validation; never silently falls back to the bundled catalog.
pub fn init_process_model_catalog() -> Result<Arc<ModelCatalog>, ModelCatalogError> {
    if let Some(existing) = GLOBAL_STORE.get() {
        return Ok(existing.active());
    }
    let source = resolve_catalog_source()?;
    let store = ModelCatalogStore::from_source(source)?;
    let initial = store.active();
    if GLOBAL_STORE.set(store).is_ok() {
        Ok(initial)
    } else {
        Ok(GLOBAL_STORE
            .get()
            .map_or(initial, ModelCatalogStore::active))
    }
}

/// Return the currently active process-wide [`ModelCatalog`] snapshot without performing I/O.
///
/// When [`init_process_model_catalog`] has not been called (e.g. isolated unit tests), lazily
/// returns the parsed compile-time bundled catalog without panicking or mutating `GLOBAL_STORE`.
#[must_use]
pub fn active_model_catalog() -> Arc<ModelCatalog> {
    if let Some(store) = GLOBAL_STORE.get() {
        return store.active();
    }
    Arc::clone(&BUNDLED_FALLBACK_CATALOG)
}

/// Perform one blocking `FileKey`-checked refresh on the process-global [`ModelCatalogStore`].
///
/// Must be called from a blocking thread (`tokio::task::spawn_blocking`), never directly on a
/// Tokio async worker thread.
///
/// # Errors
/// Returns [`ModelCatalogRefreshFailure`] when the file-backed catalog fails reload while
/// retaining the last-known-good snapshot in memory.
pub fn refresh_model_catalog_blocking() -> Result<Arc<ModelCatalog>, ModelCatalogRefreshFailure> {
    if let Some(store) = GLOBAL_STORE.get() {
        return store.refresh_blocking();
    }
    Ok(Arc::clone(&BUNDLED_FALLBACK_CATALOG))
}

/// Returns `true` when the initialized process-global store is backed by a file on disk
/// (eligible for background hot-reload polling).
#[must_use]
pub fn process_model_catalog_is_file_backed() -> bool {
    GLOBAL_STORE
        .get()
        .is_some_and(ModelCatalogStore::is_file_backed)
}
