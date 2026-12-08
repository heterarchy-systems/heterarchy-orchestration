//! Process-local path-to-`TestPostgresSchema` registry supporting legacy
//! path-keyed test fixtures (`OperationsCatalog::open(&path, destination)` and
//! `Connection::open(&path)`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;

use crate::pg_db::error::Error;

const MAX_IDLE_TEST_SCHEMAS: usize = 16;

struct RegistryEntry {
    last_used: u64,
    schema: Arc<TestPostgresSchema>,
}

fn next_stamp() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

fn registry() -> &'static Mutex<HashMap<PathBuf, RegistryEntry>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, RegistryEntry>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn normalize_registry_key(path: &Path) -> PathBuf {
    if let (Some(parent), Some(file_name)) = (path.parent(), path.file_name())
        && let Ok(canonical_parent) = std::fs::canonicalize(parent)
    {
        return canonical_parent.join(file_name);
    }
    path.to_path_buf()
}

fn collect_evictable_schemas(
    map: &mut HashMap<PathBuf, RegistryEntry>,
) -> Vec<Arc<TestPostgresSchema>> {
    let mut dropped = Vec::new();
    let dead_keys: Vec<PathBuf> = map
        .iter()
        .filter(|(key, entry)| {
            Arc::strong_count(&entry.schema) == 1 && !key.parent().is_some_and(Path::exists)
        })
        .map(|(key, _)| key.clone())
        .collect();
    for key in dead_keys {
        if let Some(entry) = map.remove(&key) {
            dropped.push(entry.schema);
        }
    }

    let mut idle: Vec<(u64, PathBuf)> = map
        .iter()
        .filter(|(_, entry)| Arc::strong_count(&entry.schema) == 1)
        .map(|(key, entry)| (entry.last_used, key.clone()))
        .collect();
    if idle.len() > MAX_IDLE_TEST_SCHEMAS {
        idle.sort_by_key(|(stamp, _)| *stamp);
        let overflow = idle.len() - MAX_IDLE_TEST_SCHEMAS;
        for (_, key) in idle.into_iter().take(overflow) {
            if let Some(entry) = map.remove(&key) {
                dropped.push(entry.schema);
            }
        }
    }
    dropped
}

/// Look up an existing isolated PostgreSQL test schema for `path` without
/// creating one.
#[must_use]
pub(crate) fn lookup_schema_for_path(path: &Path) -> Option<Arc<TestPostgresSchema>> {
    let key = normalize_registry_key(path);
    registry().lock().ok().and_then(|mut guard| {
        guard.get_mut(&key).map(|entry| {
            entry.last_used = next_stamp();
            Arc::clone(&entry.schema)
        })
    })
}

/// Look up or allocate a fresh isolated PostgreSQL test schema mapped to `path`.
///
/// # Errors
/// Returns [`Error::Worker`] if the schema registry lock is poisoned or
/// `TestPostgresSchema::create()` fails.
pub(crate) fn get_or_create_schema_for_path(path: &Path) -> Result<Arc<TestPostgresSchema>, Error> {
    let key = normalize_registry_key(path);
    let (existing, evicted) = {
        let mut guard = registry()
            .lock()
            .map_err(|_| Error::Worker("test schema registry lock poisoned".to_owned()))?;
        let evicted = collect_evictable_schemas(&mut guard);
        let existing = guard.get_mut(&key).map(|entry| {
            entry.last_used = next_stamp();
            Arc::clone(&entry.schema)
        });
        (existing, evicted)
    };
    drop(evicted);
    if let Some(schema) = existing {
        return Ok(schema);
    }

    let schema = Arc::new(TestPostgresSchema::create().map_err(Error::Worker)?);
    let mut guard = registry()
        .lock()
        .map_err(|_| Error::Worker("test schema registry lock poisoned".to_owned()))?;
    if let Some(existing) = guard.get_mut(&key) {
        existing.last_used = next_stamp();
        let kept = Arc::clone(&existing.schema);
        drop(guard);
        drop(schema);
        return Ok(kept);
    }
    guard.insert(
        key,
        RegistryEntry {
            last_used: next_stamp(),
            schema: Arc::clone(&schema),
        },
    );
    Ok(schema)
}

/// Allocate a fresh ephemeral PostgreSQL test schema not bound to any path
/// (used by `Connection::open_in_memory()` in unit tests).
///
/// # Errors
/// Returns [`Error::Worker`] if `TestPostgresSchema::create()` fails.
pub(crate) fn create_ephemeral_schema() -> Result<Arc<TestPostgresSchema>, Error> {
    TestPostgresSchema::create()
        .map(Arc::new)
        .map_err(Error::Worker)
}
