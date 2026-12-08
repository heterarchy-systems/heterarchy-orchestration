//! Dedicated non-Tokio OS thread owner for a synchronous `postgres::Client`.
//!
//! `postgres::Client` manages an internal Tokio runtime and panics if created
//! or driven directly on a Tokio worker thread. Hosting the client and its
//! prepared-statement cache on a dedicated OS thread keeps synchronous catalog
//! calls safe from both plain threads and Tokio async handlers.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};

use heterarchy_orchestration_sessions::parse_postgres_url;
use postgres::error::SqlState;
use postgres::types::Type as PgType;
use postgres::{Client, NoTls, Statement};

use crate::pg_db::error::{Error, redact_pg_error};
use crate::pg_db::value::PgParam;

const WORKER_QUEUE_CAPACITY: usize = 16;
const MAX_CACHED_STATEMENTS: usize = 512;

type PgJob = Box<dyn FnOnce(&mut PgWorkerState) + Send + 'static>;

/// Per-connection PostgreSQL client and prepared-statement cache owned by the
/// dedicated worker thread.
pub(crate) struct PgWorkerState {
    pub(crate) client: Client,
    stmt_cache: HashMap<String, Statement>,
}

impl PgWorkerState {
    fn new(client: Client) -> Self {
        Self {
            client,
            stmt_cache: HashMap::new(),
        }
    }

    pub(crate) fn clear_cache(&mut self) {
        self.stmt_cache.clear();
    }

    pub(crate) fn prepare_cached(
        &mut self,
        sql: &str,
        params: &[PgParam],
    ) -> Result<Statement, Error> {
        if self.stmt_cache.len() >= MAX_CACHED_STATEMENTS {
            self.stmt_cache.clear();
        }
        let all_typed = !params.is_empty()
            && !params
                .iter()
                .any(|param| matches!(param, PgParam::Null(None)));
        if all_typed {
            let types: Vec<PgType> = params.iter().map(PgParam::inferred_pg_type).collect();
            let typed_key = format_typed_cache_key(sql, &types);
            if let Some(cached) = self.stmt_cache.get(&typed_key) {
                return Ok(cached.clone());
            }
            let stmt = self
                .client
                .prepare_typed(sql, &types)
                .map_err(|err| Error::from_pg("prepare_typed", &err))?;
            self.stmt_cache.insert(typed_key, stmt.clone());
            return Ok(stmt);
        }
        if let Some(statement) = self.stmt_cache.get(sql) {
            return Ok(statement.clone());
        }
        let statement = match self.client.prepare(sql) {
            Ok(stmt) => {
                self.stmt_cache.insert(sql.to_owned(), stmt.clone());
                stmt
            }
            Err(error) if error.code() == Some(&SqlState::INDETERMINATE_DATATYPE) => {
                let types: Vec<PgType> = params.iter().map(PgParam::inferred_pg_type).collect();
                let typed_key = format_typed_cache_key(sql, &types);
                if let Some(cached) = self.stmt_cache.get(&typed_key) {
                    return Ok(cached.clone());
                }
                let stmt = self
                    .client
                    .prepare_typed(sql, &types)
                    .map_err(|err| Error::from_pg("prepare_typed", &err))?;
                self.stmt_cache.insert(typed_key, stmt.clone());
                stmt
            }
            Err(error) => return Err(Error::from_pg("prepare", &error)),
        };
        Ok(statement)
    }
}

fn format_typed_cache_key(sql: &str, types: &[PgType]) -> String {
    use std::fmt::Write as _;
    let mut key = String::with_capacity(sql.len() + types.len() * 8 + 4);
    key.push_str(sql);
    key.push('\0');
    for ty in types {
        let _ = write!(key, "{},", ty.oid());
    }
    key
}

/// Dedicated synchronous PostgreSQL connection owner.
pub(crate) struct PgWorker {
    sender: Mutex<Option<mpsc::SyncSender<PgJob>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for PgWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PgWorker").finish_non_exhaustive()
    }
}

impl PgWorker {
    pub(crate) fn connect(database_url: &str, thread_name: &str) -> Result<Self, Error> {
        let config = parse_postgres_url(database_url).map_err(|_| Error::InvalidDatabaseUrl)?;
        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let mut state = match config.connect(NoTls) {
                    Ok(mut client) => {
                        let _ = client.batch_execute("SET max_parallel_workers_per_gather = 0");
                        let _ = ready_tx.send(Ok(()));
                        PgWorkerState::new(client)
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(redact_pg_error("connect", &error)));
                        return;
                    }
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut state);
                }
            })
            .map_err(|error| Error::Worker(format!("spawn failed: {}", error.kind())))?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            }),
            Ok(Err(detail)) => {
                let _ = handle.join();
                Err(Error::Worker(detail))
            }
            Err(_) => {
                let _ = handle.join();
                Err(Error::Worker(
                    "worker disconnected during connect".to_owned(),
                ))
            }
        }
    }

    pub(crate) fn exec<T, F>(&self, job: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&mut PgWorkerState) -> Result<T, Error> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, Error>>(1);
        let boxed: PgJob = Box::new(move |state| {
            let outcome = job(state);
            let _ = reply_tx.send(outcome);
        });
        let guard = self
            .sender
            .lock()
            .map_err(|_| Error::Worker("worker sender lock poisoned".to_owned()))?;
        let Some(sender) = guard.as_ref() else {
            return Err(Error::Worker("worker channel closed".to_owned()));
        };
        sender
            .send(boxed)
            .map_err(|_| Error::Worker("worker channel disconnected".to_owned()))?;
        drop(guard);
        reply_rx
            .recv()
            .map_err(|_| Error::Worker("worker reply channel closed".to_owned()))?
    }
}

impl Drop for PgWorker {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.sender.lock() {
            let _ = guard.take();
        }
        if let Ok(mut guard) = self.thread.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
    }
}
