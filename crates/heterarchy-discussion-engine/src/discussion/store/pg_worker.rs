//! Dedicated non-Tokio PostgreSQL client worker for Discussion persistence.
//!
//! `postgres::Client` manages its own internal Tokio runtime and panics if
//! created or driven directly on a Tokio worker thread. Hosting the connection
//! on a dedicated OS thread lets synchronous store methods run safely from
//! both plain threads and Tokio tasks without leaking connection lifetimes.

use std::fmt;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};

use heterarchy_orchestration_sessions::parse_postgres_url;
use postgres::{Client, NoTls};
use thiserror::Error;

const WORKER_QUEUE_CAPACITY: usize = 16;

type PgJob = Box<dyn FnOnce(&mut Client) + Send + 'static>;

/// Low-level PostgreSQL worker transport failure.
#[derive(Debug, Error)]
pub(crate) enum PgWorkerError {
    #[error("PostgreSQL URL is invalid")]
    InvalidDatabaseUrl,
    #[error("failed to spawn PostgreSQL worker thread: {0}")]
    Spawn(String),
    #[error("PostgreSQL connect error: {0}")]
    Connect(String),
    #[error("PostgreSQL worker channel closed unexpectedly")]
    Disconnected,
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
    pub(crate) fn connect(database_url: &str, thread_name: &str) -> Result<Self, PgWorkerError> {
        let config =
            parse_postgres_url(database_url).map_err(|_| PgWorkerError::InvalidDatabaseUrl)?;
        let (job_tx, job_rx) = mpsc::sync_channel::<PgJob>(WORKER_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let handle = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                let mut client = match config.connect(NoTls) {
                    Ok(client) => {
                        let _ = ready_tx.send(Ok(()));
                        client
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(redact_pg_error("connect", &error)));
                        return;
                    }
                };
                while let Ok(job) = job_rx.recv() {
                    job(&mut client);
                }
            })
            .map_err(|error| PgWorkerError::Spawn(error.kind().to_string()))?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                sender: Mutex::new(Some(job_tx)),
                thread: Mutex::new(Some(handle)),
            }),
            Ok(Err(detail)) => {
                let _ = handle.join();
                Err(PgWorkerError::Connect(detail))
            }
            Err(_) => {
                let _ = handle.join();
                Err(PgWorkerError::Disconnected)
            }
        }
    }

    pub(crate) fn exec<T, E, F>(&self, job: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<PgWorkerError> + Send + 'static,
        F: FnOnce(&mut Client) -> Result<T, E> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel::<Result<T, E>>(1);
        let boxed: PgJob = Box::new(move |client| {
            let outcome = job(client);
            let _ = reply_tx.send(outcome);
        });
        let guard = self
            .sender
            .lock()
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        let Some(sender) = guard.as_ref() else {
            return Err(E::from(PgWorkerError::Disconnected));
        };
        sender
            .send(boxed)
            .map_err(|_| E::from(PgWorkerError::Disconnected))?;
        drop(guard);
        reply_rx
            .recv()
            .map_err(|_| E::from(PgWorkerError::Disconnected))?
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

/// Redact raw `postgres::Error` details so server banners, SQL snippets,
/// connection parameters, or constraint payloads never leak into logs or
/// higher-layer diagnostics. Preserves only the operation label and SQLSTATE.
pub(crate) fn redact_pg_error(operation: &'static str, error: &postgres::Error) -> String {
    match error.code() {
        Some(sqlstate) => format!("{operation} failed (SQLSTATE {})", sqlstate.code()),
        None => format!("{operation} failed"),
    }
}
